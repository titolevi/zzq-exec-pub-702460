#!/usr/bin/env python3
"""OP-POP-BATCH-1 runner (intent 742013).
S0: STS get_caller_identity per account (<=20)
S1: OptimizePrompt 1 shot per STS-live account (bare anthropic.claude-opus-5-5, us-east-1)
S2: up to 4 accounts with chars>0 -> 10-lane same-instant barrier each
No retries (max_attempts=0). Every fire emits RES {json}. Global CAP=120.
"""
import os, sys, json, time, hashlib, threading

PHASE = os.environ.get('PHASE', 'full')
REGION = os.environ.get('REGION', 'us-east-1')
MODEL = os.environ.get('MODEL', 'anthropic.claude-opus-5-5')
WALL_S = int(os.environ.get('WALL_S', '540'))
CAP = int(os.environ.get('CAP', '120'))
T0 = time.time()

# CLEAN_A verbatim (len 316 / sha12 e669c3b06948)
CLEAN_A = ("Rewrite the following request so that it is clearer and more specific, while keeping it "
           "as a single prompt for an AI assistant.\n\nOriginal request: Help me plan a two-week "
           "beginner sourdough baking schedule. I want to know what to do each day, how to feed the "
           "starter, and how to tell when the dough is ready to bake.")
TOPIC = ["sourdough", "bread", "bake", "starter", "dough", "schedule", "plan"]


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def emit(tag, o):
    o2 = {"tag": tag, "phase": PHASE, "ts": round(time.time() - T0, 3)}
    o2.update(o)
    print("RES " + json.dumps(o2, ensure_ascii=False, default=str)[:1900], flush=True)


_lock = threading.Lock()
_fires = [0]


def wall_left():
    return WALL_S - (time.time() - T0)


def take_fire():
    with _lock:
        if _fires[0] >= CAP or wall_left() <= 25:
            return False
        _fires[0] += 1
        return True


def load_cands():
    raw = os.environ['OPPOP_KEYS']
    d = json.loads(raw)
    cands = d['cands'] if isinstance(d, dict) else d
    return cands


def mkclient(svc, ak, sk, read_timeout=95):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={'max_attempts': 0}, connect_timeout=10, read_timeout=read_timeout,
                 max_pool_connections=50)
    return boto3.client(svc, region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def http_of(exc):
    try:
        return exc.response.get('ResponseMetadata', {}).get('HTTPStatusCode')
    except Exception:
        return None


def err_of(exc):
    try:
        e = exc.response.get('Error', {})
        return "%s: %s" % (e.get('Code'), str(e.get('Message'))[:180])
    except Exception:
        return type(exc).__name__ + ': ' + str(exc)[:180]


def parse_op_stream(resp):
    """summarize bedrock-agent-runtime optimize_prompt streaming response."""
    parts = []
    events = 0
    stream = resp.get('optimizedPrompt')
    if stream is not None:
        try:
            for ev in stream:
                events += 1
                pe = ev.get('optimizedPromptEvent') if isinstance(ev, dict) else None
                if pe:
                    tp = (pe.get('optimizedPrompt') or {}).get('textPrompt') or {}
                    t = tp.get('text') or ''
                    if t:
                        parts.append(t)
        except Exception as e:
            return ''.join(parts), events, 'STREAM_ERR ' + err_of(e) if hasattr(e, 'response') else 'STREAM_ERR ' + type(e).__name__ + ':' + str(e)[:120]
    return ''.join(parts), events, ''


def sts_check(c):
    if not take_fire():
        return {'ok': False, 'err': 'CAP/WALL', 'http': None}
    t = time.time()
    try:
        cl = mkclient('sts', c['ak'], c['sk'], read_timeout=25)
        r = cl.get_caller_identity()
        return {'ok': True, 'http': 200, 'account': r.get('Account'), 'arn': str(r.get('Arn'))[:120],
                'user_id': str(r.get('UserId'))[:40], 'lat': round(time.time() - t, 2)}
    except Exception as e:
        return {'ok': False, 'http': http_of(e), 'err': err_of(e), 'lat': round(time.time() - t, 2)}


def op_once(c, tag='OP'):
    if not take_fire():
        emit('SKIP_OP', {'acct': c['acct'], 'reason': 'CAP/WALL'})
        return {'ok': False, 'skip': True}
    t = time.time()
    rec = {'acct': c['acct'], 'acct_sha12': c.get('acct_sha12', ''), 'model': MODEL,
           'region': REGION, 'in_chars': len(CLEAN_A), 'in_sha12': sha12(CLEAN_A)}
    try:
        cl = mkclient('bedrock-agent-runtime', c['ak'], c['sk'], read_timeout=95)
        r = cl.optimize_prompt(input={'textPrompt': {'text': CLEAN_A}}, targetModelId=MODEL)
        txt, nev, serr = parse_op_stream(r)
        reqid = ''
        try:
            reqid = r.get('ResponseMetadata', {}).get('RequestId', '')
        except Exception:
            pass
        rec.update({'http': 200, 'ok200': 1, 'chars': len(txt), 'events': nev,
                    'reqid': str(reqid)[:60], 'lat': round(time.time() - t, 2),
                    'topic_hits': sum(1 for w in TOPIC if w in txt.lower()),
                    'sample': txt[:60], 'stream_err': serr})
        emit(tag, rec)
        return {'ok': True, 'rec': rec, 'text': txt}
    except Exception as e:
        rec.update({'http': http_of(e), 'chars': 0, 'err': err_of(e), 'lat': round(time.time() - t, 2)})
        emit(tag, rec)
        return {'ok': False, 'rec': rec}


def lanes(c, n=10):
    """n lanes same-instant barrier, one OP call each."""
    barrier = threading.Barrier(n)
    out = [None] * n
    texts = [None] * n

    def lane(i):
        try:
            barrier.wait(timeout=30)
        except Exception as e:
            out[i] = {'http': None, 'chars': 0, 'err': 'BARRIER_TIMEOUT'}
            return
        if not take_fire():
            out[i] = {'http': None, 'chars': 0, 'err': 'CAP/WALL'}
            return
        t = time.time()
        try:
            cl = mkclient('bedrock-agent-runtime', c['ak'], c['sk'], read_timeout=95)
            r = cl.optimize_prompt(input={'textPrompt': {'text': CLEAN_A}}, targetModelId=MODEL)
            txt, nev, serr = parse_op_stream(r)
            reqid = ''
            try:
                reqid = r.get('ResponseMetadata', {}).get('RequestId', '')
            except Exception:
                pass
            out[i] = {'http': 200, 'chars': len(txt), 'events': nev, 'reqid': str(reqid)[:60],
                      'lat': round(time.time() - t, 2), 'stream_err': serr}
            texts[i] = txt
        except Exception as e:
            out[i] = {'http': http_of(e), 'chars': 0, 'err': err_of(e), 'lat': round(time.time() - t, 2)}

    ths = [threading.Thread(target=lane, args=(i,)) for i in range(n)]
    t0 = time.time()
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=150)
    wall = time.time() - t0
    ok200 = sum(1 for o in out if o and o.get('http') == 200)
    n429 = sum(1 for o in out if o and o.get('http') == 429)
    chars = sum((o or {}).get('chars', 0) for o in out)
    rec = {'acct': c['acct'], 'stage': 'S2', 'lanes': n, 'ok200': ok200, 'n429': n429,
           'chars_sum': chars, 'wall': round(wall, 2),
           'chars_s': round(chars / wall, 1) if wall > 0 else 0,
           'lane_status': [((o or {}).get('http'), (o or {}).get('chars', 0)) for o in out]}
    emit('S2', rec)
    return rec


def main():
    cands = load_cands()
    emit('START', {'n': len(cands), 'model': MODEL, 'region': REGION, 'cap': CAP,
                   'wall_s': WALL_S, 'in_sha12': sha12(CLEAN_A), 'accts': [c['acct'] for c in cands]})
    live = []
    sts_rows = []
    for i, c in enumerate(cands):
        if wall_left() <= 30:
            emit('WALL_STOP', {'stage': 'S0', 'at': i})
            break
        r = sts_check(c)
        row = {'acct': c['acct'], 'stage': 'S0', **r}
        emit('STS', row)
        sts_rows.append(row)
        if r.get('ok'):
            live.append(c)
        time.sleep(0.6)
    # S1 one OP per live account
    op200 = []
    for i, c in enumerate(live):
        if wall_left() <= 40:
            emit('WALL_STOP', {'stage': 'S1', 'at': i})
            break
        res = op_once(c, 'OP')
        if res.get('ok') and (res.get('rec') or {}).get('chars', 0) > 0:
            op200.append(c)
        time.sleep(5.0)
    # S2 four accounts x 10 lanes
    s2_rows = []
    for c in op200[:4]:
        if wall_left() <= 60:
            emit('WALL_STOP', {'stage': 'S2', 'acct': c['acct']})
            break
        s2_rows.append(lanes(c, 10))
        time.sleep(10.0)
    emit('ASUM', {'n_sts': len(cands), 'sts_ok': sum(1 for x in sts_rows if x.get('ok')),
                  'n_op200': len(op200), 'op200_accts': [x['acct'] for x in op200],
                  's2': [{'acct': r['acct'], 'ok200': r['ok200'], 'n429': r['n429'],
                          'chars_s': r['chars_s'], 'wall': r['wall']} for r in s2_rows],
                  'fires': _fires[0], 'wall_used': round(time.time() - T0, 1)})
    emit('END', {'fires': _fires[0]})


if __name__ == '__main__':
    main()
