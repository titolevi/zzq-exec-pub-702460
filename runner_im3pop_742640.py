#!/usr/bin/env python3
"""IM3-FABLEPOP-CENSUS runner (intent 742640) — us-east-1, serial, no retries.

S0: STS get_caller_identity per account (union of two rosters, <=20)
S1: bedrock-runtime InvokeModel opus-5-5, 1 shot per IM roster account (<=20)
S2: bedrock-agent-runtime OptimizePrompt target anthropic.claude-fable-5-2,
    1 shot per POP-live account (<=19)
Any 200 -> no follow-up calls (new accounts saved for later fanout arms).
Modes: PREFLIGHT | WAIT | FIRE | SUM.  Artifact dir OUT_DIR/im3fablepop-all is uploaded by wf.
Job logs only carry acct_sha12. No retries (max_attempts=0). Global AWS CAP=70.
"""
import os, sys, json, time, hashlib

MODE = (sys.argv[1] if len(sys.argv) > 1 else 'FIRE').upper()
REGION = os.environ.get('REGION', 'us-east-1')
IM_MODEL = os.environ.get('IM_MODEL', 'anthropic.claude-opus-5-5')
FABLE_MODEL = os.environ.get('FABLE_MODEL', 'anthropic.claude-fable-5-2')
OUT_DIR = os.environ.get('OUT_DIR', 'out_im3pop')
CAP = int(os.environ.get('AWS_FIRE_CAP', '70'))
WALL_S = int(os.environ.get('FIRE_BUDGET', '540'))

IM_PROMPT = "What is 17*23? Reply with just the number."
OP_PROMPT = "Plan a two-week beginner sourdough baking schedule with daily steps and starter feeding tips."

os.makedirs(OUT_DIR, exist_ok=True)
T0 = time.time()
_fires = [0]


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def now_iso():
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())


def emit(tag, o):
    o2 = {"tag": tag, "mode": MODE, "ts_rel": round(time.time() - T0, 3), "ts": now_iso()}
    o2.update(o)
    print("RES " + json.dumps(o2, ensure_ascii=False, default=str)[:1900], flush=True)


def write_json(path, obj):
    with open(os.path.join(OUT_DIR, path), 'w') as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def read_json(path, default=None):
    try:
        with open(os.path.join(OUT_DIR, path)) as f:
            return json.load(f)
    except Exception:
        return default


def append_rec(name, rec):
    with open(os.path.join(OUT_DIR, name), 'a') as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


def load_cands():
    raw = os.environ.get('IM3POP_KEYS', '')
    if not raw:
        raise RuntimeError('IM3POP_KEYS env missing')
    d = json.loads(raw)
    cands = d.get('cands') or []
    im = d.get('im') or []
    fableop = d.get('fableop') or []
    plan = d.get('plan') or {}
    return cands, im, fableop, plan


def mkclient(svc, c, read_timeout=40):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={'max_attempts': 0}, connect_timeout=8, read_timeout=read_timeout)
    return boto3.client(svc, region_name=REGION, aws_access_key_id=c['ak'],
                        aws_secret_access_key=c['sk'], config=cfg)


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


def wall_left():
    return WALL_S - (time.time() - T0)


def take_fire():
    if _fires[0] >= CAP or wall_left() <= 15:
        return False
    _fires[0] += 1
    return True


def parse_sync_t0():
    v = os.environ.get('SYNC_T0', '')
    if v.isdigit():
        return int(v)
    import calendar
    return calendar.timegm(time.strptime(v, '%Y-%m-%dT%H:%M:%SZ'))


# ---------------- phases ----------------

def phase_preflight():
    cands, im, fableop, plan = load_cands()
    errs = []
    if len(cands) != 21:
        errs.append('cands=%d != 21' % len(cands))
    if len(im) != 20:
        errs.append('im=%d != 20' % len(im))
    if len(fableop) != 19:
        errs.append('fableop=%d != 19' % len(fableop))
    accts = [c.get('acct') for c in cands]
    if set(fableop) - set(accts) or set(im) - set(accts):
        errs.append('roster not subset of cands')
    if len(set(accts)) != len(accts):
        errs.append('dup acct')
    for c in cands:
        ak = c.get('ak', ''); sk = c.get('sk', '')
        if not (ak.startswith('AKIA') and len(ak) == 20):
            errs.append('ak bad %s' % c.get('acct'))
        if len(sk) != 40:
            errs.append('sk bad %s' % c.get('acct'))
        if ak[-4:] in ('PN6P', 'P9NY') or sk[-4:] == 'YUSR':
            errs.append('honeypot tail %s' % c.get('acct'))
        if ak and c.get('ak_sha12') and sha12(ak) != c['ak_sha12']:
            errs.append('ak_sha12 mismatch %s' % c.get('acct'))
        if sk and c.get('sk_sha12') and sha12(sk) != c['sk_sha12']:
            errs.append('sk_sha12 mismatch %s' % c.get('acct'))
    if errs:
        emit('PREFLIGHT_FAIL', {'errs': errs[:10], 'n': len(errs)})
        sys.exit(2)
    t0 = parse_sync_t0()
    write_json('plan.json', {'intent': 742640, 'region': REGION, 't0_epoch': t0,
                             't0_iso': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t0)),
                             'cap': CAP, 'wall_s': WALL_S, 'im_model': IM_MODEL,
                             'fable_model': FABLE_MODEL, 'n_im': len(im), 'n_fableop': len(fableop),
                             'im_roster': im, 'fableop_roster': fableop, 'src_plan': plan})
    write_json('roster.json', {'cands': [{'acct': c['acct'], 'ak_sha12': c.get('ak_sha12'),
                                          'sk_sha12': c.get('sk_sha12'), 'group': c.get('group', '')}
                                         for c in cands]})
    write_json('markers.json', {'preflight_ok': True, 'at': now_iso(), 't0': t0,
                                'n_cands': len(cands)})
    emit('PREFLIGHT_OK', {'n_cands': len(cands), 'n_im': len(im), 'n_fableop': len(fableop),
                          't0': t0, 'cap': CAP})


def phase_wait():
    t0 = parse_sync_t0()
    left = t0 - time.time()
    if left <= 1:
        emit('WAIT_DONE', {'left': round(left, 1), 'early': True})
        return
    s = min(540, left)
    emit('WAIT_SLEEP', {'sleep': round(s, 1), 'left': round(left, 1)})
    time.sleep(s)
    emit('WAIT_DONE', {'left': round(t0 - time.time(), 1), 'early': False})


def sts_check(c):
    rec = {'stage': 'S0', 'acct': c['acct'], 'acct_sha12': c.get('ak_sha12', '')}
    if not take_fire():
        rec.update({'http': None, 'err': 'CAP/WALL'})
        return rec
    t = time.time()
    try:
        cl = mkclient('sts', c, read_timeout=20)
        r = cl.get_caller_identity()
        rec.update({'http': 200, 'ok': True, 'account': r.get('Account'),
                    'arn': str(r.get('Arn'))[:120], 'lat': round(time.time() - t, 2)})
    except Exception as e:
        rec.update({'http': http_of(e), 'ok': False, 'err': err_of(e),
                    'lat': round(time.time() - t, 2)})
    return rec


def im_fire(c):
    rec = {'stage': 'S1', 'acct': c['acct'], 'acct_sha12': c.get('ak_sha12', ''), 'action': 'InvokeModel',
           'model': IM_MODEL, 'region': REGION}
    if not take_fire():
        rec.update({'http': None, 'err': 'CAP/WALL'})
        return rec
    t = time.time()
    body = json.dumps({'anthropic_version': 'bedrock-2023-05-31', 'max_tokens': 32,
                       'messages': [{'role': 'user', 'content': IM_PROMPT}]}).encode()
    try:
        cl = mkclient('bedrock-runtime', c, read_timeout=35)
        r = cl.invoke_model(modelId=IM_MODEL, body=body,
                            contentType='application/json', accept='application/json')
        raw = r['body'].read()
        reqid = str(r.get('ResponseMetadata', {}).get('RequestId', ''))[:60]
        text = ''
        j = json.loads(raw)
        for part in (j.get('content') or []):
            if isinstance(part, dict) and part.get('type') == 'text':
                text += part.get('text') or ''
        rec.update({'http': 200, 'chars': len(text), 'reqid': reqid,
                    'stop_reason': str(j.get('stop_reason'))[:30], 'sample': text[:60],
                    'lat': round(time.time() - t, 2)})
    except Exception as e:
        rec.update({'http': http_of(e), 'chars': 0, 'err': err_of(e), 'lat': round(time.time() - t, 2)})
    return rec


def parse_op_stream(resp):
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
            return ''.join(parts), events, 'STREAM_ERR:' + type(e).__name__ + ':' + str(e)[:120]
    return ''.join(parts), events, ''


def op_fire(c):
    rec = {'stage': 'S2', 'acct': c['acct'], 'acct_sha12': c.get('ak_sha12', ''),
           'action': 'OptimizePrompt', 'model': FABLE_MODEL, 'region': REGION}
    if not take_fire():
        rec.update({'http': None, 'err': 'CAP/WALL'})
        return rec
    t = time.time()
    try:
        cl = mkclient('bedrock-agent-runtime', c, read_timeout=60)
        r = cl.optimize_prompt(input={'textPrompt': {'text': OP_PROMPT}}, targetModelId=FABLE_MODEL)
        txt, nev, serr = parse_op_stream(r)
        reqid = ''
        try:
            reqid = str(r.get('ResponseMetadata', {}).get('RequestId', ''))[:60]
        except Exception:
            pass
        rec.update({'http': 200, 'chars': len(txt), 'events': nev, 'reqid': reqid,
                    'sample': txt[:60], 'stream_err': serr, 'lat': round(time.time() - t, 2)})
    except Exception as e:
        rec.update({'http': http_of(e), 'chars': 0, 'err': err_of(e), 'lat': round(time.time() - t, 2)})
    return rec


def phase_fire():
    if read_json('markers.json', {}).get('fire_started'):
        emit('FIRE_SKIP', {'reason': 'already started'})
        return
    write_json('markers.json', {**read_json('markers.json', {}), 'fire_started': now_iso(),
                                'fire_epoch': int(time.time())})
    cands, im, fableop, plan = load_cands()
    by = {c['acct']: c for c in cands}
    t0 = parse_sync_t0()
    if time.time() < t0:
        d = min(t0 - time.time(), 300)
        emit('FIRE_PREWAIT', {'sleep': round(d, 1)})
        time.sleep(d)
    emit('FIRE_START', {'n_cands': len(cands), 'n_im': len(im), 'n_fableop': len(fableop),
                        't0': t0, 'cap': CAP, 'wall': WALL_S})

    order = im + [a for a in fableop if a not in set(im)]
    sts_rows = []
    for acct in order:
        if wall_left() <= 30:
            emit('WALL_STOP', {'stage': 'S0', 'last': acct})
            break
        r = sts_check(by[acct])
        append_rec('fires_s0.jsonl', r)
        sts_rows.append(r)
        emit('S0', r)
        time.sleep(0.5)

    for acct in im:
        if wall_left() <= 20:
            emit('WALL_STOP', {'stage': 'S1', 'last': acct})
            break
        r = im_fire(by[acct])
        append_rec('fires_s1.jsonl', r)
        emit('S1', r)
        time.sleep(0.6)

    for acct in fableop:
        if wall_left() <= 15:
            emit('WALL_STOP', {'stage': 'S2', 'last': acct})
            break
        r = op_fire(by[acct])
        append_rec('fires_s2.jsonl', r)
        emit('S2', r)
        time.sleep(0.6)

    write_json('markers.json', {**read_json('markers.json', {}), 'fire_done': now_iso(),
                                'fires': _fires[0]})
    emit('FIRE_DONE', {'fires': _fires[0], 'wall_used': round(time.time() - T0, 1)})


def read_jsonl(name):
    rows = []
    try:
        with open(os.path.join(OUT_DIR, name)) as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        rows.append(json.loads(line))
                    except Exception:
                        pass
    except FileNotFoundError:
        pass
    return rows


def phase_sum():
    s0 = read_jsonl('fires_s0.jsonl')
    s1 = read_jsonl('fires_s1.jsonl')
    s2 = read_jsonl('fires_s2.jsonl')
    hist = {}
    for r in s0:
        hist['s0_%s' % r.get('http')] = hist.get('s0_%s' % r.get('http'), 0) + 1
    for r in s1:
        hist['s1_%s' % r.get('http')] = hist.get('s1_%s' % r.get('http'), 0) + 1
    for r in s2:
        hist['s2_%s' % r.get('http')] = hist.get('s2_%s' % r.get('http'), 0) + 1
    im200 = [r for r in s1 if r.get('http') == 200 and (r.get('chars') or 0) > 0]
    fab200 = [r for r in s2 if r.get('http') == 200 and (r.get('chars') or 0) > 0]
    final = {'intent': 742640, 'region': REGION, 'im_model': IM_MODEL, 'fable_model': FABLE_MODEL,
             'n_s0': len(s0), 'n_s1': len(s1), 'n_s2': len(s2), 'http_hist': hist,
             'sts200': sum(1 for r in s0 if r.get('http') == 200),
             'im200': len(im200), 'fableop200': len(fab200),
             'im200_accts': [{'acct_sha12': r.get('acct_sha12'), 'chars': r.get('chars'),
                              'reqid': r.get('reqid')} for r in im200],
             'fableop200_accts': [{'acct_sha12': r.get('acct_sha12'), 'chars': r.get('chars'),
                                   'reqid': r.get('reqid')} for r in fab200],
             'sum_at': now_iso()}
    write_json('FINAL.json', final)
    emit('SUM', final)


if __name__ == '__main__':
    if MODE == 'PREFLIGHT':
        phase_preflight()
    elif MODE == 'WAIT':
        phase_wait()
    elif MODE == 'FIRE':
        phase_fire()
    elif MODE == 'SUM':
        phase_sum()
    else:
        raise SystemExit('unknown mode %s' % MODE)
