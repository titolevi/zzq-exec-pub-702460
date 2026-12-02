#!/usr/bin/env python3
"""FABLEOP-1 runner (intent 743021) — us-east-1, same-instant barriers, no retries.

S0: STS get_caller_identity per account (A/B/C, <=3)
S1: A single fable-5-2 OptimizePrompt sanity (<=1)
S2: A fable-5-2 OP 10-lane same-instant barrier (10)
S3: A opus-5-5  OP 10-lane same-instant barrier (10)  [same-account model baseline]
S4: A mixed 10 fable + 10 opus OP same-instant barrier (20) [model axis]
S5: conditional — only if S2 all-200 and elapsed<300s: A 20-lane fable barrier (20)
S6: B single OP fable sanity after S4 if budget remains (<=1); C = STS only.
Modes: PREFLIGHT | WAIT | FIRE | SUM.  Artifact dir OUT_DIR/fableop-all is uploaded by wf.
Job logs only carry acct_sha12. No retries (max_attempts=0). Global AWS CAP=80.
"""
import os, sys, json, time, hashlib, threading

MODE = (sys.argv[1] if len(sys.argv) > 1 else 'FIRE').upper()
REGION = os.environ.get('REGION', 'us-east-1')
FABLE_MODEL = os.environ.get('FABLE_MODEL', 'anthropic.claude-fable-5-2')
OPUS_MODEL = os.environ.get('OPUS_MODEL', 'anthropic.claude-opus-5-5')
OUT_DIR = os.environ.get('OUT_DIR', 'out_fableop')
CAP = int(os.environ.get('AWS_FIRE_CAP', '80'))
WALL_S = int(os.environ.get('FIRE_BUDGET', '480'))

SANITY_PROMPT = "Compute 17*23. Reply with just the number."
OP_PROMPT = "Plan a two-week beginner sourdough baking schedule with daily steps and starter feeding tips."

os.makedirs(OUT_DIR, exist_ok=True)
T0 = time.time()
FIRE_STARTED_AT = [None]
_fires = [0]
_lock = threading.Lock()


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def now_iso():
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())


def emit(tag, o):
    o2 = {"tag": tag, "mode": MODE, "ts_rel": round(time.time() - T0, 3), "ts": now_iso()}
    o2.update(o)
    if 'acct' in o2:  # job logs carry acct_sha12 only
        o2['acct'] = o2.get('acct_sha12') or 'masked'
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


def load_cands():
    raw = os.environ.get('FABLEOP_KEYS', '')
    if not raw:
        raise RuntimeError('FABLEOP_KEYS env missing')
    d = json.loads(raw)
    return d.get('cands') or [], d.get('plan') or {}


def mkclient(svc, c, read_timeout=40):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={'max_attempts': 0}, connect_timeout=8, read_timeout=read_timeout,
                 max_pool_connections=60)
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
    with _lock:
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
    cands, plan = load_cands()
    errs = []
    if len(cands) != 3:
        errs.append('cands=%d != 3' % len(cands))
    roles = sorted([c.get('role') for c in cands])
    if roles != ['A', 'B', 'C']:
        errs.append('roles bad: %s' % roles)
    accts = [c.get('acct') for c in cands]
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
        if c.get('acct') == '227859502605':
            errs.append('excluded acct present')
        if c.get('acct') == '194722427004':
            errs.append('dead acct present')
    if errs:
        emit('PREFLIGHT_FAIL', {'errs': errs[:10], 'n': len(errs)})
        sys.exit(2)
    t0 = parse_sync_t0()
    write_json('plan.json', {'intent': 743021, 'region': REGION, 't0_epoch': t0,
                             't0_iso': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t0)),
                             'freeze_epoch': t0 + 600,
                             'cap': CAP, 'wall_s': WALL_S,
                             'fable_model': FABLE_MODEL, 'opus_model': OPUS_MODEL,
                             'roster': [{'acct': c['acct'], 'role': c['role'],
                                         'ak_sha12': c.get('ak_sha12')} for c in cands],
                             'src_plan': plan})
    write_json('markers.json', {'preflight_ok': True, 'at': now_iso(), 't0': t0,
                                'n_cands': len(cands)})
    emit('PREFLIGHT_OK', {'n_cands': len(cands), 'roles': roles, 't0': t0,
                          't0_iso': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t0)),
                          'cap': CAP, 'wall': WALL_S})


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
    rec = {'stage': 'S0', 'acct': c['acct'], 'acct_sha12': c.get('ak_sha12', ''), 'action': 'GetCallerIdentity',
           'model': '', 'region': REGION}
    if not take_fire():
        rec.update({'http': None, 'err': 'CAP/WALL', 'chars': 0})
        return rec
    t = time.time()
    try:
        cl = mkclient('sts', c, read_timeout=20)
        r = cl.get_caller_identity()
        rec.update({'http': 200, 'ok': True, 'account': r.get('Account'),
                    'arn': str(r.get('Arn'))[:120], 'chars': 0, 'lat': round(time.time() - t, 2)})
    except Exception as e:
        rec.update({'http': http_of(e), 'ok': False, 'err': err_of(e), 'chars': 0,
                    'lat': round(time.time() - t, 2)})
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


def op_call(c, model, prompt, stage, lane=None):
    """One OptimizePrompt shot. Caller is responsible for take_fire()."""
    rec = {'stage': stage, 'acct': c['acct'], 'acct_sha12': c.get('ak_sha12', ''),
           'action': 'OptimizePrompt', 'model': model, 'modelId_raw': model, 'region': REGION,
           'lane': lane}
    t = time.time()
    try:
        cl = mkclient('bedrock-agent-runtime', c, read_timeout=90)
        r = cl.optimize_prompt(input={'textPrompt': {'text': prompt}}, targetModelId=model)
        txt, nev, serr = parse_op_stream(r)
        reqid = ''
        try:
            reqid = str(r.get('ResponseMetadata', {}).get('RequestId', ''))[:60]
        except Exception:
            pass
        rec.update({'http': 200, 'chars': len(txt), 'events': nev, 'reqid': reqid,
                    'sample': txt[:60], 'stream_err': serr, 'lat': round(time.time() - t, 2)})
    except Exception as e:
        rec.update({'http': http_of(e), 'chars': 0, 'events': 0, 'reqid': '', 'err': err_of(e),
                    'lat': round(time.time() - t, 2)})
    return rec


def barrier_batch(c, model, prompt, stage, n_lanes, fname, models=None):
    """Same-instant barrier batch. models: list of model ids per lane (default all same)."""
    bar = threading.Barrier(n_lanes)
    results = [None] * n_lanes
    bar_ts = [None] * n_lanes
    t_start = time.time()

    def lane(i):
        m = models[i] if models else model
        lane_name = ('fable' if m == FABLE_MODEL else 'opus') + '-%02d' % i
        if not take_fire():
            results[i] = {'stage': stage, 'acct': c['acct'], 'acct_sha12': c.get('ak_sha12', ''),
                          'action': 'OptimizePrompt', 'model': m, 'modelId_raw': m, 'region': REGION,
                          'lane': lane_name, 'http': None, 'chars': 0, 'err': 'CAP/WALL'}
        else:
            results[i] = None
        try:
            bar.wait(timeout=45)
        except Exception:
            if results[i] is None:
                results[i] = {'stage': stage, 'acct': c['acct'], 'acct_sha12': c.get('ak_sha12', ''),
                              'action': 'OptimizePrompt', 'model': m, 'modelId_raw': m, 'region': REGION,
                              'lane': lane_name, 'http': None, 'chars': 0, 'err': 'BARRIER_BROKEN'}
            bar_ts[i] = time.time()
            return
        bar_ts[i] = time.time()
        if results[i] is None:
            results[i] = op_call(c, m, prompt, stage, lane=lane_name)

    ths = [threading.Thread(target=lane, args=(i,)) for i in range(n_lanes)]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=120)
    wall = round(time.time() - t_start, 2)
    ts = [x for x in bar_ts if x]
    spread_ms = round((max(ts) - min(ts)) * 1000) if ts else None
    rows = []
    for r in results:
        if r is None:
            r = {'stage': stage, 'acct': c['acct'], 'acct_sha12': c.get('ak_sha12', ''),
                 'action': 'OptimizePrompt', 'model': model, 'modelId_raw': model, 'region': REGION,
                 'lane': 'timeout', 'http': None, 'chars': 0, 'err': 'THREAD_TIMEOUT'}
        r['barrier_spread_ms'] = spread_ms
        r['batch_wall_s'] = wall
        append_rec(fname, r)
        emit(stage, r)
        rows.append(r)
    return rows, wall, spread_ms


def rate(rows, http):
    n = len(rows) or 1
    return sum(1 for r in rows if r.get('http') == http) / float(n)


def phase_fire():
    if read_json('markers.json', {}).get('fire_started'):
        emit('FIRE_SKIP', {'reason': 'already started'})
        return
    write_json('markers.json', {**read_json('markers.json', {}), 'fire_started': now_iso(),
                                'fire_epoch': int(time.time())})
    cands, plan = load_cands()
    by = {c['role']: c for c in cands}
    A = by['A']; B = by['B']
    t0 = parse_sync_t0()
    if time.time() < t0:
        d = min(t0 - time.time(), 300)
        emit('FIRE_PREWAIT', {'sleep': round(d, 1)})
        time.sleep(d)
    FIRE_STARTED_AT[0] = time.time()
    emit('FIRE_START', {'n_cands': len(cands), 't0': t0, 'cap': CAP, 'wall': WALL_S,
                        'fable': FABLE_MODEL, 'opus': OPUS_MODEL})

    # S0: STS per account (A/B/C)
    for role in ('A', 'B', 'C'):
        if wall_left() <= 30:
            emit('WALL_STOP', {'stage': 'S0', 'last': role})
            break
        r = sts_check(by[role])
        r['role'] = role
        append_rec('fires_s0.jsonl', r)
        emit('S0', r)
        time.sleep(0.4)

    # S1: A single fable OP sanity
    if wall_left() > 25:
        if take_fire():
            r = op_call(A, FABLE_MODEL, SANITY_PROMPT, 'S1', lane='sanity')
        else:
            r = {'stage': 'S1', 'acct': A['acct'], 'acct_sha12': A.get('ak_sha12', ''),
                 'action': 'OptimizePrompt', 'model': FABLE_MODEL, 'modelId_raw': FABLE_MODEL,
                 'region': REGION, 'lane': 'sanity', 'http': None, 'chars': 0, 'err': 'CAP/WALL'}
        append_rec('fires_s1.jsonl', r)
        emit('S1', r)
    time.sleep(6)

    # S2: A fable 10-lane barrier
    s2_rows, s2_wall, s2_spread = barrier_batch(A, FABLE_MODEL, OP_PROMPT, 'S2', 10, 'fires_s2.jsonl')
    s2_ok = sum(1 for r in s2_rows if r.get('http') == 200)
    s2_429 = sum(1 for r in s2_rows if r.get('http') == 429)
    s2_chars = sum(r.get('chars') or 0 for r in s2_rows)
    s2_elapsed = round(time.time() - FIRE_STARTED_AT[0], 1)
    emit('S2_SUM', {'ok200': s2_ok, 'n429': s2_429, 'chars': s2_chars, 'wall': s2_wall,
                    'elapsed': s2_elapsed, 'spread_ms': s2_spread})
    time.sleep(8)

    # S3: A opus 10-lane barrier
    s3_rows, s3_wall, s3_spread = barrier_batch(A, OPUS_MODEL, OP_PROMPT, 'S3', 10, 'fires_s3.jsonl')
    s3_ok = sum(1 for r in s3_rows if r.get('http') == 200)
    s3_429 = sum(1 for r in s3_rows if r.get('http') == 429)
    s3_chars = sum(r.get('chars') or 0 for r in s3_rows)
    emit('S3_SUM', {'ok200': s3_ok, 'n429': s3_429, 'chars': s3_chars, 'wall': s3_wall,
                    'spread_ms': s3_spread})
    time.sleep(8)

    # S4: A mixed 10 fable + 10 opus same-instant barrier
    models = [FABLE_MODEL if i % 2 == 0 else OPUS_MODEL for i in range(20)]
    s4_rows, s4_wall, s4_spread = barrier_batch(A, FABLE_MODEL, OP_PROMPT, 'S4', 20, 'fires_s4.jsonl',
                                                models=models)
    s4_f = [r for r in s4_rows if r.get('model') == FABLE_MODEL]
    s4_o = [r for r in s4_rows if r.get('model') == OPUS_MODEL]
    axis = {
        'stage': 'S4',
        'fable': {'n': len(s4_f), 'ok200': sum(1 for r in s4_f if r.get('http') == 200),
                  'n429': sum(1 for r in s4_f if r.get('http') == 429),
                  'rate429': round(rate(s4_f, 429), 4)},
        'opus': {'n': len(s4_o), 'ok200': sum(1 for r in s4_o if r.get('http') == 200),
                 'n429': sum(1 for r in s4_o if r.get('http') == 429),
                 'rate429': round(rate(s4_o, 429), 4)},
        'baseline_s2_fable_rate429': round(rate(s2_rows, 429), 4),
        'baseline_s3_opus_rate429': round(rate(s3_rows, 429), 4),
        'wall': s4_wall, 'spread_ms': s4_spread,
    }
    d_f = abs(axis['fable']['rate429'] - axis['baseline_s2_fable_rate429']) * 100.0
    d_o = abs(axis['opus']['rate429'] - axis['baseline_s3_opus_rate429']) * 100.0
    axis['delta429pp_fable_vs_s2'] = round(d_f, 2)
    axis['delta429pp_opus_vs_s3'] = round(d_o, 2)
    if d_f <= 10 and d_o <= 10:
        axis['model_axis_hint'] = 'INDEPENDENT'
    elif d_f > 15 or d_o > 15:
        axis['model_axis_hint'] = 'SHARED'
    else:
        axis['model_axis_hint'] = 'INCONCLUSIVE_BAND'
    write_json('model_axis.json', axis)
    emit('MODELAXIS', axis)
    time.sleep(8)

    # S5: conditional 20-lane fable probe
    s5_rows = []
    if s2_ok == 10 and s2_elapsed < 300:
        if wall_left() > 120:
            s5_rows, s5_wall, s5_spread = barrier_batch(A, FABLE_MODEL, OP_PROMPT, 'S5', 20,
                                                         'fires_s5.jsonl')
            emit('S5_SUM', {'ok200': sum(1 for r in s5_rows if r.get('http') == 200),
                            'n429': sum(1 for r in s5_rows if r.get('http') == 429),
                            'chars': sum((r.get('chars') or 0) for r in s5_rows),
                            'wall': s5_wall, 'spread_ms': s5_spread})
        else:
            emit('S5_SKIP', {'reason': 'wall_left', 'left': round(wall_left(), 1)})
    else:
        emit('S5_SKIP', {'reason': 's2_not_all200_or_slow', 's2_ok': s2_ok, 's2_elapsed': s2_elapsed})

    # S6: B single sanity (only after S4, budget permitting)
    if wall_left() > 60:
        if take_fire():
            r = op_call(B, FABLE_MODEL, SANITY_PROMPT, 'S6', lane='bsanity')
        else:
            r = {'stage': 'S6', 'acct': B['acct'], 'acct_sha12': B.get('ak_sha12', ''),
                 'action': 'OptimizePrompt', 'model': FABLE_MODEL, 'modelId_raw': FABLE_MODEL,
                 'region': REGION, 'lane': 'bsanity', 'http': None, 'chars': 0, 'err': 'CAP/WALL'}
        r['role'] = 'B'
        append_rec('fires_s6.jsonl', r)
        emit('S6', r)
    else:
        emit('S6_SKIP', {'reason': 'wall_left', 'left': round(wall_left(), 1)})

    write_json('markers.json', {**read_json('markers.json', {}), 'fire_done': now_iso(),
                                'fires': _fires[0]})
    emit('FIRE_DONE', {'fires': _fires[0], 'wall_used': round(time.time() - T0, 1)})


def stage_sum(rows):
    return {
        'n': len(rows),
        'ok200': sum(1 for r in rows if r.get('http') == 200),
        'n429': sum(1 for r in rows if r.get('http') == 429),
        'n400': sum(1 for r in rows if r.get('http') == 400),
        'n403': sum(1 for r in rows if r.get('http') == 403),
        'chars': sum((r.get('chars') or 0) for r in rows),
        'errors': sorted(set(str(r.get('err'))[:120] for r in rows if r.get('err')))[:6],
        'spread_ms': (rows[0].get('barrier_spread_ms') if rows else None),
        'wall': (rows[0].get('batch_wall_s') if rows else None),
    }


def phase_sum():
    s0 = read_jsonl('fires_s0.jsonl')
    s1 = read_jsonl('fires_s1.jsonl')
    s2 = read_jsonl('fires_s2.jsonl')
    s3 = read_jsonl('fires_s3.jsonl')
    s4 = read_jsonl('fires_s4.jsonl')
    s5 = read_jsonl('fires_s5.jsonl')
    s6 = read_jsonl('fires_s6.jsonl')
    axis = read_json('model_axis.json', {})
    hist = {}
    for name, rows in (('s0', s0), ('s1', s1), ('s2', s2), ('s3', s3), ('s4', s4), ('s5', s5), ('s6', s6)):
        for r in rows:
            k = '%s_%s' % (name, r.get('http'))
            hist[k] = hist.get(k, 0) + 1
    final = {'intent': 743021, 'region': REGION, 'fable_model': FABLE_MODEL, 'opus_model': OPUS_MODEL,
             'sts200': sum(1 for r in s0 if r.get('http') == 200), 'n_s0': len(s0),
             's1_sanity': stage_sum(s1), 's2_fable10': stage_sum(s2), 's3_opus10': stage_sum(s3),
             's4_mixed20': {'fable': stage_sum([r for r in s4 if r.get('model') == FABLE_MODEL]),
                            'opus': stage_sum([r for r in s4 if r.get('model') == OPUS_MODEL]),
                            'wall': (s4[0].get('batch_wall_s') if s4 else None),
                            'spread_ms': (s4[0].get('barrier_spread_ms') if s4 else None)},
             's5_fable20_cond': stage_sum(s5), 's6_b_sanity': stage_sum(s6),
             'model_axis': axis, 'http_hist': hist,
             'chars_s_s2': (round(stage_sum(s2)['chars'] / (stage_sum(s2)['wall'] or 1), 1)),
             'chars_s_s3': (round(stage_sum(s3)['chars'] / (stage_sum(s3)['wall'] or 1), 1)),
             'chars_s_s5': (round(stage_sum(s5)['chars'] / (stage_sum(s5)['wall'] or 1), 1) if s5 else None),
             'cap_used': _fires[0], 'sum_at': now_iso()}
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
