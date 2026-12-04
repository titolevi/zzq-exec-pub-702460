#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ALIASFAN-2 runner (intent 755856) — clean-window test of same-region bare vs
`global.` inference-profile alias 429-bucket independence.

Phases (all requests target bedrock-agent-runtime OptimizePrompt, region us-east-1):
  PREFLIGHT : roster sha12/honeypot checks + STS per account (fires_preflight.jsonl)
  WAIT      : sleep min(remaining,540) toward T0
  FIRE      : S0 STS -> S1 bare cold baseline (opus,fable; >=60s lane gap)
              -> S2 global. support probe (3 shots per acct x model, >=60s gap)
                 * all-429 => 429-only -> force SILENCE_429>=300s -> one reprobe (S2R)
              -> S3 conditional (only if global. >=1x200 chars>0):
                 same-account staggered A/B, A=bare / B=global.,
                 2 models x all accts x 5 shots, same-group lane >=60s,
                 A/B switch gap >=90s (lane order alternated A-first/B-first)
  SUM       : judge + SUMMARY/FINAL json
Records every shot to out/rows.jsonl (acct_sha12 only; no plaintext).
"""
import os, sys, json, time, hashlib, threading, traceback
from datetime import datetime, timezone

VERSION = 'ALIASFAN2_755856_v1'
INTENT = 755856
TAG = 'ALIASFAN2'
SECRET_ENV = 'ALIASFAN2_KEYS'
OUT = os.environ.get('OUT_DIR', 'out')
REGION = os.environ.get('BASE_REGION', 'us-east-1')
T0 = int(os.environ.get('T0_EPOCH', '1796350200'))
CAP = int(os.environ.get('CAP', '300'))
WALL = int(os.environ.get('WALL', '900'))
FIRE_HARD = int(os.environ.get('FIRE_HARD', '900'))
CONNECT_TO, READ_TO = 8, 90

PROMPT = 'What is 17*23? Reply with just the number.'
OPUS = 'anthropic.claude-opus-5-5'
FABLE = 'anthropic.claude-fable-5-2'
MODELS = [OPUS, FABLE]
FORMS = ['bare', 'us.', 'global.', 'eu.']
PREFIX = {'bare': '', 'us.': 'us.', 'global.': 'global.', 'eu.': 'eu.'}

LANE_GAP = 60          # S1/S2/S3 same-group lane spacing (seconds)
SILENCE_429 = 300      # forced silence after an all-429 global probe
AB_GAP = 90            # A/B switch isolation
S2_SHOTS = 3
S3_SHOTS = 5
S3_A_OFF = [i * LANE_GAP for i in range(S3_SHOTS)]                       # 0..240
S3_B_OFF = [S3_A_OFF[-1] + AB_GAP + i * LANE_GAP for i in range(S3_SHOTS)]  # 330..570
S3_SPAN = S3_B_OFF[-1]                                                    # 570


def s3_plan(order):
    """Return [(offset_seconds, arm), ...] for a lane.

    First arm occupies block-1 offsets (0..240), second arm block-2 (330..570).
    B_first must use block-1 for B (not the A offsets) — the A/B switch stays >=90s.
    """
    assert order in ('A_first', 'B_first'), order
    first, second = ('A', 'B') if order == 'A_first' else ('B', 'A')
    return [(off, first) for off in S3_A_OFF] + [(off, second) for off in S3_B_OFF]

_LOCK = threading.Lock()
_CAP_N = [0]
_FIRE_T0 = [None]


def iso():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def model_for(form, base):
    assert form in PREFIX, form
    return PREFIX[form] + base


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def emit(name, row):
    ensure_out()
    with _LOCK:
        with open(os.path.join(OUT, name), 'a') as f:
            f.write(json.dumps(row, sort_keys=True) + '\n')


def count_cap():
    with _LOCK:
        _CAP_N[0] += 1
        return _CAP_N[0]


def fire_elapsed():
    if _FIRE_T0[0] is None:
        return 0.0
    return time.time() - _FIRE_T0[0]


def room(seconds=0):
    """True if a new shot at now+seconds stays inside FIRE_HARD."""
    return fire_elapsed() + seconds < FIRE_HARD


def wait_until(target_ts, hard=None):
    while True:
        d = target_ts - time.time()
        if d <= 0:
            return True
        if hard is not None and time.time() - hard > FIRE_HARD:
            return False
        time.sleep(min(d, 5))


# ---------------- AWS helpers ----------------
def _boto_cfg():
    from botocore.config import Config
    return Config(connect_timeout=CONNECT_TO, read_timeout=READ_TO,
                  retries={'max_attempts': 0}, tcp_keepalive=True)


def _client(svc, ak, sk):
    import boto3
    return boto3.client(svc, region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=_boto_cfg())


def sts_check(c):
    try:
        r = _client('sts', c['ak'], c['sk']).get_caller_identity()
        return True, r.get('Account', ''), r.get('Arn', ''), ''
    except Exception as e:
        return False, '', '', '%s: %s' % (type(e).__name__, e)


def err_obj(e):
    try:
        resp = getattr(e, 'response', None) or {}
        er = resp.get('Error', {}) or {}
        return {'code': er.get('Code', ''), 'msg': er.get('Message', '')[:600],
                'http': (resp.get('ResponseMetadata', {}) or {}).get('HTTPStatusCode', 0)}
    except Exception:
        return {'code': type(e).__name__, 'msg': str(e)[:600], 'http': 0}


# ---------------- fixed EventStream parser (GOOD; from runner_opbillamp2_755636) ----------------
def _iter_stream(stream):
    """Iterate a botocore EventStream, yielding payload dicts.

    Real OptimizePrompt envelope observed on the wire:
      {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": ...}}}}
    Tolerates dict / json-string payload shapes across botocore versions.
    """
    if stream is None:
        return
    for event in stream:
        if not isinstance(event, dict):
            continue
        if "optimizedPromptEvent" in event:
            v = event.get("optimizedPromptEvent")
            if isinstance(v, dict):
                yield v
            elif isinstance(v, bytes):
                try:
                    yield json.loads(v.decode("utf-8", "replace"))
                except Exception:
                    yield {"text": v.decode("utf-8", "replace")}
            elif isinstance(v, str):
                try:
                    obj = json.loads(v)
                    yield obj if isinstance(obj, dict) else {"text": v}
                except Exception:
                    yield {"text": v}
            continue
        for key in ("inputText", "optimizedPrompt", "payload", "chunk", "response", "text"):
            v = event.get(key)
            if v is None:
                continue
            if isinstance(v, dict):
                yield v
            elif isinstance(v, bytes):
                try:
                    yield json.loads(v.decode("utf-8", "replace"))
                except Exception:
                    yield {"text": v.decode("utf-8", "replace")}
            elif isinstance(v, str):
                try:
                    obj = json.loads(v)
                    if isinstance(obj, dict):
                        yield obj
                    else:
                        yield {"text": v}
                except Exception:
                    yield {"text": v}


def _longest_str(obj, depth=0, best=None):
    if depth > 8:
        return best or ("", "")
    if best is None:
        best = ("", "")
    if isinstance(obj, str):
        return (obj, obj) if len(obj) > len(best[1]) else best
    if isinstance(obj, dict):
        for k, v in obj.items():
            cand = _longest_str(v, depth + 1, best)
            if len(cand[1]) > len(best[1]):
                best = cand
            if isinstance(v, str) and len(v) > len(best[1]):
                best = (str(k), v)
        return best
    if isinstance(obj, (list, tuple)):
        for v in obj:
            best = _longest_str(v, depth + 1, best)
    return best


def parse_op_stream(resp, sink=None):
    """Return (chars, n_events, reqid). Fixed: iterates the EventStream object."""
    total, n_events, last = 0, 0, ""
    reqid = None
    if sink is not None:
        sink.setdefault("keys", set()); sink.setdefault("sample", None)
    try:
        md = resp.get("ResponseMetadata", {}) if isinstance(resp, dict) else {}
        reqid = md.get("RequestId") or md.get("requestId")
    except Exception:
        pass
    stream = resp.get("optimizedPrompt") if isinstance(resp, dict) else getattr(resp, "optimizedPrompt", None)
    for payload in _iter_stream(stream):
        if not isinstance(payload, dict):
            continue
        n_events += 1
        if sink is not None:
            for k in payload.keys():
                sink["keys"].add(str(k))
        text = payload.get("text")
        if isinstance(text, str) and text:
            total += len(text); last = text
            if sink is not None and sink.get("sample") is None:
                sink["sample"] = text[:200]
            continue
        _, best = _longest_str(payload)
        if best:
            total += len(best); last = best
            if sink is not None and sink.get("sample") is None:
                sink["sample"] = best[:200]
        rid = payload.get("requestId") or payload.get("reqid")
        if rid:
            reqid = rid
    return total, n_events, reqid


# ---------------- one shot ----------------
def fire_one(cred, model, stage, extra=None):
    rec = {'stage': stage, 'acct': cred['acct'], 'acct_sha12': cred['acct_sha12'],
           'model': model, 'region': REGION, 'ts': iso()}
    if extra:
        rec.update(extra)
    if count_cap() > CAP:
        rec.update({'status': -3, 'err': 'CAP_EXCEEDED', 'chars': 0, 'events': 0,
                    'reqid': '', 'lat': 0})
        emit('rows.jsonl', rec)
        return rec
    t0 = time.time()
    try:
        cli = _client('bedrock-agent-runtime', cred['ak'], cred['sk'])
        resp = cli.optimize_prompt(input={'textPrompt': {'text': PROMPT}},
                                   targetModelId=model)
        chars, events, rid = parse_op_stream(resp)
        rec.update({'status': 200, 'err': '', 'chars': chars, 'events': events,
                    'reqid': rid, 'lat': round(time.time() - t0, 3)})
    except Exception as e:
        eo = err_obj(e)
        rec.update({'status': eo['http'] or 0, 'err': eo['code'] + ': ' + eo['msg'],
                    'chars': 0, 'events': 0, 'reqid': '', 'lat': round(time.time() - t0, 3)})
    emit('rows.jsonl', rec)
    print('SHOT %s %s %s -> %s chars=%s lat=%.1f %s' %
          (stage, cred['acct'], model, rec['status'], rec['chars'], rec['lat'],
           rec['err'][:120]))
    return rec


# ---------------- phases ----------------
def load_creds():
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        raise SystemExit('missing %s' % SECRET_ENV)
    obj = json.loads(raw)
    creds = obj.get('creds') or obj.get('accounts') or []
    assert creds, 'empty creds'
    for c in creds:
        if 'ak' not in c or 'sk' not in c:
            raise SystemExit('bad cred entry %s' % c.get('acct_sha12'))
        if sha12(c['acct']) != c.get('acct_sha12'):
            raise SystemExit('acct_sha12 mismatch %s' % c.get('acct_sha12'))
        if sha12(c['ak']) != c.get('ak_sha12') or sha12(c['sk']) != c.get('sk_sha12'):
            raise SystemExit('ak/sk sha12 mismatch %s' % c.get('acct_sha12'))
        blob = (c['ak'] + c['sk']).upper()
        if any(t in blob for t in ('PN6P', 'P9NY', 'YUSR')):
            raise SystemExit('honeypot tail in creds -> refuse')
    return creds


def phase_preflight():
    creds = load_creds()
    alive = 0
    for c in creds:
        ok, acc, arn, err = sts_check(c)
        if ok and acc and acc != c['acct']:
            ok, err = False, 'ACCOUNT_MISMATCH seen=%s' % acc
        emit('fires_preflight.jsonl', {'stage': 'PREFLIGHT', 'acct': c['acct'],
                                       'acct_sha12': c['acct_sha12'], 'sts_ok': bool(ok),
                                       'acct_seen': acc if ok else '', 'arn': arn if ok else '',
                                       'err': err, 'ts': iso()})
        if ok:
            alive += 1
    print('PREFLIGHT sts_alive=%d/%d' % (alive, len(creds)))
    return 0 if alive == len(creds) else 2


def phase_wait():
    left = T0 - time.time()
    d = min(max(left, 0), 540)
    if left > 2:
        time.sleep(d)
    print('WAIT left_before=%.0f slept=%.0f now_left=%.0f' % (left, d, T0 - time.time()))
    return 0


def phase_s0(creds):
    alive = 0
    for c in creds:
        ok, acc, arn, err = sts_check(c)
        emit('rows.jsonl', {'stage': 'S0', 'acct': c['acct'], 'acct_sha12': c['acct_sha12'],
                            'status': 200 if ok else 0, 'sts_ok': bool(ok), 'acct_seen': acc,
                            'err': err, 'chars': 0, 'events': 0, 'reqid': '', 'lat': 0, 'ts': iso()})
        if ok and str(acc) == c['acct']:
            alive += 1
    print('S0 sts=%d/%d' % (alive, len(creds)))
    return alive, len(creds)


def phase_s1(creds):
    """Per-account lane: bare opus, >=60s, bare fable; one bounded re-try on 429."""
    out = []
    def lane(c):
        r1 = fire_one(c, OPUS, 'S1', {'form': 'bare', 'base': OPUS})
        wait_until(time.time() + LANE_GAP)
        r2 = fire_one(c, FABLE, 'S1', {'form': 'bare', 'base': FABLE})
        out.extend([r1, r2])
        for r in (r1, r2):
            if r.get('status') == 429 and room(120 + 60):
                time.sleep(120)
                rr = fire_one(c, r['model'], 'S1R', {'form': 'bare', 'base': r['base']})
                out.append(rr)
                if rr.get('status') == 429:
                    print('S1_COOL_INSUFFICIENT %s %s' % (c['acct'], r['model']))
    th = [threading.Thread(target=lane, args=(c,)) for c in creds]
    [t.start() for t in th]; [t.join() for t in th]
    ok = sum(1 for r in out if r.get('status') == 200)
    print('S1 shots=%d 200=%d' % (len(out), ok))
    return out


def _probe_lanes(creds, stage):
    out = []
    def lane(c, m):
        for i in range(S2_SHOTS):
            if i:
                wait_until(time.time() + LANE_GAP)
            if fire_elapsed() > FIRE_HARD - 5:
                break
            r = fire_one(c, model_for('global.', m), stage, {'form': 'global.', 'base': m})
            out.append(r)
    th = [threading.Thread(target=lane, args=(c, m)) for c in creds for m in MODELS]
    [t.start() for t in th]; [t.join() for t in th]
    return out


def classify_probe(rows):
    n200 = sum(1 for r in rows if r.get('status') == 200)
    n200c = sum(1 for r in rows if r.get('status') == 200 and int(r.get('chars') or 0) > 0)
    n429 = sum(1 for r in rows if r.get('status') == 429)
    n4xx = sum(1 for r in rows if 400 <= int(r.get('status') or 0) < 500)
    if n200c > 0:
        return 'supported'
    if n200 > 0:
        return 'chars_zero'
    if n429 and n4xx:
        return 'mixed'
    if n429:
        return '429only'
    if n4xx:
        return 'unsupported'
    return 'empty'


def phase_s2(creds):
    rows = _probe_lanes(creds, 'S2')
    cls = classify_probe(rows)
    print('S2 cls=%s n=%d' % (cls, len(rows)))
    if cls in ('429only', 'mixed'):
        # forced silence, then one single-shot reprobe per lane (S2R)
        time.sleep(min(SILENCE_429, max(0, FIRE_HARD - fire_elapsed() - 30)))
        rr = _probe_lanes(creds, 'S2R')
        rows2 = [r for r in rr]
        cls2 = classify_probe(rows + rows2)
        print('S2R cls=%s n=%d' % (cls2, len(rows2)))
        return rows + rows2, cls2
    return rows, cls


def phase_s3(creds):
    rows = []
    lanes = [(c, m, i) for i, (c, m) in enumerate([(c, m) for c in creds for m in MODELS])]

    def lane(c, m, idx):
        order = 'A_first' if idx % 2 == 0 else 'B_first'
        a_start = _FIRE_T0[0] + 0  # offsets are relative to lane start below
        lane_t0 = time.time()
        plan = s3_plan(order)
        for off, arm in plan:
            wait_until(lane_t0 + off)
            if fire_elapsed() > FIRE_HARD - 5:
                print('S3_TRUNC lane=%s at off=%d' % (idx, off))
                break
            form = 'bare' if arm == 'A' else 'global.'
            r = fire_one(c, model_for(form, m), 'S3', {'form': form, 'base': m,
                                                      'arm': arm, 'order': order, 'lane': idx})
            rows.append(r)

    th = [threading.Thread(target=lane, args=(c, m, i)) for i, (c, m) in enumerate(lanes)]
    [t.start() for t in th]; [t.join() for t in th]
    print('S3 shots=%d' % len(rows))
    return rows


def phase_fire():
    ensure_out()
    creds = load_creds()
    _FIRE_T0[0] = time.time()
    alive, total = phase_s0(creds)
    if alive < total:
        emit('rows.jsonl', {'stage': 'FIRE_ABORT', 'err': 'STS %d/%d' % (alive, total), 'ts': iso()})
        return 0
    s1 = phase_s1(creds)
    s1_200 = sum(1 for r in s1 if r.get('status') == 200)
    if s1_200 == 0:
        emit('rows.jsonl', {'stage': 'FIRE_ABORT', 'err': 'S1 baseline no 200 (429-only?)',
                            'ts': iso()})
        print('FIRE_ABORT S1 no 200')
        return 0
    s2, cls = phase_s2(creds)
    if cls != 'supported':
        emit('rows.jsonl', {'stage': 'FIRE_STOP', 'err': 'global cls=%s' % cls, 'ts': iso()})
        print('FIRE_STOP global cls=%s -> no S3' % cls)
        return 0
    phase_s3(creds)
    return 0


# ---------------- judge ----------------
def _num(r, k):
    try:
        return int(r.get(k) or 0)
    except Exception:
        return 0


def _rate(rows):
    denom = [r for r in rows if _num(r, 'status') > 0]
    if not denom:
        return None, 0, 0
    n429 = sum(1 for r in denom if _num(r, 'status') == 429)
    n200 = sum(1 for r in denom if _num(r, 'status') == 200)
    return round(100.0 * n429 / len(denom), 2), n429, len(denom)


def judge_rows(rows):
    """Return (verdict, detail dict). Tier set: ALIAS2_GLOBAL_INDEPENDENT /
    ALIAS2_GLOBAL_SHARED / ALIAS2_GLOBAL_UNSUPPORTED / ALIAS2_MIXED_n /
    BLOCKED / PARTIAL."""
    pre = [r for r in rows if r.get('stage') == 'PREFLIGHT']
    s0 = [r for r in rows if r.get('stage') == 'S0']
    s1 = [r for r in rows if r.get('stage', '').startswith('S1')]
    s2 = [r for r in rows if r.get('stage', '').startswith('S2')]
    s3a = [r for r in rows if r.get('stage') == 'S3' and r.get('arm') == 'A']
    s3b = [r for r in rows if r.get('stage') == 'S3' and r.get('arm') == 'B']
    abort = [r for r in rows if r.get('stage') in ('FIRE_ABORT',)]
    stop = [r for r in rows if r.get('stage') in ('FIRE_STOP',)]
    detail = {'n_rows': len(rows), 's1': len(s1), 's2': len(s2),
              's3_a': len(s3a), 's3_b': len(s3b), 'abort': abort[:1], 'stop': stop[:1]}
    # roster / STS integrity
    if pre:
        bad = [r for r in pre if not r.get('sts_ok')]
        if bad:
            return 'BLOCKED', dict(detail, reason='preflight STS fail %d/%d' % (len(bad), len(pre)))
    if s0:
        bad = [r for r in s0 if not r.get('sts_ok')]
        if bad:
            return 'BLOCKED', dict(detail, reason='S0 STS fail %d/%d' % (len(bad), len(s0)))
    if abort:
        return 'PARTIAL', dict(detail, reason='FIRE_ABORT ' + str(abort[0].get('err'))[:120])
    s1_200 = [r for r in s1 if _num(r, 'status') == 200]
    if not s1_200:
        return 'PARTIAL', dict(detail, reason='S1 baseline no 200 (cold window insufficient)')
    # chars axis must be alive on at least one 200 anywhere
    all200 = [r for r in rows if _num(r, 'status') == 200]
    all200c = [r for r in all200 if _num(r, 'chars') > 0]
    if all200 and not all200c:
        return 'PARTIAL', dict(detail, reason='CLIENT_DEFECT chars_zero on all 200s')
    cls = classify_probe(s2)
    detail['global_cls'] = cls
    if cls == 'unsupported':
        return 'ALIAS2_GLOBAL_UNSUPPORTED', dict(detail, reason='global. 4xx model-id rejection')
    if cls in ('429only', 'mixed', 'empty', 'chars_zero'):
        return 'ALIAS2_MIXED_0', dict(detail, reason='global. never 200 (%s)' % cls)
    # cls == supported
    if len(s3a) < 8 or len(s3b) < 8:
        return 'ALIAS2_MIXED_%d' % min(len(s3a), len(s3b)), dict(detail, reason='S3 data insufficient')
    ra, a429, an = _rate(s3a)
    rb, b429, bn = _rate(s3b)
    detail.update({'A_429pct': ra, 'A_429': a429, 'A_n': an,
                   'B_429pct': rb, 'B_429': b429, 'B_n': bn})
    if ra is None or rb is None:
        return 'ALIAS2_MIXED_%d' % min(len(s3a), len(s3b)), dict(detail, reason='no valid S3 rows')
    if rb <= 10.0 and (ra - rb) >= 15.0:
        return 'ALIAS2_GLOBAL_INDEPENDENT', detail
    if abs(ra - rb) < 15.0:
        return 'ALIAS2_GLOBAL_SHARED', detail
    return 'ALIAS2_MIXED_%d' % min(len(s3a), len(s3b)), dict(detail, reason='B worse than A / inconclusive')


def _read_rows():
    p = os.path.join(OUT, 'rows.jsonl')
    out = []
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
    return out


def phase_sum():
    rows = _read_rows()
    verdict, detail = judge_rows(rows)
    from collections import Counter
    cnt = Counter((r.get('stage', '?').rstrip('0123456789'),
                   r.get('form', '-'), r.get('model', '-'), r.get('status', '-')) for r in rows)
    summary = {'intent': INTENT, 'tag': TAG, 'version': VERSION, 'verdict': verdict,
               'detail': detail, 'counts': {'%s|%s|%s|%s' % k: v for k, v in sorted(cnt.items())},
               'ts': iso(), 'region': REGION, 't0': T0,
               'gate': {'cap': CAP, 'wall': WALL, 'fire_hard': FIRE_HARD},
               'forms': FORMS, 'models': MODELS}
    ensure_out()
    open(os.path.join(OUT, 'SUMMARY.json'), 'w').write(json.dumps(summary, indent=1, sort_keys=True))
    open(os.path.join(OUT, 'FINAL.json'), 'w').write(json.dumps(summary, indent=1, sort_keys=True))
    print('VERDICT %s %s' % (verdict, json.dumps(detail)[:500]))
    return 0


# ---------------- selftest (judge tiers + schedule) ----------------
def selftest():
    fails = []

    def chk(name, cond, extra=''):
        if not cond:
            fails.append(name)
        print('%s %s %s' % ('PASS' if cond else 'FAIL', name, extra))

    def rows_for(stage, form, n, status, chars=10, arm=None):
        out = []
        for i in range(n):
            r = {'stage': stage, 'form': form, 'status': status, 'chars': chars,
                 'acct_sha12': 'x', 'model': OPUS, 'ts': iso()}
            if arm:
                r['arm'] = arm
            out.append(r)
        return out

    base_pre = [{'stage': 'PREFLIGHT', 'sts_ok': True}] * 3
    base_s0 = [{'stage': 'S0', 'sts_ok': True}] * 3
    base_s1 = rows_for('S1', 'bare', 6, 200)
    # independent: A 80% 429, B 10% 429
    ind = base_pre + base_s0 + base_s1 + rows_for('S2', 'global.', 6, 200) + \
        rows_for('S3', 'bare', 10, 429, arm='A') + rows_for('S3', 'bare', 10, 200, arm='A') + \
        rows_for('S3', 'global.', 10, 200, arm='B') + rows_for('S3', 'global.', 1, 429, arm='B')
    v, _ = judge_rows(ind)
    chk('judge_INDEPENDENT', v == 'ALIAS2_GLOBAL_INDEPENDENT', v)
    # shared: both 50%
    sh = base_pre + base_s0 + base_s1 + rows_for('S2', 'global.', 6, 200) + \
        rows_for('S3', 'bare', 10, 429, arm='A') + rows_for('S3', 'bare', 10, 200, arm='A') + \
        rows_for('S3', 'global.', 10, 429, arm='B') + rows_for('S3', 'global.', 10, 200, arm='B')
    v, _ = judge_rows(sh)
    chk('judge_SHARED', v == 'ALIAS2_GLOBAL_SHARED', v)
    # unsupported: S2 all 400
    uns = base_pre + base_s0 + base_s1 + rows_for('S2', 'global.', 6, 400, chars=0)
    v, _ = judge_rows(uns)
    chk('judge_UNSUPPORTED', v == 'ALIAS2_GLOBAL_UNSUPPORTED', v)
    # mixed: global 429-only
    mix = base_pre + base_s0 + base_s1 + rows_for('S2', 'global.', 6, 429, chars=0) + \
        rows_for('S2R', 'global.', 6, 429, chars=0)
    v, _ = judge_rows(mix)
    chk('judge_MIXED_0', v == 'ALIAS2_MIXED_0', v)
    # blocked: preflight fail
    blk = [{'stage': 'PREFLIGHT', 'sts_ok': False}] + base_s0 + base_s1
    v, _ = judge_rows(blk)
    chk('judge_BLOCKED', v == 'BLOCKED', v)
    # partial: S1 429-only
    par = base_pre + base_s0 + rows_for('S1', 'bare', 6, 429, chars=0)
    v, _ = judge_rows(par)
    chk('judge_PARTIAL', v == 'PARTIAL', v)
    # schedule assertions
    chk('sched_S3_A_gap', all(S3_A_OFF[i + 1] - S3_A_OFF[i] >= 60 for i in range(len(S3_A_OFF) - 1)), S3_A_OFF)
    chk('sched_S3_B_gap', all(S3_B_OFF[i + 1] - S3_B_OFF[i] >= 60 for i in range(len(S3_B_OFF) - 1)), S3_B_OFF)
    chk('sched_S3_AB_gap', S3_B_OFF[0] - S3_A_OFF[-1] >= AB_GAP, (S3_A_OFF[-1], S3_B_OFF[0]))
    chk('sched_S3_span', S3_SPAN <= WALL, S3_SPAN)
    for order in ('A_first', 'B_first'):
        plan = s3_plan(order)
        arms = [a for _, a in plan]
        first, second = ('A', 'B') if order == 'A_first' else ('B', 'A')
        chk('sched_plan_%s_arms' % order, arms == [first] * 5 + [second] * 5, arms)
        offs_first = [o for o, a in plan if a == first]
        offs_second = [o for o, a in plan if a == second]
        chk('sched_plan_%s_first_offsets' % order, offs_first == S3_A_OFF, offs_first)
        chk('sched_plan_%s_second_offsets' % order, offs_second == S3_B_OFF, offs_second)
        chk('sched_plan_%s_switch90' % order, min(offs_second) - max(offs_first) >= AB_GAP,
            (max(offs_first), min(offs_second)))
    chk('sched_SILENCE_429', SILENCE_429 >= 300, SILENCE_429)
    chk('sched_S2_gap', all(i * LANE_GAP - (i - 1) * LANE_GAP >= 60 for i in range(1, S2_SHOTS)), S2_SHOTS)
    # four-form construction
    chk('form_bare', model_for('bare', OPUS) == 'anthropic.claude-opus-5-5', model_for('bare', OPUS))
    chk('form_us', model_for('us.', FABLE) == 'us.anthropic.claude-fable-5-2', model_for('us.', FABLE))
    chk('form_global', model_for('global.', OPUS) == 'global.anthropic.claude-opus-5-5', model_for('global.', OPUS))
    chk('form_eu', model_for('eu.', OPUS) == 'eu.anthropic.claude-opus-5-5', model_for('eu.', OPUS))
    print('SELFTEST_%s fails=%d %s' % ('OK' if not fails else 'FAIL', len(fails), fails))
    return 0 if not fails else 1


if __name__ == '__main__':
    cmd = sys.argv[1] if len(sys.argv) > 1 else 'sum'
    try:
        if cmd == 'preflight':
            sys.exit(phase_preflight())
        elif cmd == 'wait':
            sys.exit(phase_wait())
        elif cmd == 'fire':
            sys.exit(phase_fire())
        elif cmd == 'sum':
            sys.exit(phase_sum())
        elif cmd == 'selftest':
            sys.exit(selftest())
        else:
            raise SystemExit('unknown cmd %s' % cmd)
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        sys.exit(3)
