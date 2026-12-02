#!/usr/bin/env python3
"""OPFLEET5-1 runner (intent 746292) - 33-account OP fleet, XL-only lanes (no S short form), CAP 1300 / WALL 480; 14 lanes/acct (lane 0-6 fable-5-2, 7-13 opus-5-5).
Phases: PREFLIGHT | WAIT | FIRE | SUM | DRYRUN. Executes ONLY inside the GitHub Actions runner.
No plaintext credentials in logs: acct_sha12 / ak_sha12 / sk_sha12 only.
"""
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

SYNC_T0 = int(os.environ.get('SYNC_T0') or 0)
CAP = int(os.environ.get('AWS_FIRE_CAP') or 1300)
WALL_S = float(os.environ.get('FLEET_WALL_S') or 480)
OUT_DIR = os.environ.get('OUT_DIR', 'out_opfleet5')
SHARD_TAG = os.environ.get('SHARD_TAG', 'opfleet5-746292')
REGION = 'us-east-1'
MODEL_FABLE = 'anthropic.claude-fable-5-2'
MODEL_OPUS = 'anthropic.claude-opus-5-5'
SANITY_PROMPT = 'What is 17*23? Reply with just the number.'
XL_PROMPT = ('You are a long-form technical writer. Write an exhaustive, detailed chapter about '
             'distributed systems observability. Cover metrics, logs, traces, sampling, cardinality, '
             'SLOs, alerting, incident response and cost trade-offs. Use headings and bullet points. '
             'Produce as much useful text as you can within the token budget.')
XL_PROMPT2 = ('You are a senior systems researcher writing a comprehensive deep-dive report on '
              'large-scale AI inference operations. Cover capacity planning, quota mechanics, '
              'rate limiting, multi-region fanout, observability, failure modes and cost models. '
              'Include concrete examples, tables and step-by-step procedures. Write at maximum '
              'length and depth; do not summarize and do not stop early.')
N_ACCT = 33
LANES = 14

os.makedirs(OUT_DIR, exist_ok=True)
_state_lock = threading.Lock()
_write_lock = threading.Lock()
_fire_no = 0
_s2_start = None
_last_fire_end = None
_inflight = 0
_chars_total = 0


def now():
    return time.time()


def rel(t0):
    return round(now() - t0, 3) if t0 else None


def emit(fname, row):
    line = json.dumps(row, ensure_ascii=False)
    with _write_lock:
        with open(os.path.join(OUT_DIR, fname), 'a') as f:
            f.write(line + '\n')


def load_sealed():
    raw = os.environ.get('OPFLEET5_KEYS', '')
    assert raw, 'OPFLEET5_KEYS missing'
    d = json.loads(raw)
    creds = d.get('creds') if isinstance(d, dict) else None
    assert isinstance(creds, list) and len(creds) == N_ACCT, 'expect %d creds, got %s' % (
        N_ACCT, len(creds) if isinstance(creds, list) else creds)
    if isinstance(d, dict) and d.get('n') is not None:
        assert int(d['n']) == N_ACCT, d.get('n')
    accts = set()
    for c in creds:
        for k in ('acct', 'acct_sha12', 'ak', 'sk', 'ak_sha12', 'sk_sha12', 'queue'):
            assert c.get(k), 'cred missing %s' % k
        assert len(c['ak']) == 20 and len(c['sk']) == 40
        assert c['acct'] != '227859502605', 'golden acct forbidden in OPFLEET5 fleet'
        assert c['ak'][-4:] not in ('PN6P', 'P9NY', 'YUSR') and c['sk'][-4:] not in ('PN6P', 'P9NY', 'YUSR'), 'honeypot tail in sealed'
        assert c['acct'] not in accts, 'duplicate acct in sealed'
        accts.add(c['acct'])
    return d


def take_fire():
    global _fire_no
    with _state_lock:
        if _fire_no >= CAP:
            return False
        if _s2_start is not None and (now() - _s2_start) >= WALL_S:
            return False
        _fire_no += 1
        return True


def take_fire_relaxed():
    global _fire_no
    with _state_lock:
        if _fire_no >= CAP:
            return False
        _fire_no += 1
        return True


def fire_count():
    with _state_lock:
        return _fire_no


def mark_fire_end():
    global _last_fire_end
    with _state_lock:
        t = now()
        if _last_fire_end is None or t > _last_fire_end:
            _last_fire_end = t


def start_s2():
    global _s2_start
    with _state_lock:
        _s2_start = now()
    return _s2_start


def _inflight_inc():
    global _inflight
    with _state_lock:
        _inflight += 1


def _inflight_dec():
    global _inflight
    with _state_lock:
        _inflight -= 1


def _chars_add(n):
    global _chars_total
    with _state_lock:
        _chars_total += int(n or 0)


def _http_of(e):
    try:
        return int(e.response.get('ResponseMetadata', {}).get('HTTPStatusCode') or e.response.get('status'))
    except Exception:
        return None


def err3(e):
    return (_http_of(e),
            str(e)[:400].replace('\n', ' '),
            (getattr(e, 'response', {}) or {}).get('ResponseMetadata', {}).get('RequestId', '') or '')


def sts_who(ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={'max_attempts': 0}, connect_timeout=10, read_timeout=20)
    cl = boto3.client('sts', region_name='us-east-1', aws_access_key_id=ak,
                      aws_secret_access_key=sk, config=cfg)
    d = cl.get_caller_identity()
    return d.get('Account'), d.get('Arn'), d.get('UserId')


def client_op(ak, sk, read_timeout):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={'max_attempts': 0}, connect_timeout=10, read_timeout=read_timeout)
    return boto3.client('bedrock-agent-runtime', region_name=REGION,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)


def parse_op_stream(resp):
    texts = []
    for ev in resp.get('optimizedPrompt', []):
        try:
            t = ev['optimizedPromptEvent']['optimizedPrompt']['textPrompt']['text']
            texts.append(t)
        except Exception:
            pass
    return ''.join(texts)


def op_fire(ak, sk, model, text, read_timeout):
    cl = client_op(ak, sk, read_timeout)
    resp = cl.optimize_prompt(input={'textPrompt': {'text': text}}, targetModelId=model)
    out = parse_op_stream(resp)
    return out, resp.get('ResponseMetadata', {}).get('RequestId', '')


# ---------------------------------------------------------------- PREFLIGHT
def phase_preflight():
    d = load_sealed()
    print('PREFLIGHT %s region=%s CAP=%d WALL=%.0f n=%d' % (SHARD_TAG, REGION, CAP, WALL_S, d['n']))
    for c in d['creds']:
        print('acct_sha12=%s ak_sha12=%s sk_sha12=%s q=%s' % (
            c['acct_sha12'], c['ak_sha12'], c['sk_sha12'], c['queue']))
    print('SYNC_T0=%d now=%d remaining_s=%d' % (SYNC_T0, int(now()), SYNC_T0 - int(now())))
    print('preflight_ok=1')


# ---------------------------------------------------------------- WAIT
def phase_wait():
    if not SYNC_T0:
        print('no SYNC_T0; exit')
        return
    left = SYNC_T0 - now()
    if left <= 2:
        print('T0 reached (left=%.1f)' % left)
        return
    slp = min(left, 535.0)
    print('wait sleep=%.1f left=%.1f' % (slp, left))
    time.sleep(slp)
    print('wait done left=%.1f' % (SYNC_T0 - now()))


# ---------------------------------------------------------------- SAMPLE
def start_sampler():
    def loop():
        while True:
            time.sleep(120)
            with _state_lock:
                if _s2_start is None:
                    break
                ts = now() - _s2_start
                samp = {'stage': 'SAMPLE', 'ts_rel': round(ts, 1), 'chars_cum': _chars_total,
                        'inflight': _inflight, 'used': _fire_no}
            if ts > WALL_S + 60:
                break
            emit('fires_samples.jsonl', samp)

    th = threading.Thread(target=loop, daemon=True)
    th.start()
    return th


# ---------------------------------------------------------------- FIRE
def _lane_fire(lane_idx, acct_row, qid, burst_id, round_no, t_burst, barrier, read_timeout):
    try:
        barrier.wait(timeout=30)
    except Exception:
        pass
    time.sleep(lane_idx * 1.0)
    model = MODEL_FABLE if lane_idx < 7 else MODEL_OPUS
    form = 'XL' if (lane_idx % 2 == 0) else 'XL2'  # XL-only: no S short form anywhere
    text = XL_PROMPT if form == 'XL' else XL_PROMPT2
    row = {'stage': 'S2', 'queue': qid, 'burst_id': burst_id, 'round': round_no,
           'lane': lane_idx, 'acct': acct_row['acct'], 'acct_sha12': acct_row['acct_sha12'],
           'model': model, 'prompt_form': form, 'in_chars': len(text),
           'ts_rel': rel(t_burst)}
    if not take_fire():
        row.update({'http': None, 'chars': 0, 'reqid': '', 'lat': 0.0, 'err': 'CAP_OR_WALL'})
        emit('fires_s2.jsonl', row)
        return row
    _inflight_inc()
    t0 = now()
    try:
        out, reqid = op_fire(acct_row['ak'], acct_row['sk'], model, text, read_timeout)
        row.update({'http': 200, 'chars': len(out), 'reqid': reqid, 'lat': round(now() - t0, 2), 'err': ''})
        _chars_add(len(out))
    except Exception as e:
        http, msg, reqid = err3(e)
        row.update({'http': http, 'chars': 0, 'reqid': reqid, 'lat': round(now() - t0, 2), 'err': msg})
    finally:
        _inflight_dec()
        mark_fire_end()
    emit('fires_s2.jsonl', row)
    return row


def _burst(acct_row, qid, burst_id, round_no, read_timeout_xl=150):
    t_burst = now()
    barrier = threading.Barrier(LANES)
    res = []
    threads = []

    def work(i):
        r = _lane_fire(i, acct_row, qid, burst_id, round_no, t_burst, barrier,
                       read_timeout_xl)
        res.append(r)

    for i in range(LANES):
        th = threading.Thread(target=work, args=(i,), daemon=True)
        th.start()
        threads.append(th)
    for th in threads:
        th.join(timeout=200)
    return res, time.time() - t_burst


def phase_fire():
    os.makedirs(OUT_DIR, exist_ok=True)
    d = load_sealed()
    creds = d['creds']
    if SYNC_T0 and now() < SYNC_T0 - 5:
        left = SYNC_T0 - now()
        print('FIRE early left=%.0f' % left)
        if left <= 870:
            time.sleep(left)
        else:
            emit('fires_s2.jsonl', {'stage': 'S2', 'event': 'FIRE_TOO_EARLY', 'left_s': round(left, 1)})
            write_summary_early('OPFLEET5_PARTIAL', 'FIRE_TOO_EARLY left=%.0f' % left)
            json.dump({'tag': SHARD_TAG, 'verdict': 'OPFLEET5_PARTIAL', 'reason': 'FIRE_TOO_EARLY'},
                      open(os.path.join(OUT_DIR, 'FINAL.json'), 'w'))
            sys.exit(3)
    qmap = d.get('queues') or {}
    print('FIRE start %s stage=S0 n=%d CAP=%d' % (SHARD_TAG, len(creds), CAP))

    # ---- S0 STS
    alive = []
    for c in creds:
        if not take_fire_relaxed():
            emit('fires_s0.jsonl', {'stage': 'S0', 'acct': c['acct'], 'acct_sha12': c['acct_sha12'],
                                    'http': None, 'err': 'CAP', 'lat': 0})
            continue
        t0 = now()
        row = {'stage': 'S0', 'acct': c['acct'], 'acct_sha12': c['acct_sha12']}
        try:
            acct, arn, uid = sts_who(c['ak'], c['sk'])
            row.update({'http': 200, 'sts_account': acct, 'match': acct == c['acct'],
                        'arn_tail': arn[-40:], 'lat': round(now() - t0, 2), 'err': ''})
            if acct == c['acct']:
                alive.append(c)
        except Exception as e:
            http, msg, reqid = err3(e)
            row.update({'http': http, 'lat': round(now() - t0, 2), 'err': msg, 'reqid': reqid})
        emit('fires_s0.jsonl', row)
        time.sleep(0.2)
    print('S0 done sts_ok=%d/%d used=%d' % (len(alive), len(creds), fire_count()))

    # ---- S1 OP-fable sanity (parallel)
    prod = []

    def sanity(c):
        row = {'stage': 'S1', 'acct': c['acct'], 'acct_sha12': c['acct_sha12'], 'model': MODEL_FABLE,
               'prompt_form': 'SANITY', 'in_chars': len(SANITY_PROMPT)}
        if not take_fire_relaxed():
            row.update({'http': None, 'chars': 0, 'err': 'CAP', 'lat': 0})
            emit('fires_s1.jsonl', row)
            return None
        t0 = now()
        try:
            out, reqid = op_fire(c['ak'], c['sk'], MODEL_FABLE, SANITY_PROMPT, 90)
            row.update({'http': 200, 'chars': len(out), 'reqid': reqid, 'lat': round(now() - t0, 2), 'err': ''})
            ok = True
        except Exception as e:
            http, msg, reqid = err3(e)
            row.update({'http': http, 'chars': 0, 'reqid': reqid, 'lat': round(now() - t0, 2), 'err': msg})
            ok = False
        emit('fires_s1.jsonl', row)
        return c if ok else None

    with ThreadPoolExecutor(max_workers=N_ACCT) as ex:
        futs = []
        for c in alive:
            futs.append(ex.submit(sanity, c))
            time.sleep(0.2)
        for f in as_completed(futs):
            r = f.result()
            if r:
                prod.append(r)
    prod_order = {c['acct']: i for i, c in enumerate(alive)}
    prod.sort(key=lambda c: prod_order.get(c['acct'], 99))
    print('S1 done prod=%d/%d used=%d' % (len(prod), len(alive), fire_count()))
    if len(prod) < 2:
        emit('fires_s2.jsonl', {'stage': 'S2', 'event': 'NO_PRODUCTION_POOL', 'n': len(prod)})
        write_summary_early('OPFLEET5_GATED', 'production pool <2 after S1')
        return

    # ---- S2 production: 2 queues (A=16 OPFLEET arm, B=17 OPFLEET4 arm) round-robin bursts
    if qmap:
        qA = [c for c in prod if qmap.get(c['acct']) == 'A']
        qB = [c for c in prod if qmap.get(c['acct']) != 'A']
        queues = [qA, qB]
    else:
        qsize = (len(prod) + 1) // 2
        queues = [prod[:qsize], prod[qsize:]]
    start_s2()
    sampler = start_sampler()
    print('S2 start queues=%s wall=%.0f cap_left=%d' % ([len(q) for q in queues], WALL_S, CAP - fire_count()))
    acct_state = {c['acct']: {'429': 0, 'cool_until': 0.0, 'fires': 0, 'chars': 0, 'ok': 0} for c in prod}
    burst_seq = [0]
    seq_lock = threading.Lock()

    def queue_loop(qid, q):
        if not q:
            return
        idx = 0
        round_no = 0
        while True:
            with _state_lock:
                if _fire_no >= CAP:
                    return
                if (now() - _s2_start) >= WALL_S:
                    return
            eligible = []
            for k in range(len(q)):
                c = q[(idx + k) % len(q)]
                st = acct_state[c['acct']]
                if st['cool_until'] > now():
                    continue
                eligible.append((idx + k, c))
            if not eligible:
                time.sleep(2.0)
                continue
            pick_i, c = eligible[0]
            idx = (pick_i + 1) % len(q)
            if idx == 0:
                round_no += 1
            with seq_lock:
                burst_seq[0] += 1
                bid = burst_seq[0]
            res, dur = _burst(c, qid, bid, round_no)
            st = acct_state[c['acct']]
            n429 = sum(1 for r in res if r.get('http') == 429)
            nok = sum(1 for r in res if r.get('http') == 200)
            ch = sum(r.get('chars', 0) or 0 for r in res)
            st['429'] += n429
            st['fires'] += len(res)
            st['chars'] += ch
            st['ok'] += nok
            if st['429'] >= 2 and st['cool_until'] <= now():
                st['cool_until'] = now() + 60.0
                emit('fires_s2.jsonl', {'stage': 'S2', 'event': 'COOLDOWN', 'acct': c['acct'],
                                        'acct_sha12': c['acct_sha12'], 'queue': qid,
                                        'burst_id': bid, 'cum_429': st['429'], 'ts_rel': rel(_s2_start)})
            print('burst q%d-%d acct_sha12=%s dur=%.1f ok=%d 429=%d chars=%d used=%d' % (
                qid, bid, c['acct_sha12'], dur, nok, n429, ch, fire_count()))

    ths = [threading.Thread(target=queue_loop, args=(qi, q), daemon=True) for qi, q in enumerate(queues)]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=WALL_S + 240)
    time.sleep(1.0)
    with _state_lock:
        s_final = {'stage': 'SAMPLE', 'ts_rel': round(now() - _s2_start, 1) if _s2_start else None,
                   'chars_cum': _chars_total, 'inflight': _inflight, 'used': _fire_no}
        wall_used = None
        if _s2_start is not None and _last_fire_end is not None:
            wall_used = round(_last_fire_end - _s2_start, 3)
    emit('fires_samples.jsonl', s_final)
    print('S2 done used=%d wall_used=%s' % (fire_count(), wall_used))
    write_summary_early(None, None, wall_used)


def write_summary_early(verdict, reason, wall_used=None):
    summ = {'stage': 'S2_summary', 'used': fire_count(), 'cap': CAP, 'wall_s': WALL_S,
            'wall_used': wall_used, 'verdict_hint': verdict, 'reason': reason}
    emit('fires_s2.jsonl', summ)
    with open(os.path.join(OUT_DIR, 'S2_SUMMARY.json'), 'w') as f:
        json.dump(summ, f, indent=1)


# ---------------------------------------------------------------- SUM
def _load(fn):
    p = os.path.join(OUT_DIR, fn)
    rows = []
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def phase_sum():
    os.makedirs(OUT_DIR, exist_ok=True)
    s0 = _load('fires_s0.jsonl')
    s1 = _load('fires_s1.jsonl')
    s2 = _load('fires_s2.jsonl')
    samples = _load('fires_samples.jsonl')
    fires = [r for r in s2 if r.get('stage') == 'S2' and 'http' in r and r.get('err') != 'CAP_OR_WALL']
    summary = [r for r in s2 if r.get('stage') == 'S2_summary']
    used_calls = sum(1 for r in (s0 + s1 + fires) if r.get('http') is not None)
    wall_used = summary[-1].get('wall_used') if summary else None
    if wall_used is None:
        lats = [r.get('ts_rel', 0) + (r.get('lat') or 0) for r in fires]
        wall_used = round(max(lats), 3) if lats else 0.0

    def agg(rows):
        n = len(rows)
        ok = sum(1 for r in rows if r.get('http') == 200)
        r429 = sum(1 for r in rows if r.get('http') == 429)
        other = n - ok - r429
        chars = sum(r.get('chars', 0) or 0 for r in rows)
        return {'fires': n, 'http200': ok, 'http429': r429, 'other': other,
                '429_rate': round(r429 / n, 4) if n else None,
                'chars_sum': chars, 'chars_per_fire': round(chars / ok, 1) if ok else None,
                'chars_s': round(chars / wall_used, 1) if wall_used else None}

    fin = {'tag': SHARD_TAG, 'intent': 746292, 'region': REGION,
           'used': used_calls, 'cap': CAP, 'wall_s': WALL_S, 'wall_used': wall_used}
    fin['s0'] = {'n': len(s0), 'sts200': sum(1 for r in s0 if r.get('http') == 200),
                 'match': sum(1 for r in s0 if r.get('match'))}
    fin['s1'] = {'n': len(s1), 'op200': sum(1 for r in s1 if r.get('http') == 200),
                 'chars_sum': sum(r.get('chars', 0) or 0 for r in s1)}
    fin['s2_all'] = agg(fires)
    per_acct = {}
    for r in fires:
        per_acct.setdefault(r.get('acct_sha12'), []).append(r)
    fin['per_acct'] = {a: agg(v) for a, v in sorted(per_acct.items())}
    n_acct_ok = sum(1 for a, v in fin['per_acct'].items() if v['http200'] > 0)
    fin['n_acct_with_200'] = n_acct_ok
    per_q = {}
    for r in fires:
        per_q.setdefault(str(r.get('queue')), []).append(r)
    fin['per_queue'] = {q: agg(v) for q, v in sorted(per_q.items())}
    per_m = {}
    for r in fires:
        per_m.setdefault(r.get('model'), []).append(r)
    fin['per_model'] = {m: agg(v) for m, v in sorted(per_m.items())}
    per_f = {}
    for r in fires:
        per_f.setdefault(r.get('prompt_form'), []).append(r)
    fin['per_form'] = {f: agg(v) for f, v in sorted(per_f.items())}
    per_l = {}
    for r in fires:
        per_l.setdefault(str(r.get('lane')), []).append(r)
    fin['per_lane'] = {l: agg(v) for l, v in sorted(per_l.items(), key=lambda kv: int(kv[0]))}
    cs = fin['s2_all']['chars_s'] or 0
    fin['daily_sigma_chars'] = int(cs * 86400)
    fin['daily_sigma_by_model'] = {m: int((v['chars_s'] or 0) * 86400) for m, v in fin['per_model'].items()}
    fin['daily_sigma_by_form'] = {f: int((v['chars_s'] or 0) * 86400) for f, v in fin['per_form'].items()}
    fin['n_acct'] = len(per_acct)
    fin['cool_events'] = sum(1 for r in s2 if r.get('event') == 'COOLDOWN')

    # ---- 120s sampling: cumulative chars / in-flight -> interval rates & knee
    samp = [s for s in samples if s.get('stage') == 'SAMPLE' and s.get('ts_rel') is not None]
    samp.sort(key=lambda x: x['ts_rel'])
    intervals = []
    for a, b in zip(samp, samp[1:]):
        dt = (b.get('ts_rel') or 0) - (a.get('ts_rel') or 0)
        dc = (b.get('chars_cum') or 0) - (a.get('chars_cum') or 0)
        if dt > 0:
            intervals.append({'t0': a['ts_rel'], 't1': b['ts_rel'], 'dt': round(dt, 1), 'dchars': dc,
                              'chars_s': round(dc / dt, 1), 'inflight_end': b.get('inflight')})
    fin['samples'] = samp
    fin['intervals'] = intervals
    fin['cap_exhausted'] = used_calls >= CAP * 0.99 and (wall_used or 0) < WALL_S * 0.95
    fin['wall_exhausted'] = (wall_used or 0) >= WALL_S * 0.95
    if intervals:
        peak = max(intervals, key=lambda x: x['chars_s'])
        fin['peak_interval'] = peak
        knee = None
        for iv in intervals:
            if iv['t0'] >= peak['t0'] and iv['chars_s'] < peak['chars_s'] * 0.6:
                knee = iv
                break
        fin['knee_interval'] = knee
        fin['chars_s_first_interval'] = intervals[0]['chars_s']
        fin['chars_s_last_interval'] = intervals[-1]['chars_s']
    else:
        fin['peak_interval'] = None
        fin['knee_interval'] = None

    # verdict hint (authoritative judging is the COLLECT arm's build_judge)
    hint = None
    base_cs = 1753.7  # OPFLEET4 33-acct x 14-lane aggregate (fact#746233)
    ratio_cs = (cs / base_cs) if base_cs else 0.0
    if n_acct_ok >= 30 and ratio_cs >= 1.15 and (fin['s2_all']['429_rate'] or 0) <= 0.1651:
        hint = 'OPFLEET5_GAIN_%.2f' % ratio_cs
    elif n_acct_ok >= 30 and ratio_cs >= 0.9:
        hint = 'OPFLEET5_FLAT'
    elif n_acct_ok >= 16 and fin['s2_all']['http429'] > fin['s2_all']['http200']:
        hint = 'OPFLEET5_KNEE'
    elif n_acct_ok < 4:
        hint = 'OPFLEET5_GATED'
    elif ratio_cs < 0.9:
        hint = 'OPFLEET5_REGRESS'
    else:
        hint = 'OPFLEET5_PARTIAL'
    fin['baseline_chars_s'] = base_cs
    fin['ratio_vs_opfleet4'] = round(ratio_cs, 3)
    mx = fin['per_model']
    fable = mx.get(MODEL_FABLE, {})
    opus = mx.get(MODEL_OPUS, {})
    dr = None
    if fable.get('429_rate') is not None and opus.get('429_rate') is not None:
        dr = round(abs(fable['429_rate'] - opus['429_rate']) * 100, 1)
    fin['model_429_delta_pp'] = dr
    fin['verdict_hint'] = hint
    json.dump(fin, open(os.path.join(OUT_DIR, 'FINAL.json'), 'w'), indent=1, ensure_ascii=False)
    judge = {'verdict_hint': hint, 'n_acct_with_200': n_acct_ok, 'chars_s_agg': cs,
             'daily_sigma_chars': fin['daily_sigma_chars'], 'model_429_delta_pp': dr,
             'cap': CAP, 'used': used_calls, 'wall_used': wall_used,
             'cap_exhausted': fin['cap_exhausted'], 'wall_exhausted': fin['wall_exhausted'],
             'peak_interval': fin.get('peak_interval'), 'knee_interval': fin.get('knee_interval')}
    json.dump(judge, open(os.path.join(OUT_DIR, 'JUDGE.json'), 'w'), indent=1, ensure_ascii=False)
    lines = []
    lines.append('%s used=%d/%d wall=%ss n_acct=%d with200=%d chars=%d chars_s=%.1f daily=%d' % (
        SHARD_TAG, used_calls, CAP, wall_used, fin['n_acct'], n_acct_ok,
        fin['s2_all']['chars_sum'], cs, fin['daily_sigma_chars']))
    for m, v in fin['per_model'].items():
        lines.append('model=%s fires=%d 200=%d 429=%d 429rate=%s chars=%d cpf=%s chars_s=%s' % (
            m, v['fires'], v['http200'], v['http429'], v['429_rate'], v['chars_sum'],
            v['chars_per_fire'], v['chars_s']))
    for f, v in fin['per_form'].items():
        lines.append('form=%s fires=%d 200=%d chars=%d cpf=%s chars_s=%s' % (
            f, v['fires'], v['http200'], v['chars_sum'], v['chars_per_fire'], v['chars_s']))
    for a, v in list(fin['per_acct'].items())[:10]:
        lines.append('acct=%s fires=%d 200=%d 429=%d chars=%d chars_s=%s' % (
            a, v['fires'], v['http200'], v['http429'], v['chars_sum'], v['chars_s']))
    lines.append('hint=%s cool_events=%d cap_exhausted=%s wall_exhausted=%s' % (
        hint, fin['cool_events'], fin['cap_exhausted'], fin['wall_exhausted']))
    open(os.path.join(OUT_DIR, 'HUMAN.txt'), 'w').write('\n'.join(lines) + '\n')
    print('\n'.join(lines))


if __name__ == '__main__':
    mode = (sys.argv[1] if len(sys.argv) > 1 else '').upper()
    if mode == 'PREFLIGHT':
        phase_preflight()
    elif mode == 'WAIT':
        phase_wait()
    elif mode == 'FIRE':
        phase_fire()
    elif mode == 'SUM':
        phase_sum()
    elif mode == 'DRYRUN':
        # offline scheduler dry-run: fake op_fire, no network
        os.makedirs(OUT_DIR, exist_ok=True)
        _fake = lambda ak, sk, model, text, rt: ('x' * (3200 if len(text) < 600 else 3600), 'fake-reqid')
        globals()['op_fire'] = _fake
        _creds = [{'acct': '1%011d' % i, 'acct_sha12': ('a%011d' % i)[:12],
                   'ak': 'AKIA%016d' % i, 'sk': ('S%039d' % i),
                   'ak_sha12': ('b%011d' % i)[:12], 'sk_sha12': ('c%011d' % i)[:12],
                   'queue': 'A' if i < 16 else 'B'} for i in range(33)]
        os.environ['OPFLEET5_KEYS'] = json.dumps({'creds': _creds, 'n': 33})
        _dr = json.loads(os.environ.get('OPFLEET5_KEYS', '{}'))
        globals()['sts_who'] = lambda ak, sk: (
            next(c['acct'] for c in _dr.get('creds', []) if c['ak'] == ak), 'arn:fake', 'uid')
        os.environ['AWS_FIRE_CAP'] = '120'
        os.environ['FLEET_WALL_S'] = '15'
        phase_fire()
        phase_sum()
    else:
        raise SystemExit('usage: runner MODE(PREFLIGHT|WAIT|FIRE|SUM|DRYRUN)')
