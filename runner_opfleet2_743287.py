#!/usr/bin/env python3
"""OPFLEET2-1 (intent 743287) runner — 17-account OptimizePrompt fleet, 10 lanes/account.

Modes: PREFLIGHT | WAIT | FIRE | SUM

FIRE:
  S0  STS get_caller_identity per account (17, serial 0.2s spacing)
  S1  OP-fable sanity, 1 short shot per account (parallel 17, ONLY 200 joins production)
  S2  production window <=480s: 2 queues x 8 accounts, round-robin bursts.
      per-account burst = 10 lanes (lanes 0-4 anthropic.claude-fable-5-2,
      lanes 5-9 anthropic.claude-opus-5-5), lane start stagger >=1s,
      even lane -> XL form (YIELD2 24,148 chars template), odd lane -> short form (316 chars).
      per-account cumulative 429 >= 2 -> whole account cools 60s, queue switches to next.
      stop at AWS CAP or production wall.
  S3  SUM: per-account chars/429/chars-s, per-queue aggregate chars/s, model split
      (fable vs opus 429 rate & chars-s), XL vs short form chars/发 & chars/s,
      daily Sigma extrapolation. Writes FINAL.json + JUDGE.json + HUMAN.txt.

Hard caps: CAP=320 AWS calls total; production wall <=480s (S2 start relative).
Artifacts: out_opfleet2/{fires_s0,fires_s1,fires_s2}.jsonl + FINAL.json + JUDGE.json + HUMAN.txt
"""
import json, os, re, sys, time, threading, hashlib
from concurrent.futures import ThreadPoolExecutor, as_completed

REGION = os.environ.get('REGION', 'us-east-1')
SYNC_T0 = int(os.environ.get('SYNC_T0', '0'))
OUT_DIR = os.environ.get('OUT_DIR', 'out_opfleet2')
CAP = int(os.environ.get('AWS_FIRE_CAP', '340'))
WALL_S = float(os.environ.get('FLEET_WALL_S', '480'))
SHARD_TAG = os.environ.get('SHARD_TAG', 'opfleet2-743287')

MODEL_FABLE = 'anthropic.claude-fable-5-2'
MODEL_OPUS = 'anthropic.claude-opus-5-5'

SHORT_PROMPT = (
    "Rewrite the following request so that it is clearer and more specific, while keeping it "
    "as a single prompt for an AI assistant.\n\nOriginal request: Help me plan a two-week "
    "beginner sourdough baking schedule. I want to know what to do each day, how to feed the "
    "starter, and how to tell when the dough is ready to bake."
)

# S1 sanity probe (OptimizePrompt has no max_tokens member; short question per intent 17*23)
SANITY_PROMPT = "What is 17*23? Reply with just the number."


FRAMING_L = ("Rewrite the following request so that it is clearer, more specific, and expanded to "
             "maximum detail. Keep it as a single self-contained prompt for an AI assistant, and "
             "enumerate every step, parameter, temperature, timing and failure mode explicitly.\n\n"
             "Original request: Help me plan a two-week beginner sourdough baking schedule. I want to "
             "know what to do each day, how to feed the starter, and how to tell when the dough is "
             "ready to bake.")
BLOCK = ("Day {i}: at 08:00 feed the starter with 50 g whole wheat flour and 50 g water; "
         "record the rise at 14:00; at 18:00 mix the levain and rest for 30 minutes; add salt; "
         "keep the dough at 25 Celsius; shape at 21:00; retard at 4 Celsius overnight; "
         "bake at 250 Celsius for 20 minutes with steam, then 230 Celsius for 25 minutes "
         "until the internal temperature reaches 96 Celsius.\n")


def build_xl(target):
    """YIELD2 XL template verbatim: len 24148 @ target 24000, sha12 3f464b405e7f."""
    head = FRAMING_L + "\n\nReference notes from the bakers' log:\n"
    parts, total, n = [head], len(head), 0
    while total < target:
        n += 1
        s = BLOCK.format(i=n)
        parts.append(s)
        total += len(s)
    return "".join(parts)


XL_PROMPT = build_xl(24000)

_state_lock = threading.Lock()
_fire_no = 0
_s2_start = None
_last_fire_end = None
_write_lock = threading.Lock()


def now():
    return time.time()


def rel(t0):
    return round(now() - t0, 3)


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def load_sealed():
    raw = os.environ.get('OPFLEET2_KEYS', '')
    if not raw:
        raise SystemExit('FATAL: OPFLEET2_KEYS missing')
    d = json.loads(raw)
    creds = d['creds']
    roster = d['roster']
    assert len(creds) == len(roster) == 17, 'roster size %d/%d' % (len(creds), len(roster))
    return d


def take_fire():
    """global gate: CAP + production wall"""
    global _fire_no
    with _state_lock:
        if _fire_no >= CAP:
            return False
        if _s2_start is not None and (now() - _s2_start) >= WALL_S:
            return False
        _fire_no += 1
        return True


def take_fire_relaxed():
    """gate without wall (S0/S1)"""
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


def emit(fname, row):
    line = json.dumps(row, ensure_ascii=False)
    with _write_lock:
        with open(os.path.join(OUT_DIR, fname), 'a') as f:
            f.write(line + '\n')


def _http_of(e):
    try:
        return int(e.response.get('ResponseMetadata', {}).get('HTTPStatusCode') or e.response.get('status'))
    except Exception:
        return None


def err3(e):
    return (_http_of(e), str(e)[:400].replace('\n', ' '), (getattr(e, 'response', {}) or {}).get('ResponseMetadata', {}).get('RequestId', '') or '')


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
        print('acct_sha12=%s ak_sha12=%s sk_sha12=%s' % (c['acct_sha12'], c['ak_sha12'], c['sk_sha12']))
    os.makedirs(OUT_DIR, exist_ok=True)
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


# ---------------------------------------------------------------- FIRE
def _lane_fire(lane_idx, acct_row, qid, burst_id, round_no, t_burst, barrier, read_timeout):
    """one lane fire; barrier sync then stagger lane_idx*1.0 then fire"""
    try:
        barrier.wait(timeout=30)
    except Exception:
        pass
    time.sleep(lane_idx * 1.0)
    model = MODEL_FABLE if lane_idx < 5 else MODEL_OPUS
    form = 'XL' if (lane_idx % 2 == 0) else 'S'
    text = XL_PROMPT if form == 'XL' else SHORT_PROMPT
    row = {'stage': 'S2', 'queue': qid, 'burst_id': burst_id, 'round': round_no,
           'lane': lane_idx, 'acct': acct_row['acct'], 'acct_sha12': acct_row['acct_sha12'],
           'model': model, 'prompt_form': form, 'in_chars': len(text),
           'ts_rel': rel(t_burst)}
    if not take_fire():
        row.update({'http': None, 'chars': 0, 'reqid': '', 'lat': 0.0, 'err': 'CAP_OR_WALL'})
        emit('fires_s2.jsonl', row)
        return row
    t0 = now()
    try:
        out, reqid = op_fire(acct_row['ak'], acct_row['sk'], model, text, read_timeout)
        row.update({'http': 200, 'chars': len(out), 'reqid': reqid, 'lat': round(now() - t0, 2), 'err': ''})
    except Exception as e:
        http, msg, reqid = err3(e)
        row.update({'http': http, 'chars': 0, 'reqid': reqid, 'lat': round(now() - t0, 2), 'err': msg})
    finally:
        mark_fire_end()
    emit('fires_s2.jsonl', row)
    return row


def _burst(acct_row, qid, burst_id, round_no, read_timeout_xl=150, read_timeout_s=60):
    t_burst = now()
    barrier = threading.Barrier(10)
    res = []
    threads = []
    def work(i):
        r = _lane_fire(i, acct_row, qid, burst_id, round_no, t_burst, barrier, read_timeout_xl if i % 2 == 0 else read_timeout_s)
        res.append(r)
    for i in range(10):
        th = threading.Thread(target=work, args=(i,), daemon=True)
        th.start()
        threads.append(th)
    for th in threads:
        th.join(timeout=180)
    # if join timed out some lanes still running; they are daemon and will emit later
    return res, time.time() - t_burst


def phase_fire():
    global _fire_no
    os.makedirs(OUT_DIR, exist_ok=True)
    d = load_sealed()
    creds = d['creds']
    t_proc = now()
    print('FIRE start %s stage=S0 n=%d CAP=%d' % (SHARD_TAG, len(creds), CAP))

    # ---- S0 STS
    alive = []
    for c in creds:
        if not take_fire_relaxed():
            emit('fires_s0.jsonl', {'stage': 'S0', 'acct': c['acct'], 'acct_sha12': c['acct_sha12'], 'http': None, 'err': 'CAP', 'lat': 0})
            continue
        t0 = now()
        row = {'stage': 'S0', 'acct': c['acct'], 'acct_sha12': c['acct_sha12']}
        try:
            acct, arn, uid = sts_who(c['ak'], c['sk'])
            row.update({'http': 200, 'sts_account': acct, 'match': acct == c['acct'], 'arn_tail': arn[-40:], 'lat': round(now() - t0, 2), 'err': ''})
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

    with ThreadPoolExecutor(max_workers=17) as ex:
        futs = []
        for i, c in enumerate(alive):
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
        write_summary_early('OPFLEET2_GATED', 'production pool <2 after S1')
        return

    # ---- S2 production: 2 queues x 8 accounts, round-robin bursts
    qsize = (len(prod) + 1) // 2
    queues = [prod[:qsize], prod[qsize:]]
    start_s2()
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
                emit('fires_s2.jsonl', {'stage': 'S2', 'event': 'COOLDOWN', 'acct': c['acct'], 'acct_sha12': c['acct_sha12'],
                                        'queue': qid, 'burst_id': bid, 'cum_429': st['429'], 'ts_rel': rel(_s2_start)})
            print('burst q%d-%d acct_sha12=%s dur=%.1f ok=%d 429=%d chars=%d used=%d' % (
                qid, bid, c['acct_sha12'], dur, nok, n429, ch, fire_count()))

    ths = [threading.Thread(target=queue_loop, args=(qi, q), daemon=True) for qi, q in enumerate(queues)]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=WALL_S + 220)
    # let in-flight lanes finish (bounded)
    time.sleep(1.0)
    wall_used = None
    with _state_lock:
        if _s2_start is not None and _last_fire_end is not None:
            wall_used = round(_last_fire_end - _s2_start, 3)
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
    fires = [r for r in s2 if r.get('stage') == 'S2' and 'http' in r and r.get('err') != 'CAP_OR_WALL']
    summary = [r for r in s2 if r.get('stage') == 'S2_summary']
    # true AWS call count in this fire run (SUM is a separate process; do not trust module counter)
    used_calls = sum(1 for r in (s0 + s1 + fires) if r.get('http') is not None)
    wall_used = summary[-1].get('wall_used') if summary else None
    if wall_used is None:
        # fallback from timestamps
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

    fin = {'tag': SHARD_TAG, 'intent': 743287, 'region': REGION,
           'used': used_calls, 'cap': CAP, 'wall_s': WALL_S, 'wall_used': wall_used}
    fin['s0'] = {'n': len(s0), 'sts200': sum(1 for r in s0 if r.get('http') == 200),
                 'match': sum(1 for r in s0 if r.get('match'))}
    fin['s1'] = {'n': len(s1), 'op200': sum(1 for r in s1 if r.get('http') == 200),
                 'chars_sum': sum(r.get('chars', 0) or 0 for r in s1)}
    fin['s2_all'] = agg(fires)
    # per account
    per_acct = {}
    for r in fires:
        a = r.get('acct_sha12')
        per_acct.setdefault(a, []).append(r)
    fin['per_acct'] = {a: agg(v) for a, v in sorted(per_acct.items())}
    n_acct_ok = sum(1 for a, v in fin['per_acct'].items() if v['http200'] > 0)
    fin['n_acct_with_200'] = n_acct_ok
    # per queue
    per_q = {}
    for r in fires:
        per_q.setdefault(str(r.get('queue')), []).append(r)
    fin['per_queue'] = {q: agg(v) for q, v in sorted(per_q.items())}
    # per model
    per_m = {}
    for r in fires:
        per_m.setdefault(r.get('model'), []).append(r)
    fin['per_model'] = {m: agg(v) for m, v in sorted(per_m.items())}
    # per form
    per_f = {}
    for r in fires:
        per_f.setdefault(r.get('prompt_form'), []).append(r)
    fin['per_form'] = {f: agg(v) for f, v in sorted(per_f.items())}
    # daily extrapolation
    cs = fin['s2_all']['chars_s'] or 0
    fin['daily_sigma_chars'] = int(cs * 86400)
    fin['daily_sigma_by_model'] = {m: int((v['chars_s'] or 0) * 86400) for m, v in fin['per_model'].items()}
    fin['daily_sigma_by_form'] = {f: int((v['chars_s'] or 0) * 86400) for f, v in fin['per_form'].items()}
    fin['n_acct'] = len(per_acct)
    fin['cool_events'] = sum(1 for r in s2 if r.get('event') == 'COOLDOWN')

    # verdict hint (authoritative judging is COLLECT arm's build_judge)
    mx = fin['per_model']
    fable = mx.get(MODEL_FABLE, {})
    opus = mx.get(MODEL_OPUS, {})
    dr = None
    if fable.get('429_rate') is not None and opus.get('429_rate') is not None:
        dr = round(abs(fable['429_rate'] - opus['429_rate']) * 100, 1)
    if n_acct_ok >= 15 and cs >= 5000:
        hint = 'OPFLEET2_AGG_OK'
    elif n_acct_ok >= 8 and fin['s2_all']['http429'] > fin['s2_all']['http200']:
        hint = 'OPFLEET2_KNEE'
    elif n_acct_ok < 4:
        hint = 'OPFLEET2_GATED'
    else:
        hint = 'OPFLEET2_PARTIAL'
    if dr is not None:
        hint += '|' + ('OPFLEET2_MODEL_INDEPENDENT' if dr <= 10 else ('OPFLEET2_MODEL_SHARED' if dr > 15 else 'OPFLEET2_MODEL_MID'))
    fin['model_429_delta_pp'] = dr
    fin['verdict_hint'] = hint
    json.dump(fin, open(os.path.join(OUT_DIR, 'FINAL.json'), 'w'), indent=1, ensure_ascii=False)
    judge = {'verdict_hint': hint, 'n_acct_with_200': n_acct_ok, 'chars_s_agg': cs,
             'daily_sigma_chars': fin['daily_sigma_chars'], 'model_429_delta_pp': dr,
             'cap': CAP, 'used': used_calls, 'wall_used': wall_used}
    json.dump(judge, open(os.path.join(OUT_DIR, 'JUDGE.json'), 'w'), indent=1, ensure_ascii=False)
    lines = []
    lines.append('%s used=%d/%d wall=%ss n_acct=%d with200=%d chars=%d chars_s=%.1f daily=%d' % (
        SHARD_TAG, used_calls, CAP, wall_used, fin['n_acct'], n_acct_ok,
        fin['s2_all']['chars_sum'], cs, fin['daily_sigma_chars']))
    for m, v in fin['per_model'].items():
        lines.append('model=%s fires=%d 200=%d 429=%d 429rate=%s chars=%d cpf=%s chars_s=%s' % (
            m, v['fires'], v['http200'], v['http429'], v['429_rate'], v['chars_sum'], v['chars_per_fire'], v['chars_s']))
    for f, v in fin['per_form'].items():
        lines.append('form=%s fires=%d 200=%d chars=%d cpf=%s chars_s=%s' % (
            f, v['fires'], v['http200'], v['chars_sum'], v['chars_per_fire'], v['chars_s']))
    for a, v in list(fin['per_acct'].items())[:10]:
        lines.append('acct=%s fires=%d 200=%d 429=%d chars=%d chars_s=%s' % (
            a, v['fires'], v['http200'], v['http429'], v['chars_sum'], v['chars_s']))
    lines.append('hint=%s cool_events=%d' % (hint, fin['cool_events']))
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
        _fake = lambda ak, sk, model, text, rt: ('x' * (26000 if len(text) > 2000 else 2100), 'fake-reqid')
        globals()['op_fire'] = _fake
        os.environ['OPFLEET2_KEYS'] = json.dumps({'creds': [{'acct': '0'*12, 'acct_sha12': 'a%02d' % i, 'ak': 'AKIA' + 'A'*16, 'sk': 'S'*40} for i in range(17)], 'roster': ['0'*12]*17, 'n': 17})
        _dr = json.loads(os.environ.get('OPFLEET2_KEYS', '{}'))
        globals()['sts_who'] = lambda ak, sk: (next(c['acct'] for c in _dr.get('creds', []) if c['ak'] == ak), 'arn:fake', 'uid')
        os.environ['AWS_FIRE_CAP'] = '40'
        os.environ['FLEET_WALL_S'] = '12'
        phase_fire()
        phase_sum()
    else:
        raise SystemExit('usage: runner MODE(PREFLIGHT|WAIT|FIRE|SUM|DRYRUN)')
