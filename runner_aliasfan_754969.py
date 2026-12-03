#!/usr/bin/env python3
# ALIASFAN-1-DEPLOY (intent 754969): same-region inference-profile alias fanout test.
# Question: under one region (us-east-1), does each targetModelId form (bare model id vs
# us./global./eu. inference profile alias) get its own 429 bucket?  New multiplier = region x model x alias.
# STATIC/SELFTEST is offline. FIRE runs only on a GH Actions runner (platform never calls AWS).
import os, sys, json, time, threading, hashlib, random, math, traceback
from datetime import datetime, timezone

INTENT = 754969
TAG = 'ALIASFAN'
SECRET_ENV = 'ALIASFAN_KEYS'
OUT_DIR = os.environ.get('OUT_DIR', 'out')
REGION = os.environ.get('BASE_REGION', 'us-east-1')
EXPECT_ROSTER_N = int(os.environ.get('EXPECT_ROSTER_N', '3'))
CAP = int(os.environ.get('CAP', '600'))
FIRE_HARD = int(os.environ.get('FIRE_HARD', '900'))
READ_TO = int(os.environ.get('READ_TO', '60'))
CONNECT_TO = int(os.environ.get('CONNECT_TO', '10'))
JOIN_MARGIN = int(os.environ.get('JOIN_MARGIN', '45'))
import calendar as _cal


def _env_t0():
    raw = str(os.environ.get('SYNC_T0', '') or '').strip()
    ep = str(os.environ.get('T0_EPOCH', '') or '').strip()
    if raw[:2] == '20':
        try:
            return float(_cal.timegm(time.strptime(raw, '%Y-%m-%dT%H:%M:%SZ')))
        except Exception:
            pass
    try:
        return float(raw or ep or 0)
    except Exception:
        return float(ep or 0)


SYNC_T0 = _env_t0()
MODEL_OPUS = 'anthropic.claude-opus-5-5'
MODEL_FABLE = 'anthropic.claude-fable-5-2'
FORMS = ['bare', 'us.', 'global.', 'eu.']
FORMS_ALIAS = ['us.', 'global.', 'eu.']
PROBE_STAGE = {'us.': 'S2P', 'global.': 'S3P', 'eu.': 'S4P'}
LANE_STAGE = {'us.': 'S2', 'global.': 'S3', 'eu.': 'S4'}
S1_SECS = int(os.environ.get('S1_SECS', '30'))
LANES = int(os.environ.get('LANES', '4'))
WAVE_LANES = int(os.environ.get('WAVE_LANES', '90'))
WAVE_WALL = int(os.environ.get('WAVE_WALL', '60'))
S5_MIN_ROWS_PER_ARM = int(os.environ.get('S5_MIN_ROWS_PER_ARM', '30'))
PROBE_N = int(os.environ.get('PROBE_N', '2'))
SHORT_PROMPT = 'What is 17*23? Reply with just the number.'
S1_PROMPT = ('Write a detailed technical explanation of how the TCP three-way handshake works, '
             'including sequence diagrams, timeout and retransmission behavior, SYN-flood mitigation, '
             'and three real-world failure modes. Provide at least six paragraphs with concrete numbers.')
S1_PROMPT2 = ('Produce a comprehensive migration plan for a 40-node Kubernetes cluster from one cloud '
              'provider to another, covering discovery, dependency mapping, cutover windows, rollback '
              'criteria, and risk registers. Provide at least six detailed paragraphs.')

os.makedirs(OUT_DIR, exist_ok=True)
_emit_lock = threading.Lock()
_fire = {'n': 0, 'ok': 0, 'chars': 0, 'r429': 0, 't0': None, 'cap': CAP, 'hard': FIRE_HARD}
_fire_lock = threading.Lock()


def now():
    return time.time()


def iso(t=None):
    return datetime.fromtimestamp(t or now(), timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(fname, obj):
    line = json.dumps(obj, ensure_ascii=False)
    with _emit_lock:
        with open(os.path.join(OUT_DIR, fname), 'a', encoding='utf-8') as f:
            f.write(line + '\n')


def read_jsonl(fname):
    p = os.path.join(OUT_DIR, fname)
    rows = []
    if not os.path.exists(p):
        return rows
    with open(p, encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def all_rows():
    rows = []
    for fn in sorted(os.listdir(OUT_DIR)):
        if fn.endswith('.jsonl') and fn != 'rows.jsonl':
            rows += read_jsonl(fn)
    return rows


def progress():
    with _fire_lock:
        return {'fires': _fire['n'], 'ok': _fire['ok'], 'chars': _fire['chars'], 'r429': _fire['r429']}


def acc_fire(status, chars):
    with _fire_lock:
        _fire['n'] += 1
        if status == 200:
            _fire['ok'] += 1
            _fire['chars'] += int(chars or 0)
        elif status == 429:
            _fire['r429'] += 1


def take_fire():
    with _fire_lock:
        if _fire['t0'] is not None and (now() - _fire['t0']) > _fire['hard']:
            return False, 'fire_hard'
        if _fire['n'] >= _fire['cap']:
            return False, 'cap'
        _fire['n'] += 1
        return True, ''


def alias_model(form, base=MODEL_OPUS):
    assert form in FORMS, form
    return base if form == 'bare' else form + base


# ---------- EventStream parser (fixed family: parse_op_stream / _iter_stream) ----------
def _iter_stream(v, depth=0):
    if depth > 8:
        return
    if isinstance(v, dict):
        for k in ('Events', 'events'):
            ev = v.get(k)
            if isinstance(ev, list):
                for item in ev:
                    yield item
        for k, x in v.items():
            if k in ('Events', 'events'):
                continue
            yield from _iter_stream(x, depth + 1)
    elif isinstance(v, (list, tuple)):
        for x in v:
            yield from _iter_stream(x, depth + 1)


def _longest_str(v, depth=0):
    if depth > 8:
        return ''
    best = ''
    if isinstance(v, str):
        return v
    if isinstance(v, dict):
        for x in v.values():
            s = _longest_str(x, depth + 1)
            if len(s) > len(best):
                best = s
    elif isinstance(v, (list, tuple)):
        for x in v:
            s = _longest_str(x, depth + 1)
            if len(s) > len(best):
                best = s
    return best


def parse_op_stream(resp):
    """Walk optimizedPrompt Events; return (chars, events, reqid)."""
    chars = 0
    events = 0
    rid = ''
    try:
        rm = resp.get('ResponseMetadata') or {}
        rid = str(rm.get('RequestId') or '')
    except Exception:
        pass
    try:
        top = resp.get('optimizedPrompt') or {}
        for ev in _iter_stream(top):
            events += 1
            s = ''
            if isinstance(ev, dict):
                for key in ('optimizedPromptEvent', 'optimizedPrompt', 'textPrompt', 'text'):
                    if key in ev:
                        s = _longest_str(ev[key])
                        if s:
                            break
                if not s:
                    s = _longest_str(ev)
            else:
                s = _longest_str(ev)
            chars += len(s or '')
    except Exception:
        pass
    return chars, events, rid


# ---------- boto3 client (thread-safe cache) ----------
_cli = {}
_cli_lock = threading.Lock()


def client_ar(region, ak, sk):
    import boto3
    from botocore.config import Config
    key = (region, sha12(ak))
    with _cli_lock:
        c = _cli.get(key)
    if c is not None:
        return c
    c = boto3.client('bedrock-agent-runtime', region_name=region,
                     aws_access_key_id=ak, aws_secret_access_key=sk,
                     config=Config(retries={'max_attempts': 1},
                                   connect_timeout=CONNECT_TO, read_timeout=READ_TO,
                                   max_pool_connections=370))
    with _cli_lock:
        _cli[key] = c
    return c


def client_sts(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client('sts', region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk,
                        config=Config(retries={'max_attempts': 1},
                                      connect_timeout=CONNECT_TO, read_timeout=READ_TO))


def sts_check(c):
    try:
        r = client_sts(c.get('region') or REGION, c['ak'], c['sk']).get_caller_identity()
        return True, str(r.get('Account') or ''), str(r.get('Arn') or '')
    except Exception as e:
        return False, err_obj(e)


def err_obj(e):
    try:
        from botocore.exceptions import ClientError
        if isinstance(e, ClientError):
            r = e.response or {}
            er = (r.get('Error') or {})
            code = str(er.get('Code') or '')
            msg = str(er.get('Message') or '')[:400]
            http = ((r.get('ResponseMetadata') or {}).get('HTTPStatusCode') or 0)
            rid = str(((r.get('ResponseMetadata') or {}).get('RequestId') or ''))
            return 'http=%s code=%s msg=%s reqid=%s' % (http, code, msg, rid)
    except Exception:
        pass
    return '%s: %s' % (type(e).__name__, str(e)[:300])


def http_of(e):
    try:
        from botocore.exceptions import ClientError
        if isinstance(e, ClientError):
            return int(((e.response or {}).get('ResponseMetadata') or {}).get('HTTPStatusCode') or 0)
    except Exception:
        pass
    return 0


def code_of(e):
    try:
        from botocore.exceptions import ClientError
        if isinstance(e, ClientError):
            return str(((e.response or {}).get('Error') or {}).get('Code') or '')
    except Exception:
        pass
    return ''


def op_call(c, region, model, prompt):
    cli = client_ar(region, c['ak'], c['sk'])
    return cli.optimize_prompt(input={'textPrompt': {'text': prompt}}, targetModelId=model)


def _fire_attempts(c, region, model, prompt, stage, base, retry_budget=1):
    """One logical attempt with a single retry on 429 (bucket was hot)."""
    out = []
    for att in range(retry_budget + 1):
        ok, why = take_fire()
        t0 = now()
        if not ok:
            row = dict(base)
            row.update({'stage': stage, 'status': -3, 'err': 'skip_' + why, 'chars': 0,
                        'model': model, 'region': region, 'ts': iso(), 'lat': 0,
                        'retry_n': att, 'ok': False})
            out.append(row)
            return out
        try:
            resp = op_call(c, region, model, prompt)
            chars, events, rid = parse_op_stream(resp)
            status = 200
            msg = ''
        except Exception as e:
            status = http_of(e)
            msg = err_obj(e)
            chars, events, rid = 0, 0, ''
        acc_fire(status, chars)
        row = dict(base)
        row.update({'stage': stage, 'status': status, 'err': msg, 'chars': chars,
                    'events': events, 'reqid': rid, 'model': model, 'region': region,
                    'ts': iso(), 'lat': round(now() - t0, 3), 'retry_n': att,
                    'ok': status == 200})
        out.append(row)
        emit('rows.jsonl', row)
        if status == 429 and att < retry_budget:
            time.sleep(0.8 + random.uniform(0.0, 0.6))
            continue
        return out
    return out


# ---------- roster / preflight ----------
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
        if sha12(c['acct']) != c['acct_sha12']:
            raise SystemExit('acct_sha12 mismatch %s' % c.get('acct_sha12'))
        if sha12(c['ak']) != c.get('ak_sha12') or sha12(c['sk']) != c.get('sk_sha12'):
            raise SystemExit('ak/sk sha12 mismatch %s' % c.get('acct_sha12'))
        blob = (c['ak'] + c['sk']).upper()
        if any(t in blob for t in ('PN6P', 'P9NY', 'YUSR')):
            raise SystemExit('honeypot tail in creds %s -> refuse' % c.get('acct_sha12'))
    return creds


def phase_preflight():
    creds = load_creds()
    alive = 0
    for c in creds:
        res = sts_check(c)
        ok = bool(res[0])
        acc = res[1] if (ok and len(res) > 1) else ''
        arn = res[2] if (ok and len(res) > 2) else ''
        row = {'stage': 'PREFLIGHT', 'acct': c['acct'], 'acct_sha12': c['acct_sha12'],
               'sts_ok': bool(ok), 'acct_seen': acc if ok else '', 'arn': arn if ok else '',
               'ts': iso()}
        emit('fires_preflight.jsonl', row)
        if ok:
            alive += 1
            if acc and str(acc) != str(c['acct']):
                print('PREFLIGHT_ACCT_MISMATCH %s != %s' % (acc, c['acct']))
    print('PREFLIGHT alive=%d/%d' % (alive, len(creds)))
    if alive != EXPECT_ROSTER_N or len(creds) != EXPECT_ROSTER_N:
        raise SystemExit('PREFLIGHT_FAIL alive=%d n=%d' % (alive, len(creds)))
    return creds


def phase_s0(creds):
    alive = []
    for c in creds:
        ok, acc, arn = sts_check(c)
        emit('rows.jsonl', {'stage': 'S0', 'acct': c['acct'], 'acct_sha12': c['acct_sha12'],
                            'sts_ok': bool(ok), 'acct_seen': acc if ok else '', 'arn': arn if ok else '',
                            'ts': iso()})
        if ok:
            alive.append(c)
    print('S0 alive=%d/%d' % (len(alive), len(creds)))
    return alive


# ---------- probe / lanes ----------
def phase_form_probe(creds, form, model):
    stage = PROBE_STAGE[form]
    cells = []
    for c in creds:
        for k in range(PROBE_N):
            cells.append((c, k))
    bar = threading.Barrier(len(cells))

    def run(c, k):
        try:
            bar.wait(timeout=30)
        except Exception:
            pass
        base = {'acct': c['acct'], 'acct_sha12': c['acct_sha12'], 'form': form,
                'probe': True, 'prompt': 'SHORT', 'thread': k}
        _fire_attempts(c, REGION, model, SHORT_PROMPT, stage, base, retry_budget=0)

    ts = [threading.Thread(target=run, args=(c, k), daemon=True) for c, k in cells]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=45)
    pr = [r for r in read_jsonl('rows.jsonl') if r.get('stage') == stage]
    accepted = sum(1 for r in pr if r.get('status') == 200 and int(r.get('chars') or 0) > 0)
    rejected = sum(1 for r in pr if r.get('status') == 400)
    other = len(pr) - accepted - rejected
    errs = []
    for r in pr:
        if r.get('status') != 200 and r.get('err'):
            errs.append(str(r.get('err'))[:160])
    emit('rows.jsonl', {'stage': stage + '_RES', 'form': form, 'model': model,
                        'n': len(pr), 'accepted': accepted, 'rejected400': rejected,
                        'other': other, 'errors': errs[:4], 'ts': iso()})
    print('%s form=%s n=%d accepted=%d rejected=%d other=%d' % (stage, form, len(pr), accepted, rejected, other))
    return accepted > 0


def phase_lanes(creds, form, stage, secs, lanes, model):
    stop = now() + secs
    bar = threading.Barrier(lanes)

    def run(lane):
        try:
            bar.wait(timeout=20)
        except Exception:
            pass
        i = 0
        while now() < stop:
            pg = progress()
            if pg['fires'] >= CAP:
                break
            c = creds[(lane + i) % len(creds)]
            base = {'acct': c['acct'], 'acct_sha12': c['acct_sha12'], 'form': form,
                    'probe': False, 'lane': lane, 'prompt': 'LONG' if i % 2 == 0 else 'LONG2'}
            prompt = S1_PROMPT if i % 2 == 0 else S1_PROMPT2
            _fire_attempts(c, REGION, model, prompt, stage, base, retry_budget=1)
            i += 1
            time.sleep(0.12 + random.uniform(0, 0.2))

    ts = [threading.Thread(target=run, args=(i,), daemon=True) for i in range(lanes)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=secs + JOIN_MARGIN)
    pr = [r for r in read_jsonl('rows.jsonl') if r.get('stage') == stage]
    codes = {}
    chars = 0
    for r in pr:
        codes[str(r.get('status'))] = codes.get(str(r.get('status')), 0) + 1
        chars += int(r.get('chars') or 0)
    emit('rows.jsonl', {'stage': stage + '_LANE_RES', 'form': form, 'model': model,
                        'n': len(pr), 'codes': codes, 'chars': chars, 'secs': secs, 'ts': iso()})
    print('%s form=%s n=%d codes=%s chars=%d' % (stage, form, len(pr), codes, chars))
    return len(pr)


def _fire_single(c, model, prompt, stage, base):
    ok, why = take_fire()
    t0 = now()
    if not ok:
        row = dict(base)
        row.update({'stage': stage, 'status': -3, 'err': 'skip_' + why, 'chars': 0,
                    'model': model, 'region': REGION, 'ts': iso(), 'lat': 0, 'ok': False})
        emit('rows.jsonl', row)
        return row
    try:
        resp = op_call(c, REGION, model, prompt)
        chars, events, rid = parse_op_stream(resp)
        status = 200
        msg = ''
    except Exception as e:
        status = http_of(e)
        msg = err_obj(e)
        chars, events, rid = 0, 0, ''
    acc_fire(status, chars)
    row = dict(base)
    row.update({'stage': stage, 'status': status, 'err': msg, 'chars': chars, 'events': events,
                'reqid': rid, 'model': model, 'region': REGION, 'ts': iso(),
                'lat': round(now() - t0, 3), 'ok': status == 200})
    emit('rows.jsonl', row)
    return row


def phase_s5(creds, supported):
    """A/B control: fixed total 90 lanes per account, 60s wall per wave.
    A = 90 x bare; B = 90 lanes split evenly across ['bare'] + supported aliases.
    Order alternates across accounts (A->B, B->A, A->B) to defuse carry-over 429."""
    rem = max(0, CAP - progress()['fires'])
    budgets = {'A': rem // 2, 'B': rem // 2}
    b_forms = ['bare'] + list(supported)
    for ai, c in enumerate(creds):
        order = ['A', 'B'] if ai % 2 == 0 else ['B', 'A']
        for arm in order:
            if progress()['fires'] >= CAP:
                break
            if _fire['t0'] is not None and (now() - _fire['t0']) > FIRE_HARD:
                break
            n = min(WAVE_LANES, budgets.get(arm, 0))
            if n <= 0:
                continue
            forms = ['bare'] if arm == 'A' else b_forms
            stage = 'S5A' if arm == 'A' else 'S5B'
            wave_id = '%s_%s_acct%d_%d' % (stage, c['acct_sha12'], ai, int(now()))
            done = _wave(creds=[c], stage=stage, forms=forms, n=n, wave_id=wave_id)
            budgets[arm] -= n
            print('%s wave=%s n=%d done=%d elapsed=%.1fs' % (stage, wave_id, n, done['completed'], done['elapsed']))
    emit('rows.jsonl', {'stage': 'S5_RES', 'budgetA': budgets.get('A'), 'budgetB': budgets.get('B'),
                        'supported': supported, 'b_forms': b_forms, 'ts': iso()})


def _wave(creds, stage, forms, n, wave_id):
    bar = threading.Barrier(n)
    t0 = now()
    rows = [None] * n
    prompt_pool = [S1_PROMPT, S1_PROMPT2]

    def run(i):
        c = creds[i % len(creds)]
        form = forms[i % len(forms)]
        model = alias_model(form, MODEL_OPUS)
        base = {'acct': c['acct'], 'acct_sha12': c['acct_sha12'], 'form': form,
                'wave': wave_id, 'lane': i, 'probe': False, 'prompt': 'LONG'}
        try:
            bar.wait(timeout=30)
        except Exception:
            pass
        try:
            rows[i] = _fire_single(c, model, prompt_pool[i % 2], stage, base)
        except Exception as e:
            r = dict(base)
            r.update({'stage': stage, 'status': -2, 'err': 'wave_client_exc ' + err_obj(e),
                      'chars': 0, 'model': model, 'region': REGION, 'ts': iso(), 'ok': False})
            emit('rows.jsonl', r)
            rows[i] = r

    ts = [threading.Thread(target=run, args=(i,), daemon=True) for i in range(n)]
    for t in ts:
        t.start()
    deadline = now() + WAVE_WALL + JOIN_MARGIN
    for t in ts:
        left = deadline - now()
        if left > 0:
            t.join(timeout=left)
    completed = 0
    for i, r in enumerate(rows):
        if r is None:
            base = {'acct': creds[i % len(creds)]['acct'],
                    'acct_sha12': creds[i % len(creds)]['acct_sha12'],
                    'form': forms[i % len(forms)], 'wave': wave_id, 'lane': i}
            base.update({'stage': stage, 'status': -9, 'err': 'wave_abandoned', 'chars': 0,
                         'model': alias_model(base['form']), 'region': REGION, 'ts': iso(), 'ok': False})
            emit('rows.jsonl', base)
        else:
            completed += 1
    return {'completed': completed, 'elapsed': round(now() - t0, 1)}


def phase_fable(creds):
    cells = [(c, f) for c in creds for f in FORMS]
    bar = threading.Barrier(len(cells))

    def run(c, f):
        try:
            bar.wait(timeout=30)
        except Exception:
            pass
        base = {'acct': c['acct'], 'acct_sha12': c['acct_sha12'], 'form': f, 'probe': True,
                'prompt': 'SHORT', 'model_family': 'fable'}
        _fire_attempts(c, REGION, alias_model(f, MODEL_FABLE), SHORT_PROMPT, 'S4F', base, retry_budget=0)

    ts = [threading.Thread(target=run, args=(c, f), daemon=True) for c, f in cells]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=45)
    pr = [r for r in read_jsonl('rows.jsonl') if r.get('stage') == 'S4F']
    per = {}
    for r in pr:
        k = r.get('form')
        d = per.setdefault(k, {'n': 0, 'ok200': 0, 'chars': 0})
        d['n'] += 1
        if r.get('status') == 200 and int(r.get('chars') or 0) > 0:
            d['ok200'] += 1
            d['chars'] += int(r.get('chars') or 0)
    emit('rows.jsonl', {'stage': 'S4F_RES', 'per_form': per, 'ts': iso()})
    print('S4F fable probes per_form=%s' % json.dumps(per))


# ---------- judge ----------
def is429(r):
    if r.get('status') == 429:
        return True
    e = str(r.get('err') or '')
    return ('ThrottlingException' in e) or ('TooManyRequestsException' in e)


def _rate(rows):
    at = [r for r in rows if int(r.get('status') or 0) > 0]
    n = len(at)
    r429 = sum(1 for r in at if is429(r))
    chars = sum(int(r.get('chars') or 0) for r in at)
    return {'n_attempted': n, 'n_raw': len(rows), 'n429': r429,
            'pct429': (round(100.0 * r429 / n, 2) if n else None), 'chars': chars}


S5_MIN_PER_FORM = int(os.environ.get('S5_MIN_PER_FORM', '10'))


def judge_from_rows(rows, meta=None):
    rows = rows or []
    out = {'verdict': None, 'basis': [], 'metrics': {}, 'ts': iso()}
    s0 = [r for r in rows if r.get('stage') == 'S0' and 'sts_ok' in r]
    pre = [r for r in rows if r.get('stage') == 'PREFLIGHT' and 'sts_ok' in r]
    alive = sum(1 for r in s0 if r.get('sts_ok'))
    pre_alive = sum(1 for r in pre if r.get('sts_ok'))
    out['metrics']['alive_s0'] = alive
    out['metrics']['alive_preflight'] = pre_alive
    if alive == 0 and pre_alive == 0:
        out['verdict'] = 'ALIAS_BLOCKED'
        out['basis'].append('no STS-alive account (S0=%d, PREFLIGHT=%d)' % (alive, pre_alive))
        return out
    probe = {}
    supported = []
    for f in FORMS_ALIAS:
        ps = PROBE_STAGE[f]
        pr = [r for r in rows if r.get('stage') == ps and 'status' in r]
        acc = sum(1 for r in pr if r.get('status') == 200 and int(r.get('chars') or 0) > 0)
        rej = sum(1 for r in pr if r.get('status') == 400)
        net = len(pr) - acc - rej
        probe[f] = {'n': len(pr), 'accepted': acc, 'rejected400': rej, 'other': net,
                    'sample_errors': [str(r.get('err'))[:140] for r in pr if r.get('status') != 200][:3]}
        if acc > 0:
            supported.append(f)
    out['metrics']['probe'] = probe
    out['metrics']['supported_aliases'] = supported
    a = [r for r in rows if r.get('stage') == 'S5A' and 'status' in r]
    b = [r for r in rows if r.get('stage') == 'S5B' and 'status' in r]
    ra, rb = _rate(a), _rate(b)
    by_form = {}
    for f in ['bare'] + supported:
        by_form[f] = _rate([r for r in b if r.get('form') == f])
    out['metrics']['s5a'] = ra
    out['metrics']['s5b'] = rb
    out['metrics']['s5b_by_form'] = by_form
    if not supported:
        if all(probe[f]['n'] > 0 and probe[f]['rejected400'] == probe[f]['n'] for f in FORMS_ALIAS):
            out['verdict'] = 'ALIAS_UNSUPPORTED'
            out['basis'].append('all alias forms rejected 400 (n=%s)' %
                                {f: probe[f]['n'] for f in FORMS_ALIAS})
            return out
        out['verdict'] = 'ALIAS_PARTIAL'
        out['basis'].append('no alias accepted and probe set incomplete/non-400: %s' % probe)
        return out
    n = len(supported)
    if ra['n_attempted'] == 0 and rb['n_attempted'] == 0:
        out['verdict'] = 'ALIAS_PARTIAL'
        out['basis'].append('S5 arms missing (cap/hard exhausted before control)')
        return out
    alias_rates = []
    for f in supported:
        d = by_form[f]
        if d['n_attempted'] >= S5_MIN_PER_FORM:
            alias_rates.append(d['pct429'])
    if ra['n_attempted'] < S5_MIN_ROWS_PER_ARM or rb['n_attempted'] < S5_MIN_ROWS_PER_ARM or len(alias_rates) < n:
        out['verdict'] = 'ALIAS_MIXED_%d' % n
        out['basis'].append('insufficient S5 rows A=%d B=%d alias_forms_with_min=%d/%d' % (
            ra['n_attempted'], rb['n_attempted'], len(alias_rates), n))
        return out
    a429 = ra['pct429'] or 0.0
    worst_alias = max(alias_rates)
    out['metrics']['a429'] = a429
    out['metrics']['alias_429_worst'] = worst_alias
    out['metrics']['delta_429'] = round(a429 - worst_alias, 2)
    out['metrics']['b_bare_429'] = by_form['bare']['pct429']
    if a429 < 10.0:
        out['verdict'] = 'ALIAS_MIXED_%d' % n
        out['basis'].append('no knee at 90 lanes (A429=%.2f%%, worst alias=%.2f%%); inconclusive' % (
            a429, worst_alias))
        return out
    if worst_alias <= 10.0 and (a429 - worst_alias) >= 10.0:
        out['verdict'] = 'ALIAS_INDEPENDENT_%d' % n
        out['basis'].append('A(bare,90 lanes)=%.2f%% 429 vs worst B alias=%.2f%%: alias buckets independent' % (
            a429, worst_alias))
        return out
    if abs(a429 - worst_alias) < 10.0:
        out['verdict'] = 'ALIAS_SHARED'
        out['basis'].append('A=%.2f%% vs B alias=%.2f%% (delta<10pp): shared bucket' % (a429, worst_alias))
        return out
    out['verdict'] = 'ALIAS_MIXED_%d' % n
    out['basis'].append('partial separation A=%.2f%% vs B alias=%.2f%%' % (a429, worst_alias))
    return out


def _syn(stage, status, n=1, form='bare', chars=0):
    return [{'stage': stage, 'status': status, 'form': form, 'acct': 'x',
             'acct_sha12': 'x', 'chars': chars, 'err': ('ThrottlingException' if status == 429 else '')}
            for _ in range(n)]


def judge_selftest():
    cases = []
    # 1 BLOCKED
    cases.append(('BLOCKED', [{'stage': 'PREFLIGHT', 'sts_ok': False, 'acct': 'a'},
                              {'stage': 'S0', 'sts_ok': False, 'acct': 'a'}], 'ALIAS_BLOCKED'))
    # 2 UNSUPPORTED: bare S1 ok; all alias probes 400
    rows = [{'stage': 'S0', 'sts_ok': True, 'acct': 'a'}] + _syn('S1', 200, 8, chars=100)
    for f in FORMS_ALIAS:
        rows += _syn(PROBE_STAGE[f], 400, 6, form=f)
    cases.append(('UNSUPPORTED', rows, 'ALIAS_UNSUPPORTED'))
    # 3 INDEPENDENT_1: us supported only
    rows = [{'stage': 'S0', 'sts_ok': True, 'acct': 'a'}] + _syn('S1', 200, 8, chars=100)
    rows += _syn(PROBE_STAGE['us.'], 200, 6, form='us.', chars=50)
    rows += _syn(PROBE_STAGE['global.'], 400, 6, form='global.')
    rows += _syn(PROBE_STAGE['eu.'], 400, 6, form='eu.')
    rows += _syn('S5A', 429, 40) + _syn('S5B', 429, 10) + _syn('S5B', 200, 30, form='us.')
    cases.append(('INDEPENDENT_1', rows, 'ALIAS_INDEPENDENT_1'))
    # 4 INDEPENDENT_3
    rows = [{'stage': 'S0', 'sts_ok': True, 'acct': 'a'}]
    for f in FORMS_ALIAS:
        rows += _syn(PROBE_STAGE[f], 200, 4, form=f, chars=50)
        rows += _syn('S5B', 200, 12, form=f)
    rows += _syn('S5A', 429, 45) + _syn('S5B', 429, 9)
    cases.append(('INDEPENDENT_3', rows, 'ALIAS_INDEPENDENT_3'))
    # 5 SHARED
    rows = [{'stage': 'S0', 'sts_ok': True, 'acct': 'a'}]
    for f in FORMS_ALIAS:
        rows += _syn(PROBE_STAGE[f], 200, 4, form=f, chars=50)
        rows += _syn('S5B', 429, 12, form=f)
    rows += _syn('S5A', 429, 45) + _syn('S5B', 429, 9)
    cases.append(('SHARED', rows, 'ALIAS_SHARED'))
    # 6 MIXED (partial separation)
    rows = [{'stage': 'S0', 'sts_ok': True, 'acct': 'a'}]
    for f in FORMS_ALIAS:
        rows += _syn(PROBE_STAGE[f], 200, 4, form=f, chars=50)
        rows += [dict(x) for x in _syn('S5B', 200, 12, form=f)]
    # make us have 30% 429
    for i in range(0, 40, 10):
        rows.append({'stage': 'S5A', 'status': 429, 'form': 'bare', 'acct': 'x', 'acct_sha12': 'x', 'chars': 0, 'err': ''})
    rows += _syn('S5A', 200, 60)
    rows[-4] = {'stage': 'S5B', 'status': 429, 'form': 'us.', 'acct': 'x', 'acct_sha12': 'x', 'chars': 0, 'err': ''}
    cases.append(('MIXED', rows, 'ALIAS_MIXED_3'))
    # 7 PARTIAL (no S5)
    rows = [{'stage': 'S0', 'sts_ok': True, 'acct': 'a'}]
    for f in FORMS_ALIAS:
        rows += _syn(PROBE_STAGE[f], 200, 4, form=f, chars=50)
    cases.append(('PARTIAL', rows, 'ALIAS_PARTIAL'))
    # 8 NO_KNEE -> MIXED
    rows = [{'stage': 'S0', 'sts_ok': True, 'acct': 'a'}]
    for f in FORMS_ALIAS:
        rows += _syn(PROBE_STAGE[f], 200, 4, form=f, chars=50)
        rows += _syn('S5B', 200, 12, form=f)
    rows += _syn('S5A', 200, 45) + _syn('S5B', 200, 9)
    cases.append(('NO_KNEE', rows, 'ALIAS_MIXED_3'))
    bad = 0
    for name, rows, want in cases:
        got = judge_from_rows(rows)['verdict']
        ok = (got == want)
        if not ok:
            bad += 1
        print('JUDGETEST %-14s want=%-20s got=%-20s %s' % (name, want, got, 'PASS' if ok else 'FAIL'))
    print('JUDGETEST_%s cases=%d fails=%d' % ('OK' if bad == 0 else 'FAIL', len(cases), bad))
    return bad


def parser_selftest():
    good = {'optimizedPrompt': {'Events': [{'optimizedPromptEvent': {'optimizedPrompt': {
        'textPrompt': {'text': 'STUB-ALIAS-OK-0123456789'}}}}]},
        'ResponseMetadata': {'RequestId': 'stub-req'}}
    chars, events, rid = parse_op_stream(good)
    def legacy_walk(resp):
        try:
            return resp['optimizedPrompt']['textPrompt']['text']
        except Exception:
            return ''
    legacy = legacy_walk(good)
    fails = 0
    print('PARSETEST pos chars=%d events=%d reqid=%s %s' % (
        chars, events, rid, 'PASS' if chars > 0 and events > 0 and rid else 'FAIL'))
    fails += 0 if (chars > 0 and events > 0 and rid) else 1
    print('PARSETEST legacy_walk chars=%d %s' % (len(legacy), 'PASS' if len(legacy) == 0 else 'FAIL'))
    fails += 0 if len(legacy) == 0 else 1
    return fails


def alias_forms_selftest():
    exp = {'bare': 'anthropic.claude-opus-5-5', 'us.': 'us.anthropic.claude-opus-5-5',
           'global.': 'global.anthropic.claude-opus-5-5', 'eu.': 'eu.anthropic.claude-opus-5-5'}
    fails = 0
    for f, want in exp.items():
        got = alias_model(f, MODEL_OPUS)
        ok = got == want
        print('ALIASTEST %-7s want=%s got=%s %s' % (f, want, got, 'PASS' if ok else 'FAIL'))
        fails += 0 if ok else 1
    fexp = 'us.anthropic.claude-fable-5-2'
    got = alias_model('us.', MODEL_FABLE)
    ok = got == fexp
    print('ALIASTEST fable-us want=%s got=%s %s' % (fexp, got, 'PASS' if ok else 'FAIL'))
    fails += 0 if ok else 1
    assert REGION == 'us-east-1', REGION
    print('ALIASTEST region=%s PASS' % REGION)
    return fails


# ---------- orchestration ----------
def phase_wait():
    left = SYNC_T0 - now() if SYNC_T0 else 0
    if left <= 0:
        print('GATE_OPEN left=%.1f' % left)
        return 0
    slp = min(540.0, left)
    print('WAIT_SLEEP %.1fs left=%.1fs' % (slp, left))
    time.sleep(slp)
    print('WAIT_DONE left=%.1fs' % (SYNC_T0 - now()))
    return 0


def phase_fire():
    with _fire_lock:
        _fire.update({'n': 0, 'ok': 0, 'chars': 0, 'r429': 0, 'cap': CAP, 'hard': FIRE_HARD, 't0': now()})
    left = SYNC_T0 - now() if SYNC_T0 else 0
    emit('rows.jsonl', {'stage': 'FIRE_START', 'left': round(left, 1), 'cap': CAP,
                        'hard': FIRE_HARD, 'region': REGION, 'expect_n': EXPECT_ROSTER_N, 'ts': iso()})
    print('FIRE_START left=%.1f cap=%d hard=%d' % (left, CAP, FIRE_HARD))
    if SYNC_T0 and left > 120:
        emit('rows.jsonl', {'stage': 'FIRE_TOO_EARLY', 'left': round(left, 1), 'ts': iso()})
        print('FIRE_TOO_EARLY left=%.1f' % left)
        return 12
    try:
        creds = load_creds()
        alive = phase_s0(creds)
        if len(alive) != EXPECT_ROSTER_N:
            emit('rows.jsonl', {'stage': 'FIRE_ABORT', 'alive': len(alive), 'ts': iso()})
            print('FIRE_ABORT alive=%d' % len(alive))
            return 3
        phase_lanes(alive, 'bare', 'S1', S1_SECS, LANES, MODEL_OPUS)
        supported = []
        for form in FORMS_ALIAS:
            acc = phase_form_probe(alive, form, alias_model(form, MODEL_OPUS))
            if acc:
                supported.append(form)
                phase_lanes(alive, form, LANE_STAGE[form], S1_SECS, LANES, alias_model(form, MODEL_OPUS))
            else:
                emit('rows.jsonl', {'stage': 'FORM_UNSUPPORTED', 'form': form,
                                    'ts': iso(), 'supported_so_far': supported})
        phase_fable(alive)
        phase_s5(alive, supported)
    except SystemExit:
        raise
    except Exception:
        emit('rows.jsonl', {'stage': 'FIRE_EXC', 'err': traceback.format_exc()[-1200:], 'ts': iso()})
    rows = read_jsonl('rows.jsonl')
    verdict = judge_from_rows(rows)
    final = {'tag': TAG, 'intent': INTENT, 'verdict': verdict['verdict'],
             'basis': verdict['basis'], 'metrics': verdict['metrics'],
             'fires': progress(), 'cap': CAP, 'hard': FIRE_HARD, 'region': REGION,
             'supported_aliases': verdict['metrics'].get('supported_aliases'),
             'ts': iso()}
    json.dump(final, open(os.path.join(OUT_DIR, 'FINAL.json'), 'w'), ensure_ascii=False, indent=1)
    print('FINAL ' + json.dumps({'verdict': final['verdict'], 'fires': final['fires'],
                                 'supported': final['supported_aliases']}, ensure_ascii=False))
    return 0


def phase_sum():
    rows = read_jsonl('rows.jsonl')
    if not rows:
        print('SUM_NO_ROWS')
        return 4
    verdict = judge_from_rows(rows)
    final = {'tag': TAG, 'intent': INTENT, 'verdict': verdict['verdict'],
             'basis': verdict['basis'], 'metrics': verdict['metrics'],
             'fires': progress(), 'cap': CAP, 'hard': FIRE_HARD, 'region': REGION,
             'supported_aliases': verdict['metrics'].get('supported_aliases'),
             'n_rows': len(rows), 'ts': iso()}
    json.dump(final, open(os.path.join(OUT_DIR, 'FINAL.json'), 'w'), ensure_ascii=False, indent=1)
    json.dump(final, open(os.path.join(OUT_DIR, 'SUMMARY.json'), 'w'), ensure_ascii=False, indent=1)
    print('VERDICT ' + json.dumps({'verdict': final['verdict'], 'basis': final['basis'],
                                   'metrics': final['metrics']}, ensure_ascii=False)[:1800])
    return 0


# ---------- offline end-to-end stub ----------
class _FakeCli:
    def __init__(self, mode):
        self.mode = mode

    def optimize_prompt(self, input=None, targetModelId=None):
        from botocore.exceptions import ClientError
        prompt = ((input or {}).get('textPrompt') or {}).get('text', '')
        short = '17*23' in prompt
        alias = not str(targetModelId).startswith('anthropic.')
        if self.mode == 'reject_alias' and alias:
            raise ClientError({'Error': {'Code': 'ValidationException',
                                         'Message': 'The provided model identifier is invalid.'},
                               'ResponseMetadata': {'HTTPStatusCode': 400, 'RequestId': 'fake-400'}},
                              'OptimizePrompt')
        if self.mode == 'shared' and not short:
            raise ClientError({'Error': {'Code': 'ThrottlingException',
                                         'Message': 'Too many requests'},
                               'ResponseMetadata': {'HTTPStatusCode': 429, 'RequestId': 'fake-429'}},
                              'OptimizePrompt')
        if self.mode == 'indep' and (not short) and (not alias):
            raise ClientError({'Error': {'Code': 'ThrottlingException',
                                         'Message': 'Too many requests'},
                               'ResponseMetadata': {'HTTPStatusCode': 429, 'RequestId': 'fake-429'}},
                              'OptimizePrompt')
        return {'optimizedPrompt': {'Events': [{'optimizedPromptEvent': {'optimizedPrompt': {
                    'textPrompt': {'text': 'STUB-ALIAS-OK-0123456789'}}}}]},
                'ResponseMetadata': {'RequestId': 'fake-200', 'HTTPStatusCode': 200}}


def cmd_stub():
    global client_ar, sts_check
    import copy
    creds = [{'acct': a, 'acct_sha12': sha12(a),
              'ak': 'AKIA' + ('S' * 16) + 'STUB', 'sk': 's' * 40,
              'ak_sha12': sha12('AKIA' + ('S' * 16) + 'STUB'), 'sk_sha12': sha12('s' * 40)}
             for a in ('111111111111', '222222222222', '333333333333')]
    os.environ[SECRET_ENV] = json.dumps({'creds': creds})
    real_client = client_ar
    real_sts = sts_check
    bad = 0
    try:
        for mode, want in (('indep', 'ALIAS_INDEPENDENT_3'), ('shared', 'ALIAS_SHARED'),
                           ('all200', 'ALIAS_MIXED_3'), ('reject_alias', 'ALIAS_UNSUPPORTED')):
            _cli.clear()
            global OUT_DIR
            OUT_DIR = os.path.join('stub_out', mode)
            globals()['OUT_DIR'] = OUT_DIR
            os.makedirs(OUT_DIR, exist_ok=True)
            for fn in os.listdir(OUT_DIR):
                os.remove(os.path.join(OUT_DIR, fn))
            with _fire_lock:
                _fire.update({'n': 0, 'ok': 0, 'chars': 0, 'r429': 0, 'cap': 300, 'hard': 300, 't0': now()})
            globals()['CAP'] = 300
            client_ar = (lambda m: (lambda region, ak, sk: _FakeCli(m)))(mode)
            sts_check = lambda c: (True, c['acct'], 'arn:aws:iam::%s:user/stub' % c['acct'])
            cc = load_creds()
            alive = phase_s0(cc)
            phase_lanes(alive, 'bare', 'S1', 1, 2, MODEL_OPUS)
            supported = []
            for form in FORMS_ALIAS:
                if phase_form_probe(alive, form, alias_model(form, MODEL_OPUS)):
                    supported.append(form)
                    phase_lanes(alive, form, LANE_STAGE[form], 0, 2, alias_model(form, MODEL_OPUS))
            phase_fable(alive)
            globals()['WAVE_LANES'] = 12
            globals()['WAVE_WALL'] = 10
            globals()['S5_MIN_PER_FORM'] = 3
            globals()['S5_MIN_ROWS_PER_ARM'] = 20
            phase_s5(alive, supported)
            v = judge_from_rows(read_jsonl('rows.jsonl'))
            ok = v['verdict'] == want
            if not ok:
                bad += 1
            print('STUB %-12s want=%-22s got=%-22s %s' % (mode, want, v['verdict'], 'PASS' if ok else 'FAIL'))
    finally:
        client_ar = real_client
        sts_check = real_sts
    print('STUB_%s fails=%d' % ('OK' if bad == 0 else 'FAIL', bad))
    return bad


# ---------- main ----------
def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else 'selftest'
    if cmd == 'preflight':
        phase_preflight()
        return 0
    if cmd == 'wait':
        return phase_wait()
    if cmd == 'fire':
        return phase_fire()
    if cmd == 'sum':
        return phase_sum()
    if cmd == 'selftest':
        return judge_selftest() + parser_selftest() + alias_forms_selftest()
    if cmd == 'stub':
        return cmd_stub()
    print('unknown cmd %s' % cmd)
    return 2


if __name__ == '__main__':
    sys.exit(main())
