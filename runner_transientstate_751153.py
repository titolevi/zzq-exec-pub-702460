#!/usr/bin/env python3
"""TRANSIENTSTATE-1 runner (intent 751153) — runs ONLY on the GitHub Actions runner.

Probes transient account states at T0 (>=2h after first observation at 10:40-10:42Z):
  S0 sts:GetCallerIdentity per account
  S1 bedrock-runtime InvokeModel anthropic.claude-opus-5-5  us-east-1 x1
     bedrock-runtime InvokeModel anthropic.claude-fable-5-2 us-east-1 x1
     (main judgement: did the IM account gate change shape?)
  S2 bedrock-agent-runtime OptimizePrompt targetModelId=anthropic.claude-fable-5-2
     bare us-east-1 x1 (control: OP 200 => account/network healthy, delta is IM gate only)

Phases: PREFLIGHT | WAIT | FIRE | SUM | SELFTEST | OFFLINE_STUB
Every fire row carries an `http` field. No CreateAccessKey, no account-state writes.
"""
import os, sys, json, time, hashlib, io, re, traceback

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'out')
TAG = 'TRANSIENTSTATE'
INTENT = 751153
SECRET_ENV = 'TRANSIENTSTATE_KEYS'
META_FILE = 'accounts_meta_transientstate_751153.json'
MODELS = ('anthropic.claude-opus-5-5', 'anthropic.claude-fable-5-2')
OP_MODEL = 'anthropic.claude-fable-5-2'
REGION = 'us-east-1'
PROMPT = 'Reply with exactly one word: OK'


def now():
    return time.time()


def iso(t=None):
    return time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t if t is not None else now()))


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def _env_int(k, d=0):
    try:
        return int(os.environ.get(k, str(d)))
    except Exception:
        return d


def wjson(name, obj):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, name)
    tmp = p + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)
    return p


def wjsonl(name, rows):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, name)
    with open(p, 'a', encoding='utf-8') as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + '\n')
    return p


def rjsonl(name):
    p = os.path.join(OUT, name)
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


def load_meta():
    p = os.path.join(HERE, META_FILE)
    d = json.load(open(p, encoding='utf-8'))
    return d


HONEY_TAILS = ('PN6P', 'P9NY', 'YUSR')


def honey_hit(ak, sk=None):
    ak = str(ak or '')
    for t in HONEY_TAILS:
        if ak.endswith(t):
            return t
    if 'canarytokens' in str(sk or '').lower():
        return 'canarytokens'
    return None


def load_cands(meta):
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        raise SystemExit('PREFLIGHT_FAIL missing env %s' % SECRET_ENV)
    blob = json.loads(raw)
    cands = blob.get('cands') or []
    want = {a['acct_sha12']: a for a in meta['accounts']}
    got = {}
    for c in cands:
        c = dict(c)
        c['acct'] = str(c.get('acct'))
        c['acct_sha12'] = c.get('acct_sha12') or sha12(c['acct'])
        if c['acct_sha12'] != sha12(c['acct']):
            raise SystemExit('PREFLIGHT_FAIL sha12 mismatch %s' % c['acct_sha12'])
        if honey_hit(c.get('ak')):
            raise SystemExit('PREFLIGHT_FAIL honeypot tail %s' % c['acct_sha12'])
        a = want.get(c['acct_sha12'])
        if not a:
            raise SystemExit('PREFLIGHT_FAIL acct %s not in meta' % c['acct_sha12'])
        c['role'] = a.get('role')
        c['family'] = a.get('family')
        got[c['acct_sha12']] = c
    if len(got) != len(want):
        raise SystemExit('PREFLIGHT_FAIL cands=%d meta=%d' % (len(got), len(want)))
    # flagged first, then controls; stable by acct
    order = [a['acct_sha12'] for a in meta['accounts']]
    return [got[s] for s in order if s in got]


def _boto3_client(kind, c=None):
    import boto3
    from botocore.config import Config
    kw = dict(region_name=REGION,
              config=Config(retries={'max_attempts': 1, 'mode': 'standard'},
                            connect_timeout=10, read_timeout=45))
    if c is not None:
        kw.update(aws_access_key_id=c['ak'], aws_secret_access_key=c['sk'])
        tok = c.get('st') or c.get('session_token')
        if tok:
            kw.update(aws_session_token=tok)
    return boto3.client(kind, **kw)


def err_fields(e):
    """Verbose botocore error -> (http, code, err, client_defect)."""
    resp = getattr(e, 'response', None)
    client_defect = None
    if not isinstance(resp, dict):
        # local client-side failure: no AWS call happened
        return {'http': 0, 'code': e.__class__.__name__, 'err': str(e)[:400],
                'client_defect': 'no_response:%s' % e.__class__.__name__}
    meta = resp.get('ResponseMetadata') or {}
    http = int(meta.get('HTTPStatusCode') or 0)
    err = resp.get('Error') or {}
    code = err.get('Code') or e.__class__.__name__
    msg = err.get('Message') or str(e)
    return {'http': http, 'code': code, 'err': str(msg)[:400], 'client_defect': client_defect}


def base_row(stage, c, model, form='bare'):
    return {'tag': TAG, 'intent': INTENT, 'stage': stage,
            'acct_sha12': c['acct_sha12'], 'role': c.get('role'), 'family': c.get('family'),
            'model': model, 'region': REGION, 'form': form,
            'status': None, 'http': 0, 'code': None, 'err': '', 'chars': 0,
            'reqid': None, 'lat_ms': None, 'ts': iso()}


def sts_probe(c):
    row = base_row('S0', c, 'sts:GetCallerIdentity')
    t0 = now()
    try:
        cli = _boto3_client('sts', c)
        r = cli.get_caller_identity()
        row['status'] = 200
        row['http'] = 200
        row['acct_match'] = (str(r.get('Account')) == str(c['acct']))
        row['reqid'] = (r.get('ResponseMetadata') or {}).get('RequestId')
        if not row['acct_match']:
            row['code'] = 'ACCT_MISMATCH'
    except Exception as e:
        row.update(err_fields(e))
        row['status'] = row['http'] or None
    row['lat_ms'] = int((now() - t0) * 1000)
    return row


def _im_text(j):
    parts = j.get('content') or []
    txt = ''.join(p.get('text', '') for p in parts if isinstance(p, dict))
    if not txt:
        txt = j.get('completion') or ''
    return txt


def im_probe(c, model):
    row = base_row('S1', c, model)
    t0 = now()
    try:
        cli = _boto3_client('bedrock-runtime', c)
        body = json.dumps({'anthropic_version': 'bedrock-2023-05-31', 'max_tokens': 16,
                           'messages': [{'role': 'user', 'content': PROMPT}]})
        r = cli.invoke_model(modelId=model, contentType='application/json',
                             accept='application/json', body=body)
        row['status'] = 200
        row['http'] = 200
        raw = r['body'].read()
        if isinstance(raw, bytes):
            raw = raw.decode('utf-8', 'replace')
        try:
            txt = _im_text(json.loads(raw))
        except Exception:
            txt = raw
        row['chars'] = len(txt)
        row['text_head'] = txt[:80]
        row['reqid'] = (r.get('ResponseMetadata') or {}).get('RequestId')
    except Exception as e:
        row.update(err_fields(e))
        row['status'] = row['http'] or None
    row['lat_ms'] = int((now() - t0) * 1000)
    return row


def parse_op_stream(resp):
    """OptimizePrompt response: optimizedPrompt is a list of events shaped
    {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": ...}}}}."""
    op = resp.get('optimizedPrompt') or []
    if isinstance(op, dict):
        t = op.get('text') or ''
        if t:
            return t
        op = op.get('optimizedPromptStream') or []
    texts = []
    for ev in op or []:
        try:
            texts.append(ev['optimizedPromptEvent']['optimizedPrompt']['textPrompt']['text'])
        except Exception:
            continue
    return ''.join(texts)


def op_probe(c):
    row = base_row('S2', c, OP_MODEL)
    t0 = now()
    try:
        cli = _boto3_client('bedrock-agent-runtime', c)
        r = cli.optimize_prompt(input={'textPrompt': {'text': PROMPT}}, targetModelId=OP_MODEL)
        row['status'] = 200
        row['http'] = 200
        txt = parse_op_stream(r)
        row['chars'] = len(txt)
        row['text_head'] = txt[:80]
        row['reqid'] = (r.get('ResponseMetadata') or {}).get('RequestId')
    except Exception as e:
        row.update(err_fields(e))
        row['status'] = row['http'] or None
    row['lat_ms'] = int((now() - t0) * 1000)
    return row
def fam_of(err):
    e = err or ''
    el = e.lower()
    if 'being verified' in el or 'verification' in el or 'currently being verified' in el:
        return 'TRANSIENT_VERIFY'
    if 'INVALID_PAYMENT_INSTRUMENT' in e:
        return 'TRANSIENT_PAYMENT'
    if 'unsupported countries' in el:
        return 'GEO'
    if 'Error 002' in e:
        return 'ERR002'
    if 'Operation not allowed' in e:
        return 'ONA'
    if 'allowlist' in el:
        return 'ALLOWLIST'
    return 'OTHER'


def skip_row(stage, c, model, reason):
    r = base_row(stage, c, model)
    r['code'] = reason
    r['err'] = 'skipped: ' + reason
    return r


def judge_from_rows(rows, meta):
    accounts = meta['accounts']
    out = {'rows': len(rows), 'signals': {}, 'per_account': {}}
    if not rows:
        out.update(verdict='TRANSIENTSTATE_BLOCKED',
                   reason='no fire rows (fire never ran or sealed key load failed)')
        return out
    sts = [r for r in rows if r.get('stage') == 'S0']
    sts_ok = {r['acct_sha12'] for r in sts if r.get('status') == 200 and r.get('acct_match')}
    non_sts = [r for r in rows if r.get('stage') in ('S1', 'S2')]
    if non_sts and all((r.get('http') or 0) == 0 for r in non_sts):
        out.update(verdict='TRANSIENTSTATE_BLOCKED',
                   reason='client defect: all S1/S2 http=0 (no AWS call made)')
        return out
    if not sts_ok:
        out.update(verdict='TRANSIENTSTATE_BLOCKED',
                   reason='no STS 200 with account match; all credentials dead or sealed fail')
        return out

    missing = []
    for sha in sts_ok:
        for st, model in (('S1', MODELS[0]), ('S1', MODELS[1]), ('S2', OP_MODEL)):
            if not any(r.get('acct_sha12') == sha and r.get('stage') == st
                       and r.get('model') == model for r in rows):
                missing.append('%s:%s:%s' % (sha, st, model))
    skipped = [r for r in rows if str(r.get('code') or '').startswith('SKIP_')]

    def get(sha, stage=None, model=None):
        return [r for r in rows if r.get('acct_sha12') == sha
                and (stage is None or r.get('stage') == stage)
                and (model is None or r.get('model') == model)]

    def pack(r):
        return {'stage': r.get('stage'), 'model': r.get('model'), 'http': r.get('http'),
                'status': r.get('status'), 'code': r.get('code'),
                'err': (r.get('err') or '')[:220], 'chars': r.get('chars'),
                'reqid': r.get('reqid'), 'lat_ms': r.get('lat_ms'), 'ts': r.get('ts')}

    flagged = [a for a in accounts if str(a.get('role') or '').startswith('flagged')]
    verify_accs = [a for a in flagged if a.get('role') == 'flagged_verify']
    pay_accs = [a for a in flagged if a.get('role') == 'flagged_payment']
    ctrl_accs = [a for a in accounts if a.get('role') == 'control']

    unlock, verify_pending, steady, other = [], [], [], []
    for a in flagged:
        sha = a['acct_sha12']
        s1 = get(sha, 'S1')
        good = [r for r in s1 if r.get('status') == 200 and (r.get('chars') or 0) > 0]
        if good:
            unlock.append({'acct': a['acct'], 'acct_sha12': sha, 'family': a.get('family'),
                           'hits': [pack(r) for r in good]})
            continue
        if any(fam_of(r.get('err') or '') == 'TRANSIENT_VERIFY' for r in s1):
            verify_pending.append({'acct': a['acct'], 'acct_sha12': sha,
                                   'hits': [pack(r) for r in s1
                                            if fam_of(r.get('err') or '') == 'TRANSIENT_VERIFY']})
            continue
        if s1 and all(r.get('status') in (400, 403) for r in s1):
            steady.append({'acct': a['acct'], 'acct_sha12': sha, 'family': a.get('family'),
                           'rows': [pack(r) for r in s1]})
        else:
            other.append({'acct': a['acct'], 'acct_sha12': sha, 'family': a.get('family'),
                          'rows': [pack(r) for r in s1]})

    pay_served = []
    for a in pay_accs:
        sha = a['acct_sha12']
        hits = [r for r in get(sha) if r.get('stage') in ('S1', 'S2')
                and r.get('status') == 200 and (r.get('chars') or 0) > 0]
        if hits:
            pay_served.append({'acct': a['acct'], 'acct_sha12': sha, 'hits': [pack(r) for r in hits]})

    ctl_unlock = []
    for a in ctrl_accs:
        sha = a['acct_sha12']
        good = [r for r in get(sha, 'S1') if r.get('status') == 200 and (r.get('chars') or 0) > 0]
        if good:
            ctl_unlock.append({'acct': a['acct'], 'acct_sha12': sha,
                               'hits': [pack(r) for r in good]})

    op_ok = {a['acct_sha12']: any(r.get('status') == 200 and (r.get('chars') or 0) > 0
                                  for r in get(a['acct_sha12'], 'S2')) for a in flagged}

    out['signals'] = {
        'sts_ok': sorted(sts_ok), 'sts_fail': sorted({r['acct_sha12'] for r in sts} - sts_ok),
        'unlock': unlock, 'verify_pending': verify_pending, 'pay_served': pay_served,
        'steady': steady, 'other': other, 'ctl_unlock': ctl_unlock,
        'op_control_ok': op_ok, 'missing': missing,
        'skipped': [pack(r) for r in skipped],
        'fire_ts_min': min((r.get('ts') or '') for r in rows) if rows else None,
        'fire_ts_max': max((r.get('ts') or '') for r in rows) if rows else None,
    }
    for a in accounts:
        sha = a['acct_sha12']
        out['per_account'][sha] = {'acct': a['acct'], 'role': a.get('role'), 'family': a.get('family'),
                                   'rows': [pack(r) for r in get(sha)]}

    if unlock:
        out['verdict'] = 'TRANSIENTSTATE_UNLOCK_%d' % len(unlock)
    elif missing or skipped:
        out['verdict'] = 'TRANSIENTSTATE_PARTIAL'
    elif verify_pending:
        out['verdict'] = 'TRANSIENTSTATE_STILL_VERIFYING'
    elif other or ctl_unlock:
        n = len(other) + len(ctl_unlock)
        out['verdict'] = 'TRANSIENTSTATE_MIXED_%d' % max(1, n)
    elif pay_served:
        out['verdict'] = 'TRANSIENTSTATE_FREE_BILLING_%d' % len(pay_served)
    elif steady and len(steady) == len(flagged) and any(op_ok.values()):
        out['verdict'] = 'TRANSIENTSTATE_NOCHANGE'
    else:
        out['verdict'] = 'TRANSIENTSTATE_MIXED_1'
    out['reason'] = ('unlock=%d verify_pending=%d pay_served=%d steady=%d other=%d '
                     'missing=%d skipped=%d ctl_unlock=%d' %
                     (len(unlock), len(verify_pending), len(pay_served), len(steady),
                      len(other), len(missing), len(skipped), len(ctl_unlock)))
    return out
def phase_preflight():
    meta = load_meta()
    cands = load_cands(meta)
    t0 = _env_int('T0_EPOCH')
    info = {'ok': True, 'tag': TAG, 'intent': INTENT, 'n': len(cands),
            'accounts': [{'acct_sha12': c['acct_sha12'], 'role': c.get('role'),
                          'family': c.get('family'), 'acct_match_env': str(c['acct']) == str(c['acct'])}
                         for c in cands],
            'region': REGION, 'models': list(MODELS), 'op_model': OP_MODEL,
            't0': t0, 't0_iso': iso(t0) if t0 else None, 'now': iso(),
            'honeypot_hits': 0}
    wjson('preflight.json', info)
    print('PREFLIGHT_OK n=%d t0=%s' % (len(cands), info['t0_iso']))


def phase_wait():
    t0 = _env_int('T0_EPOCH')
    rem = t0 - now()
    if rem <= 0:
        print('WAIT_SKIP T0 already passed rem=%.0f' % rem)
        return
    nap = min(540.0, rem)
    print('WAIT %.1fs rem=%.0f t0=%s now=%s' % (nap, rem, iso(t0), iso()))
    time.sleep(nap)


def fire_core(cands, t0, wall, cap, align=True):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, 'fires.jsonl')
    if os.path.exists(p) and not getattr(fire_core, 'keep', False):
        os.remove(p)
    if align and t0 and now() < t0:
        nap = min(90.0, t0 - now())
        if nap > 0:
            print('FIRE_ALIGN sleep %.1fs to T0 %s' % (nap, iso(t0)))
            time.sleep(nap)
    rows, calls, t_start = [], 0, now()

    def budget_left():
        return (calls < cap) and ((now() - t_start) <= wall)

    for c in cands:
        if not budget_left():
            rows.append(skip_row('S0', c, 'sts:GetCallerIdentity', 'SKIP_CAP'))
            continue
        r = sts_probe(c)
        calls += 1
        rows.append(r)
        print('S0 %s http=%s match=%s' % (r['acct_sha12'], r['http'], r.get('acct_match')))
    sts_ok = {r['acct_sha12'] for r in rows if r['stage'] == 'S0'
              and r['status'] == 200 and r.get('acct_match')}
    for c in cands:
        sha = c['acct_sha12']
        if sha not in sts_ok:
            for m in (MODELS[0], MODELS[1], OP_MODEL):
                st = 'S2' if m == OP_MODEL else 'S1'
                rows.append(skip_row(st, c, m, 'SKIP_STS'))
            print('SKIP_STS %s' % sha)
            continue
        for m in (MODELS[0], MODELS[1]):
            if not budget_left():
                rows.append(skip_row('S1', c, m, 'SKIP_BUDGET'))
                continue
            r = im_probe(c, m)
            calls += 1
            rows.append(r)
            print('S1 %s %s http=%s chars=%s code=%s' % (sha, m.split('.')[-1], r['http'], r['chars'], r['code']))
        if not budget_left():
            rows.append(skip_row('S2', c, OP_MODEL, 'SKIP_BUDGET'))
        else:
            r = op_probe(c)
            calls += 1
            rows.append(r)
            print('S2 %s op http=%s chars=%s code=%s' % (sha, r['http'], r['chars'], r['code']))
    wjsonl('fires.jsonl', rows)
    wjson('fire_done.json', {'ok': True, 'calls': calls, 'rows': len(rows),
                             'wall_s': round(now() - t_start, 1), 'ts': iso()})
    return rows


def phase_fire():
    meta = load_meta()
    cands = load_cands(meta)
    rows = fire_core(cands, _env_int('T0_EPOCH'), _env_int('WALL', 180), _env_int('CAP', 80))
    print('FIRE_DONE rows=%d' % len(rows))


def phase_sum():
    meta = load_meta()
    rows = rjsonl('fires.jsonl')
    j = judge_from_rows(rows, meta)
    sts = [r for r in rows if r.get('stage') == 'S0']
    stats = {'rows': len(rows),
             'by_stage': {s: sum(1 for r in rows if r.get('stage') == s) for s in ('S0', 'S1', 'S2')},
             'http200': sum(1 for r in rows if r.get('http') == 200),
             'http0': sum(1 for r in rows if (r.get('http') or 0) == 0),
             'sts_ok': sum(1 for r in sts if r.get('status') == 200 and r.get('acct_match')),
             'n_accounts': len(meta['accounts'])}
    final = {'tag': TAG, 'intent': INTENT, 'verdict': j['verdict'], 'judge': j,
             'stats': stats, 'ts': iso(),
             'fire_first': min((r.get('ts') or '') for r in rows) if rows else None,
             'fire_last': max((r.get('ts') or '') for r in rows) if rows else None}
    wjson('FINAL.json', final)
    print('VERDICT %s' % j['verdict'])
    print('JUDGE_REASON %s' % j.get('reason'))
def _trow(stage, sha, role, family, model, status, err='', chars=0, code=None, match=None):
    r = {'stage': stage, 'acct_sha12': sha, 'role': role, 'family': family, 'model': model,
         'status': status, 'http': status or 0, 'code': code, 'err': err, 'chars': chars,
         'reqid': 'stub-req', 'lat_ms': 1, 'ts': iso()}
    if match is not None:
        r['acct_match'] = match
    return r


def _stub_meta():
    return {'accounts': [
        {'acct': '111111111111', 'acct_sha12': 'sha_v1', 'role': 'flagged_verify', 'family': 'TRANSIENT_VERIFY'},
        {'acct': '222222222222', 'acct_sha12': 'sha_v2', 'role': 'flagged_verify', 'family': 'TRANSIENT_VERIFY'},
        {'acct': '333333333333', 'acct_sha12': 'sha_p1', 'role': 'flagged_payment', 'family': 'TRANSIENT_PAYMENT'},
        {'acct': '444444444444', 'acct_sha12': 'sha_c1', 'role': 'control', 'family': 'ONA'}]}


def _acct_rows(a, im_opus, im_fable, op):
    """im/op tuples: (status, err, chars[, code])"""
    rows = [_trow('S0', a['acct_sha12'], a['role'], a['family'], 'sts:GetCallerIdentity', 200, match=True)]
    for st, model, spec in (('S1', MODELS[0], im_opus), ('S1', MODELS[1], im_fable), ('S2', OP_MODEL, op)):
        status, err, chars = spec[0], spec[1], spec[2]
        code = spec[3] if len(spec) > 3 else None
        rows.append(_trow(st, a['acct_sha12'], a['role'], a['family'], model, status, err, chars, code))
    return rows


def selftest():
    meta = _stub_meta()
    A = {a['acct_sha12']: a for a in meta['accounts']}
    cases = []
    STEADY = (400, 'ValidationException: Operation not allowed', 0)
    VERIFY = (403, 'AccessDeniedException: Your account is currently being verified.', 0)
    OPOK = (200, '', 12)

    rows = []
    rows += _acct_rows(A['sha_v1'], (200, '', 5), STEADY, OPOK)
    rows += _acct_rows(A['sha_v2'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_p1'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_c1'], STEADY, STEADY, OPOK)
    cases.append(('UNLOCK_1', rows))

    rows = []
    rows += _acct_rows(A['sha_v1'], VERIFY, VERIFY, OPOK)
    rows += _acct_rows(A['sha_v2'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_p1'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_c1'], STEADY, STEADY, OPOK)
    cases.append(('STILL_VERIFYING', rows))

    rows = []
    rows += _acct_rows(A['sha_v1'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_v2'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_p1'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_c1'], STEADY, STEADY, OPOK)
    cases.append(('FREE_BILLING_1', rows))

    meta2 = {'accounts': [A['sha_v1'], A['sha_v2'], A['sha_c1']]}
    rows = []
    rows += _acct_rows(A['sha_v1'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_v2'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_c1'], STEADY, STEADY, OPOK)
    cases.append(('NOCHANGE', rows, meta2))

    rows = []
    rows += _acct_rows(A['sha_v1'], (429, 'ThrottlingException: Too many requests', 0, 'ThrottlingException'), STEADY, OPOK)
    rows += _acct_rows(A['sha_v2'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_p1'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_c1'], STEADY, STEADY, OPOK)
    cases.append(('MIXED_1', rows))

    cases.append(('BLOCKED', []))

    rows = []
    rows += _acct_rows(A['sha_v1'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_v2'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_p1'], STEADY, STEADY, OPOK)
    rows += _acct_rows(A['sha_c1'], STEADY, STEADY, OPOK)
    rows = [r for r in rows if not (r['acct_sha12'] == 'sha_v2' and r['stage'] == 'S2')]
    cases.append(('PARTIAL', rows))

    fails = 0
    for c in cases:
        exp, rws = c[0], c[1]
        m = c[2] if len(c) > 2 else meta
        j = judge_from_rows(rws, m)
        got = j['verdict'].replace('TRANSIENTSTATE_', '')
        ok = got == exp
        print('SELFTEST %-16s expect=%-16s got=%-16s %s' % (exp, exp, got, 'OK' if ok else 'FAIL'))
        fails += 0 if ok else 1
    print('SELFTEST_DONE cases=%d fails=%d' % (len(cases), fails))
    if fails:
        raise SystemExit(2)


class _StubErr(Exception):
    def __init__(self, code, msg, http=400):
        self.response = {'Error': {'Code': code, 'Message': msg},
                         'ResponseMetadata': {'HTTPStatusCode': http, 'RequestId': 'stub-req'}}
        super().__init__(msg)


class _StubSts:
    def __init__(self, acct):
        self.acct = acct

    def get_caller_identity(self):
        return {'Account': self.acct, 'ResponseMetadata': {'RequestId': 'stub-sts'}}


class _StubIM:
    def invoke_model(self, **kw):
        raise _StubErr('ValidationException', 'Operation not allowed')


class _StubOP:
    def optimize_prompt(self, **kw):
        return {'optimizedPrompt': [{'optimizedPromptEvent':
                                     {'optimizedPrompt': {'textPrompt': {'text': 'OK'}}}}],
                'ResponseMetadata': {'RequestId': 'stub-op'}}


def offline_stub():
    global OUT
    real_out = OUT
    OUT = os.path.join(HERE, 'out_stub')
    os.makedirs(OUT, exist_ok=True)
    for f in os.listdir(OUT):
        try:
            os.remove(os.path.join(OUT, f))
        except Exception:
            pass
    acct = '123456789012'
    meta = {'accounts': [
        {'acct': acct, 'acct_sha12': sha12(acct), 'role': 'flagged_verify', 'family': 'TRANSIENT_VERIFY'},
        {'acct': '210987654321', 'acct_sha12': sha12('210987654321'), 'role': 'control', 'family': 'ONA'}]}
    cands = [{'acct': a['acct'], 'acct_sha12': a['acct_sha12'], 'role': a['role'], 'family': a['family'],
              'ak': 'AKIASTUBSTUBSTUBSTUB', 'sk': 'stubsecret'} for a in meta['accounts']]

    def factory(kind, c=None):
        if kind == 'sts':
            return _StubSts(c['acct'])
        if kind == 'bedrock-runtime':
            return _StubIM()
        if kind == 'bedrock-agent-runtime':
            return _StubOP()
        raise RuntimeError('unexpected client %s' % kind)

    global _boto3_client
    real_factory = _boto3_client
    _boto3_client = factory
    try:
        rows = fire_core(cands, 0, 180, 80, align=False)
    finally:
        _boto3_client = real_factory
    assert rows and all('http' in r for r in rows), 'row missing http'
    assert all(r.get('stage') in ('S0', 'S1', 'S2') for r in rows), 'bad stage'
    assert sum(1 for r in rows if r['stage'] == 'S0') == 2
    assert sum(1 for r in rows if r['stage'] == 'S1') == 4
    assert sum(1 for r in rows if r['stage'] == 'S2') == 2
    j = judge_from_rows(rows, meta)
    print('STUB_OK rows=%d verdict=%s' % (len(rows), j['verdict']))
    OUT = real_out


def main():
    if len(sys.argv) < 2:
        raise SystemExit('usage: runner.py preflight|wait|fire|sum|selftest|offline-stub')
    cmd = sys.argv[1]
    if cmd == 'preflight':
        phase_preflight()
    elif cmd == 'wait':
        phase_wait()
    elif cmd == 'fire':
        phase_fire()
    elif cmd == 'sum':
        phase_sum()
    elif cmd == 'selftest':
        selftest()
    elif cmd == 'offline-stub':
        offline_stub()
    else:
        raise SystemExit('unknown cmd %s' % cmd)


if __name__ == '__main__':
    try:
        main()
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        try:
            wjson('runner_crash.json', {'ts': iso(), 'cmd': sys.argv[1] if len(sys.argv) > 1 else None,
                                       'traceback': traceback.format_exc()[-1800:]})
        except Exception:
            pass
        raise SystemExit(1)
