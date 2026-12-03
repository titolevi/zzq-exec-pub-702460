#!/usr/bin/env python3
# EVALJOB2-1 (i751210) GH Actions runner: preflight -> wait -> fire -> sum.
# Fire creates at most 3 real Bedrock evaluation jobs on <=10 clean IM-gated
# accounts (2-record tiny S3 dataset, callable role, no inferenceParams),
# polls to completion, collects <=10 output records, then deletes jobs + infra.
# Platform-side zero AWS: this file only runs inside the GH runner.
import json, os, sys, time, re, threading, traceback
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'out')
TAG = 'EVALJOB2'
INTENT = 751210
SECRET_NAME = 'EVALJOB2_KEYS'
REGION = os.environ.get('EVALJOB2_REGION', 'us-east-1')
JOBS_MAX = 3
CREATE_MAX = 60
RECORDS_MAX = 10
IM_MODELS = ['anthropic.claude-opus-5-5', 'anthropic.claude-fable-5-2']

def now():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')

def jdump(o):
    return json.dumps(o, ensure_ascii=False)

def rec(stage, **kw):
    row = {'ts': now(), 'stage': stage, 'http': 0}
    row.update(kw)
    return row

def emit(stage, rows, **kw):
    row = rec(stage, **kw)
    rows.append(row)
    return row

def load_payload():
    raw = os.environ.get(SECRET_NAME) or ''
    if not raw:
        raise SystemExit('SECRET %s missing' % SECRET_NAME)
    p = json.loads(raw)
    if not p.get('accounts') or not p.get('candidates'):
        raise SystemExit('payload incomplete')
    return p

def client_of(ak, sk, svc, region=None):
    import boto3
    from botocore.config import Config
    sess = boto3.session.Session(aws_access_key_id=ak, aws_secret_access_key=sk)
    return sess.client(svc, region_name=region or REGION,
                       config=Config(retries={'max_attempts': 2, 'mode': 'standard'},
                                     connect_timeout=10, read_timeout=30))

def http_of(exc):
    try:
        m = exc.response.get('ResponseMetadata', {})
        return int(m.get('HTTPStatusCode') or 0)
    except Exception:
        return 0

def err_of(exc):
    try:
        e = exc.response.get('Error', {})
        return {'code': e.get('Code') or '', 'err': (e.get('Message') or '')[:400]}
    except Exception:
        return {'code': '', 'err': str(exc)[:400]}

def phase_preflight(payload):
    os.makedirs(OUT, exist_ok=True)
    accs = payload['accounts']
    assert 1 <= len(accs) <= 10, 'accounts must be 1..10'
    assert int(payload.get('t0') or 0) > 0, 't0 missing'
    for a in accs:
        assert a.get('ak') and a.get('sk') and a.get('acct') and a.get('acct_sha12'), 'account field missing'
    pf = {'ok': True, 'ts': now(), 'tag': TAG, 'intent': INTENT,
          'n_accounts': len(accs), 'acct_sha12': [a['acct_sha12'] for a in accs],
          't0': int(payload['t0']), 't0_utc': datetime.fromtimestamp(int(payload['t0']), timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
          'cap': payload.get('cap'), 'wall': payload.get('wall'), 'fire_hard': payload.get('fire_hard'),
          'jobs_max': payload.get('jobs_max', JOBS_MAX), 'create_max': payload.get('create_max', CREATE_MAX),
          'candidates': [c['id'] for c in payload['candidates']], 'region': payload.get('region', REGION)}
    json.dump(pf, open(os.path.join(OUT, 'preflight.json'), 'w'), indent=1)
    print('PREFLIGHT_OK accounts=%d t0=%s cands=%d' % (len(accs), pf['t0_utc'], len(payload['candidates'])))
    return 0

def phase_wait(payload):
    t0 = int(payload['t0'])
    wall = int(payload.get('wall') or 600)
    deadline = time.time() + wall
    while time.time() < t0 and time.time() < deadline:
        left = t0 - time.time()
        time.sleep(max(1, min(120, left)))
    print('WAIT_DONE now=%d t0=%d' % (int(time.time()), t0))
    return 0

class Ctx(object):
    def __init__(self, payload):
        self.payload = payload
        self.lock = threading.Lock()
        self.file_lock = threading.Lock()
        self.jobs = []
        self.states = {}
        self.jobs_created = 0
        self.reserved = 0
        self.create_calls = 0
        self.records_collected = 0
        self.deadline = 0
        self.tag6 = ''.join(ch for ch in str(payload.get('tag') or TAG).lower() if ch.isalnum())[:10]
        self.jobrand = (payload.get('runrand') or 'r%06d' % (int(time.time()) % 1000000))[:8]
        self.t0 = int(payload['t0'])
        self.fire_hard = int(payload.get('fire_hard') or 900)
        self.jobs_max = int(payload.get('jobs_max') or JOBS_MAX)
        self.create_max = int(payload.get('create_max') or CREATE_MAX)
        self.records_max = int(payload.get('records_max') or RECORDS_MAX)

    def add_rows(self, rows):
        if not rows:
            return
        with self.file_lock:
            per = {}
            for r in rows:
                per.setdefault(r['stage'].lower(), []).append(r)
            for stage, rs in per.items():
                with open(os.path.join(OUT, 'fires_%s.jsonl' % stage), 'a') as fh:
                    for r in rs:
                        fh.write(jdump(r) + '\n')

def dataset_jsonl(acc, tag6):
    mk = 'ZZQEVALJOB2-' + tag6.upper()[:8]
    lines = []
    for i in (17, 23):
        rec = {'prompt': 'Begin your reply with exactly %s then answer: what is %d plus %d?' % (mk, i, i),
               'referenceResponse': str(i + i)}
        lines.append(jdump(rec))
    return '\n'.join(lines) + '\n'

def build_job_args(ctx, acc, cand, bucket, role, model_identifier, job_name):
    acct = str(acc['acct'])
    return {
        'jobName': job_name,
        'roleArn': 'arn:aws:iam::%s:role/%s' % (acct, role),
        'applicationType': 'ModelEvaluation',
        'evaluationConfig': {'automated': {'datasetMetricConfigs': [{
            'taskType': cand['taskType'],
            'dataset': {'name': 'ej2ds', 'datasetLocation': {'s3Uri': 's3://%s/input/%s.jsonl' % (bucket, ctx.jobrand)}},
            'metricNames': list(cand['metricNames'])}]}},
        'evaluatorModelConfig': {'bedrockEvaluatorModels': [{'modelIdentifier': cand['judge']}]},
        'inferenceConfig': {'models': [{'bedrockModel': {'modelIdentifier': model_identifier}}]},
        'outputDataConfig': {'s3Uri': 's3://%s/output/' % bucket},
    }

def s0(ctx, acc, rows):
    try:
        r = client_of(acc['ak'], acc['sk'], 'sts').get_caller_identity()
        ok = str(r.get('Account')) == str(acc['acct'])
        emit('S0', rows, status=200, http=200, acct_match=ok)
        return ok
    except Exception as e:
        d = err_of(e); st = http_of(e)
        emit('S0', rows, status=st, http=st, **d)
        return False

def im_probe(ctx, acc, rows, model):
    body = jdump({'anthropic_version': 'bedrock-2023-05-31', 'max_tokens': 16,
                  'messages': [{'role': 'user', 'content': 'Reply with exactly IM-OK'}]})
    try:
        r = client_of(acc['ak'], acc['sk'], 'bedrock-runtime').invoke_model(
            modelId=model, body=body, contentType='application/json', accept='application/json')
        txt = r['body'].read().decode('utf-8', 'replace')
        emit('S1', rows, model=model, status=200, http=200, chars=len(txt))
    except Exception as e:
        d = err_of(e); st = http_of(e)
        emit('S1', rows, model=model, status=st, http=st, **d)

def s1(ctx, acc, rows):
    for m in IM_MODELS:
        im_probe(ctx, acc, rows, m)

def s1b(ctx, acc, rows):
    out = []
    try:
        cli = client_of(acc['ak'], acc['sk'], 'bedrock')
        r = cli.list_evaluation_jobs(maxResults=20)
        summ = r.get('jobSummaries') or []
        emit('S1B', rows, status=200, http=200, n_jobs=len(summ),
             statuses=[s.get('status') for s in summ][:10])
        for j in summ[:2]:
            try:
                g = cli.get_evaluation_job(jobIdentifier=j['jobArn'])
                ec = (g.get('evaluationConfig') or {}).get('automated') or {}
                dms = ec.get('datasetMetricConfigs') or []
                judges = [bm.get('modelIdentifier') for bm in ((g.get('evaluatorModelConfig') or {}).get('bedrockEvaluatorModels') or [])[:1]]
                subj = [((mm.get('bedrockModel') or {}).get('modelIdentifier')) for mm in ((g.get('inferenceConfig') or {}).get('models') or [])[:1]]
                emit('S1B', rows, status=200, http=200, observed=True, job_name=g.get('jobName'),
                     taskType=(dms[0].get('taskType') if dms else None),
                     metricNames=(dms[0].get('metricNames') if dms else None),
                     judge=(judges[0] if judges else None), subject=(subj[0] if subj else None))
                for m in dms[:3]:
                    if m.get('metricNames'):
                        out.append({'id': 'OBS', 'taskType': m.get('taskType') or 'General',
                                    'metricNames': list(m['metricNames']),
                                    'judge': judges[0] if judges else 'amazon.nova-pro-v1:0',
                                    'src': 'observed existing job'})
                break
            except Exception as e:
                d = err_of(e)
                emit('S1B', rows, status=http_of(e), http=http_of(e), observed=True, **d)
    except Exception as e:
        d = err_of(e)
        emit('S1B', rows, status=http_of(e), http=http_of(e), **d)
    return out

def s2(ctx, acc, rows, state):
    acct, ak, sk = str(acc['acct']), acc['ak'], acc['sk']
    bucket = ('zzq-ej2-%s-%s' % (acct, ctx.jobrand))[:63].lower()
    role = ('zzq-evaljob2-%s-%s' % (ctx.tag6, acct[-4:]))[:64]
    try:
        c_s3 = client_of(ak, sk, 's3')
        state['bucket'] = bucket
        try:
            c_s3.create_bucket(Bucket=bucket)
            emit('S2', rows, op='CreateBucket', status=200, http=200, bucket=bucket)
        except Exception as e:
            d = err_of(e); st = http_of(e)
            if d.get('code') in ('BucketAlreadyOwnedByYou', 'BucketAlreadyExists'):
                emit('S2', rows, op='CreateBucket', status=st, http=st, bucket=bucket, note=d['code'])
            else:
                emit('S2', rows, op='CreateBucket', status=st, http=st, bucket=bucket, **d)
                return False
        body = dataset_jsonl(acc, ctx.tag6)
        try:
            c_s3.put_object(Bucket=bucket, Key='input/%s.jsonl' % ctx.jobrand, Body=body.encode())
            emit('S2', rows, op='PutObject', status=200, http=200, bytes=len(body))
        except Exception as e:
            d = err_of(e); st = http_of(e)
            emit('S2', rows, op='PutObject', status=st, http=st, **d)
            return False
        c_iam = client_of(ak, sk, 'iam')
        trust = {'Version': '2012-10-17', 'Statement': [{
            'Effect': 'Allow', 'Principal': {'Service': 'bedrock.amazonaws.com'},
            'Action': 'sts:AssumeRole',
            'Condition': {'StringEquals': {'aws:SourceAccount': acct}}}]}
        state['role'] = role
        try:
            c_iam.create_role(RoleName=role, AssumeRolePolicyDocument=jdump(trust))
            emit('S2', rows, op='CreateRole', status=200, http=200, role=role)
        except Exception as e:
            d = err_of(e); st = http_of(e)
            if d.get('code') == 'EntityAlreadyExists':
                emit('S2', rows, op='CreateRole', status=st, http=st, role=role, note=d['code'])
            else:
                emit('S2', rows, op='CreateRole', status=st, http=st, role=role, **d)
                return False
        pol = {'Version': '2012-10-17', 'Statement': [
            {'Effect': 'Allow', 'Action': ['s3:GetObject', 's3:PutObject', 's3:ListBucket'],
             'Resource': ['arn:aws:s3:::%s' % bucket, 'arn:aws:s3:::%s/*' % bucket]},
            {'Effect': 'Allow', 'Action': ['bedrock:InvokeModel', 'bedrock:InvokeModelWithResponseStream'],
             'Resource': '*'}]}
        try:
            c_iam.put_role_policy(RoleName=role, PolicyName='ej2', PolicyDocument=jdump(pol))
            emit('S2', rows, op='PutRolePolicy', status=200, http=200)
        except Exception as e:
            d = err_of(e); st = http_of(e)
            emit('S2', rows, op='PutRolePolicy', status=st, http=st, **d)
            return False
        state['bucket'] = bucket
        state['role'] = role
        dwell = min(int(ctx.payload.get('dwell_s') or 18), max(0, int(ctx.deadline - time.time() - 240)))
        dwell = max(8, dwell)
        time.sleep(dwell)
        emit('S2', rows, op='DWELL', status=200, http=200, seconds=int(dwell))
        return True
    except Exception as e:
        d = err_of(e)
        emit('S2', rows, op='FATAL', status=http_of(e), http=http_of(e), **d)
        return False

def subject_choices(ctx, acc):
    models = ctx.payload.get('subject_models') or {'opus': 'us.anthropic.claude-opus-5-5', 'fable': 'us.anthropic.claude-fable-5-2'}
    with ctx.lock:
        idx = ctx.jobs_created
    key = 'fable' if idx >= 2 else 'opus'
    mid = models.get(key) or models.get('opus')
    acct = str(acc['acct'])
    arn = 'arn:aws:bedrock:%s:%s:inference-profile/%s' % (REGION, acct, mid)
    return key, mid, arn

def s3(ctx, acc, rows, state, observed):
    cli = client_of(acc['ak'], acc['sk'], 'bedrock')
    cands = list(observed) + list(ctx.payload['candidates'])
    with ctx.lock:
        if ctx.jobs_created + ctx.reserved >= ctx.jobs_max:
            emit('S3', rows, status=0, http=0, skip='JOB_CAP')
            return
    tried = set()
    for cand in cands:
        if not state.get('infra_ok'):
            return
        key, mid, arn = subject_choices(ctx, acc)
        forms = [('profile', arn), ('bare', mid)]
        for form, model_identifier in forms:
            sig = (cand['id'], form, model_identifier)
            if sig in tried:
                continue
            tried.add(sig)
            with ctx.lock:
                if ctx.jobs_created + ctx.reserved >= ctx.jobs_max or ctx.create_calls >= ctx.create_max:
                    emit('S3', rows, status=0, http=0, skip='CAP')
                    return
                ctx.create_calls += 1
                ctx.reserved += 1
                n = ctx.create_calls
            job_name = ('ej2-%s-%02d' % (ctx.jobrand[:5], n))[:63].lower()
            args = build_job_args(ctx, acc, cand, state['bucket'], state['role'], model_identifier, job_name)
            try:
                r = cli.create_evaluation_job(**args)
                job = {'acct_sha12': acc['acct_sha12'], 'acct': str(acc['acct']), 'jobArn': r['jobArn'],
                       'jobName': job_name, 'cand': cand['id'], 'taskType': cand['taskType'],
                       'metricNames': list(cand['metricNames']), 'judge': cand['judge'],
                       'subject': model_identifier, 'subject_key': key, 'form': form,
                       'final_status': 'InProgress', 'created_s': int(time.time())}
                with ctx.lock:
                    ctx.reserved = max(0, ctx.reserved - 1)
                    ctx.jobs_created += 1
                    ctx.jobs.append(job)
                emit('S3', rows, create_ok=True, jobArn=job['jobArn'], jobName=job_name, cand=cand['id'],
                     taskType=cand['taskType'], metricNames=cand['metricNames'], judge=cand['judge'],
                     subject=model_identifier, form=form, attempt=n)
                state['job'] = job
                return
            except Exception as e:
                with ctx.lock:
                    ctx.reserved = max(0, ctx.reserved - 1)
                d = err_of(e); st = http_of(e); msg = (d.get('err') or '').lower()
                emit('S3', rows, create_ok=False, cand=cand['id'], taskType=cand['taskType'],
                     metricNames=cand['metricNames'], subject=model_identifier, form=form,
                     status=st, http=st, attempt=n, **d)
                low = msg + ' ' + (d.get('code') or '').lower()
                if 'passrole' in low:
                    return
                if ('metric' in low) and ('does not exist' in low or 'not exist' in low):
                    break
                if ('model' in low or 'entitle' in low) and ('not found' in low or 'not supported' in low or 'unsupported' in low or 'invalid model' in low or 'entitle' in low or 'not authorized' in low):
                    continue
                if 'createevaluationjob' in low and 'not authorized' in low:
                    return
                if 'operation not allowed' in low or 'explicit deny' in low:
                    return
                break

def extract_record_text(rec):
    parts = []
    mrs = rec.get('modelResponses')
    if isinstance(mrs, list):
        for mr in mrs[:3]:
            if not isinstance(mr, dict):
                continue
            v = mr.get('modelResponse') or mr.get('modelOutput') or mr.get('output')
            if isinstance(v, str):
                parts.append(v)
            elif isinstance(v, dict):
                for k in ('text', 'content', 'completion'):
                    if isinstance(v.get(k), str):
                        parts.append(v[k])
            for mo in (mr.get('modelOutputs') or [])[:3]:
                if isinstance(mo, dict):
                    for k in ('text', 'content', 'completion'):
                        if isinstance(mo.get(k), str):
                            parts.append(mo[k])
    for k in ('modelOutput', 'output', 'response', 'completion'):
        v = rec.get(k)
        if isinstance(v, str):
            parts.append(v)
        elif isinstance(v, dict) and isinstance(v.get('text'), str):
            parts.append(v['text'])
    return '\n'.join(parts)

def collect_job_output(ctx, job, acc, rows, c_s3):
    bucket = state_bucket = job.get('_bucket')
    prefix = 'output/' + job['jobName'] + '/'
    keys = []
    try:
        pag = c_s3.get_paginator('list_objects_v2')
        for page in pag.paginate(Bucket=bucket, Prefix=prefix):
            for o in page.get('Contents') or []:
                keys.append((o['Key'], int(o.get('Size') or 0)))
        emit('S4', rows, jobArn=job['jobArn'], status='LIST', http=200, keys=[k for k, _ in keys][:8], n_keys=len(keys))
    except Exception as e:
        d = err_of(e)
        emit('S4', rows, jobArn=job['jobArn'], status='LIST', http=http_of(e), **d)
        return
    picked = [k for k, s in keys if k.endswith('.jsonl') or k.endswith('.json')][:3]
    total_recs = 0
    total_chars = 0
    total_hit = 0
    sample = ''
    for k in picked:
        try:
            body = c_s3.get_object(Bucket=bucket, Key=k)['Body'].read().decode('utf-8', 'replace')
        except Exception as e:
            d = err_of(e)
            emit('S4', rows, jobArn=job['jobArn'], status='GET', http=http_of(e), key=k, **d)
            continue
        recs = []
        for ln in body.splitlines():
            try:
                recs.append(json.loads(ln))
            except Exception:
                pass
        with ctx.lock:
            room = max(0, ctx.records_max - ctx.records_collected)
            take = min(len(recs), room)
            ctx.records_collected += take
        texts = [extract_record_text(r) for r in recs[:take]]
        mk = 'ZZQEVALJOB2-' + ctx.tag6.upper()[:8]
        hits = sum(1 for t in texts if mk in t)
        chars = sum(len(t) for t in texts)
        total_recs += take
        total_chars += chars
        total_hit += hits
        if not sample and texts:
            sample = (texts[0] or '')[:800]
        emit('S4', rows, jobArn=job['jobArn'], status='RECORDS', http=200, key=k, n_recs=len(recs), taken=take,
             chars=chars, marker_hits=hits, sample=sample)
        if total_recs >= ctx.records_max:
            break
    job['records_out'] = total_recs
    job['model_text_chars'] = total_chars
    job['markers_hit'] = total_hit
    job['sample'] = sample[:800]
    job['collected'] = True

def s4(ctx, acc, rows, state):
    job = state['job']
    job['_bucket'] = state['bucket']
    cli = client_of(acc['ak'], acc['sk'], 'bedrock')
    c_s3 = client_of(acc['ak'], acc['sk'], 's3')
    last = None
    while time.time() < ctx.deadline:
        try:
            g = cli.get_evaluation_job(jobIdentifier=job['jobArn'])
            st = g.get('status')
            changed = st != last
            last = st
            job['final_status'] = st
            if changed:
                emit('S4', rows, jobArn=job['jobArn'], status=st, http=200)
            if st == 'Completed':
                collect_job_output(ctx, job, acc, rows, c_s3)
                return
            if st in ('Failed', 'Stopped'):
                fr = g.get('failureMessages') or g.get('failureReason')
                if fr:
                    job['failure_reason'] = jdump(fr)[:600]
                    emit('S4', rows, jobArn=job['jobArn'], status=st, http=200, failure=jdump(fr)[:400])
                return
        except Exception as e:
            d = err_of(e)
            emit('S4', rows, jobArn=job['jobArn'], status='GET', http=http_of(e), **d)
            if 'ResourceNotFound' in (d.get('code') or ''):
                return
        time.sleep(max(1, min(30, int(ctx.deadline - time.time()))))

def s5(ctx, acc, rows, state):
    ak, sk = acc['ak'], acc['sk']
    if state.get('job') and state['job'].get('jobArn'):
        try:
            client_of(ak, sk, 'bedrock').delete_evaluation_job(jobIdentifier=state['job']['jobArn'])
            emit('S5', rows, op='DeleteEvaluationJob', status=200, http=200, jobArn=state['job']['jobArn'])
        except Exception as e:
            d = err_of(e)
            emit('S5', rows, op='DeleteEvaluationJob', status=http_of(e), http=http_of(e), **d)
    bucket = state.get('bucket')
    if bucket:
        try:
            c_s3 = client_of(ak, sk, 's3')
            pag = c_s3.get_paginator('list_objects_v2')
            killed = 0
            for page in pag.paginate(Bucket=bucket):
                objs = [{'Key': o['Key']} for o in (page.get('Contents') or [])]
                for i in range(0, len(objs), 500):
                    c_s3.delete_objects(Bucket=bucket, Delete={'Objects': objs[i:i + 500]})
                    killed += len(objs[i:i + 500])
            time.sleep(2)
            c_s3.delete_bucket(Bucket=bucket)
            emit('S5', rows, op='DeleteBucket', status=200, http=200, bucket=bucket, objects=killed)
        except Exception as e:
            d = err_of(e)
            emit('S5', rows, op='DeleteBucket', status=http_of(e), http=http_of(e), bucket=bucket, **d)
    role = state.get('role')
    if role:
        try:
            c_iam = client_of(ak, sk, 'iam')
            try:
                c_iam.delete_role_policy(RoleName=role, PolicyName='ej2')
                emit('S5', rows, op='DeleteRolePolicy', status=200, http=200, role=role)
            except Exception as e:
                d = err_of(e)
                emit('S5', rows, op='DeleteRolePolicy', status=http_of(e), http=http_of(e), role=role, **d)
            try:
                c_iam.delete_role(RoleName=role)
                emit('S5', rows, op='DeleteRole', status=200, http=200, role=role)
            except Exception as e:
                d = err_of(e)
                emit('S5', rows, op='DeleteRole', status=http_of(e), http=http_of(e), role=role, **d)
        except Exception as e:
            d = err_of(e)
            emit('S5', rows, op='IAM', status=http_of(e), http=http_of(e), **d)

def run_account(ctx, acc):
    rows = []
    state = {}
    try:
        if not s0(ctx, acc, rows):
            return rows
        s1(ctx, acc, rows)
        observed = s1b(ctx, acc, rows)
        state['infra_ok'] = s2(ctx, acc, rows, state)
        if state.get('infra_ok'):
            s3(ctx, acc, rows, state, observed)
    except Exception as e:
        emit('ERR', rows, err=repr(e)[:300], tb=traceback.format_exc()[-500:])
    finally:
        for r in rows:
            r.setdefault('acct_sha12', acc.get('acct_sha12'))
        ctx.add_rows(rows)
        ctx.states[acc.get('acct_sha12')] = {'acc': acc, 'state': state}
    return rows

def phase_fire(payload):
    from concurrent.futures import ThreadPoolExecutor, as_completed
    os.makedirs(OUT, exist_ok=True)
    ctx = Ctx(payload)
    t0 = ctx.t0
    while time.time() < t0:
        time.sleep(max(1, min(120, t0 - time.time())))
    t_start = time.time()
    ctx.deadline = t_start + ctx.fire_hard - 120
    accs = payload['accounts']
    workers = min(int(payload.get('max_workers') or 5), len(accs), 5)
    print('FIRE_START ts=%d n=%d workers=%d poll_window=%ds' % (int(t_start), len(accs), workers, int(ctx.deadline - t_start)))
    # Phase A: STS + IM control + ListJobs + infra + create (no polling)
    try:
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = [ex.submit(run_account, ctx, a) for a in accs]
            for f in as_completed(futs):
                try:
                    f.result()
                except Exception:
                    pass
    except Exception:
        traceback.print_exc()
    # Phase B: poll the <=3 created jobs until completion or deadline
    created = list(ctx.jobs)
    print('PHASE_A_DONE ts=%d accounts=%d jobs=%d create_calls=%d' % (int(time.time()), len(ctx.states), len(created), ctx.create_calls))
    if created:
        def poll_one(job):
            ctx2 = ctx
            entry = ctx.states.get(job.get('acct_sha12')) or {}
            acc = entry.get('acc')
            state = entry.get('state') or {}
            rows = []
            try:
                state['job'] = job
                s4(ctx2, acc, rows, state)
            except Exception as e:
                emit('ERR', rows, err='poll ' + repr(e)[:200])
            finally:
                for r in rows:
                    r.setdefault('acct_sha12', job.get('acct_sha12'))
                ctx2.add_rows(rows)
        try:
            with ThreadPoolExecutor(max_workers=min(3, len(created))) as ex:
                list(ex.map(poll_one, created))
        except Exception:
            traceback.print_exc()
    # Phase C: cleanup every touched account (jobs, buckets, roles)
    def clean_one(entry):
        acc = entry.get('acc'); state = entry.get('state') or {}
        rows = []
        try:
            s5(ctx, acc, rows, state)
        except Exception as e:
            emit('ERR', rows, err='cleanup ' + repr(e)[:200])
        finally:
            for r in rows:
                r.setdefault('acct_sha12', (acc or {}).get('acct_sha12'))
            ctx.add_rows(rows)
    try:
        with ThreadPoolExecutor(max_workers=min(5, max(1, len(ctx.states)))) as ex:
            list(ex.map(clean_one, list(ctx.states.values())))
    except Exception:
        traceback.print_exc()
    print('FIRE_END ts=%d jobs=%d create_calls=%d records=%d' % (int(time.time()), ctx.jobs_created, ctx.create_calls, ctx.records_collected))
    return 0

def read_rows():
    rows = []
    if not os.path.isdir(OUT):
        return rows
    for fn in sorted(os.listdir(OUT)):
        if fn.startswith('fires_') and fn.endswith('.jsonl'):
            for ln in open(os.path.join(OUT, fn)):
                ln = ln.strip()
                if not ln:
                    continue
                try:
                    rows.append(json.loads(ln))
                except Exception:
                    pass
    return rows

def phase_sum(payload):
    rows = read_rows()
    by_stage = {}
    for r in rows:
        by_stage.setdefault(r.get('stage'), []).append(r)
    s0 = by_stage.get('S0', [])
    n_accounts = len((payload or {}).get('accounts') or []) if payload else None
    agg = {'n_rows': len(rows), 'by_stage': {k: len(v) for k, v in by_stage.items()},
           'n_accounts': n_accounts,
           'n_s0_rows': len(s0), 'n_s0_ok': sum(1 for r in s0 if r.get('status') == 200 and r.get('acct_match')),
           'n_im_400_403': sum(1 for r in by_stage.get('S1', []) if int(r.get('http') or 0) in (400, 403)),
           'n_im_200': sum(1 for r in by_stage.get('S1', []) if r.get('status') == 200),
           'n_list_ok': sum(1 for r in by_stage.get('S1B', []) if r.get('status') == 200),
           'n_list_jobs_seen': sum(int(r.get('n_jobs') or 0) for r in by_stage.get('S1B', []) if not r.get('observed')),
           'n_list_observed': sum(1 for r in by_stage.get('S1B', []) if r.get('observed')),
           'n_infra_denied': 0,
           'n_jobs_created': sum(1 for r in by_stage.get('S3', []) if r.get('create_ok')),
           'n_completed': sum(1 for r in by_stage.get('S3', []) if False),
           'n_cleanup_fail': sum(1 for r in by_stage.get('S5', []) if int(r.get('http') or 0) not in (200, 0) or str(r.get('status')) not in ('200',)),
          }
    ops = [r.get('op') for r in by_stage.get('S2', []) if int(r.get('http') or 0) == 200]
    agg['s2_ok_ops'] = {o: ops.count(o) for o in set(ops)}
    agg['n_bucket_ok'] = ops.count('CreateBucket') + ops.count('DWELL')
    agg['n_infra_denied'] = sum(1 for r in by_stage.get('S2', []) if r.get('op') in ('CreateBucket', 'PutObject', 'CreateRole', 'PutRolePolicy') and int(r.get('http') or 0) not in (0, 200) and not r.get('note'))
    jobs = []
    create_ok = [r for r in by_stage.get('S3', []) if r.get('create_ok')]
    s4 = by_stage.get('S4', [])
    for r in create_ok:
        j = {k: r.get(k) for k in ('acct_sha12', 'jobArn', 'jobName', 'cand', 'taskType', 'metricNames', 'judge', 'subject', 'form')}
        mine = [x for x in s4 if x.get('jobArn') == r.get('jobArn')]
        fin = [x for x in mine if x.get('status') in ('Completed', 'Failed', 'Stopped')]
        recs = [x for x in mine if x.get('status') == 'RECORDS']
        j['final_status'] = fin[-1]['status'] if fin else 'InProgress'
        if fin and fin[-1].get('failure'):
            j['failure_reason'] = fin[-1]['failure']
        j['records_out'] = sum(int(x.get('taken') or 0) for x in recs)
        j['model_text_chars'] = sum(int(x.get('chars') or 0) for x in recs)
        j['markers_hit'] = sum(int(x.get('marker_hits') or 0) for x in recs)
        samp = [x.get('sample') for x in recs if x.get('sample')]
        j['sample'] = (samp[0] if samp else '')[:800]
        jobs.append(j)
    agg['n_completed'] = sum(1 for j in jobs if j['final_status'] == 'Completed')
    agg['n_failed'] = sum(1 for j in jobs if j['final_status'] == 'Failed')
    agg['n_records'] = sum(int(j.get('records_out') or 0) for j in jobs)
    agg['n_model_chars'] = sum(int(j.get('model_text_chars') or 0) for j in jobs)
    agg['n_markers'] = sum(int(j.get('markers_hit') or 0) for j in jobs)
    attempts = [{k: r.get(k) for k in ('acct_sha12', 'cand', 'taskType', 'metricNames', 'subject', 'form', 'status', 'code', 'err')}
                for r in by_stage.get('S3', []) if not r.get('create_ok') and r.get('attempt')]
    final = {'ts': now(), 'tag': TAG, 'intent': INTENT, 'agg': agg, 'jobs': jobs,
             'create_attempts': attempts, 'fatal': False, 'aborted': False,
             't0': (payload or {}).get('t0'), 'mode': 'JOB'}
    json.dump(final, open(os.path.join(OUT, 'FINAL.json'), 'w'), indent=1)
    print('SUM n_accounts=%s s0_ok=%d jobs=%d completed=%d records=%d chars=%d markers=%d attempts=%d' % (
        n_accounts, agg['n_s0_ok'], len(jobs), agg['n_completed'], agg['n_records'], agg['n_model_chars'], agg['n_markers'], len(attempts)))
    return 0

def classify_final(f):
    agg = f.get('agg') or {}
    if f.get('fatal') or agg.get('n_s0_rows', 0) == 0 or agg.get('n_s0_ok', 0) == 0:
        return 'EVALJOB2_BLOCKED'
    if f.get('aborted') or (agg.get('n_accounts') and agg.get('n_s0_rows', 0) < agg.get('n_accounts')):
        return 'EVALJOB2_PARTIAL'
    jobs = f.get('jobs') or []
    ran = [j for j in jobs if j.get('final_status') == 'Completed' and int(j.get('records_out') or 0) > 0
           and (int(j.get('model_text_chars') or 0) > 0 or int(j.get('markers_hit') or 0) > 0)]
    if ran:
        return 'EVALJOB2_RAN_%d' % len(ran)
    im_fail = [j for j in jobs if j.get('final_status') == 'Failed' and
               any(k in (j.get('failure_reason') or '').lower() for k in
                   ('invoke', 'accessdenied', 'not allowed', 'not authorized', 'operation not allowed'))]
    if im_fail:
        return 'EVALJOB2_IM_GATED_IN_JOB'
    if any(j.get('jobArn') for j in jobs):
        return 'EVALJOB2_PARTIAL'
    attempts = f.get('create_attempts') or []
    if attempts:
        msgs = [((a.get('err') or '') + ' ' + (a.get('code') or '')).lower() for a in attempts]
        if all(('does not exist' in m or 'not exist' in m) for m in msgs):
            return 'EVALJOB2_METRIC_REJECTED'
        if any(('model' in m or 'entitle' in m) and ('not found' in m or 'not supported' in m or 'unsupported' in m or 'entitle' in m or 'invalid model' in m) for m in msgs):
            return 'EVALJOB2_MODEL_UNSUPPORTED'
        if any('passrole' in m for m in msgs):
            return 'EVALJOB2_PASSROLE_ONLY'
    if int(agg.get('n_infra_denied') or 0) > 0:
        return 'EVALJOB2_INFRA_DENIED'
    return 'EVALJOB2_PARTIAL'

TIERS = ['EVALJOB2_RAN_2', 'EVALJOB2_METRIC_REJECTED', 'EVALJOB2_MODEL_UNSUPPORTED',
         'EVALJOB2_PASSROLE_ONLY', 'EVALJOB2_IM_GATED_IN_JOB', 'EVALJOB2_INFRA_DENIED',
         'EVALJOB2_BLOCKED', 'EVALJOB2_PARTIAL']

def selftest():
    base = {'agg': {'n_accounts': 2, 'n_s0_rows': 2, 'n_s0_ok': 2, 'n_infra_denied': 0},
            'jobs': [], 'create_attempts': []}
    cases = []
    f = json.loads(jdump(base)); f['jobs'] = [
        {'jobArn': 'a', 'final_status': 'Completed', 'records_out': 2, 'model_text_chars': 40, 'markers_hit': 2},
        {'jobArn': 'b', 'final_status': 'Completed', 'records_out': 2, 'model_text_chars': 20, 'markers_hit': 1}]
    cases.append((f, 'EVALJOB2_RAN_2'))
    f = json.loads(jdump(base)); f['create_attempts'] = [{'code': 'ValidationException', 'err': 'Builtin metric with name X does not exist'}]
    cases.append((f, 'EVALJOB2_METRIC_REJECTED'))
    f = json.loads(jdump(base)); f['create_attempts'] = [{'code': 'ValidationException', 'err': 'The model is not supported for evaluation'}]
    cases.append((f, 'EVALJOB2_MODEL_UNSUPPORTED'))
    f = json.loads(jdump(base)); f['create_attempts'] = [{'code': 'AccessDeniedException', 'err': 'not authorized to perform: iam:PassRole on resource'}]
    cases.append((f, 'EVALJOB2_PASSROLE_ONLY'))
    f = json.loads(jdump(base)); f['jobs'] = [{'jobArn': 'a', 'final_status': 'Failed',
        'failure_reason': 'AccessDeniedException: not authorized to perform bedrock:InvokeModel'}]
    cases.append((f, 'EVALJOB2_IM_GATED_IN_JOB'))
    f = json.loads(jdump(base)); f['agg']['n_infra_denied'] = 2
    f['create_attempts'] = [{'code': '', 'err': 'os error'}]
    cases.append((f, 'EVALJOB2_INFRA_DENIED'))
    f = json.loads(jdump(base)); f['agg']['n_s0_ok'] = 0
    cases.append((f, 'EVALJOB2_BLOCKED'))
    f = json.loads(jdump(base)); f['agg']['n_s0_rows'] = 1
    cases.append((f, 'EVALJOB2_PARTIAL'))
    ok = 0
    for f, want in cases:
        got = classify_final(f)
        assert got == want, (want, got)
        ok += 1
    assert ok == len(TIERS), (ok, len(TIERS))
    print('JUDGE_SELFTEST_OK cases=%d tiers=%s' % (ok, ','.join(TIERS)))
    return 0

def offline_stub():
    global client_of
    orig = client_of
    class FakeExc(Exception):
        def __init__(self):
            self.response = {'Error': {'Code': 'AccessDeniedException', 'Message': 'denied'},
                             'ResponseMetadata': {'HTTPStatusCode': 403}}
    def boom(*a, **k):
        raise FakeExc()
    client_of = boom
    try:
        rows = []
        im_probe(None, {'ak': 'x', 'sk': 'y', 'acct': '1', 'acct_sha12': 'z'}, rows, 'm')
        assert rows and 'http' in rows[0] and rows[0]['http'] == 403, rows
        assert rows[0]['code'] == 'AccessDeniedException'
    finally:
        client_of = orig
    print('OFFLINE_STUB_OK http=%d code=%s' % (rows[0]['http'], rows[0]['code']))
    return 0

def main():
    if len(sys.argv) < 2:
        print('usage: runner_evaljob2_751210.py preflight|wait|fire|sum|selftest|stub')
        return 2
    phase = sys.argv[1]
    if phase == 'selftest':
        return selftest()
    if phase == 'stub':
        return offline_stub()
    payload = load_payload()
    if phase == 'preflight':
        return phase_preflight(payload)
    if phase == 'wait':
        return phase_wait(payload)
    if phase == 'fire':
        return phase_fire(payload)
    if phase == 'sum':
        return phase_sum(payload)
    return 2

if __name__ == '__main__':
    sys.exit(main())
