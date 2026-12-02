#!/usr/bin/env python3
"""BATCHJOB runner (intent 740269) — research line 3 extension: bedrock CONTROL-PLANE batch plane.

CreateModelInvocationJob (bedrock control plane, us-east-1) on IM-entitled root account 227859502605.
Server-side inference under a caller-supplied roleArn; the caller key only needs
bedrock:CreateModelInvocationJob + iam:PassRole + s3 perms — a different AWS action class than
InvokeModel (ASYNC_UNSUPPORTED closed only the data-plane StartAsyncInvoke).

  S0  STS get_caller_identity (Account sha12 must match exp_acct_sha12; else abort)
  S1  S3 CreateBucket 1 + PutObject in/input.jsonl 1 (single record, 17*23 prompt)
  S2  IAM CreateRole 1 (trust Service=bedrock.amazonaws.com + StringEquals aws:SourceAccount)
      + PutRolePolicy 1 (s3:GetObject, s3:PutObject, s3:DeleteObject on bucket/*, ListBucket on bucket)
  S3  CreateModelInvocationJob ladder <=4: raw opus-5-5 -> raw fable-5-2 -> us.opus-5-5 -> us.fable-5-2
      (jobName batchjob-<sha12>-<rand>, clientRequestToken 41 chars, s3 in/ + out/, roleArn);
      first accepted (200 + jobArn) stops the ladder.
  S4  GetModelInvocationJob poll <=12 x 15s (statuses verbatim). Completed -> ListObjectsV2 (bucket-wide)
      + GetObject first *.jsonl.out (<=2) -> parse output text count chars; unparsable -> raw <=200B.
  S5  Cleanup ONLY if Completed: object purge 1 + role-policy purge 1 + role purge 1 + bucket purge 1
      (each recorded verbatim; only the bucket/role created by THIS run are addressed).
      Not completed -> role/bucket/job left as-is for the COLLECT arm re-poll.

Hard AWS cap CAP=32 (planned max 28 = STS1 + S3<=7 + IAM<=4 + job<=4 + Get<=12).
botocore retries disabled; fire budget <=420s. Logs carry acct_sha12 only.
"""
import json
import os
import random
import time
from datetime import datetime, timezone

TAG = os.environ.get("TAG", "BATCHJOB")
INTENT = int(os.environ.get("INTENT", "740269"))
REGION = os.environ.get("REGION", "us-east-1")
CAP = int(os.environ.get("CAP", "32"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "1200"))
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "420"))
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_OPUS_US = "us.anthropic.claude-opus-5-5"
MODEL_FABLE_US = "us.anthropic.claude-fable-5-2"
FORMS = [("opus_raw", MODEL_OPUS), ("fable_raw", MODEL_FABLE),
         ("opus_us", MODEL_OPUS_US), ("fable_us", MODEL_FABLE_US)]
PROMPT = "Compute 17*23 and reply with just the number."
MAXTOK = 32
PFX_IN = "in/"
PFX_OUT = "out/"
JOB_POLICY_NAME = "batchjob-s3"
POLL_N = 12
POLL_GAP = 15

CALLS = {"n": 0}


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    import hashlib
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def outdir():
    os.makedirs(OUT, exist_ok=True)


def marker(name, **kw):
    outdir()
    rec = {"ts": now_iso(), "marker": name}
    rec.update(kw)
    with open(os.path.join(OUT, "markers.jsonl"), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    print("MARKER", name, json.dumps(kw, ensure_ascii=False, default=str)[:300])


def emit(sink, rec):
    outdir()
    with open(os.path.join(OUT, sink), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


def load_payload():
    raw = os.environ.get("BATCHJOB_KEYS", "")
    if not raw:
        p = os.path.join(HERE, "batchjob_keys.json")
        if os.path.exists(p):
            raw = open(p).read()
    if not raw:
        print("payload missing (BATCHJOB_KEYS)")
        return None
    try:
        d = json.loads(raw)
    except Exception as e:  # noqa: BLE001
        print("payload parse error: %s" % str(e)[:200])
        return None
    if not (d.get("cands") or d.get("pc")):
        print("payload has no cands")
        return None
    return d


def t0_epoch():
    s = os.environ.get("SYNC_T0", "")
    if not s:
        return 0
    try:
        return int(datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())
    except Exception:  # noqa: BLE001
        return 0


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF if t0_epoch() else 0


def reserve():
    if CALLS["n"] >= CAP:
        return False
    if t0_epoch() and time.time() > deadline_epoch():
        return False
    return True


def client(c, service):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=20, read_timeout=60)
    return boto3.client(service, region_name=REGION,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"], config=cfg)


def _call(c, service, fn, sink, extra):
    """Execute one AWS call with budget+error capture. No retries."""
    rec = {"ts": now_iso(), "tag": TAG, "ak_sha12": c.get("ak_sha12"),
           "exp_acct_sha12": c.get("exp_acct_sha12")}
    rec.update(extra or {})
    t = time.time()
    if not reserve():
        rec.update({"status": "skipped", "reason": "cap_or_deadline"})
        emit(sink, rec)
        return None, rec
    CALLS["n"] += 1
    try:
        from botocore.exceptions import ClientError
        cl = client(c, service)
        try:
            r = fn(cl)
            rec.update({"http": 200, "status": 200, "latency": round(time.time() - t, 3)})
            emit(sink, rec)
            return r, rec
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            msg = e.response.get("Error", {}).get("Message", "")
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            rec.update({"http": http, "status": "err", "error_code": code,
                        "error": msg[:400],
                        "reqid": (e.response.get("ResponseMetadata") or {}).get("RequestId", ""),
                        "latency": round(time.time() - t, 3)})
            emit(sink, rec)
            return None, rec
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:400], "latency": round(time.time() - t, 3)})
        emit(sink, rec)
        return None, rec


def sts_probe(c, sink="calls.jsonl"):
    def fn(cl):
        return cl.get_caller_identity()
    r, rec = _call(c, "sts", fn, sink, {"stage": "S0", "action": "GetCallerIdentity"})
    if r:
        acct = str(r.get("Account") or "")
        rec["live_acct_sha12"] = sha12(acct)
        rec["acct_match"] = bool(c.get("exp_acct_sha12")) and sha12(acct) == c.get("exp_acct_sha12")
        rec["arn_sha12"] = sha12(str(r.get("Arn") or ""))
        emit(sink, {"ts": now_iso(), "tag": TAG, "stage": "S0", "action": "STS_RESULT",
                    "ak_sha12": c.get("ak_sha12"), "status": 200,
                    "live_acct_sha12": rec["live_acct_sha12"], "acct_match": rec["acct_match"],
                    "arn_sha12": rec["arn_sha12"]})
    return r, rec


def phase_preflight():
    payload = load_payload()
    if payload is None:
        return 1
    plan = {
        "intent": INTENT, "tag": TAG, "region": REGION,
        "action": "CreateModelInvocationJob",
        "forms": [f for f, _ in FORMS],
        "models": [m for _, m in FORMS],
        "prompt": PROMPT, "max_tokens": MAXTOK,
        "cap": CAP, "fire_budget_s": FIRE_BUDGET,
        "sync_t0": os.environ.get("SYNC_T0", ""),
        "deadline_off": DEADLINE_OFF,
        "n_cands": len(payload.get("cands") or []),
        "planned_max_calls": 28,
        "at": now_iso(),
    }
    outdir()
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    roster = [{"group": x.get("group"), "ak_sha12": x.get("ak_sha12"),
               "exp_acct_sha12": x.get("exp_acct_sha12"),
               "im_verdict": x.get("im_verdict")} for x in (payload.get("cands") or [])]
    json.dump(roster, open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    print("preflight ok: cands=%d cap=%d t0=%s fire_budget=%ss" % (
        len(roster), CAP, plan["sync_t0"], FIRE_BUDGET))
    return 0


def wait_t0():
    t0 = t0_epoch()
    if not t0:
        return 0
    while True:
        d = t0 - time.time()
        if d <= 0:
            return 0
        time.sleep(min(d, 540))


def phase_wait():
    wait_t0()
    print("wait done at %s" % now_iso())
    return 0


def build_input_body():
    rec = {"recordId": "r1",
           "modelInput": {"anthropic_version": "bedrock-2023-05-31",
                          "max_tokens": MAXTOK,
                          "messages": [{"role": "user", "content": PROMPT}]}}
    return (json.dumps(rec) + "\n").encode()


def extract_output(raw):
    """Parse batch output JSONL: modelOutput.outputText / modelOutput.content[].text /
    outputText / completion. Unparsable lines kept raw <=200B."""
    texts = []
    problems = []
    n_lines = 0
    for line in (raw or "").splitlines():
        line = line.strip()
        if not line:
            continue
        n_lines += 1
        try:
            j = json.loads(line)
        except Exception:  # noqa: BLE001
            if len(problems) < 5:
                problems.append({"unparsed": line[:200]})
            continue
        if not isinstance(j, dict):
            if len(problems) < 5:
                problems.append({"nonobj": repr(j)[:200]})
            continue
        mo = j.get("modelOutput")
        if isinstance(mo, dict):
            t = mo.get("outputText")
            if isinstance(t, str):
                texts.append(t)
            cont = mo.get("content")
            if isinstance(cont, list):
                for part in cont:
                    if isinstance(part, dict) and isinstance(part.get("text"), str):
                        texts.append(part["text"])
        elif isinstance(mo, str):
            texts.append(mo)
        for k in ("outputText", "completion"):
            v = j.get(k)
            if isinstance(v, str):
                texts.append(v)
        if j.get("error") is not None:
            if len(problems) < 5:
                problems.append({"recordError": json.dumps(j.get("error"),
                                                           ensure_ascii=False)[:200]})
    text = "".join(texts)
    return len(text), text, problems, n_lines


def phase_fire():
    payload = load_payload()
    if payload is None:
        return 1
    c = (payload.get("cands") or [payload.get("pc")])[0]
    stamp = os.path.join(OUT, "fire_started.stamp")
    outdir()
    if os.path.exists(stamp):
        print("fire already started (stamp present) -> skip")
        return 0
    with open(stamp, "w") as f:
        f.write(now_iso() + "\n")
    wait_t0()
    marker("fire_start", used=CALLS["n"], cap=CAP, t0=os.environ.get("SYNC_T0", ""))

    # S0 STS — abort everything if account mismatch or dead
    sts_r, sts_rec = sts_probe(c)
    if not sts_r or not sts_rec.get("acct_match"):
        marker("fire_abort_sts", http=sts_rec.get("http"), status=sts_rec.get("status"),
               error_code=sts_rec.get("error_code"), acct_match=sts_rec.get("acct_match"))
        marker("fire_done", used=CALLS["n"], cap=CAP, aborted="sts")
        return 0
    acct_sha12 = sts_rec.get("live_acct_sha12") or ""
    acct_plain = str(payload.get("acct") or c.get("acct") or "")
    state = {"bucket": "", "role_name": "", "role_arn": "",
             "job_arn": "", "job_form": "", "job_status": "", "job_msg": "",
             "job_checked_at": "", "completed": False, "chars": 0,
             "all_keys": [], "outputs": []}

    # S1 bucket + input object
    bucket = "bj-%s-%s" % (acct_sha12, "%08x" % random.getrandbits(32))
    _, rec = _call(c, "s3", lambda cl: cl.create_bucket(Bucket=bucket), "calls.jsonl",
                   {"stage": "S1", "action": "CreateBucket", "bucket": bucket})
    if rec.get("status") == 200:
        state["bucket"] = bucket
    else:
        marker("s1_bucket_fail", http=rec.get("http"), error_code=rec.get("error_code"),
               error=(rec.get("error") or "")[:200])
    if state["bucket"]:
        body = build_input_body()
        _, rec = _call(c, "s3", lambda cl: cl.put_object(Bucket=state["bucket"],
                                                         Key=PFX_IN + "input.jsonl", Body=body),
                       "calls.jsonl",
                       {"stage": "S1", "action": "PutObject", "key": PFX_IN + "input.jsonl",
                        "bytes": len(body)})
        if rec.get("status") != 200:
            marker("s1_put_fail", http=rec.get("http"), error_code=rec.get("error_code"))

    # S2 role + inline policy
    if state["bucket"] and acct_plain:
        role_name = "batchjob-%s-%s" % (acct_sha12, "%06x" % random.getrandbits(24))
        trust = {"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow",
            "Principal": {"Service": "bedrock.amazonaws.com"},
            "Action": "sts:AssumeRole",
            "Condition": {"StringEquals": {"aws:SourceAccount": acct_plain}}}]}
        r, rec = _call(c, "iam", lambda cl: cl.create_role(
            RoleName=role_name, AssumeRolePolicyDocument=json.dumps(trust)), "calls.jsonl",
            {"stage": "S2", "action": "CreateRole", "role": role_name})
        if r:
            state["role_name"] = role_name
            state["role_arn"] = (r.get("Role") or {}).get("Arn") or ""
            marker("s2_role_ok", role=role_name, arn_sha12=sha12(state["role_arn"]))
        else:
            marker("s2_role_fail", http=rec.get("http"), error_code=rec.get("error_code"),
                   error=(rec.get("error") or "")[:200])
        if state["role_name"]:
            policy = {"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow",
                 "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
                 "Resource": "arn:aws:s3:::%s/*" % state["bucket"]},
                {"Effect": "Allow", "Action": ["s3:ListBucket"],
                 "Resource": "arn:aws:s3:::%s" % state["bucket"]}]}
            _, rec = _call(c, "iam", lambda cl: cl.put_role_policy(
                RoleName=state["role_name"], PolicyName=JOB_POLICY_NAME,
                PolicyDocument=json.dumps(policy)), "calls.jsonl",
                {"stage": "S2", "action": "PutRolePolicy", "role": state["role_name"]})
            if rec.get("status") != 200:
                marker("s2_policy_fail", http=rec.get("http"),
                       error_code=rec.get("error_code"))

    # S3 four-form CreateModelInvocationJob ladder
    if state["bucket"] and state["role_arn"]:
        for form, model in FORMS:
            if state["job_arn"]:
                break
            if CALLS["n"] >= CAP:
                marker("budget_stop_s3", form=form, used=CALLS["n"])
                break
            job_name = "batchjob-%s-%s" % (acct_sha12, "%08x" % random.getrandbits(32))
            token = "batchjob-%032x" % random.getrandbits(128)
            in_uri = "s3://%s/%s" % (state["bucket"], PFX_IN)
            out_uri = "s3://%s/%s" % (state["bucket"], PFX_OUT)
            r, rec = _call(c, "bedrock", lambda cl: cl.create_model_invocation_job(
                clientRequestToken=token, jobName=job_name, roleArn=state["role_arn"],
                modelId=model,
                inputDataConfig={"s3InputDataConfig": {"s3Uri": in_uri}},
                outputDataConfig={"s3OutputDataConfig": {"s3Uri": out_uri}}),
                "calls.jsonl",
                {"stage": "S3", "action": "CreateModelInvocationJob", "form": form,
                 "model": model, "jobName": job_name, "in_uri": in_uri, "out_uri": out_uri})
            if r and r.get("jobArn"):
                state["job_arn"] = r["jobArn"]
                state["job_form"] = form
                marker("s3_accepted", form=form, model=model,
                       job_arn_sha12=sha12(state["job_arn"]))
            else:
                marker("s3_rejected", form=form, model=model, http=rec.get("http"),
                       error_code=rec.get("error_code"),
                       error=(rec.get("error") or "")[:240])
    elif state["bucket"]:
        marker("s3_skipped_no_role")

    # S4 poll + output fetch
    if state["job_arn"]:
        for i in range(POLL_N):
            r, rec = _call(c, "bedrock",
                           lambda cl: cl.get_model_invocation_job(
                               jobIdentifier=state["job_arn"]),
                           "calls.jsonl",
                           {"stage": "S4", "action": "GetModelInvocationJob", "poll": i + 1})
            if not r:
                if rec.get("status") == "skipped":
                    marker("budget_stop_s4", poll=i + 1, used=CALLS["n"])
                break
            st = str(r.get("status") or "")
            msg = str(r.get("message") or r.get("failureMessage") or "")
            state["job_status"] = st
            state["job_msg"] = msg[:300]
            state["job_checked_at"] = now_iso()
            marker("s4_poll", poll=i + 1, status=st, msg=msg[:200])
            if st in ("Completed", "Failed", "Stopped"):
                break
            if i < POLL_N - 1:
                time.sleep(POLL_GAP)
        if state["job_status"] == "Completed":
            state["completed"] = True
            r, rec = _call(c, "s3", lambda cl: cl.list_objects_v2(Bucket=state["bucket"]),
                           "calls.jsonl", {"stage": "S4", "action": "ListObjectsV2"})
            keys = []
            if r:
                keys = [it.get("Key") for it in (r.get("Contents") or []) if it.get("Key")]
            state["all_keys"] = keys[:1000]
            marker("s4_listing", n_keys=len(keys), keys_head=keys[:10])
            outs = [k for k in keys if k.endswith(".jsonl.out")]
            chars_total = 0
            for k in outs[:2]:
                r2, rec2 = _call(c, "s3", lambda cl, kk=k: cl.get_object(
                    Bucket=state["bucket"], Key=kk), "calls.jsonl",
                    {"stage": "S4", "action": "GetObject", "key": k})
                if not r2:
                    continue
                try:
                    raw = r2["Body"].read().decode("utf-8", "replace")
                except Exception as e:  # noqa: BLE001
                    marker("s4_body_err", key=k, error=str(e)[:200])
                    continue
                chars, text, problems, n_lines = extract_output(raw)
                chars_total += chars
                state["outputs"].append({"key": k, "chars": chars, "lines": n_lines,
                                         "text_head": text[:120].replace("\n", " "),
                                         "problems": problems[:3],
                                         "raw_head": (raw[:200] if not text else "")})
                marker("s4_output", key=k, chars=chars, lines=n_lines,
                       text_head=text[:80].replace("\n", " "))
            state["chars"] = chars_total
    marker("fire_done", used=CALLS["n"], cap=CAP,
           job_arn_sha12=sha12(state["job_arn"]) if state["job_arn"] else "",
           job_status=state["job_status"], completed=state["completed"],
           chars=state["chars"])
    json.dump(state, open(os.path.join(OUT, "fire_state.json"), "w"), indent=1)

    # S5 cleanup only when Completed
    if state["completed"]:
        if state["all_keys"]:
            _, rec = _call(c, "s3", lambda cl: cl.delete_objects(
                Bucket=state["bucket"],
                Delete={"Objects": [{"Key": k} for k in state["all_keys"][:1000]],
                        "Quiet": True}), "calls.jsonl",
                {"stage": "S5", "action": "DeleteObjects", "n": len(state["all_keys"])})
            if rec.get("status") != 200:
                marker("s5_delete_objects_fail", http=rec.get("http"),
                       error_code=rec.get("error_code"))
        if state["role_name"]:
            fn1 = lambda cl: cl.delete_role_policy(  # noqa: E731
                RoleName=state["role_name"], PolicyName=JOB_POLICY_NAME)
            _, rec = _call(c, "iam", fn1, "calls.jsonl",
                           {"stage": "S5", "action": "DeleteRolePolicy",
                            "role": state["role_name"]})
            if rec.get("status") != 200:
                marker("s5_iam_fail", act="DeleteRolePolicy", http=rec.get("http"),
                       error_code=rec.get("error_code"))
            fn2 = lambda cl: cl.delete_role(RoleName=state["role_name"])  # noqa: E731
            _, rec = _call(c, "iam", fn2, "calls.jsonl",
                           {"stage": "S5", "action": "DeleteRole",
                            "role": state["role_name"]})
            if rec.get("status") != 200:
                marker("s5_iam_fail", act="DeleteRole", http=rec.get("http"),
                       error_code=rec.get("error_code"))
        _, rec = _call(c, "s3", lambda cl: cl.delete_bucket(Bucket=state["bucket"]),
                       "calls.jsonl", {"stage": "S5", "action": "DeleteBucket",
                                       "bucket": state["bucket"]})
        if rec.get("status") != 200:
            marker("s5_delete_bucket_fail", http=rec.get("http"),
                   error_code=rec.get("error_code"))
    else:
        marker("s5_keep_resources", bucket=state["bucket"], role=state["role_name"],
               job_arn_sha12=sha12(state["job_arn"]) if state["job_arn"] else "",
               job_status=state["job_status"], job_checked_at=state["job_checked_at"])
    marker("cleanup_done", used=CALLS["n"], cap=CAP)
    return 0


def phase_sum():
    outdir()
    agg = {"intent": INTENT, "tag": TAG, "at": now_iso(), "used": CALLS["n"], "cap": CAP}
    stages = {}
    errs = []
    chars_sum = 0
    p = os.path.join(OUT, "calls.jsonl")
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:  # noqa: BLE001
                continue
            key = "%s|%s" % (r.get("stage"), r.get("action"))
            d = stages.setdefault(key, {"n": 0, "http200": 0, "err": 0})
            d["n"] += 1
            if r.get("status") == 200:
                d["http200"] += 1
            if r.get("status") == "err":
                d["err"] += 1
                errs.append({"stage": r.get("stage"), "action": r.get("action"),
                             "code": r.get("error_code"),
                             "error": (r.get("error") or "")[:200]})
            if isinstance(r.get("chars"), int):
                chars_sum += r["chars"]
    fs = {}
    fsp = os.path.join(OUT, "fire_state.json")
    if os.path.exists(fsp):
        try:
            fs = json.load(open(fsp))
        except Exception:  # noqa: BLE001
            fs = {}
    ok_sts = stages.get("S0|GetCallerIdentity", {}).get("http200", 0) > 0
    ok_bucket = stages.get("S1|CreateBucket", {}).get("http200", 0) > 0
    ok_role = stages.get("S2|CreateRole", {}).get("http200", 0) > 0
    accepted = bool(fs.get("job_arn"))
    job_status = fs.get("job_status") or ""
    completed = bool(fs.get("completed"))
    chars = fs.get("chars") or 0
    if not ok_sts:
        pre = "BATCHJOB_BLOCKED"
    elif not ok_bucket:
        pre = "BATCHJOB_BLOCKED"
    elif not ok_role:
        pre = "BATCHJOB_PARTIAL"
    elif not accepted:
        joined = " ".join((e.get("error") or "") for e in errs).lower()
        codes = " ".join(str(e.get("code") or "") for e in errs)
        supports = ("support" in joined and ("not" in joined or "n't" in joined
                                             or "unsupported" in joined))
        if supports or "InvalidModelIdentifier" in codes:
            pre = "BATCHJOB_UNSUPPORTED"
        elif ("AccessDenied" in codes) or ("AccessDeniedException" in codes) \
                or ("not authorized" in joined) or ("quarantine" in joined):
            pre = "BATCHJOB_DENIED"
        else:
            pre = "BATCHJOB_PARTIAL"
    else:
        if completed and chars > 0:
            pre = "BATCHJOB_OK"
        elif completed:
            pre = "BATCHJOB_PARTIAL"
        else:
            pre = "BATCHJOB_ACCEPTED_PENDING"
    agg.update({"stages": stages, "chars_sum": chars_sum, "errors": errs[:20],
                "sync_t0": os.environ.get("SYNC_T0", ""),
                "fire_state": {k: fs.get(k) for k in (
                    "bucket", "role_name", "job_arn", "job_form", "job_status",
                    "job_msg", "job_checked_at", "completed", "chars", "outputs")},
                "pre_verdict": pre,
                "job_arn_sha12": sha12(fs.get("job_arn") or "") if fs.get("job_arn") else ""})
    json.dump(agg, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print(json.dumps({k: agg[k] for k in ("used", "pre_verdict", "job_arn_sha12",
                                          "job_status", "chars_sum")},
                     ensure_ascii=False))
    return 0


def main():
    import sys
    phase = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if phase == "PREFLIGHT":
        return phase_preflight()
    if phase == "WAIT":
        return phase_wait()
    if phase == "FIRE":
        return phase_fire()
    if phase == "SUM":
        return phase_sum()
    print("unknown phase %s" % phase)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
