#!/usr/bin/env python3
"""ASYNCPROBE2 runner (intent 749208; fixes ASYNCPROBE_BLOCKED KeyError 'acct_sha12').

bedrock-runtime StartAsyncInvoke support probe: 3 accounts x 4 model forms
(opus-5-5 / fable-5-2 x bare + us. cross-region profile form).

Stages (single region us-east-1):
  S0  STS GetCallerIdentity per account (expected account match)
  S4  sync InvokeModel control opus-5-5 bare (gate evidence; expected 400 on IM-gated roster)
  S4b sync InvokeModel control fable-5-2 bare (same-batch gate comparison)
  S1  StartAsyncInvoke modelId=anthropic.claude-opus-5-5 (bare)
  S1b StartAsyncInvoke modelId=us.anthropic.claude-opus-5-5 (profile form)
  S2a StartAsyncInvoke modelId=anthropic.claude-fable-5-2 (bare)
  S2b StartAsyncInvoke modelId=us.anthropic.claude-fable-5-2 (profile form)
  S3  GetAsyncInvoke poll for every invocationArn (poll#1 immediate, sleep 30s, poll#2)
  SUM aggregate -> FINAL.json

Defect fix carried from ASYNCPROBE-COLLECT (fact#749172): sealed cands may omit
acct_sha12 -> a12 = cand.get("acct_sha12") or sha12(cand["acct"]).

Discipline:
 - outputDataConfig s3Uri = s3://<acct_sha12>-asyncprobe2-nonexistent/out/  (never created, never written)
 - clientRequestToken deterministic per intent/acct/model form
 - no CreateBucket, no CreateAccessKey, no enumeration, single region
 - logs carry acct_sha12 only; CAP=40 / WALL=180 hard gates
"""
import json
import os
import re
import sys
import time

try:
    CN = re.compile(r"[（(]?\s*(cn|china|tencent|alibaba|aliyun|huawei|baidu|deepseek|moonshot|zhipu|"
                    r"中国|北京|上海|深圳|杭州|腾讯|阿里|华为|百度|字节|火山|"
                    r"cloudsway|Cloudsway|byteplus|BytePlus|volces|Volces)|\.cn\b")
except Exception:
    CN = None

TAG = "ASYNCPROBE2"
INTENT = 749208
REGION = "us-east-1"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_OPUS_PROFILE = "us.anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_FABLE_PROFILE = "us.anthropic.claude-fable-5-2"
CAP = 40
WALL = 180
PROMPT = "Compute 17*23. Reply with just the number."
MAXTOK = 16
ANTHROPIC_VERSION = "bedrock-2023-05-31"
HONEY = ("PN6P", "P9NY", "YUSR")
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
T0_EPOCH = int((os.environ.get("T0_EPOCH") or "0").strip() or 0)
START_TS = int(time.time())


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def sha12(s):
    import hashlib
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def rjson(p, d=None):
    try:
        return json.load(open(p))
    except Exception:
        return d


def wjson(p, obj):
    os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1, default=str)
    os.replace(tmp, p)


def wjsonl(p, rows):
    os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    with open(p, "a") as f:
        for r in rows:
            f.write(json.dumps(r, default=str) + "\n")


def log(msg):
    print(msg, flush=True)


def cap_total():
    v = os.environ.get("CAP")
    return int(v) if (v and v.strip().isdigit()) else CAP


def wall_total():
    v = os.environ.get("WALL")
    return int(v) if (v and v.strip().isdigit()) else WALL


def sealed_env():
    raw = os.environ.get("ASYNCPROBE2_KEYS")
    if not raw:
        raise SystemExit("ASYNCPROBE2_KEYS missing")
    p = json.loads(raw)
    if int(p.get("intent", 0)) != INTENT:
        raise SystemExit("sealed intent mismatch: %r" % p.get("intent"))
    cands = p.get("cands") or []
    if len(cands) != 3:
        raise SystemExit("cands n=%d != 3" % len(cands))
    for c in cands:
        for k in ("acct", "ak", "sk", "ak_sha12", "sk_sha12", "role"):
            if not c.get(k):
                raise SystemExit("cand missing %s" % k)
        if sha12(c["ak"]) != c["ak_sha12"] or sha12(c["sk"]) != c["sk_sha12"]:
            raise SystemExit("cand sha12 mismatch for %s" % c["acct"])
        if any(h in c["ak"] for h in HONEY) or any(h in c["sk"] for h in HONEY):
            raise SystemExit("honeypot tail hit")
        if CN is not None and (CN.search(c["acct"]) or CN.search(c["role"])):
            raise SystemExit("CN hit")
    roles = sorted(c["role"] for c in cands)
    if roles != ["gold", "im_gated", "im_gated"]:
        raise SystemExit("unexpected role mix: %r" % roles)
    return p


def err_fields(e):
    d = {"http": None, "err_code": type(e).__name__, "err": str(e)[:600]}
    resp = getattr(e, "response", None) or {}
    md = resp.get("ResponseMetadata") or {}
    if md.get("HTTPStatusCode"):
        d["http"] = md["HTTPStatusCode"]
    err = resp.get("Error") or {}
    if err.get("Code"):
        d["err_code"] = err.get("Code")
    if err.get("Message"):
        d["err"] = str(err.get("Message"))[:600]
    if not d["http"]:
        for k in ("ClientError", "ParamValidationError", "EndpointConnectionError"):
            if k in d["err_code"]:
                d["err_code"] = k
                break
    return d


def anthropic_body():
    return {"anthropic_version": ANTHROPIC_VERSION, "max_tokens": MAXTOK,
            "messages": [{"role": "user", "content": PROMPT}]}


# ---- classification (shared spec with build_judge; collect arm recomputes independently)

MODEL_ERR = re.compile(
    r"(not supported|unsupported|not available|doesn't support|does not support|"
    r"isn't supported|not enabled for|invalid model|model identifier)", re.I)
IAM_ERR = re.compile(
    r"(not authorized|access ?denied|denied|unauthor|forbidden|operation not allowed|"
    r"not allowed for this account|not allowed from|no identity-based policy)", re.I)
S3_ERR = re.compile(
    r"(s3|bucket|nosuchbucket|does not exist|putobject|outputdataconfig|access ?denied)", re.I)


def classify_attempt(rec):
    """-> accepted | unsupported | gated | other"""
    if rec.get("invocationArn"):
        return "accepted"
    msg = (rec.get("err") or "") + " " + (rec.get("err_code") or "")
    if IAM_ERR.search(msg):
        return "gated"
    if MODEL_ERR.search(msg):
        return "unsupported"
    return "other"


def classify_poll(p):
    st = (p.get("status") or "").strip()
    fm = p.get("failureMessage") or ""
    if st == "Failed":
        return "failed_s3" if S3_ERR.search(fm) else "failed_other"
    if st == "Completed":
        return "completed"
    if st == "InProgress":
        return "inprogress"
    return "unknown"


def _is_none_rec(rec):
    return rec.get("http") is None and (rec.get("err_code") or "") != "CAP_REACHED"


def judge_rows(rows):
    """Mechanical verdict from per-account rows. Returns dict.

    Tiers (ASYNCPROBE2): BLOCKED / PARTIAL / CONTROL_FAIL / UNSUPPORTED / GATED /
    ACCEPTED_n / BYPASS_n / MIXED_n.
    BYPASS_n = every accepted account had async jobArn while its same-batch sync
    InvokeModel stayed 400/403 (support + IM account-gate bypass = new channel).
    """
    c = {k: 0 for k in (
        "n_rows", "sts_ok", "sts_acct_mismatch", "control_ok", "control_attempts",
        "sync_attempts", "sync_ok_accts", "sync_gated_accts", "sync_none",
        "async_attempts", "async_none", "jobarn", "accepted_accts", "bypass_accts",
        "rejected_model", "rejected_iam", "rejected_other",
        "polls", "poll_s3fail", "poll_inprogress", "poll_completed", "poll_other")}
    per = []
    for r in rows or []:
        c["n_rows"] += 1
        sts = r.get("sts") or {}
        if sts.get("http") == 200:
            c["sts_ok"] += 1
            if sts.get("account") and r.get("acct") and sts["account"] != r["acct"]:
                c["sts_acct_mismatch"] += 1
        ctl = r.get("control") or {}
        c["control_attempts"] += 1
        if ctl.get("http") == 200 and (ctl.get("chars") or 0) > 0:
            c["control_ok"] += 1
        syncs = r.get("sync") or [ctl]
        sync200 = sync400 = False
        for s in syncs:
            c["sync_attempts"] += 1
            if _is_none_rec(s):
                c["sync_none"] += 1
            if s.get("http") == 200 and (s.get("chars") or 0) > 0:
                sync200 = True
            if s.get("http") in (400, 403):
                sync400 = True
        if sync200:
            c["sync_ok_accts"] += 1
        if sync400 and not sync200:
            c["sync_gated_accts"] += 1
        acc = {"acct_sha12": r.get("acct_sha12"), "role": r.get("role"), "attempts": {},
               "sync_ok": sync200, "sync_gated": sync400 and not sync200}
        accepted_here = 0
        for a in r.get("async") or []:
            c["async_attempts"] += 1
            if _is_none_rec(a):
                c["async_none"] += 1
            k = classify_attempt(a)
            if k == "accepted":
                c["jobarn"] += 1
                accepted_here += 1
            elif k == "unsupported":
                c["rejected_model"] += 1
            elif k == "gated":
                c["rejected_iam"] += 1
            else:
                c["rejected_other"] += 1
            acc["attempts"][a.get("stage")] = k
        if accepted_here:
            c["accepted_accts"] += 1
            if acc["sync_gated"]:
                c["bypass_accts"] += 1
        for p in r.get("polls") or []:
            c["polls"] += 1
            k = classify_poll(p)
            if k == "failed_s3":
                c["poll_s3fail"] += 1
            elif k == "inprogress":
                c["poll_inprogress"] += 1
            elif k == "completed":
                c["poll_completed"] += 1
            else:
                c["poll_other"] += 1
        per.append(acc)
    gold_attempts = [a for r in (rows or []) if r.get("role") == "gold" for a in (r.get("async") or [])]
    gold_unsup = sum(1 for a in gold_attempts if classify_attempt(a) == "unsupported")
    all_attempts = [a for r in (rows or []) for a in (r.get("async") or [])]
    all_gated = bool(all_attempts) and all(classify_attempt(a) == "gated" for a in all_attempts)
    deadline_hit = bool(os.environ.get("FIRE_DEADLINE_HIT") == "1")
    v, reason = "ASYNCPROBE2_PARTIAL", ""
    if c["n_rows"] == 0:
        v = "ASYNCPROBE2_PARTIAL" if deadline_hit else "ASYNCPROBE2_BLOCKED"
        reason = "no rows"
    elif c["sts_ok"] == 0:
        v, reason = "ASYNCPROBE2_BLOCKED", "zero STS ok"
    elif c["async_attempts"] == 0:
        v, reason = "ASYNCPROBE2_BLOCKED", "zero async attempts (cap/wall)"
    elif (c["sync_none"] == c["sync_attempts"] and c["async_none"] == c["async_attempts"]
          and c["sync_attempts"] > 0):
        v, reason = "ASYNCPROBE2_CONTROL_FAIL", "client-side failure on all sync+async calls"
    elif c["accepted_accts"] == 0:
        if gold_attempts and gold_unsup == len(gold_attempts):
            v, reason = "ASYNCPROBE2_UNSUPPORTED", "all gold async attempts rejected model-class"
        elif all_gated:
            v, reason = "ASYNCPROBE2_GATED", "all async attempts IAM/action-gated"
        else:
            v, reason = "ASYNCPROBE2_MIXED_0", "no jobArn, mixed rejections"
    else:
        n = c["accepted_accts"]
        if c["rejected_model"] > 0:
            v, reason = "ASYNCPROBE2_MIXED_%d" % n, "accepted for some form, unsupported for others"
        elif c["bypass_accts"] == n:
            v, reason = ("ASYNCPROBE2_BYPASS_%d" % n,
                         "async jobArn accepted while same-batch sync InvokeModel stayed 400/403")
        else:
            v, reason = ("ASYNCPROBE2_ACCEPTED_%d" % n,
                         "async jobArn accepted (sync control not fully gated)")
    return {"verdict": v, "reason": reason, "counts": c, "per_account": per,
            "gold_attempts": len(gold_attempts), "gold_unsupported": gold_unsup,
            "deadline_hit": deadline_hit}


# ---- phases

def phase_preflight():
    p = sealed_env()
    os.makedirs(OUT, exist_ok=True)
    accts = [c["acct"] for c in p["cands"]]
    roles = [c["role"] for c in p["cands"]]
    info = {"intent": INTENT, "tag": TAG, "n": len(accts),
            "accts_sha12": [sha12(a) for a in accts], "roles": roles,
            "region": REGION, "models": [MODEL_OPUS, MODEL_OPUS_PROFILE, MODEL_FABLE, MODEL_FABLE_PROFILE],
            "cap": cap_total(), "wall": wall_total(), "t0_epoch": T0_EPOCH,
            "ts": iso()}
    wjson(os.path.join(OUT, "preflight.json"), info)
    log("PREFLIGHT_OK %s" % json.dumps({k: info[k] for k in ("n", "roles", "cap", "wall", "t0_epoch")}))
    return 0


def phase_wait():
    t0 = T0_EPOCH
    if not t0:
        raise SystemExit("T0_EPOCH missing")
    rem = t0 - int(time.time())
    log("WAIT t0=%s rem=%ds" % (iso(t0), rem))
    if rem > 0:
        time.sleep(min(rem, 540))
    rem2 = t0 - int(time.time())
    log("WAIT_DONE rem=%ds" % rem2)
    return 0


def _mk_client(svc, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client(svc, region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk,
                        config=Config(retries={"max_attempts": 1},
                                      connect_timeout=10, read_timeout=45))


def phase_fire():
    p = sealed_env()
    os.makedirs(OUT, exist_ok=True)
    cap = {"n": 0, "by": {}}
    fire_start = time.time()
    deadline = fire_start + wall_total()

    def reserve(stage):
        if cap["n"] + 1 > cap_total():
            return None
        cap["n"] += 1
        cap["by"][stage] = cap["by"].get(stage, 0) + 1
        return cap["n"]

    ctl_rows = []

    def call(stage, sha, action, fn, tag=None):
        used = reserve(stage)
        rec = {"stage": stage, "acct_sha12": sha, "action": action,
               "tag": tag, "ts": iso(), "used": used}
        if used is None:
            rec.update({"http": None, "err_code": "CAP_REACHED", "err": "cap %d" % cap_total()})
            ctl_rows.append(rec)
            return {"err_code": "CAP_REACHED", "err": "cap", "http": None}
        t = time.time()
        try:
            resp = fn()
            rec["lat"] = round(time.time() - t, 3)
            rec["http"] = 200
            ctl_rows.append(rec)
            return {"resp": resp, "http": 200, "lat": rec["lat"], "used": used}
        except Exception as e:
            d = err_fields(e)
            d["lat"] = round(time.time() - t, 3)
            d["used"] = used
            rec.update({k: d.get(k) for k in ("http", "err_code", "err")})
            rec["lat"] = d["lat"]
            ctl_rows.append(rec)
            return d

    rows = []
    pending_jobs = []  # (acct_row, acct, ak, sk, stage, invocationArn)
    for cand in p["cands"]:
        acct, ak, sk = cand["acct"], cand["ak"], cand["sk"]
        # ASYNCPROBE_BLOCKED fix (fact#749172): sealed cands may omit acct_sha12
        a12 = cand.get("acct_sha12") or sha12(acct)
        row = {"acct": acct, "acct_sha12": a12, "role": cand["role"]}
        try:
            sts = _mk_client("sts", ak, sk)
        except Exception as e:
            row["sts"] = {"http": None, "err_code": "CLIENT_ERR", "err": str(e)[:300]}
            rows.append(row)
            continue
        r = call("S0", a12, "GetCallerIdentity", lambda: sts.get_caller_identity())
        if "resp" in r:
            j = r["resp"]
            row["sts"] = {"http": 200, "account": j.get("Account"), "arn": j.get("Arn")}
        else:
            row["sts"] = {k: r.get(k) for k in ("http", "err_code", "err")}

        try:
            rt = _mk_client("bedrock-runtime", ak, sk)
        except Exception as e:
            row["control"] = {"http": None, "err_code": "CLIENT_ERR", "err": str(e)[:300]}
            row["sync"] = [row["control"]]
            row["async"] = []
            rows.append(row)
            continue

        def do_sync(model, stage):
            attempts = 0
            rec = None
            while attempts < 2:
                attempts += 1
                r = call(stage, a12, "InvokeModel",
                         lambda m=model: rt.invoke_model(
                             modelId=m, body=json.dumps(anthropic_body()),
                             contentType="application/json", accept="application/json"),
                         tag=model)
                if "resp" in r:
                    body = json.loads(r["resp"]["body"].read() or b"{}")
                    text = ""
                    for blk in (body.get("content") or []):
                        if isinstance(blk, dict) and blk.get("type") == "text":
                            text += blk.get("text") or ""
                    rec = {"model": model, "http": 200, "chars": len(text),
                           "reqid": r["resp"].get("ResponseMetadata", {}).get("RequestId")}
                    return rec
                rec = {k: r.get(k) for k in ("http", "err_code", "err")}
                rec["model"] = model
                if r.get("http") == 429 and attempts < 2:
                    time.sleep(20)
                    continue
                return rec
            return rec

        # S4/S4b same-batch sync controls: opus bare + fable bare
        # (expected 400 on the IM-gated roster; 200 real text on any live account)
        syncs = [do_sync(MODEL_OPUS, "S4"), do_sync(MODEL_FABLE, "S4b")]
        row["control"] = syncs[0]
        row["sync"] = syncs

        # S1/S1b/S2a/S2b async probes: per model bare + us. cross-region profile form
        row["async"] = []
        for stage, model, suffix in (
                ("S1", MODEL_OPUS, "opus55"),
                ("S1b", MODEL_OPUS_PROFILE, "opus55us"),
                ("S2a", MODEL_FABLE, "fable52"),
                ("S2b", MODEL_FABLE_PROFILE, "fable52us")):
            token = "asyncprobe2-749208-%s-%s" % (a12, suffix)
            s3uri = "s3://%s-asyncprobe2-nonexistent/out/" % a12

            def _start(model=model, token=token, s3uri=s3uri):
                return rt.start_async_invoke(
                    modelId=model,
                    modelInput=anthropic_body(),
                    outputDataConfig={"s3OutputDataConfig": {"s3Uri": s3uri}},
                    clientRequestToken=token)
            r = call(stage, a12, "StartAsyncInvoke", _start, tag=model)
            if "resp" in r:
                arn = r["resp"].get("invocationArn")
                row["async"].append({"stage": stage, "modelId": model,
                                     "token": token, "s3Uri": s3uri,
                                     "http": 200, "invocationArn": arn})
                if arn:
                    pending_jobs.append((row, ak, sk, stage, arn))
            else:
                row["async"].append({"stage": stage, "modelId": model,
                                     "token": token, "s3Uri": s3uri,
                                     "http": r.get("http"), "err_code": r.get("err_code"),
                                     "err": r.get("err")})
        rows.append(row)

    # S3 polls: round 1 then one 30s sleep then round 2 (batch, wall-aware)
    for poll_idx in (1, 2):
        if poll_idx == 2:
            if time.time() + 35 > deadline:
                break
            time.sleep(30)
        for row, ak, sk, stage, arn in pending_jobs:
            if time.time() > deadline:
                break
            try:
                rt = _mk_client("bedrock-runtime", ak, sk)
                r = call("S3", row["acct_sha12"], "GetAsyncInvoke",
                         lambda rt=rt, arn=arn: rt.get_async_invoke(invocationArn=arn),
                         tag=stage)
                if "resp" in r:
                    j = r["resp"]
                    row.setdefault("polls", []).append({
                        "stage": stage, "invocationArn": arn, "poll": poll_idx,
                        "status": j.get("status"), "failureMessage": (j.get("failureMessage") or "")[:600],
                        "submitTime": str(j.get("submitTime") or ""),
                        "lastModifiedTime": str(j.get("lastModifiedTime") or ""),
                        "endTime": str(j.get("endTime") or ""),
                        "modelArn": j.get("modelArn")})
                else:
                    row.setdefault("polls", []).append({
                        "stage": stage, "invocationArn": arn, "poll": poll_idx,
                        "http": r.get("http"), "err_code": r.get("err_code"), "err": r.get("err")})
            except Exception as e:
                row.setdefault("polls", []).append({
                    "stage": stage, "invocationArn": arn, "poll": poll_idx,
                    "err_code": "POLL_ERR", "err": str(e)[:300]})

    deadline_hit = time.time() > deadline and cap["n"] < cap_total()
    wjsonl(os.path.join(OUT, "fires_accounts.jsonl"), rows)
    wjsonl(os.path.join(OUT, "ctl.jsonl"), ctl_rows)
    jd = judge_rows(rows)
    final = {"intent": INTENT, "tag": TAG, "ts": iso(), "t0": iso(T0_EPOCH) if T0_EPOCH else "",
             "region": REGION, "cap_used": cap["n"], "cap_by_stage": cap["by"],
             "wall_s": round(time.time() - fire_start, 1), "deadline_hit": deadline_hit,
             "judge_preview": jd}
    if deadline_hit:
        os.environ["FIRE_DEADLINE_HIT"] = "1"
        final["judge_preview"] = judge_rows(rows)
    wjson(os.path.join(OUT, "FINAL.json"), final)
    log("FIRE_DONE cap_used=%d/%d wall=%.1f verdict_preview=%s" % (
        cap["n"], cap_total(), time.time() - fire_start, jd["verdict"]))
    log("FIRE_COUNTS %s" % json.dumps(jd["counts"]))
    return 0


def phase_sum():
    rows = []
    p = os.path.join(OUT, "fires_accounts.jsonl")
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    jd = judge_rows(rows)
    old = rjson(os.path.join(OUT, "FINAL.json"), {}) or {}
    old.update({"judge_final": jd, "sum_ts": iso()})
    wjson(os.path.join(OUT, "FINAL.json"), old)
    log("SUM verdict=%s counts=%s" % (jd["verdict"], json.dumps(jd["counts"])))
    return 0


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    os.makedirs(OUT, exist_ok=True)
    fn = {"PREFLIGHT": phase_preflight, "WAIT": phase_wait,
          "FIRE": phase_fire, "SUM": phase_sum}.get(mode)
    if not fn:
        raise SystemExit("usage: runner_asyncprobe2_749208.py PREFLIGHT|WAIT|FIRE|SUM")
    return fn()


if __name__ == "__main__":
    sys.exit(main())
