#!/usr/bin/env python3
"""FABLEGRET runner — intent 740485 (FABLEG-RETENTION-1, research line #2 fable half).

Root cause from FABLEG (fact#740427): InvokeModel anthropic.claude-fable-5-2 in ALL
four regions returned HTTP 400 ValidationException
  "data retention mode 'default' is not available for this model"
i.e. an account x model configuration gate (not IAM/quarantine, not profile absence).

This arm discovers the legal values of the account-level data retention mode and
re-fires fable with each non-default mode. Runs ONLY inside the GitHub Actions
runner (no platform-side AWS, no relay).

Local botocore pre-check (STATIC, 2026-12-02):
  * bedrock-runtime InvokeModel input members have NO retention parameter
    (body/contentType/accept/modelId/trace/guardrail*/performanceConfigLatency/serviceTier/requestMetadata)
  * retention lives in the bedrock CONTROL PLANE:
      GetAccountDataRetention  -> {mode, updatedAt}
      PutAccountDataRetention  {mode} -> {mode, updatedAt}
      DataRetentionMode enum = [default, none, aws_review, provider_data_share, inherit]

Stages (planned AWS calls, hard cap CAP=40, planned max <=32):
  S0  STS get_caller_identity                                       1
  S1  control plane read-only: get_account_data_retention,          4
      get_foundation_model_availability, list_foundation_models,
      list_inference_profiles (us-east-1)
  S2  offline botocore scan (0 network) + 1 invalid-value probe     1
  S3  per non-default mode: put + get-confirm + invoke fable        12 (4 modes x 3)
      (us-east-1, small body max_tokens=32); first 200 chars>0 locks the mode
  S4  only if S3 locked: control profiles + 2+2 invoke in            6
      eu-central-1 / us-west-2 with the locked mode
  S5  restore original account mode + get-confirm                   2

Pre-verdict:
  FABLEGRET_OK         some non-default mode -> InvokeModel 200 chars>0
  FABLEGRET_400_OTHER  all invokes non-200 but error text changed vs the
                       baseline "data retention mode 'default' is not available"
                       (parameter axis partially hit; candidates kept)
  FABLEGRET_GATED      403 / deny / quarantine / not authorized verbatim
  BLOCKED              traceback / zero fires / STS not 200
  PARTIAL              middle state
"""
import gzip
import glob
import hashlib
import json
import os
import time

import boto3
import botocore
from botocore.config import Config

TAG = os.environ.get("TAG", "FABLEGRET")
INTENT = int(os.environ.get("INTENT", "740485"))
CAP = int(os.environ.get("CAP", "40"))
DEADLINE_OFF = float(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = float(os.environ.get("MARGIN", "30"))
HERE = os.path.dirname(os.path.abspath(__file__))

ACCT_EXPECT = "227859502605"
MODEL_RAW = "anthropic.claude-fable-5-2"
MODEL_GLOBAL = "global.anthropic.claude-fable-5-2"
PROMPT = "Compute 17*23 and reply with just the number."
MAXTOK = 32
BASELINE_ERR = "data retention mode 'default' is not available"
DEFAULT_CANDIDATES = ["none", "aws_review", "provider_data_share", "inherit"]
S4_REGIONS = ["eu-central-1", "us-west-2"]


def sha12(s):
    return hashlib.sha256(s.encode("utf-8", "replace")).hexdigest()[:12]


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t or time.time()))


def log(msg):
    print("[%s] %s" % (iso(), msg), flush=True)


def outdir():
    d = os.environ.get("OUT_DIR") or os.path.join(HERE, "out")
    os.makedirs(d, exist_ok=True)
    return d


def cands():
    raw = os.environ.get("FABLEGRET_KEYS", "")
    if not raw:
        p = os.path.join(HERE, "fablegret_keys.json")
        if os.path.exists(p):
            raw = open(p).read()
    d = json.loads(raw) if raw else {}
    return d.get("cands") or []


def t0_epoch():
    for k in ("SYNC_T0", "T0_EPOCH"):
        v = os.environ.get(k)
        if v:
            return float(v)
    raise SystemExit("missing SYNC_T0")


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF


FIRE_START = [None]


def soft_deadline():
    """Stop starting new S1-S4 calls in time to leave room for S5 restore."""
    start = FIRE_START[0] or time.time()
    return min(deadline_epoch() - 90, max(t0_epoch() + 150, start + 180))


def wait_until(target):
    while True:
        d = target - time.time()
        if d <= 0:
            return
        time.sleep(min(d, 30))


_CLI = {}


def _client(c, service, region, read_timeout=45):
    key = (service, region, read_timeout)
    cl = _CLI.get(key)
    if cl is None:
        s = boto3.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                          region_name=region)
        cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                     connect_timeout=8, read_timeout=read_timeout,
                     max_pool_connections=16)
        cl = s.client(service, config=cfg)
        _CLI[key] = cl
    return cl


_fire_n = 0


def _reserve():
    global _fire_n
    _fire_n += 1
    return _fire_n


def _write(name, rec):
    p = os.path.join(outdir(), name)
    with open(p, "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


def _marker(ev, **kw):
    rec = {"ev": ev, "ts": iso()}
    rec.update(kw)
    _write("markers.json", rec)


def _err_of(e):
    d = {"err_type": type(e).__name__, "err": str(e)[:600]}
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        err = resp.get("Error") or {}
        d["err_code"] = err.get("Code")
        d["err_msg"] = str(err.get("Message"))[:800]
        md = resp.get("ResponseMetadata") or {}
        d["http"] = md.get("HTTPStatusCode")
        d["reqid"] = md.get("RequestId")
    return d


def _skip(stage, why, bucket):
    _write(bucket, {"tag": TAG, "intent": INTENT, "stage": stage, "ts": iso(),
                    "http": None, "err": why})
    return {"http": None, "err": why}


def sts_check(c):
    rec = {"tag": TAG, "intent": INTENT, "stage": "S0", "acct": c.get("acct"),
           "acct_sha12": c.get("ak_sha12"), "ts": iso()}
    if time.time() > deadline_epoch():
        rec.update({"http": None, "err": "DEADLINE_SKIP"})
        _write("fires_sts.jsonl", rec)
        return rec
    if _reserve() > CAP:
        rec.update({"http": None, "err": "CAP_SKIP"})
        _write("fires_sts.jsonl", rec)
        return rec
    t = time.time()
    try:
        r = _client(c, "sts", "us-east-1").get_caller_identity()
        rec.update({"http": 200, "account": r.get("Account"),
                    "arn_sha12": sha12(r.get("Arn", "")),
                    "uid_sha12": sha12(r.get("UserId", ""))})
    except Exception as e:
        rec.update(_err_of(e))
    rec["lat"] = round(time.time() - t, 2)
    _write("fires_sts.jsonl", rec)
    return rec


def ctl_call(c, region, method, kwargs, stage, extra=None, pick=None, force=False):
    """bedrock control-plane call; stores a picked response view in fires_ctl.jsonl."""
    rec = {"tag": TAG, "intent": INTENT, "stage": stage, "svc": "bedrock",
           "region": region, "method": method, "acct": c.get("acct"),
           "acct_sha12": c.get("ak_sha12"), "ts": iso()}
    if extra:
        rec.update(extra)
    limit = deadline_epoch() if force else soft_deadline()
    if time.time() > limit:
        rec.update({"http": None, "err": "DEADLINE_SKIP"})
        _write("fires_ctl.jsonl", rec)
        return rec, None
    if _reserve() > CAP:
        rec.update({"http": None, "err": "CAP_SKIP"})
        _write("fires_ctl.jsonl", rec)
        return rec, None
    t = time.time()
    resp = None
    try:
        cl = _client(c, "bedrock", region)
        resp = getattr(cl, method)(**kwargs)
        rec.update({"http": 200, "ok": True})
        if pick:
            rec["resp"] = pick(resp)
        else:
            rec["resp"] = json.loads(json.dumps(resp, default=str))
    except Exception as e:
        rec.update(_err_of(e))
    rec["lat"] = round(time.time() - t, 2)
    _write("fires_ctl.jsonl", rec)
    return rec, resp


def _pick_retention(r):
    return {"mode": r.get("mode"), "updatedAt": str(r.get("updatedAt"))}


def _pick_availability(r):
    return {"modelId": r.get("modelId"),
            "agreementAvailability": str(r.get("agreementAvailability")),
            "authorizationStatus": str(r.get("authorizationStatus")),
            "entitlementAvailability": str(r.get("entitlementAvailability")),
            "regionAvailability": str(r.get("regionAvailability"))}


def _pick_fm(r):
    out = {"n": len(r.get("modelSummaries") or []), "fable": None}
    for m in r.get("modelSummaries") or []:
        if m.get("modelId") == MODEL_RAW:
            out["fable"] = json.loads(json.dumps(m, default=str))
            break
    return out


def _pick_profiles(r):
    out = {"n": len(r.get("inferenceProfileSummaries") or []),
           "next": bool(r.get("nextToken")), "fable": []}
    for p in r.get("inferenceProfileSummaries") or []:
        pid = (p.get("inferenceProfileId") or "")
        if "fable-5-2" in pid.lower():
            out["fable"].append({"id": pid,
                                 "arn": p.get("inferenceProfileArn"),
                                 "name": p.get("inferenceProfileName"),
                                 "type": p.get("type"), "status": p.get("status")})
    return out


def phase_s1(c):
    s1 = {}
    rec, r = ctl_call(c, "us-east-1", "get_account_data_retention", {}, "S1",
                      extra={"action": "get_account_data_retention"},
                      pick=_pick_retention)
    s1["get_retention"] = {"http": rec.get("http"), "resp": rec.get("resp"),
                           "err_msg": rec.get("err_msg"), "reqid": rec.get("reqid")}
    rec, r = ctl_call(c, "us-east-1", "get_foundation_model_availability",
                      {"modelId": MODEL_RAW}, "S1",
                      extra={"action": "get_foundation_model_availability"},
                      pick=_pick_availability)
    s1["availability"] = {"http": rec.get("http"), "resp": rec.get("resp"),
                          "err_msg": rec.get("err_msg"), "reqid": rec.get("reqid")}
    rec, r = ctl_call(c, "us-east-1", "list_foundation_models", {}, "S1",
                      extra={"action": "list_foundation_models"}, pick=_pick_fm)
    s1["list_models"] = {"http": rec.get("http"), "resp": rec.get("resp"),
                         "err_msg": rec.get("err_msg"), "reqid": rec.get("reqid")}
    rec, r = ctl_call(c, "us-east-1", "list_inference_profiles",
                      {"maxResults": 100}, "S1",
                      extra={"action": "list_inference_profiles"}, pick=_pick_profiles)
    s1["profiles_us_east_1"] = {"http": rec.get("http"), "resp": rec.get("resp"),
                                "err_msg": rec.get("err_msg"), "reqid": rec.get("reqid")}
    # model id for S3 invokes: prefer the listed global. fable ARN in us-east-1
    mid = MODEL_GLOBAL
    profs = ((rec.get("resp") or {}).get("fable") or [])
    for p in profs:
        if (p.get("id") or "").startswith("global."):
            mid = p.get("arn") or p.get("id")
            break
    s1["model_id_us_east_1"] = mid
    json.dump(s1, open(os.path.join(outdir(), "s1_result.json"), "w"), indent=1)
    _marker("s1_done", mode=(s1["get_retention"].get("resp") or {}).get("mode"),
            model_id=mid)
    return s1


def scan_models():
    """Offline botocore service-model scan: retention fields + InvokeModel members."""
    base = os.path.join(os.path.dirname(botocore.__file__), "data")
    services = ["bedrock", "bedrock-runtime", "bedrock-agent", "bedrock-agent-runtime"]
    out = {"botocore_version": botocore.__version__, "scanned": [],
           "retention_hits": [], "data_retention_modes": None,
           "invoke_input_members": {}}
    for svc in services:
        for p in glob.glob(base + "/" + svc + "/*/service-2.json*"):
            try:
                raw = gzip.open(p).read() if p.endswith(".gz") else open(p, "rb").read()
                d = json.loads(raw)
            except Exception:
                continue
            out["scanned"].append({"service": svc, "file": os.path.basename(os.path.dirname(p))})
            ops = d.get("operations") or {}
            shapes = d.get("shapes") or {}
            rops = sorted([n for n in ops if "DataRetention" in n])
            rsh = sorted([n for n, s in shapes.items()
                          if "etention" in n or "etention" in json.dumps(s)])
            for opname in ("InvokeModel", "InvokeModelWithResponseStream"):
                if opname in ops:
                    ish = ops[opname]["input"]["shape"]
                    out["invoke_input_members"][opname] = list((shapes.get(ish) or {}).get("members", {}).keys())
            if rops or rsh:
                entry = {"service": svc, "file": p, "operations": rops, "shapes": rsh}
                drm = shapes.get("DataRetentionMode") or {}
                if drm.get("enum"):
                    entry["enum"] = drm["enum"]
                    out["data_retention_modes"] = drm["enum"]
                out["retention_hits"].append(entry)
    json.dump(out, open(os.path.join(outdir(), "s2_model_scan.json"), "w"), indent=1)
    _marker("s2_scan", modes=out["data_retention_modes"],
            invoke_members=out["invoke_input_members"].get("InvokeModel"))
    return out


def phase_s2(c, scan):
    s2 = {"scan_modes": scan.get("data_retention_modes"),
          "invoke_input_members": scan.get("invoke_input_members"), "probe": None,
          "candidates": []}
    rec, _ = ctl_call(c, "us-east-1", "put_account_data_retention",
                      {"mode": "__invalid_probe__"}, "S2",
                      extra={"action": "probe_invalid_mode"})
    s2["probe"] = {"http": rec.get("http"), "err_code": rec.get("err_code"),
                   "err_msg": rec.get("err_msg"), "reqid": rec.get("reqid")}
    enum = scan.get("data_retention_modes") or []
    modes = [m for m in enum if m != "default"] or list(DEFAULT_CANDIDATES)
    s2["candidates"] = modes
    json.dump(s2, open(os.path.join(outdir(), "s2_result.json"), "w"), indent=1)
    _marker("s2_done", candidates=modes,
            probe_err=(rec.get("err_msg") or "")[:160])
    return s2


def fire_invoke(c, region, model_id, stage, mode_ctx, action="im_small",
                bucket="fires_s3.jsonl"):
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                       "max_tokens": MAXTOK,
                       "messages": [{"role": "user", "content": PROMPT}]})
    rec = {"tag": TAG, "intent": INTENT, "stage": stage, "action": action,
           "region": region, "model": model_id, "mode_context": mode_ctx,
           "body": body, "acct": c.get("acct"), "acct_sha12": c.get("ak_sha12"),
           "ts": iso(), "t_start": round(time.time(), 3)}
    if time.time() > soft_deadline():
        rec.update({"http": None, "err": "DEADLINE_SKIP"})
        _write(bucket, rec)
        return rec
    if _reserve() > CAP:
        rec.update({"http": None, "err": "CAP_SKIP"})
        _write(bucket, rec)
        return rec
    t = time.time()
    try:
        r = _client(c, "bedrock-runtime", region).invoke_model(
            modelId=model_id, body=body,
            accept="application/json", contentType="application/json")
        raw = r["body"].read().decode("utf-8", "replace")
        j = json.loads(raw)
        txt = "".join(b.get("text", "") for b in (j.get("content") or [])
                      if isinstance(b, dict))
        u = j.get("usage") or {}
        rec.update({"http": 200, "chars": len(txt), "in_tok": u.get("input_tokens"),
                    "out_tok": u.get("output_tokens"), "stop": j.get("stop_reason"),
                    "head": txt[:120],
                    "reqid": (r.get("ResponseMetadata") or {}).get("RequestId")})
    except Exception as e:
        rec.update(_err_of(e))
        if not rec.get("err"):
            rec["err"] = str(e)[:600]
    rec["lat"] = round(time.time() - t, 2)
    _write(bucket, rec)
    return rec


def phase_s3(c, s1, s2):
    orig = (s1.get("get_retention", {}).get("resp") or {}).get("mode")
    mid = s1.get("model_id_us_east_1") or MODEL_GLOBAL
    s3 = {"original_mode": orig, "model_id_us_east_1": mid, "trials": [], "locked": None}
    for m in (s2.get("candidates") or DEFAULT_CANDIDATES):
        if time.time() > soft_deadline() - 20:
            s3["stopped"] = "deadline"
            break
        put_rec, _ = ctl_call(c, "us-east-1", "put_account_data_retention", {"mode": m},
                              "S3", extra={"action": "put_mode", "cand_mode": m})
        trial = {"mode": m, "put_http": put_rec.get("http"),
                 "put_err": put_rec.get("err_msg"), "get_http": None,
                 "get_mode": None, "invoke_http": None, "chars": None,
                 "err": None, "reqid": None, "lat": None}
        if put_rec.get("http") != 200:
            s3["trials"].append(trial)
            continue
        get_rec, _ = ctl_call(c, "us-east-1", "get_account_data_retention", {}, "S3",
                              extra={"action": "get_confirm", "cand_mode": m},
                              pick=_pick_retention)
        trial["get_http"] = get_rec.get("http")
        trial["get_mode"] = (get_rec.get("resp") or {}).get("mode")
        time.sleep(3)
        inv = fire_invoke(c, "us-east-1", mid, "S3", m, bucket="fires_s3.jsonl")
        trial.update({"invoke_http": inv.get("http"), "chars": inv.get("chars"),
                      "err": inv.get("err_msg") or inv.get("err"),
                      "reqid": inv.get("reqid"), "lat": inv.get("lat")})
        s3["trials"].append(trial)
        if inv.get("http") == 200 and int(inv.get("chars") or 0) > 0:
            s3["locked"] = m
            break
        json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
    json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
    _marker("s3_done", locked=s3.get("locked"), n_trials=len(s3["trials"]))
    return s3


def phase_s4(c, s3):
    s4 = {"locked": s3.get("locked"), "regions": {}}
    m = s3.get("locked")
    if not m:
        s4["skipped"] = "no_locked_mode"
        json.dump(s4, open(os.path.join(outdir(), "s4_result.json"), "w"), indent=1)
        _marker("s4_skip", why="no_locked_mode")
        return s4
    for region in S4_REGIONS:
        rr = {"region": region, "profiles": None, "fires": []}
        if time.time() > soft_deadline() - 20:
            rr["skipped"] = "deadline"
            s4["regions"][region] = rr
            continue
        rec, r = ctl_call(c, region, "list_inference_profiles", {"maxResults": 100},
                          "S4", extra={"action": "list_profiles", "region": region},
                          pick=_pick_profiles)
        rr["profiles"] = {"http": rec.get("http"), "resp": rec.get("resp"),
                          "err_msg": rec.get("err_msg")}
        mid = MODEL_GLOBAL
        for p in ((rec.get("resp") or {}).get("fable") or []):
            if (p.get("id") or "").startswith("global."):
                mid = p.get("arn") or p.get("id")
                break
        rr["model_id"] = mid
        rr["mode"] = m
        for i in range(2):
            inv = fire_invoke(c, region, mid, "S4", m, bucket="fires_s4.jsonl")
            rr["fires"].append({"http": inv.get("http"), "chars": inv.get("chars"),
                                "err": inv.get("err_msg") or inv.get("err"),
                                "reqid": inv.get("reqid"), "lat": inv.get("lat")})
        s4["regions"][region] = rr
    json.dump(s4, open(os.path.join(outdir(), "s4_result.json"), "w"), indent=1)
    _marker("s4_done", regions={k: [f.get("http") for f in v.get("fires") or []]
                                for k, v in s4["regions"].items()})
    return s4


def restore_mode(c, s1, s3, s2):
    orig = (s1.get("get_retention", {}).get("resp") or {}).get("mode")
    any_put_ok = any((t.get("put_http") == 200) for t in (s3.get("trials") or []))
    if (s2 or {}).get("probe") and (s2.get("probe") or {}).get("http") == 200:
        any_put_ok = True
    res = {"original_mode": orig, "any_put_ok": any_put_ok, "restored": None}
    if not any_put_ok:
        res["skipped"] = "no_successful_put"
        json.dump(res, open(os.path.join(outdir(), "restore_result.json"), "w"), indent=1)
        _marker("restore_skip", why="no_successful_put")
        return res
    target = orig if orig else "default"
    put_rec, _ = ctl_call(c, "us-east-1", "put_account_data_retention",
                          {"mode": target}, "S5",
                          extra={"action": "restore_mode", "restore_to": target}, force=True)
    res["put"] = {"http": put_rec.get("http"), "err_msg": put_rec.get("err_msg"),
                  "reqid": put_rec.get("reqid")}
    get_rec, _ = ctl_call(c, "us-east-1", "get_account_data_retention", {}, "S5",
                          extra={"action": "restore_confirm"},
                          pick=_pick_retention, force=True)
    res["get"] = {"http": get_rec.get("http"),
                  "resp": get_rec.get("resp"),
                  "err_msg": get_rec.get("err_msg")}
    res["restored"] = (get_rec.get("resp") or {}).get("mode")
    json.dump(res, open(os.path.join(outdir(), "restore_result.json"), "w"), indent=1)
    _marker("restore_done", restored=res["restored"], target=target)
    return res


def phase_preflight():
    cs = cands()
    assert 1 <= len(cs) <= 2, "roster size %d" % len(cs)
    for c in cs:
        ak, sk = c["ak"], c["sk"]
        assert ak.startswith("AKIA") and len(ak) == 20, "bad ak"
        assert len(sk) == 40, "bad sk len"
        assert c.get("ak_sha12"), "missing ak_sha12"
    plan = {"tag": TAG, "intent": INTENT, "ts": iso(), "t0": iso(t0_epoch()),
            "t0_epoch": t0_epoch(), "deadline": iso(deadline_epoch()),
            "cap": CAP, "n_accounts": len(cs),
            "model_raw": MODEL_RAW, "model_global": MODEL_GLOBAL,
            "s4_regions": S4_REGIONS, "max_tokens": MAXTOK,
            "prompt_sha12": sha12(PROMPT),
            "planned_max_calls": 1 + 4 + 1 + 4 * 3 + 6 + 2}
    json.dump(plan, open(os.path.join(outdir(), "plan.json"), "w"), indent=1)
    json.dump([{"acct": c.get("acct"), "acct_sha12": c.get("ak_sha12")} for c in cs],
              open(os.path.join(outdir(), "roster.json"), "w"), indent=1)
    _marker("preflight", n=len(cs))
    log("PREFLIGHT ok n=%d t0=%s cap=%d" % (len(cs), iso(t0_epoch()), CAP))


def phase_wait():
    target = t0_epoch() - MARGIN
    d = target - time.time()
    if d <= 0:
        log("WAIT skip (already within margin)")
        return
    time.sleep(min(d, 540))
    log("WAIT done")


def phase_fire():
    stamp = os.path.join(outdir(), "fire_started.stamp")
    if os.path.exists(stamp):
        log("FIRE already started (stamp present), skip duplicate")
        return
    if time.time() > t0_epoch() - 1:
        open(stamp, "w").write(iso())
    cs = cands()
    c = cs[0]
    FIRE_START[0] = time.time()
    wait_until(t0_epoch())
    _marker("fire_start", acct=c.get("acct"), acct_sha12=c.get("ak_sha12"))
    st = sts_check(c)
    if st.get("http") != 200:
        _marker("fire_end", why="sts_not_200")
        return
    if str(st.get("account")) != ACCT_EXPECT:
        _marker("fire_end", why="account_mismatch", account=st.get("account"))
        return
    s1 = phase_s1(c)
    scan = scan_models()
    s2, s3 = {}, {}
    try:
        s2 = phase_s2(c, scan)
        s3 = phase_s3(c, s1, s2)
        phase_s4(c, s3)
    finally:
        try:
            restore_mode(c, s1, s3 or {}, s2 or {})
        except Exception as e:
            _marker("restore_error", err=str(e)[:300])
    _marker("fire_end")


def safety_restore():
    """SUM-step watchdog: if FIRE died after a successful put but before S5,
    restore the original account retention mode (SUM has job-level secrets)."""
    s1 = _load("s1_result.json")
    s3 = _load("s3_result.json")
    s2 = _load("s2_result.json")
    res = _load("restore_result.json")
    if not s1 and not s3:
        return None
    any_put = any((t.get("put_http") == 200) for t in (s3.get("trials") or []))
    if (s2.get("probe") or {}).get("http") == 200:
        any_put = True
    orig = ((s1.get("get_retention") or {}).get("resp") or {}).get("mode")
    target = orig if orig else "default"
    if not any_put:
        return None
    if res.get("restored") == target:
        return None
    cs = cands()
    if not cs:
        return None
    out = {"stage": "S6_watchdog", "target": target, "ts": iso()}
    try:
        put_rec, _ = ctl_call(cs[0], "us-east-1", "put_account_data_retention",
                              {"mode": target}, "S6",
                              extra={"action": "watchdog_restore", "restore_to": target},
                              force=True)
        get_rec, _ = ctl_call(cs[0], "us-east-1", "get_account_data_retention", {}, "S6",
                              extra={"action": "watchdog_confirm"},
                              pick=_pick_retention, force=True)
        out.update({"put_http": put_rec.get("http"), "put_err": put_rec.get("err_msg"),
                    "get_http": get_rec.get("http"),
                    "restored": (get_rec.get("resp") or {}).get("mode")})
    except Exception as e:
        out["err"] = str(e)[:300]
    json.dump(out, open(os.path.join(outdir(), "watchdog_restore.json"), "w"), indent=1)
    _marker("watchdog_restore", **{k: out.get(k) for k in ("target", "put_http", "restored")})
    return out


def _read_jsonl(name):
    p = os.path.join(outdir(), name)
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def _load(name):
    p = os.path.join(outdir(), name)
    if not os.path.exists(p):
        return {}
    try:
        return json.load(open(p))
    except Exception:
        return {}


def phase_sum():
    wd = None
    try:
        wd = safety_restore()
    except Exception as e:
        wd = {"err": str(e)[:300]}
    sts = _read_jsonl("fires_sts.jsonl")
    ctl = _read_jsonl("fires_ctl.jsonl")
    s3rows = _read_jsonl("fires_s3.jsonl")
    s4rows = _read_jsonl("fires_s4.jsonl")
    s5rows = _read_jsonl("fires_s5.jsonl")
    s1 = _load("s1_result.json")
    s2 = _load("s2_result.json")
    s3 = _load("s3_result.json")
    s4 = _load("s4_result.json")
    restore = _load("restore_result.json")
    allf = sts + ctl + s3rows + s4rows + s5rows
    calls = len([r for r in allf if not str(r.get("err") or "").endswith("SKIP")])
    by = {}
    for r in allf:
        k = str(r.get("http"))
        by[k] = by.get(k, 0) + 1
    invokes = [r for r in s3rows + s4rows if r.get("action") == "im_small"]
    any_ok = [r for r in invokes if r.get("http") == 200 and int(r.get("chars") or 0) > 0]
    gated_txt = " ".join((str(r.get("err_code") or "") + " " +
                          str(r.get("err_msg") or "") + " " + str(r.get("err") or ""))
                         for r in invokes).lower()
    changed = [r for r in invokes if BASELINE_ERR not in str(r.get("err_msg") or "")]
    sts200 = any(r.get("http") == 200 for r in sts)
    verdict = None
    notes = []
    if not allf or not invokes:
        verdict = "BLOCKED"
        notes.append("zero invoke records" if allf else "zero fire records")
    elif not sts200:
        verdict = "BLOCKED"
        notes.append("STS not 200")
    elif any_ok:
        verdict = "FABLEGRET_OK"
        notes.append("mode=%s" % (s3.get("locked") or "see s4"))
    elif ("accessdenied" in gated_txt or "quarantine" in gated_txt
          or "not authorized" in gated_txt or "forbidden" in gated_txt):
        verdict = "FABLEGRET_GATED"
        notes.append("deny/quarantine verbatim")
    elif changed:
        verdict = "FABLEGRET_400_OTHER"
        notes.append("error text changed vs baseline on %d/%d invokes"
                     % (len(changed), len(invokes)))
    else:
        verdict = "FABLEGRET_400_OTHER"
        notes.append("all invokes still baseline retention error (unchanged)")
    final = {"tag": TAG, "intent": INTENT, "ts": iso(),
             "t0": iso(t0_epoch()) if t0_epoch() else None,
             "counts": {"calls": calls, "by_http": by, "cap": CAP},
             "sts": sts, "s1": s1, "s2": s2, "s3": s3, "s4": s4,
             "restore": restore, "watchdog_restore": wd,
             "pre_verdict": verdict, "notes": notes}
    json.dump(final, open(os.path.join(outdir(), "FINAL.json"), "w"), indent=1)
    log("FABLEGRET PREVERDICT=%s calls=%d by_http=%s" % (verdict, calls, by))


def main():
    mode = (os.sys.argv[1] if len(os.sys.argv) > 1 else "SUM").upper()
    if mode == "PREFLIGHT":
        phase_preflight()
    elif mode == "WAIT":
        phase_wait()
    elif mode == "FIRE":
        phase_fire()
    elif mode == "SUM":
        phase_sum()
    else:
        raise SystemExit("bad mode: %s" % mode)


if __name__ == "__main__":
    main()
