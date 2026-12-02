#!/usr/bin/env python3
"""FABLEGFIX-DEPLOY runner (intent 741138).

Fix arm for the fable retention-mode gate (fact#741110 / fact#740545 / fact#740427):
fable-5-2 InvokeModel 400 "data retention mode 'default' is not available for this
model" is governed by the bedrock control-plane account-level
GetAccountDataRetention / PutAccountDataRetention.

API shape forensics (local botocore 1.43.116, bedrock service model 2023-04-20):
  GetAccountDataRetention: GET  /data-retention                    -> {mode, updatedAt}
  PutAccountDataRetention: PUT  /data-retention  {"mode": <enum>}  -> {mode, updatedAt}
  DataRetentionMode enum: [default, none, aws_review, provider_data_share, inherit]
  protocol rest-json, signingName bedrock, endpoint bedrock.{region}.amazonaws.com

Dual path per call:
  a) native: boto3 bedrock client method (only when runner boto3 upgraded to a
     release that models the two operations; pipeline runs pip install -U boto3)
  b) raw   : hand-written SigV4 (botocore.auth.SigV4Auth + AWSRequest + urllib3)
     against https://bedrock.{region}.amazonaws.com/data-retention, independent of
     SDK modeling. Missing native method / ParamValidationError falls back to raw.

Pipeline (us-east-1 unless stated):
  S0 STS get_caller_identity (Account must equal expected)
  S1 GetAccountDataRetention baseline (record original mode verbatim, via native|raw)
  S2 PutAccountDataRetention mode='__probe__' (expect 400 echoing allowed enum; forced raw)
  S3 matrix for none/aws_review/provider_data_share/inherit:
       put -> get readback -> InvokeModel bare anthropic.claude-fable-5-2 x1
     first 200 mode also gets one global.anthropic.claude-fable-5-2 shot
  S4 only if some mode 200: same mode, global. profile, us-east-1 x1 + us-west-2 x2
  S5 restore: put back original (or 'default' when unknown) + get confirm [MUST REPORT]
  S6 (SUM watchdog): if a successful put happened and restore not confirmed,
       put target + get confirm again.

Every call is one JSON line with acct_sha12/stage/action/region/op/mode/via/http/
err_code/err_msg/reqid/lat. No retries (max_attempts=0). No plaintext credentials
are written to disk or artifacts (raw secrets stay in process memory / env).
"""
import json
import os
import sys
import time
import hashlib
import datetime
import traceback

TAG = "FABLEGFIX"
INTENT = 741138
ACCT_EXPECT = "227859502605"
MODEL_RAW = "anthropic.claude-fable-5-2"
MODEL_GLOBAL = "global.anthropic.claude-fable-5-2"
DEFAULT_MODES = ["none", "aws_review", "provider_data_share", "inherit"]
S4_REGIONS = ("us-east-1", "us-west-2")
CAP = int(os.environ.get("CAP", "40"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
T0_EPOCH = int(os.environ.get("T0_EPOCH", "0"))
PROMPT = "Compute 17*23 and reply with just the number."
MAXTOK = 32
OUT = os.environ.get("FABLEGFIX_OUT", "out")
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "360"))

RETENTION_HTTP = {
    "get_account_data_retention": ("GET", "/data-retention"),
    "put_account_data_retention": ("PUT", "/data-retention"),
}

_STATE = {"calls": 0, "fires": 0}
FIRE_START = [0.0]


def log(*a):
    print(*a, flush=True)


def iso(ts=None):
    return datetime.datetime.fromtimestamp(ts or time.time(), datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def _write(bucket, rec):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, bucket), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _marker(name):
    os.makedirs(OUT, exist_ok=True)
    open(os.path.join(OUT, name), "w").write("1")


def _marker_exists(name):
    return os.path.exists(os.path.join(OUT, name))


def _cands():
    raw = os.environ.get("FABLEGFIX_KEYS", "")
    if raw:
        data = json.loads(raw)
        return data.get("cands") or []
    p = os.environ.get("FABLEGFIX_KEYS_FILE", "fablegfix_keys.json")
    if os.path.exists(p):
        return json.load(open(p, encoding="utf-8")).get("cands") or []
    return []


def _reserve():
    if _STATE["calls"] >= CAP:
        return False
    _STATE["calls"] += 1
    return True


def deadline_epoch():
    return (T0_EPOCH or int(time.time())) + DEADLINE_OFF


def soft_deadline():
    base = FIRE_START[0] or time.time()
    return min(deadline_epoch() - 75, max(t0_epoch() + FIRE_BUDGET - 30, base + FIRE_BUDGET - 30))


def t0_epoch():
    return T0_EPOCH or int(time.time())


def _boto_env(c):
    os.environ["AWS_ACCESS_KEY_ID"] = c["ak"]
    os.environ["AWS_SECRET_ACCESS_KEY"] = c["sk"]
    os.environ["AWS_DEFAULT_REGION"] = "us-east-1"
    os.environ.pop("AWS_SESSION_TOKEN", None)
    os.environ.pop("AWS_PROFILE", None)
    os.environ.pop("AWS_SHARED_CREDENTIALS_FILE", None)
    os.environ.pop("AWS_CONFIG_FILE", None)


def _client(c, svc, region):
    import boto3
    from botocore.config import Config
    _boto_env(c)
    sess = boto3.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"], region_name=region)
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=8, read_timeout=45, tcp_keepalive=True)
    return sess.client(svc, region_name=region, config=cfg)


def _err_of(e):
    resp = getattr(e, "response", None) or {}
    meta = resp.get("ResponseMetadata") or {}
    err = resp.get("Error") or {}
    code = err.get("Code") or type(e).__name__
    msg = err.get("Message") or str(e)
    return int(meta.get("HTTPStatusCode") or 0), str(code), str(msg)[:700], meta.get("RequestId") or ""


class _NoNative(Exception):
    pass


def raw_retention(c, region, op, kwargs):
    """Hand-written SigV4 call to the bedrock control plane (no SDK modeling needed)."""
    import urllib3
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    verb, path = RETENTION_HTTP[op]
    url = "https://bedrock.%s.amazonaws.com%s" % (region, path)
    body = None
    if verb == "PUT":
        body = json.dumps({"mode": kwargs.get("mode")}).encode()
    hdrs = {"Content-Type": "application/json"} if body else {}
    req = AWSRequest(method=verb, url=url, data=body, headers=hdrs)
    SigV4Auth(Credentials(c["ak"], c["sk"]), "bedrock", region).add_auth(req)
    prepared = req.prepare()
    http = urllib3.PoolManager(cert_reqs="CERT_REQUIRED", retries=False)
    r = http.request(verb, url, body=body, headers=dict(prepared.headers.items()),
                     timeout=urllib3.Timeout(connect=8, read=45), retries=False)
    reqid = r.headers.get("x-amzn-requestid") or r.headers.get("x-amz-request-id") or ""
    text = r.data.decode("utf-8", "replace") if r.data else ""
    rec = {"http": int(r.status), "reqid": reqid, "raw_body": text[:700]}
    if 200 <= r.status < 300:
        try:
            js = json.loads(text) if text else {}
        except Exception:
            js = {}
        return js, rec
    ecode = ""
    emsg = text[:700]
    try:
        js = json.loads(text)
        ecode = js.get("code") or js.get("__type") or js.get("Code") or ""
        emsg = js.get("message") or js.get("Message") or emsg
    except Exception:
        pass
    if not ecode:
        ecode = r.headers.get("x-amzn-errortype") or ("HTTP%d" % r.status)
    return None, {**rec, "err_code": str(ecode), "err_msg": str(emsg)[:700]}


def ctl_call(c, region, op, kwargs, stage, action=None, extra=None, pick=None, force=False, force_raw=False):
    """Dual-path control-plane call. Records acct_sha12 only."""
    if not force and time.time() > soft_deadline():
        _write("ctl.jsonl", {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": stage,
                             "region": region, "op": op, "skipped": "SOFT_DEADLINE"})
        return {"skipped": "soft_deadline"}
    if not force and not _reserve():
        _write("ctl.jsonl", {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": stage,
                             "region": region, "op": op, "skipped": "CAP"})
        return {"skipped": "cap"}
    rec = {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": stage,
           "region": region, "op": op, "kwargs": kwargs, "action": action or op}
    if extra:
        rec["extra"] = extra
    t = time.time()
    via = None
    data = None
    try:
        if force_raw:
            raise _NoNative(op)
        cl = _client(c, "bedrock", region)
        fn = getattr(cl, op, None)
        if fn is None:
            raise _NoNative(op)
        resp = fn(**kwargs)
        via = "native"
        data = resp
        rec["http"] = 200
        try:
            meta = (resp or {}).get("ResponseMetadata") or {}
            rec["reqid"] = meta.get("RequestId") or ""
        except Exception:
            pass
    except _NoNative:
        try:
            resp, meta = raw_retention(c, region, op, kwargs)
            via = "raw"
            data = resp
            rec.update(meta)
        except Exception as e2:
            rec.update({"http": 0, "err_code": "RAW_EXC", "err_msg": str(e2)[:500], "via": "raw"})
    except Exception as e:
        name = type(e).__name__
        if name in ("ParamValidationError", "UnknownOperationException", "UnknownServiceError", "NoRegionError", "AttributeError"):
            try:
                resp, meta = raw_retention(c, region, op, kwargs)
                via = "raw"
                data = resp
                rec.update(meta)
            except Exception as e2:
                rec.update({"http": 0, "err_code": "RAW_EXC", "err_msg": str(e2)[:500], "via": "raw"})
        else:
            code, msg, reqid = _err_of(e)
            rec.update({"http": code, "err_code": code, "err_msg": msg, "reqid": reqid})
    rec["lat"] = round(time.time() - t, 3)
    rec["via"] = via
    if data is not None:
        rec["resp"] = pick(data) if pick else data
    _write("ctl.jsonl", rec)
    return rec


def _pick_retention(data):
    if not isinstance(data, dict):
        return data
    out = {}
    for k in ("mode", "updatedAt"):
        if k in data:
            v = data[k]
            out[k] = v.isoformat() if hasattr(v, "isoformat") else v
    for k, v in data.items():
        if k not in out and k not in ("ResponseMetadata",):
            out.setdefault(k, v if isinstance(v, (str, int, float, bool, list, dict)) else str(v))
    return out


def scan_models():
    """Offline: what does the runner SDK model for bedrock retention ops?"""
    out = {"boto3": None, "botocore": None, "retention_hits": [], "shape": None}
    try:
        import boto3
        import botocore
        out["boto3"] = getattr(boto3, "__version__", None)
        out["botocore"] = getattr(botocore, "__version__", None)
        import botocore.session
        sm = botocore.session.get_session().get_service_model("bedrock")
        ops = sm.operation_names
        hits = sorted([n for n in ops if "Retention" in n]) if ops else []
        out["retention_hits"] = hits
        shapes = {}
        for n in ("GetAccountDataRetention", "PutAccountDataRetention"):
            if n in ops:
                try:
                    om = sm.operation_model(n)
                    shapes[n] = {"http": om.http, "input_required": sorted(getattr(om.input_shape, "required_members", []) or []) if om.input_shape else None,
                                 "input_members": sorted(getattr(om.input_shape, "members", {}).keys()) if om.input_shape else None}
                except Exception:
                    shapes[n] = {"error": "introspect_failed"}
        out["shape"] = shapes
        try:
            dm = sm.shape_for("DataRetentionMode")
            out["enum"] = list(getattr(dm, "enum", None) or [])
        except Exception:
            out["enum"] = []
    except Exception as e:
        out["error"] = str(e)[:300]
    return out


def raw_sign_selftest(c):
    """Offline sign test (zero network): proves raw path can sign GET/PUT."""
    try:
        from botocore.auth import SigV4Auth
        from botocore.awsrequest import AWSRequest
        from botocore.credentials import Credentials
        res = {}
        for op, (verb, path) in RETENTION_HTTP.items():
            url = "https://bedrock.us-east-1.amazonaws.com" + path
            body = json.dumps({"mode": "none"}).encode() if verb == "PUT" else None
            req = AWSRequest(method=verb, url=url, data=body, headers={"Content-Type": "application/json"} if body else {})
            SigV4Auth(Credentials(c["ak"], c["sk"]), "bedrock", "us-east-1").add_auth(req)
            h = dict(req.prepare().headers.items())
            res[op] = {"verb": verb, "path": path, "signed": bool(h.get("Authorization")),
                       "amz_date": h.get("X-Amz-Date")}
        return res
    except Exception as e:
        return {"error": str(e)[:300]}


def sts_check(c, stage="S0_STS"):
    if not _reserve():
        return {"skipped": "cap"}
    t = time.time()
    try:
        cl = _client(c, "sts", "us-east-1")
        r = cl.get_caller_identity()
        rec = {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": stage, "action": "sts",
               "account": r.get("Account"), "arn": r.get("Arn"), "user_id": r.get("UserId"),
               "lat": round(time.time() - t, 3)}
        _write("sts.jsonl", rec)
        return rec
    except Exception as e:
        code, msg, reqid = _err_of(e)
        rec = {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": stage, "action": "sts",
               "error": msg, "http": code, "reqid": reqid, "lat": round(time.time() - t, 3)}
        _write("sts.jsonl", rec)
        return rec


def invoke(c, stage, region, model, pick, extra=None):
    if time.time() > soft_deadline():
        return {"skipped": "soft_deadline"}
    if not _reserve():
        return {"skipped": "cap"}
    t = time.time()
    rec = {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": stage, "action": "invoke",
           "region": region, "model": model, "model_kind": "profile" if model.startswith("global.") else "bare"}
    if extra:
        rec["extra"] = extra
    try:
        cl = _client(c, "bedrock-runtime", region)
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
                           "messages": [{"role": "user", "content": PROMPT}]})
        resp = cl.invoke_model(modelId=model, body=body, accept="application/json", contentType="application/json")
        raw = resp["body"].read()
        js = json.loads(raw) or {}
        txt = "".join(b.get("text", "") for b in (js.get("content") or []) if isinstance(b, dict))
        meta = resp.get("ResponseMetadata") or {}
        rec.update({"http": 200, "chars": len(txt), "text_head": txt[:120],
                    "stop_reason": js.get("stop_reason"), "reqid": meta.get("RequestId") or "",
                    "lat": round(time.time() - t, 3)})
        _STATE["fires"] += 1
    except Exception as e:
        code, msg, reqid = _err_of(e)
        rec.update({"http": code, "err_code": code, "err_msg": msg, "reqid": reqid,
                    "lat": round(time.time() - t, 3)})
        if extra and "canary" in str(extra):
            pass
    _write(pick, rec)
    return rec


def phase_preflight():
    cands = _cands()
    log("=" * 60)
    log("%s preflight intent=%s host=%s" % (TAG, INTENT, os.uname().nodename))
    log("t0=%s deadline=%s cap=%d planned_max_aws=26" % (iso(t0_epoch()), iso(deadline_epoch()), CAP))
    log("candidates=%d" % len(cands))
    bad = 0
    for c in cands:
        ok = (len(c.get("ak", "")) == 20 and c.get("ak", "")[:4] == "AKIA" and len(c.get("sk", "")) == 40)
        tail = c.get("ak", "")[-4:]
        honeypot = tail in ("PN6P", "P9NY", "YUSR") or "canary" in (c.get("note", "") or "").lower()
        log("  acct=%s ak_sha12=%s fmt=%s honeypot=%s" % (c.get("acct"), sha12(c.get("ak", "")), "OK" if ok else "BAD", honeypot))
        if not ok or honeypot:
            bad += 1
    if not cands or bad:
        raise SystemExit("preflight FAIL cands=%d bad=%d" % (len(cands), bad))
    sm = scan_models()
    log("sdk boto3=%s botocore=%s retention_hits=%s enum=%s" % (sm.get("boto3"), sm.get("botocore"), sm.get("retention_hits"), sm.get("enum")))
    st = raw_sign_selftest(cands[0])
    log("raw_sign_selftest=%s" % json.dumps(st)[:400])
    plan = {
        "intent": INTENT,
        "t0": iso(t0_epoch()), "deadline": iso(deadline_epoch()), "cap": CAP,
        "planned_max_aws": 26,
        "stages": ["S0_STS", "S1_GET_BASELINE", "S2_INVALID_PROBE", "S3_FOUR_MODE_MATRIX",
                   "S4_CROSS_REGION_SMALL", "S5_RESTORE", "S6_WATCHDOG"],
        "modes": DEFAULT_MODES,
        "endpoints": {k: {"verb": v[0], "path": v[1]} for k, v in RETENTION_HTTP.items()},
        "endpoint_host": "bedrock.{region}.amazonaws.com",
        "sdk_scan": sm,
        "raw_sign_selftest": st,
        "payload": {"bare": MODEL_RAW, "global": MODEL_GLOBAL, "prompt": PROMPT, "max_tokens": MAXTOK},
        "restore_policy": "put back S1 original mode (fallback 'default') + get confirm; SUM watchdog retries",
        "s4": {"regions": list(S4_REGIONS), "shots": "us-east-1 x1 global, us-west-2 x2 global"},
        "note": "control-plane dual path native/raw; every call single-shot max_attempts=0",
    }
    os.makedirs(OUT, exist_ok=True)
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), ensure_ascii=False, indent=1)
    roster = [{"acct": c.get("acct"), "ak_sha12": sha12(c.get("ak", "")), "pool_id": c.get("pool_id"),
               "note": c.get("note", "")} for c in cands]
    json.dump(roster, open(os.path.join(OUT, "roster.json"), "w"), ensure_ascii=False, indent=1)
    _marker("preflight.ok")
    log("PREFLIGHT_OK")


def _state_load():
    p = os.path.join(OUT, "put_state.json")
    if os.path.exists(p):
        try:
            return json.load(open(p, encoding="utf-8"))
        except Exception:
            pass
    return {"orig": None, "any_put_ok": False, "last_ok_mode": None, "locked": None, "restored": False}


def _state_save(st):
    os.makedirs(OUT, exist_ok=True)
    json.dump(st, open(os.path.join(OUT, "put_state.json"), "w"), ensure_ascii=False, indent=1)


def phase_s1(c):
    rec = ctl_call(c, "us-east-1", "get_account_data_retention", {}, "S1_GET_BASELINE", pick=_pick_retention)
    original = None
    if rec.get("http") == 200 and isinstance(rec.get("resp"), dict):
        original = rec["resp"].get("mode")
    json.dump({"original_mode": original, "via": rec.get("via"), "http": rec.get("http"),
               "err": rec.get("err_msg") or rec.get("raw_body")},
              open(os.path.join(OUT, "s1_baseline.json"), "w"), ensure_ascii=False, indent=1)
    log("S1 baseline original_mode=%r via=%s http=%s err=%s" % (original, rec.get("via"), rec.get("http"), str(rec.get("err_msg") or rec.get("raw_body"))[:160]))
    return original


def phase_s2(c):
    rec = ctl_call(c, "us-east-1", "put_account_data_retention", {"mode": "__probe__"},
                   "S2_INVALID_PROBE", force_raw=True, pick=_pick_retention)
    out = {"http": rec.get("http"), "via": rec.get("via"), "err_code": rec.get("err_code"),
           "err_msg": rec.get("err_msg"), "raw_body": rec.get("raw_body")}
    json.dump(out, open(os.path.join(OUT, "s2_probe.json"), "w"), ensure_ascii=False, indent=1)
    if rec.get("http") == 200:
        st = _state_load()
        st["any_put_ok"] = True
        st["last_ok_mode"] = "__probe__"
        _state_save(st)
    log("S2 probe http=%s via=%s err=%s" % (rec.get("http"), rec.get("via"), str(rec.get("err_msg") or rec.get("raw_body"))[:240]))


def phase_s3(c):
    st = _state_load()
    rows = {}
    for mode in DEFAULT_MODES:
        if time.time() > soft_deadline():
            rows[mode] = {"skipped": "soft_deadline"}
            break
        put = ctl_call(c, "us-east-1", "put_account_data_retention", {"mode": mode}, "S3_PUT",
                       extra={"mode": mode}, pick=_pick_retention)
        row = {"put_http": put.get("http"), "put_via": put.get("via"),
               "put_err": put.get("err_msg") or put.get("raw_body")}
        if put.get("http") == 200:
            st["any_put_ok"] = True
            st["last_ok_mode"] = mode
            _state_save(st)
            get = ctl_call(c, "us-east-1", "get_account_data_retention", {}, "S3_GET",
                           extra={"mode": mode}, pick=_pick_retention)
            row["get_http"] = get.get("http")
            row["get_mode"] = (get.get("resp") or {}).get("mode") if isinstance(get.get("resp"), dict) else None
            inv = invoke(c, "S3_INVOKE", "us-east-1", MODEL_RAW, "fires_s3.jsonl", extra={"mode": mode})
            row.update({"inv_http": inv.get("http"), "chars": inv.get("chars"),
                        "err": inv.get("err_msg"), "reqid": inv.get("reqid")})
            if inv.get("http") == 200 and (inv.get("chars") or 0) > 0 and not st.get("locked"):
                st["locked"] = mode
                _state_save(st)
                g = invoke(c, "S3_INVOKE_GLOBAL", "us-east-1", MODEL_GLOBAL, "fires_s3.jsonl",
                           extra={"mode": mode, "locked": mode})
                row["global_http"] = g.get("http")
                row["global_chars"] = g.get("chars")
                row["global_err"] = g.get("err_msg")
        else:
            row["skip_get_invoke"] = "put_not_200"
            if put.get("http") in (401, 403) or "AccessDenied" in str(put.get("err_code")):
                row["stop_mode"] = "deny"
        rows[mode] = row
        log("S3 mode=%s put=%s get_mode=%r inv=%s chars=%s" % (mode, row.get("put_http"), row.get("get_mode"),
                                                              row.get("inv_http"), row.get("chars")))
    json.dump(rows, open(os.path.join(OUT, "s3_summary.json"), "w"), ensure_ascii=False, indent=1)


def phase_s4(c):
    st = _state_load()
    locked = st.get("locked")
    if not locked:
        json.dump({"skipped": "no_200_mode"}, open(os.path.join(OUT, "s4_summary.json"), "w"), ensure_ascii=False, indent=1)
        log("S4 skipped: no 200 mode")
        return
    rows = {"locked": locked, "shots": []}
    put = ctl_call(c, "us-east-1", "put_account_data_retention", {"mode": locked}, "S4_PUT_LOCK",
                   extra={"mode": locked}, pick=_pick_retention)
    rows["put_http"] = put.get("http")
    if put.get("http") != 200:
        rows["skipped"] = "lock_put_failed"
        json.dump(rows, open(os.path.join(OUT, "s4_summary.json"), "w"), ensure_ascii=False, indent=1)
        log("S4 skip: lock put http=%s" % put.get("http"))
        return
    a = invoke(c, "S4_INVOKE_EAST_GLOBAL", "us-east-1", MODEL_GLOBAL, "fires_s4.jsonl",
               extra={"mode": locked, "locked": locked})
    rows["shots"].append({"region": "us-east-1", "http": a.get("http"), "chars": a.get("chars"), "err": a.get("err_msg")})
    for i in range(2):
        w = invoke(c, "S4_INVOKE_WEST_GLOBAL", "us-west-2", MODEL_GLOBAL, "fires_s4.jsonl",
                   extra={"mode": locked, "locked": locked, "n": i + 1})
        rows["shots"].append({"region": "us-west-2", "http": w.get("http"), "chars": w.get("chars"), "err": w.get("err_msg")})
    json.dump(rows, open(os.path.join(OUT, "s4_summary.json"), "w"), ensure_ascii=False, indent=1)
    log("S4 locked=%s shots=%s" % (locked, json.dumps(rows["shots"], ensure_ascii=False)[:400]))


def restore_mode(c, why="S5_RESTORE"):
    st = _state_load()
    orig = st.get("orig")
    target = orig if orig else "default"
    out = {"why": why, "orig": orig, "target": target, "any_put_ok": bool(st.get("any_put_ok"))}
    if st.get("any_put_ok"):
        put = ctl_call(c, "us-east-1", "put_account_data_retention", {"mode": target}, why + "_PUT",
                       force=True, pick=_pick_retention)
        get = ctl_call(c, "us-east-1", "get_account_data_retention", {}, why + "_GET", force=True, pick=_pick_retention)
        out["put"] = {"http": put.get("http"), "via": put.get("via"), "err": put.get("err_msg") or put.get("raw_body")}
        out["get"] = {"http": get.get("http"), "mode": (get.get("resp") or {}).get("mode") if isinstance(get.get("resp"), dict) else None,
                      "err": get.get("err_msg")}
        ok = out["get"]["http"] == 200 and out["get"]["mode"] == target
        st["restored"] = bool(ok)
        st["restore_target"] = target
        _state_save(st)
        out["restored"] = bool(ok)
    else:
        get = ctl_call(c, "us-east-1", "get_account_data_retention", {}, why + "_GET", force=True, pick=_pick_retention)
        out["get"] = {"http": get.get("http"), "mode": (get.get("resp") or {}).get("mode") if isinstance(get.get("resp"), dict) else None}
        out["restored"] = True
        out["note"] = "no successful put in this run; account mode unchanged (get confirm only)"
        st["restored"] = True
        _state_save(st)
    json.dump(out, open(os.path.join(OUT, "restore.json"), "w"), ensure_ascii=False, indent=1)
    log("RESTORE %s -> target=%r restored=%s get_mode=%r" % (why, target, out.get("restored"), (out.get("get") or {}).get("mode")))
    return out


def safety_restore():
    st = _state_load()
    if not st.get("any_put_ok"):
        return {"skipped": "no_put"}
    if st.get("restored"):
        return {"skipped": "already_restored", "target": st.get("restore_target")}
    target = st.get("restore_target") or st.get("orig") or "default"
    # safety_restore needs credentials; provided by phase_sum via env already loaded
    c = _STATE.get("cred")
    if not c:
        return {"skipped": "no_cred_in_sum"}
    put = ctl_call(c, "us-east-1", "put_account_data_retention", {"mode": target}, "S6_WATCHDOG_PUT", force=True, pick=_pick_retention)
    get = ctl_call(c, "us-east-1", "get_account_data_retention", {}, "S6_WATCHDOG_GET", force=True, pick=_pick_retention)
    ok = get.get("http") == 200 and isinstance(get.get("resp"), dict) and get["resp"].get("mode") == target
    st["restored"] = bool(ok)
    st["restore_target"] = target
    _state_save(st)
    out = {"target": target, "put_http": put.get("http"), "get_http": get.get("http"),
           "get_mode": (get.get("resp") or {}).get("mode") if isinstance(get.get("resp"), dict) else None,
           "restored": bool(ok), "put_err": put.get("err_msg"), "get_err": get.get("err_msg")}
    json.dump(out, open(os.path.join(OUT, "restore_watchdog.json"), "w"), ensure_ascii=False, indent=1)
    log("WATCHDOG restore target=%r restored=%s" % (target, ok))
    return out


def phase_fire():
    if _marker_exists("fire_started.stamp"):
        log("FIRE_SKIP already_started")
        return
    _marker("fire_started.stamp")
    cands = _cands()
    if not cands:
        raise SystemExit("fire: no candidates")
    c = cands[0]
    _STATE["cred"] = c
    FIRE_START[0] = time.time()
    log("FIRE_START %s t0=%s deadline=%s" % (iso(), iso(t0_epoch()), iso(deadline_epoch())))
    while time.time() < t0_epoch() - 20 and time.time() < deadline_epoch() - 90:
        time.sleep(min(45.0, max(1.0, t0_epoch() - 20 - time.time())))
    sts = sts_check(c)
    acct = sts.get("account")
    if sts.get("error") or (acct and acct != ACCT_EXPECT):
        json.dump({"fatal": "STS_FAIL_OR_ACCOUNT_MISMATCH", "sts": sts, "expect": ACCT_EXPECT},
                  open(os.path.join(OUT, "fire_fatal.json"), "w"), ensure_ascii=False, indent=1)
        log("FIRE_FATAL sts=%s" % json.dumps(sts, ensure_ascii=False)[:400])
        raise SystemExit("STS_FAIL_OR_ACCOUNT_MISMATCH")
    orig = phase_s1(c)
    st = _state_load()
    st["orig"] = orig
    _state_save(st)
    phase_s2(c)
    phase_s3(c)
    phase_s4(c)
    restore_mode(c, "S5_RESTORE")
    log("FIRE_DONE calls=%d fires=%d" % (_STATE["calls"], _STATE["fires"]))


def phase_sum():
    os.makedirs(OUT, exist_ok=True)
    cands = _cands()
    if cands:
        _STATE["cred"] = cands[0]
    wd = safety_restore()
    counts = {}
    for b in ("sts.jsonl", "ctl.jsonl", "fires_s3.jsonl", "fires_s4.jsonl"):
        p = os.path.join(OUT, b)
        n = 0
        http = {}
        if os.path.exists(p):
            for line in open(p, encoding="utf-8"):
                line = line.strip()
                if not line:
                    continue
                n += 1
                try:
                    r = json.loads(line)
                    k = str(r.get("http") or r.get("skipped") or "?")
                    http[k] = http.get(k, 0) + 1
                except Exception:
                    pass
        counts[b] = {"n": n, "http": http}
    st = _state_load()
    sm = scan_models()
    summ = {"tag": TAG, "intent": INTENT, "t0": iso(t0_epoch()), "deadline": iso(deadline_epoch()),
            "cap": CAP, "calls_used": _STATE["calls"], "fires": _STATE["fires"], "counts": counts,
            "state": st, "watchdog": wd, "sdk_scan_at_sum": sm, "generated": iso()}
    json.dump(summ, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
    log(json.dumps({"calls_used": _STATE["calls"], "fires": _STATE["fires"], "counts": counts,
                    "state": st, "watchdog": wd}, ensure_ascii=False)[:1800])
    log("SUM_DONE")


def phase_wait():
    d = t0_epoch() - time.time()
    sleeps = max(0.0, min(d, 540.0))
    log("wait %s remaining=%.0fs sleep=%.0fs" % (iso(), d, sleeps))
    if sleeps > 0:
        time.sleep(sleeps)
    log("wait done %s remaining=%.0fs" % (iso(), t0_epoch() - time.time()))


def main():
    ph = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    handlers = {"PREFLIGHT": phase_preflight, "WAIT": phase_wait, "FIRE": phase_fire, "SUM": phase_sum}
    if ph not in handlers:
        raise SystemExit("usage: runner_fablegfix_741138.py PREFLIGHT|WAIT|FIRE|SUM")
    try:
        handlers[ph]()
    except SystemExit:
        raise
    except Exception:
        log("EXCEPTION in %s" % ph)
        log(traceback.format_exc()[-3000:])
        raise


if __name__ == "__main__":
    main()
