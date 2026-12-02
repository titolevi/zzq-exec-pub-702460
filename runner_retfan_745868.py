#!/usr/bin/env python3
"""RETFAN runner (intent 745868): 8-region retention fanout for fable-5-2 IM.

S0 STS account check; S1 per-region GetAccountDataRetention + ListInferenceProfiles;
S2 per-region PutAccountDataRetention(aws_review) + readback; S3 per-region 2 probes;
S4 same-instant barrier 10 lanes per active region; S5 us-east-1 10 fable + 10 opus;
S6 per-region restore(original/inherit) + readback; S7 summary.

Fire runs ONLY inside GitHub Actions runner. No platform-side AWS.
"""
import json
import os
import re
import sys
import time
import base64
import hashlib
import datetime
import threading

TAG = "RETFAN"
INTENT = 745868
ACCT_EXPECT = "227859502605"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_OPUS = "anthropic.claude-opus-5-5"
REGIONS = ["us-east-1", "us-east-2", "us-west-2", "ca-central-1",
           "eu-west-1", "eu-west-2", "eu-central-1", "eu-north-1"]
PREFIX = {"us-east-1": "us.", "us-east-2": "us.", "us-west-2": "us.",
          "ca-central-1": "ca.", "eu-west-1": "eu.", "eu-west-2": "eu.",
          "eu-central-1": "eu.", "eu-north-1": "eu."}
MODE_UNLOCK = "aws_review"
MODE_RESTORE = "inherit"
PROBE_SHOTS = 2
LANES = 10
CAP = 220
WALL = 480
PROMPT = "Compute 17*23. Reply with just the number."
MAXTOK = 32
HONEY = ["PN6P", "P9NY", "YUSR"]
CN = re.compile(r"[（(]?\s*(cn|china|中国|北京|上海|深圳|杭州|腾讯|阿里|华为|百度|字节|火山)")
OUT = os.environ.get("OUT", "out")
T0_ENV = os.environ.get("SYNC_T0") or os.environ.get("T0_EPOCH") or ""
CAPS = {"n": 0, "by_stage": {}}
NO_NATIVE = {}

try:
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError
except Exception as e:  # pragma: no cover
    sys.stderr.write("boto3 import failed: %r\n" % (e,))
    raise


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t is not None else time.time()))


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def _err_of(exc):
    code = msg = http = reqid = ""
    try:
        if isinstance(exc, ClientError):
            resp = exc.response or {}
            err = resp.get("Error") or {}
            meta = resp.get("ResponseMetadata") or {}
            code = str(err.get("Code") or "")
            msg = str(err.get("Message") or "")
            http = meta.get("HTTPStatusCode") or 0
            reqid = meta.get("RequestId") or ""
        else:
            s = str(exc)
            code = type(exc).__name__
            msg = s[:400]
    except Exception:
        code, msg = "unparse", "unparse"
    return (int(http or 0), code, msg, reqid)


def _safe_err(e):
    return {"http": int(e[0] or 0), "err_code": e[1], "err_msg": e[2][:400], "reqid": e[3]}


def log(*a):
    print(*a, flush=True)


def wjson(name, obj):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, name)
    with open(p, "w") as f:
        json.dump(obj, f, indent=1, default=str)
    return p


def wjsonl(name, rows, mode="w"):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, name)
    with open(p, mode) as f:
        for r in rows:
            f.write(json.dumps(r, default=str) + "\n")
    return p


def marker(name, obj=None):
    return wjson(name, obj or {"at": iso()})


def markers(prefix):
    return sorted([x for x in os.listdir(OUT) if x.startswith(prefix)]) if os.path.isdir(OUT) else []


def _reserve(stage, n=1):
    CAPS["n"] += n
    CAPS["by_stage"][stage] = CAPS["by_stage"].get(stage, 0) + n
    if CAPS["n"] > CAP:
        raise RuntimeError("CAP exceeded: %s" % CAP)


def t0_epoch():
    s = (T0_ENV or "").strip()
    if s.isdigit():
        v = int(s)
        return v / 1000.0 if v > 10 ** 12 else float(v)
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%MZ", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.datetime.strptime(s, fmt).replace(tzinfo=datetime.timezone.utc).timestamp()
        except Exception:
            continue
    raise SystemExit("SYNC_T0 unparseable: %r" % s)


def soft_deadline():
    fd = os.environ.get("FIRE_DEADLINE_OFF")
    return time.time() + (float(fd) if fd else float(WALL))


def _client(c, svc, region, timeout=40):
    cfg = Config(connect_timeout=12, read_timeout=timeout, retries={"max_attempts": 1},
                 user_agent_extra="retfan/1")
    last = None
    for _ in range(2):
        try:
            return boto3.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                                 region_name=region).client(svc, config=cfg)
        except Exception as e:  # pragma: no cover
            last = e
            time.sleep(0.3)
    raise last


def load_sealed():
    raw = os.environ.get("RETFAN_KEYS", "")
    if not raw:
        raise RuntimeError("RETFAN_KEYS empty")
    blob = json.loads(raw)
    cands = []
    for it in (blob.get("cands") or []):
        ak, sk = str(it.get("ak") or ""), str(it.get("sk") or "")
        acct = str(it.get("acct") or "")
        if not (ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40):
            raise RuntimeError("bad key shape for acct=%s" % acct)
        j = ak + sk
        if any(h in j for h in HONEY):
            raise RuntimeError("honeypot marker in sealed")
        if CN.search(str(it.get("note") or "")):
            raise RuntimeError("CN marker in sealed")
        cands.append({"acct": acct, "ak": ak, "sk": sk,
                      "ak_sha12": sha12(ak), "sk_sha12": sha12(sk)})
    if not cands:
        raise RuntimeError("no cands in sealed")
    if len(cands) > 1:
        raise RuntimeError("retfan is single-account; got %d" % len(cands))
    if cands[0]["acct"] != ACCT_EXPECT:
        raise RuntimeError("sealed acct %s != expected %s" % (cands[0]["acct"], ACCT_EXPECT))
    return cands


def scan_models():
    """Offline sanity of model ids + prompt (no network)."""
    assert MODEL_FABLE.startswith("anthropic.claude-") and MODEL_OPUS.startswith("anthropic.claude-")
    assert "17*23" in PROMPT and MAXTOK == 32
    assert len(set(REGIONS)) == 8
    return True


# ---- raw SigV4 fallback (from fablegfix3, verbatim pattern) ----
def sign(key, msg):
    return hashlib.sha256(key + msg.encode()).digest() if isinstance(key, bytes) else None


def _sign(key, msg):
    return __import__("hmac").new(key, msg.encode(), hashlib.sha256).digest()


def raw_retention(c, region, method, mode=None):
    """Fallback raw HTTP for Get/PutAccountDataRetention. Returns dict or raises."""
    import urllib.request
    import urllib.error
    ak, sk = c["ak"], c["sk"]
    svc, host = "bedrock", "bedrock.%s.amazonaws.com" % region
    amz = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    day = amz[:8]
    payload = ""
    path = "/account-data-retention"
    if method == "PUT":
        payload = json.dumps({"mode": mode})
    hdrs = {"content-type": "application/json", "host": host, "x-amz-date": amz}
    canonical_headers = "".join("%s:%s\n" % (k, hdrs[k]) for k in sorted(hdrs))
    signed_headers = ";".join(sorted(hdrs))
    creq = "\n".join([method, path, "", canonical_headers, signed_headers,
                      hashlib.sha256(payload.encode()).hexdigest()])
    scope = "%s/%s/%s/aws4_request" % (day, region, svc)
    sts = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(creq.encode()).hexdigest()])
    k = _sign(("AWS4" + sk).encode(), day)
    k = _sign(k, region)
    k = _sign(k, svc)
    k = _sign(k, "aws4_request")
    sig = __import__("hmac").new(k, sts.encode(), hashlib.sha256).hexdigest()
    hdrs["authorization"] = ("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s"
                             % (ak, scope, signed_headers, sig))
    req = urllib.request.Request("https://%s%s" % (host, path), method=method,
                                 data=(payload.encode() if payload else None))
    for kk, vv in hdrs.items():
        if kk != "host":
            req.add_header(kk, vv)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            body = r.read().decode("utf-8", "replace")
            return {"http": r.status, "body": body[:4000], "reqid": r.headers.get("x-amzn-requestid", "")}
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")
        return {"http": e.code, "body": body[:4000], "reqid": e.headers.get("x-amzn-requestid", "")}


CAPS_LOCK = threading.Lock()


def _reserve2(stage, n=1):
    with CAPS_LOCK:
        CAPS["n"] += n
        CAPS["by_stage"][stage] = CAPS["by_stage"].get(stage, 0) + n
        used = CAPS["n"]
    if used > CAP:
        raise RuntimeError("CAP exceeded: %s" % CAP)
    return used


def get_retention(c, region):
    _reserve2("S1_GET")
    rec = {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": "S1_GET_BASELINE",
           "action": "get_account_data_retention", "region": region}
    try:
        cl = _client(c, "bedrock", region)
        fn = getattr(cl, "get_account_data_retention", None)
        if fn is None:
            raise AttributeError("SDK lacks get_account_data_retention")
        r = fn()
        rec.update({"http": 200, "via": "native",
                    "mode": str(r.get("mode") or ""), "updatedAt": str(r.get("updatedAt") or "")})
    except Exception as e:
        http, code, msg, reqid = _err_of(e)
        rec.update({"native_http": http, "native_err_code": code, "native_err_msg": msg})
        try:
            raw = raw_retention(c, region, "GET")
            body = raw.get("body") or ""
            try:
                bodyj = json.loads(body)
            except Exception:
                bodyj = {}
            rec.update({"http": raw.get("http"), "via": "raw",
                        "mode": str(bodyj.get("mode") or ""),
                        "updatedAt": str(bodyj.get("updatedAt") or ""),
                        "reqid": raw.get("reqid") or "", "raw_body": body[:500]})
        except Exception as e2:
            h2, c2, m2, r2 = _err_of(e2)
            rec.update({"http": h2, "via": "raw", "err_code": c2, "err_msg": m2})
    wjsonl("ctl.jsonl", [rec], mode="a")
    return rec


def put_retention(c, region, mode, stage="S2_PUT_UNLOCK"):
    _reserve2(stage)
    rec = {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": stage,
           "action": "put_account_data_retention", "region": region, "mode": mode}
    try:
        cl = _client(c, "bedrock", region)
        fn = getattr(cl, "put_account_data_retention", None)
        if fn is None:
            raise AttributeError("SDK lacks put_account_data_retention")
        r = fn(mode=mode)
        rec.update({"http": 200, "via": "native", "resp": str(r)[:300]})
    except Exception as e:
        http, code, msg, reqid = _err_of(e)
        rec.update({"native_http": http, "native_err_code": code, "native_err_msg": msg})
        try:
            raw = raw_retention(c, region, "PUT", mode=mode)
            rec.update({"http": raw.get("http"), "via": "raw",
                        "reqid": raw.get("reqid") or "", "raw_body": (raw.get("body") or "")[:500]})
        except Exception as e2:
            h2, c2, m2, r2 = _err_of(e2)
            rec.update({"http": h2, "via": "raw", "err_code": c2, "err_msg": m2})
    wjsonl("ctl.jsonl", [rec], mode="a")
    return rec


def list_profiles(c, region):
    _reserve2("S1_LIST")
    rec = {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": "S1_LIST_PROFILES",
           "action": "list_inference_profiles", "region": region}
    out = {"http": None, "via": None, "summaries": [], "err": None}
    try:
        cl = _client(c, "bedrock", region)
        fn = getattr(cl, "list_inference_profiles", None)
        if fn is None:
            raise AttributeError("SDK lacks list_inference_profiles")
        resp = fn(maxResults=100)
        out.update({"http": 200, "via": "native",
                    "summaries": resp.get("inferenceProfileSummaries") or []})
        rec.update({"http": 200, "via": "native", "n": len(out["summaries"])})
    except Exception as e:
        http, code, msg, reqid = _err_of(e)
        rec.update({"native_http": http, "native_err_code": code, "native_err_msg": msg})
        try:
            cl2 = _client(c, "bedrock", region)
            fn2 = getattr(cl2, "list_inference_profiles", None)
            if fn2 is not None:
                resp = fn2(maxResults=100)
                out.update({"http": 200, "via": "native2",
                            "summaries": resp.get("inferenceProfileSummaries") or []})
                rec.update({"http": 200, "via": "native2", "n": len(out["summaries"])})
        except Exception as e2:
            h2, c2, m2, r2 = _err_of(e2)
            rec.update({"http": h2, "err_code": c2, "err_msg": m2, "reqid": r2})
    # compact summaries for disk (no datetimes)
    comp = []
    for s in out.get("summaries") or []:
        models = s.get("models") or []
        comp.append({"id": s.get("inferenceProfileId"), "arn": s.get("inferenceProfileArn"),
                     "type": s.get("type"), "status": s.get("status"),
                     "models": [str(m.get("modelArn") or m) for m in models][:3]})
    wjson("profiles_%s.json" % region, {"http": out.get("http"), "via": out.get("via"), "summaries": comp})
    rec["profile_ids"] = [x.get("id") for x in comp][:8]
    wjsonl("ctl.jsonl", [rec], mode="a")
    log("S1 %s list via=%s http=%s n=%d" % (region, out.get("via"), out.get("http"), len(comp)))
    return comp


def build_candidates(region, summaries, needle):
    """Profile id/ARN candidates for a model needle in one region (resolved-first, then constructed)."""
    group = PREFIX.get(region, "us.")
    ids, arns = [], []
    for s in summaries or []:
        pid = str(s.get("id") or "")
        arn = str(s.get("arn") or "")
        text = " ".join(str(m) for m in (s.get("models") or [])) + " " + pid
        if needle not in text:
            continue
        if str(s.get("status") or "").upper() != "ACTIVE":
            continue
        ids.append(pid)
        arns.append(arn)
    ordered = []
    for pref in (group, "global."):
        for i, pid in enumerate(ids):
            if pid.startswith(pref):
                if pid:
                    ordered.append(pid)
                if i < len(arns) and arns[i]:
                    ordered.append(arns[i])
    for pref in (group, "global."):
        ordered.append(pref + needle)
        ordered.append("arn:aws:bedrock:%s:%s:inference-profile/%s%s" % (region, ACCT_EXPECT, pref, needle))
    seen, out = set(), []
    for x in ordered:
        if x and x not in seen:
            seen.add(x)
            out.append(x)
    return out


def safe_invoke(c, stage, region, model, pick, extra=None, timeout=45):
    _reserve2(stage)
    rec = {"ts": iso(), "acct_sha12": sha12(c["ak"]), "stage": stage, "region": region,
           "action": "invoke_model", "op": "InvokeModel", "model": model,
           "model_kind": ("arn" if model.startswith("arn:") else "id"), "pick": pick}
    if extra:
        rec.update(extra)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
                       "messages": [{"role": "user", "content": PROMPT}]})
    t0 = time.time()
    try:
        cl = _client(c, "bedrock-runtime", region, timeout=timeout)
        r = cl.invoke_model(modelId=model, body=body, contentType="application/json",
                            accept="application/json")
        raw = r.get("body").read()
        rec["lat"] = round(time.time() - t0, 3)
        data = json.loads(raw.decode("utf-8", "replace"))
        text = ""
        for part in data.get("content") or []:
            if isinstance(part, dict) and part.get("type") == "text":
                text += part.get("text") or ""
        rec.update({"http": 200, "chars": len(text), "text_head": text[:80],
                    "reqid": r.get("ResponseMetadata", {}).get("RequestId", ""),
                    "stop_reason": data.get("stop_reason")})
    except Exception as e:
        http, code, msg, reqid = _err_of(e)
        rec.update({"http": http, "err_code": code, "err_msg": msg[:700], "reqid": reqid,
                    "chars": 0, "lat": round(time.time() - t0, 3)})
    if rec.get("http") == 200 and not rec.get("chars"):
        rec["empty_200"] = True
    wjsonl({"S3_PROBE": "fires_s3.jsonl", "S4_BARRIER": "fires_s4.jsonl",
            "S5_MODEL_BARRIER": "fires_s5.jsonl"}.get(stage, "fires_misc.jsonl"), [rec], mode="a")
    return rec


def probe_region(c, region, cands):
    """S3: up to 2 probes; first probe tries candidates in order until 200+chars."""
    recs = []
    work = None
    for cand in cands[:4]:
        rec = safe_invoke(c, "S3_PROBE", region, cand, "probe-1",
                          extra={"probe": 1, "attempt": len(recs) + 1})
        recs.append(rec)
        if rec.get("http") == 200 and rec.get("chars", 0) > 0:
            work = cand
            break
    if work:
        for k in range(2, PROBE_SHOTS + 1):
            recs.append(safe_invoke(c, "S3_PROBE", region, work, "probe-%d" % k,
                                    extra={"probe": k}))
    return work, recs


def barrier_run(c, stage, entries, jfile):
    n = len(entries)
    if n == 0:
        return [], 0.0
    bar = threading.Barrier(n)
    out = [None] * n

    def lane(i, e):
        try:
            bar.wait(timeout=25)
        except Exception:
            pass
        try:
            out[i] = safe_invoke(c, stage, e["region"], e["model"], e.get("pick") or "barrier",
                                 extra={"lane": e.get("lane"), "barrier_n": n})
        except Exception as ex:
            out[i] = {"ts": iso(), "stage": stage, "region": e["region"], "model": e["model"],
                      "lane": e.get("lane"), "http": 0, "chars": 0,
                      "err_code": "LANE_EXC:" + type(ex).__name__, "err_msg": str(ex)[:300]}
    ts = [threading.Thread(target=lane, args=(i, e), daemon=True) for i, e in enumerate(entries)]
    t0 = time.time()
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=90)
    spread = round(time.time() - t0, 3)
    rows = [r for r in out if r]
    wjsonl(jfile, rows, mode="a")
    return rows, spread


def sts_check(c):
    _reserve2("S0_STS")
    rec = {"ts": iso(), "stage": "S0_STS", "action": "sts_get_caller_identity"}
    try:
        cl = _client(c, "sts", "us-east-1")
        r = cl.get_caller_identity()
        rec.update({"http": 200, "account": str(r.get("Account") or ""), "arn_tail": str(r.get("Arn") or "")[-40:]})
    except Exception as e:
        http, code, msg, reqid = _err_of(e)
        rec.update({"http": http, "err_code": code, "err_msg": msg[:400], "reqid": reqid})
    wjsonl("sts.jsonl", [rec], mode="a")
    return rec


def _step_deadline(deadline, stage):
    if time.time() > deadline:
        wjson("fatal.json", {"at": iso(), "stage": stage, "reason": "deadline"})
        return True
    return False


def phase_fire():
    c = load_sealed()[0]
    t0 = t0_epoch()
    now = time.time()
    if now < t0 - 120:
        dt = min(t0 - 60 - now, 110)
        if dt > 0:
            log("fire early; sleeping %.0fs toward T0" % dt)
            time.sleep(dt)
    early = time.time() < t0 - 60
    marker("fire_started.stamp", {"at": iso(), "t0": iso(t0), "early": early})
    deadline = min(soft_deadline(), t0 + WALL)
    put_state, baselines, profiles, cands_by_region = {}, {}, {}, {}
    s3_work, s3_summary, s4_out, s5_out = {}, {}, {}, {}
    started = time.time()
    fatal = None
    try:
        s0 = sts_check(c)
        log("S0 http=%s account=%s" % (s0.get("http"), s0.get("account")))
        # S1 baselines + profiles
        for region in REGIONS:
            if _step_deadline(deadline, "S1"):
                break
            g = get_retention(c, region)
            baselines[region] = {"mode": g.get("mode"), "http": g.get("http"), "via": g.get("via")}
            summaries = list_profiles(c, region)
            profiles[region] = summaries
            cands_by_region[region] = build_candidates(region, summaries, MODEL_FABLE)
            log("S1 %s base=%s put_cands=%d" % (region, g.get("mode"), len(cands_by_region[region])))
        wjson("s1_baseline.json", baselines)
        wjson("profile_candidates.json", cands_by_region)
        # S2 put aws_review + readback per region
        for region in REGIONS:
            if _step_deadline(deadline, "S2"):
                break
            p = put_retention(c, region, MODE_UNLOCK)
            ok = int(p.get("http") or 0) == 200
            rb = get_retention(c, region)
            put_state[region] = {"put_http": p.get("http"), "put_ok": ok,
                                 "readback_mode": rb.get("mode"), "readback_http": rb.get("http")}
            log("S2 %s put=%s rb=%s" % (region, p.get("http"), rb.get("mode")))
        wjson("s2_summary.json", put_state)
        # S3 probes for put_ok regions with candidates
        for region in REGIONS:
            if _step_deadline(deadline, "S3"):
                break
            if not put_state.get(region, {}).get("put_ok"):
                s3_summary[region] = {"skipped": "put_not_ok"}
                continue
            if not cands_by_region.get(region):
                s3_summary[region] = {"skipped": "no_candidates"}
                continue
            work, recs = probe_region(c, region, cands_by_region[region])
            s3_work[region] = work
            s3_summary[region] = {"work_model": work,
                                  "n": len(recs),
                                  "n200": sum(1 for r in recs if r.get("http") == 200 and r.get("chars", 0) > 0),
                                  "last_err": next(({"http": r.get("http"), "code": r.get("err_code"),
                                                     "msg": r.get("err_msg")} for r in recs
                                                    if r.get("http") != 200), None)}
            log("S3 %s work=%s n200=%s" % (region, work, s3_summary[region]["n200"]))
        wjson("s3_summary.json", s3_summary)
        # S4 same-instant barrier for active regions
        active = [r for r in REGIONS if s3_work.get(r)]
        entries = []
        for region in active:
            for lane in range(LANES):
                entries.append({"region": region, "model": s3_work[region], "lane": lane})
        if entries and not _step_deadline(deadline, "S4"):
            rows, spread = barrier_run(c, "S4_BARRIER", entries, "fires_s4.jsonl")
            per = {}
            for region in active:
                rr = [x for x in rows if x.get("region") == region]
                per[region] = {"n": len(rr),
                               "n200": sum(1 for x in rr if x.get("http") == 200 and x.get("chars", 0) > 0),
                               "n429": sum(1 for x in rr if x.get("http") == 429),
                               "n_other": sum(1 for x in rr if x.get("http") not in (200, 429))}
            rates = [100.0 * v["n429"] / max(v["n"], 1) for v in per.values()]
            delta = round(max(rates) - min(rates), 1) if len(rates) > 1 else 0.0
            s4_out = {"spread_s": spread, "per_region": per, "delta429_pp": delta, "n_active": len(active)}
            wjson("s4_summary.json", s4_out)
            log("S4 active=%d spread=%.2fs delta429=%.1fpp" % (len(active), spread, delta))
        # S5 us-east-1 fable vs opus 10v10 barrier
        if s3_work.get("us-east-1") and not _step_deadline(deadline, "S5"):
            opus_cands = build_candidates("us-east-1", profiles.get("us-east-1") or [], MODEL_OPUS)
            opus_work = None
            for cand in opus_cands[:3]:
                t = safe_invoke(c, "S5_MODEL_BARRIER", "us-east-1", cand, "opus-resolve",
                                extra={"phase": "resolve", "lane": -1})
                if t.get("http") == 200 and t.get("chars", 0) > 0:
                    opus_work = cand
                    break
            if opus_work:
                entries = ([{"region": "us-east-1", "model": s3_work["us-east-1"], "lane": l,
                             "pick": "fable"} for l in range(LANES)] +
                           [{"region": "us-east-1", "model": opus_work, "lane": l,
                             "pick": "opus"} for l in range(LANES)])
                rows, spread = barrier_run(c, "S5_MODEL_BARRIER", entries, "fires_s5.jsonl")
                frow = [x for x in rows if "fable" in str(x.get("model"))]
                orow = [x for x in rows if "opus" in str(x.get("model"))]
                fr = 100.0 * sum(1 for x in frow if x.get("http") == 429) / max(len(frow), 1)
                orr = 100.0 * sum(1 for x in orow if x.get("http") == 429) / max(len(orow), 1)
                s5_out = {"spread_s": spread, "fable_429pct": round(fr, 1), "opus_429pct": round(orr, 1),
                          "delta_pp": round(abs(fr - orr), 1),
                          "fable_n200": sum(1 for x in frow if x.get("http") == 200),
                          "opus_n200": sum(1 for x in orow if x.get("http") == 200),
                          "opus_model": opus_work}
                wjson("s5_summary.json", s5_out)
                log("S5 fable429=%.1f%% opus429=%.1f%% delta=%.1fpp" % (fr, orr, abs(fr - orr)))
            else:
                s5_out = {"skipped": "no_opus_profile"}
                wjson("s5_summary.json", s5_out)
    except Exception as e:
        import traceback
        fatal = {"at": iso(), "error": "%s: %s" % (type(e).__name__, str(e)[:500]),
                 "tb": traceback.format_exc()[-2500:]}
        wjson("fire_fatal.json", fatal)
        log("FIRE FATAL", fatal["error"])
    finally:
        # S6 restore every region to original mode (or inherit)
        restored = {}
        for region in REGIONS:
            target = baselines.get(region, {}).get("mode") or MODE_RESTORE
            if not target or target in ("default", "none"):
                target = MODE_RESTORE
            p = put_retention(c, region, target, stage="S6_RESTORE_PUT")
            rb = get_retention(c, region)
            ok = (int(p.get("http") or 0) == 200 and str(rb.get("mode") or "") == target)
            restored[region] = {"target": target, "put_http": p.get("http"),
                                "readback_mode": rb.get("mode"), "restored": ok}
            log("S6 %s restore->%s put=%s rb=%s ok=%s" % (region, target, p.get("http"), rb.get("mode"), ok))
        wjson("restore.json", {"at": iso(), "regions": restored,
                               "all_restored": all(v["restored"] for v in restored.values())})
    wall = round(time.time() - started, 2)
    s3_rows = []
    if os.path.exists(os.path.join(OUT, "fires_s3.jsonl")):
        s3_rows = [json.loads(l) for l in open(os.path.join(OUT, "fires_s3.jsonl"))]
    chars_sum = sum(int(r.get("chars") or 0) for r in s3_rows)
    fin = {"at": iso(), "wall_s": wall, "cap_used": CAPS["n"], "cap_by_stage": CAPS["by_stage"],
           "s0": s0 if 's0' in dir() else None,
           "s3_summary": s3_summary, "s4": s4_out, "s5": s5_out,
           "chars_sum_s3": chars_sum, "fatal": fatal, "early": early}
    wjson("FINAL.json", fin)
    log("FIRE done wall=%.1fs cap=%d" % (wall, CAPS["n"]))
    return fin


def phase_sum():
    res = {"at": iso()}
    rp = os.path.join(OUT, "restore.json")
    if os.path.exists(rp):
        rj = json.load(open(rp))
        bad = [r for r, v in (rj.get("regions") or {}).items() if not v.get("restored")]
    else:
        rj, bad = {"regions": {}, "all_restored": None}, []
    wd = {}
    if bad:
        c = load_sealed()[0]
        for region in bad:
            target = (rj.get("regions") or {}).get(region, {}).get("target") or MODE_RESTORE
            p = put_retention(c, region, target, stage="S6_RESTORE_PUT")
            rb = get_retention(c, region)
            wd[region] = {"target": target, "put_http": p.get("http"),
                          "readback_mode": rb.get("mode"),
                          "restored": int(p.get("http") or 0) == 200 and str(rb.get("mode") or "") == target}
    wjson("restore_watchdog.json", {"at": iso(), "repaired": wd})
    fin = {}
    if os.path.exists(os.path.join(OUT, "FINAL.json")):
        fin = json.load(open(os.path.join(OUT, "FINAL.json")))
    s4 = fin.get("s4") or {}
    s5 = fin.get("s5") or {}
    res.update({"cap_used": fin.get("cap_used"), "wall_s": fin.get("wall_s"),
                "delta429_pp": s4.get("delta429_pp"), "n_active": s4.get("n_active"),
                "s5_delta_pp": s5.get("delta_pp"), "all_restored": rj.get("all_restored") and not wd})
    wjson("summary.json", res)
    log("SUM %s" % json.dumps(res)[:400])
    return res


# ---------------- judge (used by build_judge_retfan_745868.py) ----------------
def judge_from_rows(sts, ctl, s3, s4, s5, restore):
    """Judge RETFAN artifact rows. Returns dict with verdict/region_verdict/model_verdict/detail."""
    out = {"verdict": None, "region_verdict": None, "model_verdict": None, "detail": {}}
    sts_ok = any(str(r.get("account") or "") == ACCT_EXPECT for r in (sts or []))
    out["detail"]["s0_ok"] = sts_ok
    if not sts:
        out["verdict"] = out["region_verdict"] = "BLOCKED"
        out["detail"]["why"] = "no sts rows"
        return out
    if not sts_ok:
        out["verdict"] = out["region_verdict"] = "BLOCKED"
        out["detail"]["why"] = "sts account mismatch"
        return out
    puts = [r for r in (ctl or []) if r.get("action") == "put_account_data_retention"
            and str(r.get("stage", "")).startswith("S2")]
    put_ok = {r.get("region") for r in puts if int(r.get("http") or 0) == 200}
    out["detail"]["put_ok_regions"] = sorted(x for x in put_ok if x)
    out["detail"]["put_rows"] = len(puts)
    if puts and not put_ok:
        out["verdict"] = out["region_verdict"] = "RETFAN_GATED"
        out["detail"]["why"] = "all S2 put rejected"
        return out
    if not puts:
        out["verdict"] = out["region_verdict"] = "PARTIAL"
        out["detail"]["why"] = "no S2 put rows (truncated before S2)"
        return out
    act = {}
    for r in (s3 or []):
        reg = r.get("region")
        if int(r.get("http") or 0) == 200 and int(r.get("chars") or 0) > 0:
            act[reg] = act.get(reg, 0) + 1
    active = sorted(act)
    out["detail"]["active_regions"] = active
    if not active:
        out["verdict"] = out["region_verdict"] = "PARTIAL"
        out["detail"]["why"] = "put ok but zero invoke 200"
        return out
    if len(active) == 1 and active[0] == "us-east-1":
        rv = "RETFAN_SINGLE_REGION"
    else:
        per = {}
        for r in (s4 or []):
            reg = r.get("region")
            d = per.setdefault(reg, {"n": 0, "n429": 0, "n200": 0})
            d["n"] += 1
            if int(r.get("http") or 0) == 429:
                d["n429"] += 1
            if int(r.get("http") or 0) == 200 and int(r.get("chars") or 0) > 0:
                d["n200"] += 1
        rates = {reg: 100.0 * d["n429"] / max(d["n"], 1) for reg, d in per.items() if d["n"] >= 5}
        delta = (max(rates.values()) - min(rates.values())) if len(rates) > 1 else 0.0
        out["detail"]["s4_delta_pp"] = round(delta, 1)
        out["detail"]["s4_regions"] = sorted(per)
        if len(per) >= 2:
            rv = ("RETFAN_INDEPENDENT_%dX" % len(active)) if delta <= 10.0 else "PARTIAL"
            if rv == "PARTIAL":
                out["detail"]["why"] = "regional 429 spread >10pp"
        else:
            rv = ("RETFAN_INDEPENDENT_%dX" % len(active)) if len(active) >= 2 else "PARTIAL"
            out["detail"]["why"] = "no S4 barrier rows; probe-only activity"
    f = [r for r in (s5 or []) if "fable" in str(r.get("model")) and int(r.get("lane", -1)) >= 0]
    o = [r for r in (s5 or []) if "opus" in str(r.get("model")) and int(r.get("lane", -1)) >= 0]
    mv = None
    if len(f) >= 5 and len(o) >= 5:
        fr = 100.0 * sum(1 for r in f if int(r.get("http") or 0) == 429) / len(f)
        orr = 100.0 * sum(1 for r in o if int(r.get("http") or 0) == 429) / len(o)
        d = abs(fr - orr)
        mv = "RETFAN_MODEL_SHARED" if d <= 12.5 else "RETFAN_MODEL_INDEPENDENT"
        out["detail"].update({"fable_429pct": round(fr, 1), "opus_429pct": round(orr, 1),
                              "model_delta_pp": round(d, 1)})
    out["region_verdict"] = rv
    out["model_verdict"] = mv
    out["verdict"] = rv + (("+" + mv) if mv else "")
    if restore is not None and rj_bad(restore):
        out["detail"]["restore_debt"] = rj_bad(restore)
    return out


def rj_bad(restore):
    if not restore:
        return []
    regs = restore.get("regions") or {}
    return sorted([r for r, v in regs.items() if not v.get("restored")])


# ---------------- offline plan / preflight / wait ----------------
def phase_plan():
    log("=" * 64)
    log("%s PLAN intent=%s host=%s" % (TAG, INTENT, os.uname().nodename))
    try:
        te = t0_epoch()
        log("t0=%s" % iso(te))
    except SystemExit as e:
        log("t0=%s" % e)
    log("regions=%d %s" % (len(REGIONS), ",".join(REGIONS)))
    log("mode_unlock=%s restore=%s probes/region=%d lanes=%d cap=%d wall=%d"
        % (MODE_UNLOCK, MODE_RESTORE, PROBE_SHOTS, LANES, CAP, WALL))
    est = 1 + 8 * 2 + 8 * 2 + 8 * (1 + 3) + 8 * LANES + (LANES + 3 + LANES) + 8 * 2
    log("planned max aws calls ~= %d (cap %d)" % (est, CAP))
    sm = scan_models()
    log("scan_models=%s" % sm)
    try:
        cs = load_sealed()
        log("sealed ok cands=%d acct=%s ak12=%s" % (len(cs), cs[0]["acct"], cs[0]["ak_sha12"]))
    except Exception as e:
        log("sealed: %s (expected only inside runner)" % str(e)[:120])
    marker("plan.stamp", {"at": iso(), "regions": REGIONS, "cap": CAP})
    log("PLAN OK")


def phase_preflight():
    phase_plan()
    c = load_sealed()[0]
    te = t0_epoch()
    if time.time() > te + 180:
        raise SystemExit("T0 in the past by >180s; refusing")
    log("preflight OK acct_sha12=%s t0_in=%.0fs" % (sha12(c["ak"]), te - time.time()))


def phase_wait():
    te = t0_epoch()
    rem = te - time.time()
    if rem <= 25:
        marker("wait_done.stamp", {"at": iso(), "rem": round(rem, 1)})
        log("WAIT T0 reached rem=%.0fs" % rem)
        return
    step = min(rem, 540.0)
    log("WAIT sleep %.0fs (rem %.0fs)" % (step, rem))
    time.sleep(step)
    marker("wait_%03d.stamp" % int(time.time() % 1000), {"at": iso(), "rem": round(te - time.time(), 1)})
    log("WAIT woke rem=%.0fs" % (te - time.time()))


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "PLAN").upper()
    os.makedirs(OUT, exist_ok=True)
    if phase == "PLAN":
        phase_plan()
    elif phase == "PREFLIGHT":
        phase_preflight()
    elif phase == "WAIT":
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    else:
        raise SystemExit("unknown phase %r" % phase)


if __name__ == "__main__":
    main()
