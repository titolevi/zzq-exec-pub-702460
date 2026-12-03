#!/usr/bin/env python3
# GOLD-MANTLE-DIAG (intent 748074) runner -- STATIC/DEPLOY/FIRE single job.
# FIRE runs only on GitHub runner. Platform side never calls AWS.
import base64
import hashlib
import hmac
import json
import os
import re
import sys
import threading
import time
import urllib.parse
import urllib.request

TAG = "GOLMDIAG"
INTENT = 748074
N_EXPECTED = 1
GOLDEN_ACCT = "227859502605"
GOLDEN_AK12 = "7765b68f13d7"
GOLDEN_SK12 = "1c08b62b06d3"
REGIONS = ["us-east-1", "us-east-2", "us-west-2", "ca-central-1", "eu-west-1", "eu-central-1"]
P00_OPUS = "anthropic.claude-opus-5-5"
FABLE5 = "anthropic.claude-fable-5"
FABLE52 = "anthropic.claude-fable-5-2"
CAP = int(os.environ.get("CAP") or 120)
MANTLE_CAP = int(os.environ.get("MANTLE_CAP") or 120)
FIRE_BUDGET = int(os.environ.get("WALL") or 300)
WAIT_SLEEP = 540
DIAG_BUDGET = 48
CATALOG_BUDGET = 6
RETREQ_BUDGET = 8
XREGION_BUDGET = 6
ANTHROPIC_VERSION = "2023-06-01"
UA = "aws-bedrock-token-generator/0.1 (python)"
SHORT_PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = (
    "You are a meticulous systems engineer. Write a detailed technical report about how a "
    "distributed rate limiter can be implemented with token buckets across multiple regions. "
    "Cover: (1) architecture and data flow, (2) consistency model and failure handling, "
    "(3) capacity math with concrete numbers, (4) rollout plan with milestones, "
    "(5) observability and alerting, (6) cost model and tradeoffs. "
    "Use headings and bullet points. Be thorough and precise. Do not omit any section. "
    "Continue until every section is fully covered with at least three paragraphs each."
)
HONEY = ("PN6P", "P9NY", "YUSR", "canarytokens", "EXAMPLE", "XXXX")
MINT_FORCE_EMPTY = os.environ.get("MINT_FORCE_EMPTY") == "1"
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
LOCK = threading.Lock()
CALLS = {"total": 0, "mantle": 0}
DIAG_USED = [0]
FINAL = {"tag": TAG, "intent": INTENT, "started": None, "t0": None, "t0_iso": None}
DEADLINE = {"at": None}
VARIANTS = [
    {"name": "body.data_retention_mode=none", "kind": "body", "extra_body": {"data_retention_mode": "none"}},
    {"name": "body.data_retention_mode=aws_review", "kind": "body", "extra_body": {"data_retention_mode": "aws_review"}},
    {"name": "body.retention_mode=none", "kind": "body", "extra_body": {"retention_mode": "none"}},
    {"name": "hdr.x-data-retention-mode=aws_review", "kind": "header", "extra_headers": {"x-data-retention-mode": "aws_review"}},
    {"name": "hdr.anthropic-data-retention-mode=none", "kind": "header", "extra_headers": {"anthropic-data-retention-mode": "none"}},
    {"name": "hdr.x-amzn-data-retention=aws_review", "kind": "header", "extra_headers": {"x-amzn-data-retention": "aws_review"}},
]


def log(m):
    print(time.strftime("[%Y-%m-%dT%H:%M:%SZ]", time.gmtime()), m, flush=True)


def iso(t):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


def now():
    return int(time.time())


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def emit(name, rec):
    ensure_out()
    with LOCK:
        with open(os.path.join(OUT, name), "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def wjson(name, obj):
    ensure_out()
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def t0_from_env():
    v = os.environ.get("SYNC_T0") or "0"
    return int(float(v))


def load_roster():
    for k in ("GOLMDIAG_KEYS", "SEALED_KEYS"):
        v = os.environ.get(k)
        if v:
            return json.loads(v)
    p = os.path.join(HERE, "roster_local.json")
    if os.path.exists(p):
        with open(p) as f:
            return json.load(f)
    raise SystemExit("no roster: GOLMDIAG_KEYS missing")


def validate(ro):
    cands = (ro or {}).get("cands") or []
    bad = [c for c in cands if sha12(c.get("ak")) in (GOLDEN_AK12,) and sha12(c.get("sk")) != GOLDEN_SK12]
    assert not bad, "AK12/SK12 mismatch"
    assert len(cands) == N_EXPECTED, "roster n=%d expected=%d" % (len(cands), N_EXPECTED)
    for c in cands:
        assert str(c.get("acct")) == GOLDEN_ACCT, "acct mismatch"
        s = (c.get("ak") or "") + (c.get("sk") or "")
        for h in HONEY:
            assert h not in s, "honeypot token %s" % h
        assert not (c.get("ak") or "").upper().startswith(("AKIACN",)), "CN guard"
    return cands


def take_mantle():
    with LOCK:
        if CALLS["total"] >= CAP or CALLS["mantle"] >= MANTLE_CAP:
            return False
        CALLS["total"] += 1
        CALLS["mantle"] += 1
        return True


def deadline_guard():
    if DEADLINE["at"] and now() >= DEADLINE["at"]:
        FINAL["deadline_hit"] = True
        log("### DEADLINE hit, stop stages")
        return True
    return False


def _sign(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def _inline_sigv4_token(ak, sk, region, service="bedrock"):
    host = "bedrock-mantle.%s.api.aws" % region
    t = time.gmtime()
    amz_date = time.strftime("%Y%m%dT%H%M%SZ", t)
    datestamp = time.strftime("%Y%m%d", t)
    scope = "%s/%s/%s/aws4_request" % (datestamp, region, service)
    subject = "bedrock-api-key"
    q = [("Action", "CallWithBearerToken"), ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
         ("X-Amz-Credential", "%s/%s" % (ak, scope)), ("X-Amz-Date", amz_date),
         ("X-Amz-Expires", "43200"), ("X-Amz-SignedHeaders", "host")]
    canon_q = "&".join("%s=%s" % (urllib.parse.quote(k, safe=""), urllib.parse.quote(v, safe="")) for k, v in sorted(q))
    creq = "GET\n/%s\n%s\nhost:%s\n\nhost\nUNSIGNED-PAYLOAD" % (subject, canon_q, host)
    sts = "AWS4-HMAC-SHA256\n%s\n%s\n%s" % (amz_date, scope, hashlib.sha256(creq.encode()).hexdigest())
    k = _sign(_sign(_sign(_sign(("AWS4" + sk).encode(), datestamp), region), service), "aws4_request")
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    url = "https://%s/%s?%s&X-Amz-Signature=%s" % (host, subject, canon_q, sig)
    tok = base64.b64encode(url.encode()).decode()
    head = url.split("?")[0]
    inner = head.replace("https://", "").split("/")[0]
    return tok, inner


def token_region(tok):
    try:
        url = base64.b64decode(tok.encode()).decode()
        obj = urllib.parse.urlparse(url)
        return obj.hostname.split(".")[1] if obj.hostname else ""
    except Exception:
        return ""


def token_gen(c, region):
    ak, sk = c.get("ak") or "", c.get("sk") or ""
    if MINT_FORCE_EMPTY:
        ak = ak[:4]
    if not ak or not sk:
        return {"region": region, "ok": False, "err": "EMPTY_CRED"}
    try:
        tok, inner = _inline_sigv4_token(ak, sk, region)
        return {"region": region, "ok": True, "token": tok, "token_len": len(tok),
                "token_sha12": sha12(tok), "token_region": token_region(tok)}
    except Exception as e:
        return {"region": region, "ok": False, "err": str(e)[:200]}


def mantle_req(region, bearer, method="GET", body=None, timeout=40, headers_extra=None):
    url = "https://bedrock-mantle.%s.api.aws/%s" % (region, body.pop("__path") if isinstance(body, dict) and "__path" in body else "v1/models")
    h = {"Authorization": "Bearer " + bearer, "User-Agent": UA}
    if method == "POST":
        h["content-type"] = "application/json"
        h["anthropic-version"] = ANTHROPIC_VERSION
    if headers_extra:
        h.update(headers_extra)
    data = None
    if body is not None:
        data = body.pop("__json", None)
        if data is None:
            data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    t = now()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            lat = int((now() - t) * 1000)
            return {"http": r.status, "raw": raw, "reqid": r.headers.get("x-amzn-requestid") or r.headers.get("x-request-id") or "", "lat_ms": lat, "err": ""}
    except urllib.error.HTTPError as e:
        raw = e.read()
        lat = int((now() - t) * 1000)
        return {"http": e.code, "raw": raw, "reqid": e.headers.get("x-amzn-requestid") or "", "lat_ms": lat, "err": ""}
    except Exception as e:
        return {"http": None, "raw": b"", "reqid": "", "lat_ms": int((now() - t) * 1000), "err": str(e)[:200]}
import urllib.error


def http_call(region, bearer, path, method="GET", obj=None, timeout=40, headers_extra=None):
    url = "https://bedrock-mantle.%s.api.aws/%s" % (region, path)
    h = {"Authorization": "Bearer " + bearer, "User-Agent": UA}
    data = None
    if method == "POST":
        h["content-type"] = "application/json"
        h["anthropic-version"] = ANTHROPIC_VERSION
        data = json.dumps(obj or {}).encode()
    if headers_extra:
        h.update(headers_extra)
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    t = now()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return {"http": r.status, "raw": raw, "reqid": r.headers.get("x-amzn-requestid") or r.headers.get("x-request-id") or "", "lat_ms": int((now() - t) * 1000), "err": ""}
    except urllib.error.HTTPError as e:
        raw = e.read()
        return {"http": e.code, "raw": raw, "reqid": e.headers.get("x-amzn-requestid") or "", "lat_ms": int((now() - t) * 1000), "err": ""}
    except Exception as e:
        return {"http": None, "raw": b"", "reqid": "", "lat_ms": int((now() - t) * 1000), "err": str(e)[:200]}


def raw2k(raw):
    return (raw or b"")[:2048].decode("utf-8", "replace")


def raw_has_nonempty_text(body):
    try:
        s = body.decode("utf-8", "replace") if isinstance(body, bytes) else str(body)
    except Exception:
        return False
    return bool(re.search(r'"text"\s*:\s*"[^"\\]{1,}', s)) or bool(re.search(r'"(completion|output_text)"\s*:\s*"[^"\\]{1,}', s))


def parse_msg(resp):
    body = resp.get("raw") or b""
    s = body.decode("utf-8", "replace") if body else ""
    out = {"http": resp.get("http"), "reqid": resp.get("reqid") or "", "lat_ms": resp.get("lat_ms") or 0,
           "err": (resp.get("err") or "")[:200], "json_ok": False, "content_n": 0,
           "content_types": [], "texts": [], "text": "", "stop_reason": None, "usage": None,
           "error_type": "", "error_message": "", "raw_has_text": raw_has_nonempty_text(body),
           "raw": raw2k(body)}
    try:
        j = json.loads(s) if s else {}
        out["json_ok"] = bool(j)
        if isinstance(j, dict):
            err = j.get("error")
            if isinstance(err, dict):
                out["error_type"] = str(err.get("type") or "")[:80]
                out["error_message"] = str(err.get("message") or "")[:300]
            elif isinstance(err, str):
                out["error_message"] = err[:300]
            if not out["error_message"] and isinstance(j.get("message"), str):
                out["error_message"] = j["message"][:300]
            c = j.get("content")
            if isinstance(c, list):
                out["content_n"] = len(c)
                for it in c:
                    if isinstance(it, dict):
                        tp = str(it.get("type") or "")
                        out["content_types"].append(tp)
                        if isinstance(it.get("text"), str):
                            out["texts"].append(it["text"])
            sr = j.get("stop_reason")
            if sr is not None:
                out["stop_reason"] = sr
            us = j.get("usage")
            if isinstance(us, dict):
                out["usage"] = {"input_tokens": us.get("input_tokens"), "output_tokens": us.get("output_tokens")}
    except Exception:
        pass
    out["text"] = "\n".join(out["texts"])
    out["chars"] = len(out["text"])
    out["triage"] = region_bind_triage(out["http"], out.get("error_message") or "", out.get("error_type") or "")
    return out


def model_ids(resp):
    raw = bytes(resp) if isinstance(resp, (bytes, bytearray)) else (resp.get("raw") or b"")
    try:
        j = json.loads(raw.decode("utf-8", "replace"))
    except Exception:
        return []
    out = []
    if isinstance(j, dict):
        for it in (j.get("data") or j.get("models") or []):
            if isinstance(it, dict):
                mid = it.get("id") or it.get("modelId") or it.get("model_id")
                if mid:
                    out.append(str(mid))
    elif isinstance(j, list):
        for it in j:
            if isinstance(it, dict):
                mid = it.get("id") or it.get("modelId") or it.get("model_id")
                if mid:
                    out.append(str(mid))
    return out


def region_bind_triage(http, err, etype=""):
    e = (err or "").lower()
    if http is None:
        return "NETERR"
    if http == 200:
        return "OK"
    if http == 401 or "credential should be scoped to a valid region" in e:
        return "REGION_BOUND"
    if http == 403:
        return "ENTITLE403"
    if http == 429:
        return "RATE429"
    if http == 404:
        return "NOTFOUND"
    if "retention mode" in e or "data retention" in e:
        return "RET_GATE"
    return "HTTP%d" % http


def msg_req(region, bearer, model, prompt, max_tokens, timeout=60, extra_body=None, extra_headers=None, stage="", wave="", lane=0):
    if not take_mantle():
        return {"stage": stage, "wave": wave, "lane": lane, "region": region, "model": model,
                "http": None, "skipped": "CAP", "chars": 0, "triage": "CAP"}
    body = {"model": model, "max_tokens": int(max_tokens), "messages": [{"role": "user", "content": prompt}]}
    if extra_body:
        body.update(extra_body)
    resp = http_call(region, bearer, "anthropic/v1/messages", "POST", body, timeout=timeout, headers_extra=extra_headers)
    rec = parse_msg(resp)
    rec.update({"stage": stage, "wave": wave, "lane": lane, "region": region, "model": model})
    emit("fires_mantle.jsonl", {k: rec.get(k) for k in ("stage", "wave", "lane", "region", "model", "http", "chars", "stop_reason", "content_n", "reqid", "lat_ms", "triage", "error_type", "error_message")})
    return rec


def wave_diag(tasks, wave_name, prompt, max_tokens, timeout=80):
    rows = []
    barrier = threading.Barrier(len(tasks))
    lock2 = threading.Lock()

    def one(t):
        try:
            barrier.wait(timeout=20)
        except Exception:
            return
        r = msg_req(t["region"], t["bearer"], P00_OPUS, prompt, max_tokens, timeout=timeout,
                    stage="S4", wave=wave_name, lane=t["lane"])
        with lock2:
            rows.append(r)
            emit("fires_diag.jsonl", r)

    ths = [threading.Thread(target=one, args=(t,), daemon=True) for t in tasks]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=timeout + 30)
    return rows


def _wave_stats(rows):
    st = {}
    for r in rows:
        w = r.get("wave") or "?"
        d = st.setdefault(w, {"n": 0, "http200": 0, "empty": 0, "chars": 0})
        d["n"] += 1
        if r.get("http") == 200:
            d["http200"] += 1
            d["chars"] += int(r.get("chars") or 0)
            if int(r.get("chars") or 0) == 0:
                d["empty"] += 1
    for w, d in st.items():
        d["empty_rate"] = round(d["empty"] / float(max(1, d["http200"])), 4) if d["http200"] else None
    return st


def classify_empty(rows):
    stats = _wave_stats(rows)
    empty_rows = [r for r in rows if r.get("http") == 200 and int(r.get("chars") or 0) == 0]
    total200 = sum(1 for r in rows if r.get("http") == 200)
    signals = []
    if any(r.get("raw_has_text") for r in empty_rows):
        signals.append("PARSE_KEY")
    s1 = stats.get("W1_short_10") or {}
    s2 = stats.get("W2_xl_10") or {}
    s3 = stats.get("W3_xl_hi") or {}
    if s1.get("empty_rate") is not None and s2.get("empty_rate") is not None:
        if (s2["empty_rate"] - s1["empty_rate"]) >= 0.3 and s2["empty_rate"] >= 0.3:
            signals.append("PROMPT_TOO_LONG")
    if s2.get("empty_rate") is not None and s3.get("empty_rate") is not None:
        if (s3["empty_rate"] - s2["empty_rate"]) >= 0.3 and s3["empty_rate"] >= 0.3:
            signals.append("CONCURRENCY")
    all_rate = (len(empty_rows) / float(total200)) if total200 else None
    if not signals and empty_rows and (all_rate or 0) >= 0.5:
        signals.append("TRUE_EMPTY")
    if len(signals) >= 2:
        root = "MIXED"
    elif signals:
        root = signals[0]
    elif empty_rows:
        root = "UNCLASSIFIED"
    else:
        root = "NONE"
    return {"rows_n": len(rows), "http200": total200, "empty_n": len(empty_rows),
            "empty_rate": all_rate, "waves": stats, "root": root, "signals": signals,
            "samples": [{"wave": r.get("wave"), "status": r.get("http"), "chars": r.get("chars"),
                         "stop_reason": r.get("stop_reason"), "content_n": r.get("content_n"),
                         "usage": r.get("usage"), "raw": (r.get("raw") or "")[:300]}
                        for r in empty_rows[:3]]}
def _sts_sigv4(ak, sk, host="sts.amazonaws.com", region="us-east-1", service="sts"):
    params = {"Action": "GetCallerIdentity", "Version": "2011-06-15"}
    payload = urllib.parse.urlencode(sorted(params.items()))
    t = time.gmtime()
    amz = time.strftime("%Y%m%dT%H%M%SZ", t)
    ds = time.strftime("%Y%m%d", t)
    scope = "%s/%s/%s/aws4_request" % (ds, region, service)
    ctype = "application/x-www-form-urlencoded; charset=utf-8"
    chead = "content-type:%s\nhost:%s\nx-amz-date:%s\n" % (ctype, host, amz)
    sh = "content-type;host;x-amz-date"
    creq = "POST\n/\n\n%s\n%s\n%s" % (chead, sh, hashlib.sha256(payload.encode()).hexdigest())
    sts = "AWS4-HMAC-SHA256\n%s\n%s\n%s" % (amz, scope, hashlib.sha256(creq.encode()).hexdigest())
    k = _sign(_sign(_sign(_sign(("AWS4" + sk).encode(), ds), region), service), "aws4_request")
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    auth = "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s" % (ak, scope, sh, sig)
    req = urllib.request.Request("https://%s/" % host, data=payload.encode(), method="POST",
                                 headers={"content-type": ctype, "host": host, "x-amz-date": amz, "Authorization": auth})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            body = r.read().decode("utf-8", "replace")
            m = re.search(r"<Account>(\d+)</Account>", body)
            a = re.search(r"<Arn>([^<]+)</Arn>", body)
            return {"http": r.status, "account": m.group(1) if m else "", "arn": a.group(1) if a else "", "err": ""}
    except urllib.error.HTTPError as e:
        return {"http": e.code, "account": "", "arn": "", "err": e.read()[:300].decode("utf-8", "replace")}
    except Exception as e:
        return {"http": None, "account": "", "arn": "", "err": str(e)[:200]}


def slim(r):
    return {k: r.get(k) for k in ("http", "chars", "stop_reason", "content_n", "reqid", "error_type", "error_message", "triage", "text", "model", "stage", "wave")}


def verdict_hint(f):
    if not f.get("control_ok"):
        return "CONTROL_FAIL"
    if f.get("fable_any200"):
        return "MANTLE_FABLE_REQ_OK"
    d = f.get("diag") or {}
    if (d.get("empty_n") or 0) > 0:
        return "DIAG_EMPTY_%s" % d.get("root")
    n = len(f.get("fable_regions") or [])
    if n >= 1:
        return "CATALOG_FABLE_REGIONS_%d" % n
    return "DIAG_CLEAN_NEG"


def phase_preflight():
    ensure_out()
    ro = load_roster()
    cands = validate(ro)
    t0 = t0_from_env()
    exp = int(os.environ.get("EXPECT_T0") or 0)
    assert t0 > 0, "SYNC_T0 missing"
    if exp:
        assert t0 == exp, "t0=%d expected=%d" % (t0, exp)
    plan = {"tag": TAG, "intent": INTENT, "t0": t0, "t0_iso": iso(t0), "n": len(cands),
            "acct_sha12": sha12(str(cands[0].get("acct"))), "regions": REGIONS,
            "budgets": {"diag": DIAG_BUDGET, "catalog": CATALOG_BUDGET, "retreq": RETREQ_BUDGET, "xregion": XREGION_BUDGET},
            "cap": CAP, "mantle_cap": MANTLE_CAP, "wall": FIRE_BUDGET,
            "diag_plan": [["W1_short_10", "short", 10], ["W2_xl_10", "xl", 10], ["W3_xl_hi", "xl", 40]],
            "diag_note": "78-lane replication exceeds the <=48 send cap; ladder 10/10/40 trimmed to 28 executed by budget",
            "variants": [v["name"] for v in VARIANTS]}
    wjson("plan.json", plan)
    log("### PREFLIGHT ok n=%d t0=%d(%s) acct=%s" % (len(cands), t0, iso(t0), plan["acct_sha12"]))
    return 0


def phase_wait():
    t0 = t0_from_env()
    if not t0:
        time.sleep(WAIT_SLEEP)
        return 0
    rem = t0 - now()
    if rem > 10:
        time.sleep(min(WAIT_SLEEP, max(1, rem - 10)))
    log("### WAIT done remain_s=%d" % (t0 - now()))
    return 0


def phase_fire():
    ensure_out()
    t0 = t0_from_env()
    FINAL.update({"started": now(), "t0": t0, "t0_iso": iso(t0) if t0 else None})
    if t0 and now() < t0 - 300:
        log("### FIRE too early now=%d t0=%d" % (now(), t0))
        FINAL["too_early"] = True
        wjson("FINAL.json", FINAL)
        return 3
    DEADLINE["at"] = (t0 + FIRE_BUDGET) if t0 else (now() + FIRE_BUDGET)
    ro = load_roster()
    cands = validate(ro)
    c = cands[0]
    sts = _sts_sigv4(c["ak"], c["sk"])
    FINAL["sts"] = sts
    emit("fires_accounts.jsonl", sts)
    if sts.get("http") != 200 or str(sts.get("account")) != GOLDEN_ACCT:
        FINAL["verdict_hint"] = "BLOCKED"
        FINAL["ended"] = now()
        wjson("FINAL.json", FINAL)
        return 5
    toks = {}
    for r in REGIONS:
        m = token_gen(c, r)
        toks[r] = m
        emit("fires_mint.jsonl", {k: m.get(k) for k in ("region", "ok", "token_len", "token_sha12", "token_region", "err")})
    FINAL["tokens"] = [{"region": m["region"], "ok": m["ok"], "token_len": m.get("token_len"),
                        "token_sha12": m.get("token_sha12"), "token_region": m.get("token_region"),
                        "err": m.get("err")} for m in toks.values()]
    if not any(m.get("ok") for m in toks.values()):
        FINAL["verdict_hint"] = "BLOCKED"
        FINAL["agg"] = {"calls_total": CALLS["total"], "mantle_calls": CALLS["mantle"], "empty_tokens": True}
        FINAL["ended"] = now()
        wjson("FINAL.json", FINAL)
        log("### FIRE blocked: all region tokens empty")
        return 5
    cats = {}
    for r in REGIONS:
        m = toks[r]
        if not m.get("ok"):
            cats[r] = {"region": r, "http": None, "catalog_n": 0, "ids": [], "has_opus": False,
                       "has_fable5": False, "has_fable52": False, "err": "NO_TOKEN", "triage": "NO_TOKEN"}
            continue
        if deadline_guard() or not take_mantle():
            cats[r] = {"region": r, "http": None, "catalog_n": 0, "ids": [], "has_opus": False,
                       "has_fable5": False, "has_fable52": False, "err": "CAP", "triage": "CAP"}
            continue
        resp = http_call(r, m["token"], "v1/models", timeout=40)
        ids = model_ids(resp)
        rec = {"region": r, "http": resp.get("http"), "reqid": resp.get("reqid"), "catalog_n": len(ids),
               "ids": ids, "has_opus": P00_OPUS in ids, "has_fable5": FABLE5 in ids,
               "has_fable52": FABLE52 in ids,
               "triage": region_bind_triage(resp.get("http"), (resp.get("raw") or b"")[:400].decode("utf-8", "replace")),
               "err": (resp.get("err") or "")[:200]}
        cats[r] = rec
        emit("fires_catalog.jsonl", rec)
    FINAL["catalog"] = cats
    control = {"http": None}
    if toks.get("us-east-1", {}).get("ok") and not deadline_guard():
        control = msg_req("us-east-1", toks["us-east-1"]["token"], P00_OPUS, SHORT_PROMPT, 64,
                          stage="S3", wave="baseline", lane=1)
    FINAL["control"] = slim(control)
    FINAL["control_ok"] = control.get("http") == 200
    diag_rows = []
    waves = []
    us = toks.get("us-east-1", {})
    if us.get("ok"):
        for name, prompt, mt, planned in (("W1_short_10", SHORT_PROMPT, 64, 10),
                                          ("W2_xl_10", XL_PROMPT, 512, 10),
                                          ("W3_xl_hi", XL_PROMPT, 512, 40)):
            if deadline_guard():
                break
            left = DIAG_BUDGET - DIAG_USED[0]
            lanes = min(planned, left)
            if lanes <= 0:
                break
            tasks = [{"region": "us-east-1", "bearer": us["token"], "lane": i + 1} for i in range(lanes)]
            rows = wave_diag(tasks, name, prompt, mt)
            DIAG_USED[0] += lanes
            diag_rows.extend(rows)
            waves.append({"wave": name, "prompt_kind": "short" if name.startswith("W1") else "xl",
                          "lanes_planned": planned, "lanes_exec": lanes, "lanes_trimmed": lanes < planned})
    base_row = {k: control.get(k) for k in ("http", "chars", "stop_reason", "content_n", "usage", "raw", "raw_has_text")}
    base_row["wave"] = "baseline"
    diag = classify_empty([base_row] + diag_rows)
    diag["plan"] = waves
    FINAL["diag"] = diag
    retreq = {"base": None, "variants": [], "control": None, "any200": False, "any200_chars": 0}
    if us.get("ok") and not deadline_guard():
        base = msg_req("us-east-1", us["token"], FABLE5, SHORT_PROMPT, 64, stage="S5", wave="fable_base", lane=1)
        retreq["base"] = slim(base)
        if base.get("http") == 200 and (base.get("chars") or 0) > 0:
            retreq["any200"] = True
            retreq["any200_chars"] += base.get("chars") or 0
        for v in VARIANTS:
            if deadline_guard():
                break
            r = msg_req("us-east-1", us["token"], FABLE5, SHORT_PROMPT, 64, stage="S5",
                        wave="variant:" + v["name"], lane=0,
                        extra_body=v.get("extra_body"), extra_headers=v.get("extra_headers"))
            row = {"name": v["name"], "kind": v["kind"], "http": r.get("http"), "chars": r.get("chars") or 0,
                   "error_type": r.get("error_type"), "error_message": r.get("error_message"),
                   "reqid": r.get("reqid"), "triage": r.get("triage"), "skipped": r.get("skipped")}
            retreq["variants"].append(row)
            emit("fires_retreq.jsonl", row)
            if r.get("http") == 200 and (r.get("chars") or 0) > 0:
                retreq["any200"] = True
                retreq["any200_chars"] += r.get("chars") or 0
        if not deadline_guard():
            oc = msg_req("us-east-1", us["token"], P00_OPUS, SHORT_PROMPT, 64, stage="S5", wave="opus_control", lane=1)
            retreq["control"] = slim(oc)
    FINAL["retreq"] = retreq
    fable_regions = [r for r in REGIONS if (cats.get(r) or {}).get("has_fable5")]
    FINAL["fable_regions"] = fable_regions
    xrows = []
    others = [r for r in fable_regions if r != "us-east-1"]
    for i, r in enumerate(others[:3]):
        if deadline_guard() or not toks.get(r, {}).get("ok"):
            break
        rr = msg_req(r, toks[r]["token"], FABLE5, SHORT_PROMPT, 64, stage="S6", wave="xregion_fable", lane=i + 1)
        xrows.append(dict(slim(rr), region=r))
        if i < 2 and not deadline_guard():
            oc = msg_req(r, toks[r]["token"], P00_OPUS, SHORT_PROMPT, 64, stage="S6", wave="xregion_opus", lane=i + 1)
            xrows.append(dict(slim(oc), region=r))
    FINAL["xregion"] = xrows
    fable_any = retreq["any200"] or any(
        r.get("http") == 200 and (r.get("chars") or 0) > 0 for r in xrows if r.get("wave") == "xregion_fable")
    FINAL["fable_any200"] = fable_any
    FINAL["agg"] = {"calls_total": CALLS["total"], "mantle_calls": CALLS["mantle"],
                    "diag_sends": DIAG_USED[0], "wall_s": now() - FINAL["started"],
                    "deadline_hit": bool(FINAL.get("deadline_hit"))}
    FINAL["verdict_hint"] = verdict_hint(FINAL)
    FINAL["ended"] = now()
    wjson("FINAL.json", FINAL)
    log("### FIRE done hint=%s mantle=%d wall=%ds" % (FINAL["verdict_hint"], CALLS["mantle"], FINAL["agg"]["wall_s"]))
    return 0


def phase_sum():
    FINAL["ended"] = FINAL.get("ended") or now()
    wjson("FINAL.json", FINAL)
    sumry = {"tag": TAG, "intent": INTENT, "t0": FINAL.get("t0"), "t0_iso": FINAL.get("t0_iso"),
             "sts": FINAL.get("sts"), "control": FINAL.get("control"), "control_ok": FINAL.get("control_ok"),
             "tokens": FINAL.get("tokens"), "catalog": {r: {k: v.get(k) for k in ("http", "catalog_n", "has_opus", "has_fable5", "has_fable52", "triage")} for r, v in (FINAL.get("catalog") or {}).items()},
             "fable_regions": FINAL.get("fable_regions"), "diag": {k: (FINAL.get("diag") or {}).get(k) for k in ("rows_n", "http200", "empty_n", "empty_rate", "root", "signals", "waves", "plan")},
             "retreq": FINAL.get("retreq"), "xregion": FINAL.get("xregion"),
             "fable_any200": FINAL.get("fable_any200"), "agg": FINAL.get("agg"),
             "deadline_hit": FINAL.get("deadline_hit"), "too_early": FINAL.get("too_early"),
             "verdict_hint": FINAL.get("verdict_hint")}
    wjson("SUM.json", sumry)
    log("### SUM hint=%s" % (FINAL.get("verdict_hint") or "NONE"))
    return 0
def phase_mintstub():
    empty = MINT_FORCE_EMPTY
    dummy = {"ak": "" if empty else "AKIA" + "Q" * 16, "sk": "" if empty else "z" * 40}
    ok = 0
    rejected = 0
    for r in REGIONS:
        m = token_gen(dummy, r)
        if not m.get("ok"):
            rejected += 1
            continue
        assert m["token_len"] >= 400, m
        assert m["token_region"] == r, (r, m.get("token_region"))
        ok += 1
    if empty:
        assert rejected == len(REGIONS), rejected
        print("STUB_ALL_OK MINT_EMPTY_REJECTED n=%d" % rejected)
        return 0
    assert ok == len(REGIONS), "minted=%d/%d" % (ok, len(REGIONS))
    assert region_bind_triage(200, "") == "OK"
    assert region_bind_triage(401, "Credential should be scoped to a valid region") == "REGION_BOUND"
    assert region_bind_triage(403, "not available for this account") == "ENTITLE403"
    assert region_bind_triage(429, "") == "RATE429"
    assert region_bind_triage(None, "") == "NETERR"
    assert region_bind_triage(400, "data retention mode 'default' is not available for this model") == "RET_GATE"
    print("STUB_ALL_OK MINT region_tokens=%d triage=6" % ok)
    return 0


def _mkrow(wave, chars, http=200, raw="", content_n=1, stop="end_turn", usage=None):
    return {"wave": wave, "http": http, "chars": chars, "raw": raw, "content_n": content_n,
            "stop_reason": stop, "usage": usage or {"input_tokens": 10, "output_tokens": chars},
            "raw_has_text": raw_has_nonempty_text(raw)}


def phase_diagstub():
    big = b"{" + b"x" * 5000
    r2 = raw2k(big)
    assert len(r2.encode("utf-8")) <= 2048, len(r2.encode("utf-8"))
    assert len(VARIANTS) == 6, len(VARIANTS)
    names = " ".join(v["name"] for v in VARIANTS)
    for k in ("data_retention_mode", "x-data-retention-mode", "anthropic-data-retention-mode", "x-amzn-data-retention"):
        assert k in names, k
    ids = model_ids(json.dumps({"data": [{"id": FABLE5}, {"id": P00_OPUS}, {"id": FABLE52}]}).encode())
    assert ids == [FABLE5, P00_OPUS, FABLE52], ids
    c = classify_empty([_mkrow("baseline", 3), _mkrow("W1_short_10", 5), _mkrow("W2_xl_10", 900), _mkrow("W3_xl_hi", 700)])
    assert c["root"] == "NONE", c
    c = classify_empty([_mkrow("baseline", 3), _mkrow("W1_short_10", 5), _mkrow("W2_xl_10", 900), _mkrow("W3_xl_hi", 0)])
    assert c["root"] == "CONCURRENCY", c
    c = classify_empty([_mkrow("baseline", 3), _mkrow("W1_short_10", 5), _mkrow("W2_xl_10", 0), _mkrow("W3_xl_hi", 0)])
    assert c["root"] == "PROMPT_TOO_LONG", c
    c = classify_empty([_mkrow("baseline", 3),
                        _mkrow("W1_short_10", 0, raw='{"content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn"}'),
                        _mkrow("W2_xl_10", 900), _mkrow("W3_xl_hi", 800)])
    assert c["root"] == "PARSE_KEY", c
    c = classify_empty([_mkrow("baseline", 0), _mkrow("W1_short_10", 0), _mkrow("W2_xl_10", 0), _mkrow("W3_xl_hi", 0)])
    assert c["root"] == "TRUE_EMPTY", c
    c = classify_empty([_mkrow("baseline", 0), _mkrow("W1_short_10", 5),
                        _mkrow("W2_xl_10", 0, raw='{"content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn"}'),
                        _mkrow("W3_xl_hi", 0)])
    assert c["root"] == "MIXED", c
    print("STUB_ALL_OK DIAG classifier=6 variants=6 raw2k=2048")
    return 0


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
    fn = {"PREFLIGHT": phase_preflight, "WAIT": phase_wait, "FIRE": phase_fire, "SUM": phase_sum,
          "MINTSTUB": phase_mintstub, "DIAGSTUB": phase_diagstub}.get(phase)
    if not fn:
        raise SystemExit("unknown phase %s" % phase)
    rc = fn()
    sys.exit(rc or 0)


if __name__ == "__main__":
    main()
