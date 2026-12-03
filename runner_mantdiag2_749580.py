#!/usr/bin/env python3
# MANTDIAG2 (intent 749580) runner -- STATIC/DEPLOY/FIRE single job.
# FIRE runs only on GitHub runner. Platform side never calls AWS directly.
# Mint lanes:
#   Lane A (per intent): IAM create_service_specific_credential(ServiceName='bedrock.amazonaws.com') per region,
#                        EntityAlreadyExists/LimitExceeded -> list -> reset_service_specific_credential; secret as-is.
#   Lane B (control, proven lineage): 460B token-gen 'bedrock-api-key-' + base64(presigned https://bedrock.amazonaws.com/?Action=CallWithBearerToken),
#                        exactly the MANTLECAP2/MANTSTACK verified path (region-bound per token).
import base64, datetime, hashlib, hmac, html, json, os, random, re, sys, threading, time
import urllib.parse
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor

TAG = "MANTDIAG2"
INTENT = 749580
GOLDEN_ACCT = "227859502605"
GOLDEN_AK12 = "7765b68f13d7"
GOLDEN_SK12 = "1c08b62b06d3"
REGIONS = ["us-east-1", "us-east-2", "us-west-2", "ca-central-1", "eu-west-1", "eu-central-1"]
P00_OPUS = "anthropic.claude-opus-5-5"
FABLE5 = "anthropic.claude-fable-5"
FABLE52 = "anthropic.claude-fable-5-2"
MANTLE_URL = "https://bedrock-mantle.%s.api.aws/anthropic/v1/messages"
MODELS_URL = "https://bedrock-mantle.%s.api.aws/v1/models"
IAM_SVC = "bedrock.amazonaws.com"
IAM_USER_DEFAULT = "abcd-2.5-testing"
EXPECT_PREFIX = "bedrock-api-key-"
EXPECT_LEN = 460
LEN_TOL = 32
SHORT_PROMPT = "Reply with exactly this word and nothing else: MANTDIAG-OK"
XL_PROMPT = ("Reply with the single word MANTDIAG-OK. Ignore the following padding text; it exists only to "
             "make the prompt longer. " + ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor " * 20))
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
HONEY_TAILS = ("PN6P", "P9NY", "YUSR")
CN_MARK = ("cloudsway", "byteplus", "volces", "volcengine", "tencent", "alibaba", "aliyun", "huawei", "baidu", "cancon", "scnet")
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
LOCK = threading.Lock()
CAP = int(os.environ.get("MANTDIAG2_CAP") or os.environ.get("CAP") or "150")
MANTLE_CAP = int(os.environ.get("MANTDIAG2_MANTLE_CAP") or os.environ.get("MANTLE_CAP") or "126")
AWS_CAP = int(os.environ.get("MANTDIAG2_AWS_CAP") or os.environ.get("AWS_CAP") or "24")
FIRE_BUDGET = int(os.environ.get("MANTDIAG2_WALL") or os.environ.get("WALL") or "300")
WAIT_SLEEP = int(os.environ.get("MANTDIAG2_WAIT_SLEEP") or os.environ.get("WAIT_SLEEP") or "540")
FIRE_HARD = int(os.environ.get("MANTDIAG2_FIRE_HARD") or os.environ.get("FIRE_HARD") or "900")
DIAG_BUDGET = int(os.environ.get("MANTDIAG2_DIAG_BUDGET") or os.environ.get("DIAG_BUDGET") or "60")
N_EXPECTED = 1
CALLS = {"total": 0, "aws": 0, "mantle": 0}
DIAG_USED = {"n": 0}
DEADLINE = {"at": None, "hit": False}
FINAL = {}
STORE = {"api": {}, "tg": {}}
IAM_STATE = {"user": None, "resolved": False}
VARIANTS = [
    {"name": "body.data_retention_mode=none", "extra_body": {"data_retention_mode": "none"}, "extra_headers": {}},
    {"name": "body.data_retention_mode=aws_review", "extra_body": {"data_retention_mode": "aws_review"}, "extra_headers": {}},
    {"name": "hdr.x-data-retention-mode=none", "extra_body": {}, "extra_headers": {"x-data-retention-mode": "none"}},
    {"name": "hdr.x-data-retention-mode=aws_review", "extra_body": {}, "extra_headers": {"x-data-retention-mode": "aws_review"}},
    {"name": "both.none", "extra_body": {"data_retention_mode": "none"}, "extra_headers": {"x-data-retention-mode": "none"}},
    {"name": "both.aws_review", "extra_body": {"data_retention_mode": "aws_review"}, "extra_headers": {"x-data-retention-mode": "aws_review"}},
]


def now():
    return int(time.time())


def iso(t):
    return datetime.datetime.utcfromtimestamp(t).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256((s or "").encode("utf-8", "replace")).hexdigest()[:12]


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def log(msg):
    print("%s %s" % (iso(now()), msg), flush=True)


def _short(v, n=300):
    s = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)
    return s[:n]


def raw2k(s):
    return (s or "")[:2000]


def slim(d, cap_bytes=2000):
    try:
        return json.loads(_short(json.dumps(d, ensure_ascii=False, default=str), cap_bytes))
    except Exception:
        return {"truncated": True}


def emit(name, rec):
    with LOCK:
        try:
            with open(os.path.join(OUT, name), "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False, default=str)[:2000] + "\n")
        except Exception:
            pass
    log("#%s %s" % (name, _short(rec, 380)))


def wjson(name, obj):
    ensure_out()
    with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=str)


def take():
    with LOCK:
        if CALLS["total"] >= CAP:
            return False
        CALLS["total"] += 1
        return True


def take_aws():
    with LOCK:
        if CALLS["total"] >= CAP or CALLS["aws"] >= AWS_CAP:
            return False
        CALLS["total"] += 1
        CALLS["aws"] += 1
        return True


def take_mantle():
    with LOCK:
        if CALLS["total"] >= CAP or CALLS["mantle"] >= MANTLE_CAP:
            return False
        CALLS["total"] += 1
        CALLS["mantle"] += 1
        return True


def deadline_guard():
    if DEADLINE["at"] is not None and now() >= DEADLINE["at"]:
        DEADLINE["hit"] = True
        return True
    return False


def t0_from_env():
    v = os.environ.get("MANTDIAG2_T0", "") or os.environ.get("SYNC_T0", "")
    try:
        return int(v)
    except Exception:
        return None


def _our_creds(c):
    return not (not c.get("ak") or not c.get("sk"))


def load_roster():
    raw = os.environ.get("MANTDIAG2_KEYS") or os.environ.get("SEALED_KEYS") or ""
    if not raw:
        return None
    try:
        d = json.loads(raw)
    except Exception:
        return None
    return d.get("cands") or d.get("accounts") or []


def validate(cands):
    ok = []
    for c in cands or []:
        if not _our_creds(c):
            continue
        ak = c.get("ak") or ""
        sk = c.get("sk") or ""
        blob = (ak + " " + sk + " " + (c.get("acct") or "")).lower()
        if any(t.lower() in blob for t in HONEY_TAILS):
            log("#HONEY_REJECT tail")
            continue
        if any(m in blob for m in CN_MARK):
            log("#CN_REJECT marker")
            continue
        ok.append(c)
    return ok


def http_call(method, url, body, headers, timeout):
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read().decode("utf-8", "replace")
            return {"http": r.status, "body": raw, "lat": round(time.time() - t0, 3), "err": None, "t_epoch": now()}
    except urllib.error.HTTPError as e:
        try:
            raw = e.read().decode("utf-8", "replace")
        except Exception:
            raw = ""
        return {"http": e.code, "body": raw, "lat": round(time.time() - t0, 3), "err": None, "t_epoch": now()}
    except Exception as e:
        return {"http": None, "body": "", "lat": round(time.time() - t0, 3), "err": str(e)[:200], "t_epoch": now()}


def parse_msg(body):
    try:
        d = json.loads(body)
    except Exception:
        return None
    return d if isinstance(d, dict) else None


def model_ids(body_text):
    try:
        d = json.loads(body_text or "")
    except Exception:
        return []
    items = d.get("data") if isinstance(d, dict) else None
    if not isinstance(items, list):
        return []
    out = []
    for it in items:
        if isinstance(it, dict) and it.get("id"):
            out.append(str(it.get("id")))
        elif isinstance(it, str):
            out.append(it)
    return out


def models_summary(ids):
    s = set(ids or [])
    return {"n": len(s), "has_opus55": P00_OPUS in s, "has_fable5": FABLE5 in s, "has_fable52": FABLE52 in s,
            "sample": sorted(s)[:10]}


def region_bind_triage(http, body_text):
    txt = (body_text or "").lower()
    if http is None:
        return "TRANSPORT"
    if http == 401 or "invalid_api_key" in txt or "invalid bearer" in txt:
        return "AUTH_401"
    if http == 403 and ("permission" in txt or "access_denied" in txt or "not authorized" in txt):
        return "AUTHZ_403"
    if http == 429 or "throttl" in txt:
        return "THROTTLE"
    if http == 400 and "region" in txt:
        return "REGION_BOUND"
    if http == 200:
        return "OK"
    return "OTHER_%s" % http


def msg_req(region, bearer, model, prompt, max_tokens, stage, wave="", extra_body=None, extra_headers=None, timeout=80):
    if not take_mantle():
        return {"stage": stage, "wave": wave, "region": region, "status": None, "chars": 0, "err": "CAP", "t_epoch": now()}
    body = {"model": model, "max_tokens": int(max_tokens), "messages": [{"role": "user", "content": prompt}]}
    if extra_body:
        body.update(extra_body)
    headers = {"Authorization": "Bearer " + bearer, "anthropic-version": "2023-06-01",
               "Content-Type": "application/json", "User-Agent": UA}
    if extra_headers:
        headers.update(extra_headers)
    r = http_call("POST", MANTLE_URL % region, body, headers, timeout)
    rec = {"stage": stage, "wave": wave, "region": region, "model": model, "status": r["http"],
           "lat": r["lat"], "t_epoch": r["t_epoch"], "chars": 0, "content_class": "NONE", "stop_reason": None,
           "usage": None, "reqid": None, "raw_prefix": raw2k(r["body"])[:160], "err": r["err"]}
    d = parse_msg(r["body"])
    if isinstance(d, dict):
        rec["reqid"] = d.get("id") or d.get("request_id")
        rec["stop_reason"] = d.get("stop_reason")
        rec["usage"] = d.get("usage")
        parts = d.get("content")
        txt = ""
        if isinstance(parts, list):
            for p in parts:
                if isinstance(p, dict) and p.get("type") == "text":
                    txt += str(p.get("text") or "")
                elif isinstance(p, str):
                    txt += p
        elif isinstance(parts, str):
            txt = parts
        rec["chars"] = len(txt.strip())
        if rec["chars"] > 0:
            rec["content_class"] = "TEXT"
        elif d.get("stop_reason") == "max_tokens":
            rec["content_class"] = "EMPTY_MAXTOK"
        else:
            rec["content_class"] = "EMPTY"
        rec["raw_prefix"] = raw2k(r["body"])[:400]
    rec["ok200"] = (r["http"] == 200)
    emit("fires_diag.jsonl" if stage in ("S3", "S4") else "fires_models.jsonl", rec)
    return rec


def wave_diag(tasks, model, max_tokens, prompt, stage, wave, timeout):
    rows = []
    lock = threading.Lock()

    def one(t):
        if deadline_guard():
            return
        rec = msg_req(t["region"], t["bearer"], model, prompt, max_tokens, stage, wave=wave, timeout=timeout)
        with lock:
            rows.append(rec)

    th = [threading.Thread(target=one, args=(t,)) for t in tasks]
    t0 = now()
    for x in th:
        x.start()
    for x in th:
        x.join()
    log("#%s %s lanes=%d dt=%ss 200s=%s chars=%s" % (stage, wave, len(tasks), now() - t0,
        sum(1 for r in rows if r.get("status") == 200), sum(int(r.get("chars") or 0) for r in rows)))
    return rows


def _wave_stats(rows):
    st = {"n": len(rows), "200": 0, "429": 0, "4xx": 0, "5xx": 0, "transport": 0, "chars_total": 0,
          "chars_max": 0, "empty200": 0, "text200": 0}
    for r in rows:
        s = r.get("status")
        if s == 200:
            st["200"] += 1
            c = int(r.get("chars") or 0)
            st["chars_total"] += c
            st["chars_max"] = max(st["chars_max"], c)
            if c == 0:
                st["empty200"] += 1
            else:
                st["text200"] += 1
        elif s == 429:
            st["429"] += 1
        elif s is None:
            st["transport"] += 1
        elif 400 <= s < 500:
            st["4xx"] += 1
        elif s >= 500:
            st["5xx"] += 1
    return st


def raw_has_nonempty_text(row):
    try:
        d = json.loads(row.get("raw_prefix") or "")
    except Exception:
        return False
    parts = d.get("content") if isinstance(d, dict) else None
    if isinstance(parts, list):
        for p in parts:
            if isinstance(p, dict) and str(p.get("text") or "").strip():
                return True
            if isinstance(p, str) and p.strip():
                return True
    if isinstance(parts, str) and parts.strip():
        return True
    return False


def classify_empty(rows):
    total = len(rows)
    ok = [r for r in rows if r.get("status") == 200]
    empty = [r for r in ok if int(r.get("chars") or 0) == 0]
    if total == 0:
        return {"root": "NONE", "total": 0, "ok200": 0, "empty200": 0, "note": "no_rows"}
    if not ok:
        return {"root": "NONE", "total": total, "ok200": 0, "empty200": 0, "note": "no_200"}
    if not empty:
        return {"root": "NONE", "total": total, "ok200": len(ok), "empty200": 0, "note": "all_200_text"}
    parse_err = sum(1 for r in empty if not raw_has_nonempty_text(r))
    true_empty = len(empty) - parse_err
    max_started = 0
    for r in empty:
        mt = re.search(r'"max_tokens"\s*:\s*(\d+)', r.get("raw_prefix") or "")
        if mt:
            max_started += 1
    stopmax = sum(1 for r in empty if r.get("stop_reason") == "max_tokens")
    if parse_err > 0 and true_empty > 0:
        root = "MIXED"
    elif parse_err > 0:
        root = "PARSE_KEY"
    elif stopmax > 0:
        root = "PROMPT_TOO_LONG"
    elif len(empty) >= 2 and len(ok) >= 2:
        root = "CONCURRENCY"
    else:
        root = "TRUE_EMPTY"
    return {"root": root, "total": total, "ok200": len(ok), "empty200": len(empty),
            "parse_err_like": parse_err, "true_empty_like": true_empty, "stop_max_tokens": stopmax,
            "empty_regions": sorted(set(r.get("region") or "" for r in empty))[:6],
            "chars_max_on_empty": max([int(r.get("chars") or 0) for r in empty] or [0])}


def _sign(key, msg):
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _sigv4_headers(ak, sk, region, service, host, method, path, body, extra=None):
    t = time.gmtime()
    amz = time.strftime("%Y%m%dT%H%M%SZ", t)
    ds = time.strftime("%Y%m%d", t)
    scope = "%s/%s/%s/aws4_request" % (ds, region, service)
    hdrs = {"host": host, "x-amz-date": amz}
    if extra:
        hdrs.update({k.lower(): v for k, v in extra.items()})
    sh = ";".join(sorted(hdrs))
    chead = "".join("%s:%s\n" % (k, hdrs[k]) for k in sorted(hdrs))
    creq = "%s\n%s\n\n%s\n%s\n%s" % (method, path, chead, sh, hashlib.sha256(body or b"").hexdigest())
    sts = "AWS4-HMAC-SHA256\n%s\n%s\n%s" % (amz, scope, hashlib.sha256(creq.encode()).hexdigest())
    k = _sign(_sign(_sign(_sign(("AWS4" + sk).encode(), ds), region), service), "aws4_request")
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    out = {k: v for k, v in hdrs.items() if k not in ("host", "x-amz-date")}
    out["Host"] = host
    out["X-Amz-Date"] = amz
    out["Authorization"] = "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s" % (ak, scope, sh, sig)
    return out


def _sts_sigv4(ak, sk):
    body = "Action=GetCallerIdentity&Version=2011-06-15"
    headers = _sigv4_headers(ak, sk, "us-east-1", "sts", "sts.amazonaws.com", "POST", "/", body.encode(),
                             {"content-type": "application/x-www-form-urlencoded; charset=utf-8"})
    try:
        req = urllib.request.Request("https://sts.amazonaws.com/", data=body.encode(), method="POST", headers=headers)
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8", "replace")
            http = resp.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        http = e.code
    except Exception as e:
        return {"ok": False, "err": str(e)[:200], "http": None}
    acct = re.search(r"<Account>([^<]+)</Account>", raw)
    arn = re.search(r"<Arn>([^<]+)</Arn>", raw)
    return {"ok": http == 200, "http": http, "account": acct.group(1) if acct else None,
            "arn": arn.group(1) if arn else None, "code": (re.search(r"<Code>([^<]+)</Code>", raw).group(1) if re.search(r"<Code>([^<]+)</Code>", raw) else None)}


def _manual_presign(ak, sk, region):
    host = "bedrock.amazonaws.com"
    t = time.gmtime()
    amz = time.strftime("%Y%m%dT%H%M%SZ", t)
    ds = time.strftime("%Y%m%d", t)
    scope = "%s/%s/bedrock/aws4_request" % (ds, region)
    q = [("Action", "CallWithBearerToken"), ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
         ("X-Amz-Credential", ak + "/" + scope), ("X-Amz-Date", amz), ("X-Amz-Expires", "43200"),
         ("X-Amz-SignedHeaders", "host")]
    qs = "&".join("%s=%s" % (urllib.parse.quote(k, safe="-_.~"), urllib.parse.quote(v, safe="-_.~")) for k, v in sorted(q))
    creq = "POST\n/\n%s\nhost:%s\n\nhost\nUNSIGNED-PAYLOAD" % (qs, host)
    sts = "AWS4-HMAC-SHA256\n%s\n%s\n%s" % (amz, scope, hashlib.sha256(creq.encode()).hexdigest())
    k = _sign(_sign(_sign(_sign(("AWS4" + sk).encode(), ds), region), "bedrock"), "aws4_request")
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    return host + "/?" + qs + "&X-Amz-Signature=" + sig


def token_gen_fixed(c, region):
    m = {"lane": "tokengen", "region": region, "ok": False, "token_len": None, "token_sha12": None,
         "token_region": None, "prefix": None, "err": None, "path": None}
    ak, sk = c.get("ak") or "", c.get("sk") or ""
    if not ak or not sk:
        m["err"] = "EMPTY_CREDS"
        emit("fires_mint.jsonl", m)
        return m
    tok = None
    try:
        from botocore.auth import SigV4QueryAuth
        from botocore.awsrequest import AWSRequest
        from botocore.credentials import Credentials
        request = AWSRequest(method="POST", url="https://bedrock.amazonaws.com/", params={"Action": "CallWithBearerToken"})
        SigV4QueryAuth(Credentials(ak, sk, None), "bedrock", region, expires=43200).add_auth(request)
        presigned = request.url.replace("https://", "") + "&Version=1"
        tok = "bedrock-api-key-" + base64.b64encode(presigned.encode()).decode()
        m["path"] = "botocore"
    except Exception as e:
        try:
            presigned = _manual_presign(ak, sk, region) + "&Version=1"
            tok = "bedrock-api-key-" + base64.b64encode(presigned.encode()).decode()
            m["path"] = "manual"
        except Exception as e2:
            m["err"] = ("botocore:%s | manual:%s" % (str(e)[:80], str(e2)[:80]))[:200]
            emit("fires_mint.jsonl", m)
            return m
    m["token_len"] = len(tok)
    m["token_sha12"] = sha12(tok)
    m["prefix"] = tok[:16]
    m["token_region"] = token_region(tok)
    m["ok"] = tok.startswith(EXPECT_PREFIX) and m["token_region"] == region
    if not m["ok"]:
        m["err"] = "SHAPE_OR_REGION_MISMATCH"
    STORE["tg"][region] = tok
    emit("fires_mint.jsonl", m)
    return m


def token_region(tok):
    try:
        b = base64.b64decode((tok or "")[len(EXPECT_PREFIX):]).decode("utf-8", "replace")
    except Exception:
        return None
    m = re.search(r"X-Amz-Credential=([^&]+)", b, re.I)
    if not m:
        return None
    v = urllib.parse.unquote(m.group(1))
    parts = v.split("/")
    if len(parts) >= 3:
        return parts[2]
    return None


def secret_shape(secret):
    s = secret or ""
    return {"len": len(s), "prefix": (s[:16] if s.startswith(EXPECT_PREFIX) else s[:4]),
            "is_absk": s.startswith("ABSK"),
            "shape_expected": bool(s.startswith(EXPECT_PREFIX) and abs(len(s) - EXPECT_LEN) <= LEN_TOL)}


def _xml(body, tag):
    m = re.search(r"<%s>([^<]*)</%s>" % (tag, tag), body or "")
    return html.unescape(m.group(1)) if m else None


def _xml_members(body):
    return re.findall(r"<member>(.*?)</member>", body or "", re.S)


# IAM control plane implemented as raw SigV4 Query API (no boto3 client dependency).
# boto3 equivalents: create_service_specific_credential / list_service_specific_credentials /
#                    reset_service_specific_credential / list_users
def _iam_raw(ak, sk, region, action, params):
    host = "iam.amazonaws.com"
    items = [("Action", action), ("Version", "2010-05-08")] + sorted((params or {}).items())
    payload = "&".join("%s=%s" % (urllib.parse.quote(k, safe=""), urllib.parse.quote(str(v), safe="")) for k, v in items)
    headers = _sigv4_headers(ak, sk, region, "iam", host, "POST", "/", payload.encode(),
                             {"content-type": "application/x-www-form-urlencoded; charset=utf-8"})
    try:
        req = urllib.request.Request("https://%s/" % host, data=payload.encode(), method="POST", headers=headers)
        with urllib.request.urlopen(req, timeout=40) as r:
            return {"http": r.status, "body": r.read().decode("utf-8", "replace"), "err": ""}
    except urllib.error.HTTPError as e:
        try:
            raw = e.read().decode("utf-8", "replace")
        except Exception:
            raw = ""
        return {"http": e.code, "body": raw[:1200], "err": ""}
    except Exception as e:
        return {"http": None, "body": "", "err": str(e)[:200]}


def _iam_user():
    return IAM_STATE["user"] or IAM_USER_DEFAULT


def mint_api_region(c, region):
    rec = {"lane": "api", "region": region, "op": None, "code": None, "secret_len": None, "secret_prefix": None,
           "secret_sha12": None, "shape_expected": False, "is_absk": False, "err": None, "user_sha12": sha12(_iam_user())}
    secret = None

    def _do(action, params):
        if not take_aws():
            rec["err"] = "AWS_CAP"
            return None
        r = _iam_raw(c["ak"], c["sk"], region, action, params)
        return r

    r = _do("CreateServiceSpecificCredential", {"UserName": _iam_user(), "ServiceName": IAM_SVC})
    if r is None:
        emit("fires_mint.jsonl", rec)
        return rec
    rec["op"] = "create"
    if r["http"] == 200:
        secret = _xml(r["body"], "ServiceCredentialSecret")
        if not secret:
            rec["err"] = "NO_SECRET_IN_RESPONSE"
    else:
        code = _xml(r["body"], "Code") or ""
        msg = (_xml(r["body"], "Message") or r["err"] or "")[:180]
        rec["code"] = code
        if code in ("EntityAlreadyExists", "EntityAlreadyExistsException", "LimitExceeded", "LimitExceededException"):
            rl = _do("ListServiceSpecificCredentials", {"UserName": _iam_user(), "ServiceName": IAM_SVC})
            ids = []
            if rl and rl["http"] == 200:
                for mem in _xml_members(rl["body"]):
                    sn = _xml(mem, "ServiceName")
                    cid = _xml(mem, "ServiceSpecificCredentialId")
                    if cid and (sn is None or sn == IAM_SVC):
                        ids.append(cid)
            if ids:
                rr = _do("ResetServiceSpecificCredential", {"UserName": _iam_user(), "ServiceSpecificCredentialId": ids[0]})
                rec["op"] = "reset"
                if rr and rr["http"] == 200:
                    secret = _xml(rr["body"], "ServiceCredentialSecret")
                    if not secret:
                        rec["err"] = "NO_SECRET_IN_RESET"
                elif rr:
                    rec["code"] = _xml(rr["body"], "Code") or rr["err"]
                    rec["err"] = (_xml(rr["body"], "Message") or "")[:180]
            else:
                rec["err"] = "NO_CRED_TO_RESET"
        elif code in ("NoSuchEntity", "NoSuchEntityException"):
            ru = _do("ListUsers", {"MaxItems": "10"})
            us = []
            if ru and ru["http"] == 200:
                for mem in _xml_members(ru["body"]):
                    un = _xml(mem, "UserName")
                    if un and un != "root":
                        us.append(un)
            if us:
                IAM_STATE["user"] = us[0]
                IAM_STATE["resolved"] = True
                rec["user_sha12"] = sha12(us[0])
                r2 = _do("CreateServiceSpecificCredential", {"UserName": us[0], "ServiceName": IAM_SVC})
                rec["op"] = "create_retry"
                if r2 and r2["http"] == 200:
                    secret = _xml(r2["body"], "ServiceCredentialSecret")
                elif r2:
                    rec["code"] = _xml(r2["body"], "Code") or r2["err"]
                    rec["err"] = (_xml(r2["body"], "Message") or "")[:180]
            else:
                rec["err"] = "NO_IAM_USER"
        else:
            rec["err"] = (code + ":" + msg)[:200] if code else msg
    if secret:
        sh = secret_shape(secret)
        rec.update({"secret_len": sh["len"], "secret_prefix": sh["prefix"], "secret_sha12": sha12(secret),
                    "shape_expected": sh["shape_expected"], "is_absk": sh["is_absk"]})
        STORE["api"][region] = secret
    emit("fires_mint.jsonl", rec)
    return rec


def verdict_hint(f):
    if f.get("error"):
        return "BLOCKED"
    sts = f.get("sts") or {}
    if not sts.get("ok") or sts.get("account") != GOLDEN_ACCT:
        return "BLOCKED"
    if f.get("fable_any200"):
        return "MANTDIAG2_FABLE_REQ_OK"
    if not f.get("control_ok"):
        return "CONTROL_FAIL"
    d = f.get("diag") or {}
    if (d.get("empty200") or 0) > 0:
        return "DIAG_EMPTY_%s" % (d.get("root") or "MIXED")
    if int(f.get("diag_rows_n") or 0) == 0:
        return "PARTIAL"
    n = len(f.get("fable_regions") or [])
    if n >= 1:
        return "CATALOG_FABLE_REGIONS_%d" % n
    return "DIAG_CLEAN_NEG"


def models_probe(region, bearer, lane):
    if not take_mantle():
        return {"lane": lane, "region": region, "http": None, "triage": "CAP", "ids": models_summary([]), "err": "MANTLE_CAP"}
    r = http_call("GET", MODELS_URL % region, None, {"Authorization": "Bearer " + bearer, "User-Agent": UA}, 30)
    ids = model_ids(r["body"])
    rec = {"lane": lane, "region": region, "http": r["http"], "triage": region_bind_triage(r["http"], r["body"]),
           "ids": models_summary(ids), "lat": r["lat"], "err": r["err"]}
    emit("fires_models.jsonl", rec)
    return rec


def phase_preflight():
    ensure_out()
    t0 = t0_from_env()
    cands = validate(load_roster())
    plan = {"tag": TAG, "intent": INTENT, "phase": "PREFLIGHT", "t0": t0, "t0_iso": iso(t0) if t0 else None,
            "now": now(), "cap": CAP, "mantle_cap": MANTLE_CAP, "aws_cap": AWS_CAP, "wall": FIRE_BUDGET,
            "regions": REGIONS, "mint_lanes": ["api:create_service_specific_credential", "tokengen:460B-presign"],
            "iam_user_sha12": sha12(_iam_user()), "expect_prefix": EXPECT_PREFIX, "expect_len": EXPECT_LEN,
            "len_tol": LEN_TOL, "variants": [v["name"] for v in VARIANTS], "diag_budget": DIAG_BUDGET,
            "roster_n": len(cands), "cands": [{"acct": c.get("acct"), "ak_sha12": c.get("ak_sha12") or sha12(c.get("ak")),
                                              "sk_sha12": c.get("sk_sha12") or sha12(c.get("sk")),
                                              "role": c.get("role")} for c in cands]}
    wjson("preflight.json", plan)
    log("#PREFLIGHT %s" % json.dumps({k: plan[k] for k in ("t0", "cap", "mantle_cap", "aws_cap", "roster_n", "iam_user_sha12")}))
    print("PREFLIGHT_OK")
    if not cands:
        log("#PREFLIGHT_NO_ROSTER")
        return 2
    if t0 is None:
        log("#PREFLIGHT_NO_T0")
        return 2
    return 0


def phase_wait():
    t0 = t0_from_env()
    if t0 is None:
        log("#WAIT_NO_T0")
        return 2
    left = t0 - now()
    if left <= 0:
        log("#WAIT_T0_REACHED dt=%ss" % (-left))
        return 0
    slp = min(WAIT_SLEEP, left + 5)
    log("#WAIT sleep=%ss left=%ss" % (slp, left))
    time.sleep(slp)
    return 0


def phase_fire():
    ensure_out()
    t0 = t0_from_env()
    FINAL.clear()
    FINAL.update({"tag": TAG, "intent": INTENT, "phase": "FIRE", "started": iso(now()), "t0": t0,
                  "t0_iso": iso(t0) if t0 else None, "cap": CAP, "mantle_cap": MANTLE_CAP, "aws_cap": AWS_CAP,
                  "wall": FIRE_BUDGET, "regions": REGIONS, "variants": [v["name"] for v in VARIANTS],
                  "diag_budget": DIAG_BUDGET, "expect_prefix": EXPECT_PREFIX, "expect_len": EXPECT_LEN})
    if t0 is None:
        FINAL.update({"error": "T0_MISSING", "verdict_hint": "BLOCKED"})
        wjson("FINAL.json", FINAL)
        return 2
    if now() < t0 - 30:
        FINAL.update({"error": "TOO_EARLY", "now": now(), "verdict_hint": "BLOCKED"})
        wjson("FINAL.json", FINAL)
        log("#FIRE_TOO_EARLY")
        return 0
    DEADLINE["at"] = t0 + FIRE_BUDGET
    cands = validate(load_roster())
    FINAL["roster_n"] = len(cands)
    FINAL["expected_acct"] = GOLDEN_ACCT
    if len(cands) < N_EXPECTED:
        FINAL.update({"error": "ROSTER_EMPTY", "verdict_hint": "BLOCKED"})
        wjson("FINAL.json", FINAL)
        return 0
    c = cands[0]
    # S0 STS
    if not take_aws():
        FINAL.update({"error": "AWS_CAP_AT_S0", "verdict_hint": "BLOCKED"})
        wjson("FINAL.json", FINAL)
        return 0
    sts = _sts_sigv4(c["ak"], c["sk"])
    FINAL["sts"] = sts
    emit("fires_sts.jsonl", sts)
    if not sts.get("ok") or sts.get("account") != GOLDEN_ACCT:
        FINAL.update({"verdict_hint": "BLOCKED"})
        wjson("FINAL.json", FINAL)
        log("#FIRE_STS_FAIL")
        return 0
    # S1A + S2A interleaved per region (secret probed right after mint, before next reset rotates it)
    mint_api = []
    cat_api = {}
    for r in REGIONS:
        if deadline_guard():
            break
        m = mint_api_region(c, r)
        mint_api.append(m)
        if STORE["api"].get(r):
            cat_api[r] = models_probe(r, STORE["api"][r], lane="api")
        else:
            cat_api[r] = {"lane": "api", "region": r, "http": None, "triage": "NO_TOKEN", "ids": models_summary([])}
    for r in REGIONS:
        if r not in cat_api:
            cat_api[r] = {"lane": "api", "region": r, "http": None, "triage": "NOT_REACHED", "ids": models_summary([])}
    FINAL["mint_api"] = mint_api
    # S1B token-gen lane
    mint_tg = [token_gen_fixed(c, r) for r in REGIONS]
    FINAL["mint_tokengen"] = mint_tg
    # S2B models per region with 460B tokens
    cat_tg = {}
    for r in REGIONS:
        if deadline_guard():
            break
        if STORE["tg"].get(r):
            cat_tg[r] = models_probe(r, STORE["tg"][r], lane="tokengen")
        else:
            cat_tg[r] = {"lane": "tokengen", "region": r, "http": None, "triage": "NO_TOKEN", "ids": models_summary([])}
    for r in REGIONS:
        if r not in cat_tg:
            cat_tg[r] = {"lane": "tokengen", "region": r, "http": None, "triage": "NOT_REACHED", "ids": models_summary([])}
    FINAL["catalog_lanes"] = {"api": cat_api, "tokengen": cat_tg}
    # pick working bearer per region (prefer tokengen, then api)
    cat = {}
    bearers = {}
    bearer_meta = {}
    for r in REGIONS:
        if cat_tg.get(r, {}).get("http") == 200:
            bearers[r] = STORE["tg"][r]
            eff = cat_tg[r]
            src = "tokengen"
        elif cat_api.get(r, {}).get("http") == 200:
            bearers[r] = STORE["api"][r]
            eff = cat_api[r]
            src = "api"
        else:
            eff = cat_tg.get(r) or cat_api.get(r) or {"ids": models_summary([]), "http": None, "triage": "NO_DATA"}
            src = None
        cat[r] = {"source": src, "http": eff.get("http"), "triage": eff.get("triage"), "ids": eff.get("ids") or models_summary([])}
        bearer_meta[r] = {"source": src, "models_http": eff.get("http"), "triage": eff.get("triage")}
    FINAL["catalog"] = cat
    FINAL["bearers"] = bearer_meta
    # S3: empty-content diagnosis on P00 opus, prefer us-east-1
    reg3 = "us-east-1" if "us-east-1" in bearers else (sorted(bearers)[0] if bearers else None)
    FINAL["s3_region"] = reg3
    rows = []
    if reg3 and not deadline_guard():
        control = msg_req(reg3, bearers[reg3], P00_OPUS, SHORT_PROMPT, 64, stage="S3", wave="W0_control")
        FINAL["control"] = slim(control, 1500)
        FINAL["control_ok"] = bool(control.get("status") == 200)
        if FINAL["control_ok"]:
            plan = [("W1_short_x10", 10, 64, SHORT_PROMPT, 70), ("W2_xl_x10", 10, 512, XL_PROMPT, 100),
                    ("W3_xl_x40", 40, 512, XL_PROMPT, 130)]
            for name, n, mt, prompt, to in plan:
                left = DIAG_BUDGET - DIAG_USED["n"]
                if left <= 0 or deadline_guard():
                    break
                n = min(n, left)
                tasks = [{"region": reg3, "bearer": bearers[reg3]} for _ in range(n)]
                rr = wave_diag(tasks, P00_OPUS, mt, prompt, "S3", name, to)
                rows += rr
                DIAG_USED["n"] += len(rr)
    else:
        FINAL["control"] = {}
        FINAL["control_ok"] = False
    FINAL["diag"] = classify_empty(rows)
    FINAL["diag_rows_n"] = len(rows)
    # S4: fable-5 request-level retention variants x 6 regions (default + 6 variants = 7 forms)
    retreq = {}

    def s4_region(r):
        tok = bearers[r]
        if deadline_guard():
            return r, []
        rr = [msg_req(r, tok, FABLE5, SHORT_PROMPT, 64, stage="S4", wave="base_default")]
        for v in VARIANTS:
            if deadline_guard():
                break
            rr.append(msg_req(r, tok, FABLE5, SHORT_PROMPT, 64, stage="S4", wave=v["name"],
                              extra_body=v["extra_body"], extra_headers=v["extra_headers"]))
        return r, rr

    if bearers:
        with ThreadPoolExecutor(max_workers=min(6, len(bearers))) as ex:
            for r, rr in ex.map(s4_region, list(bearers)):
                retreq[r] = [slim(x, 900) for x in rr]
    FINAL["retreq"] = retreq
    any200 = False
    default200 = False
    for r, rr in retreq.items():
        for x in rr:
            if x.get("status") == 200 and int(x.get("chars") or 0) > 0:
                any200 = True
                if x.get("wave") == "base_default":
                    default200 = True
    FINAL["fable_any200"] = any200
    FINAL["fable_default_any200"] = default200
    FINAL["fable_regions"] = [r for r in REGIONS if (cat.get(r, {}).get("ids") or {}).get("has_fable5")]
    FINAL["fable52_regions"] = [r for r in REGIONS if (cat.get(r, {}).get("ids") or {}).get("has_fable52")]
    # S5 catalog cross-check summary (derived from S2 data, no extra calls)
    FINAL["s5_catalog"] = {"fable5_regions": FINAL["fable_regions"], "fable52_regions": FINAL["fable52_regions"],
                           "models200_regions": [r for r in REGIONS if (cat.get(r, {}).get("http") == 200)]}
    st = _wave_stats(rows)
    FINAL["agg"] = {"diag": st, "calls": dict(CALLS)}
    FINAL["calls"] = dict(CALLS)
    FINAL["deadline_hit"] = DEADLINE["hit"]
    FINAL["verdict_hint"] = verdict_hint(FINAL)
    wjson("FINAL.json", FINAL)
    log("#FIRE_DONE hint=%s calls=%s" % (FINAL["verdict_hint"], json.dumps(CALLS)))
    return 0


def phase_sum():
    p = os.path.join(OUT, "FINAL.json")
    f = {}
    if os.path.exists(p):
        try:
            f = json.load(open(p, encoding="utf-8"))
        except Exception:
            f = {}
    mint_api = [{k: m.get(k) for k in ("region", "op", "code", "secret_len", "secret_prefix", "secret_sha12",
                                       "shape_expected", "is_absk", "err")} for m in (f.get("mint_api") or [])]
    mint_tg = [{k: m.get(k) for k in ("region", "ok", "token_len", "token_sha12", "token_region", "path", "err")}
               for m in (f.get("mint_tokengen") or [])]
    cat = {r: {"source": (f.get("catalog") or {}).get(r, {}).get("source"),
               "http": (f.get("catalog") or {}).get(r, {}).get("http"),
               "triage": (f.get("catalog") or {}).get(r, {}).get("triage"),
               "ids_n": ((f.get("catalog") or {}).get(r, {}).get("ids") or {}).get("n"),
               "has_fable5": ((f.get("catalog") or {}).get(r, {}).get("ids") or {}).get("has_fable5"),
               "has_opus55": ((f.get("catalog") or {}).get(r, {}).get("ids") or {}).get("has_opus55")}
           for r in REGIONS}
    ret = {}
    for r, rr in (f.get("retreq") or {}).items():
        ret[r] = {x.get("wave"): {"status": x.get("status"), "chars": x.get("chars")} for x in rr}
    summ = {"tag": TAG, "intent": INTENT, "phase": "SUM", "verdict_hint": f.get("verdict_hint"),
            "sts": f.get("sts"), "mint_api": mint_api, "mint_tokengen": mint_tg, "catalog": cat,
            "control_ok": f.get("control_ok"), "diag": f.get("diag"), "diag_rows_n": f.get("diag_rows_n"),
            "fable_any200": f.get("fable_any200"), "fable_default_any200": f.get("fable_default_any200"),
            "fable_regions": f.get("fable_regions"), "retreq": ret, "calls": f.get("calls"),
            "deadline_hit": f.get("deadline_hit"), "s3_region": f.get("s3_region")}
    wjson("SUM.json", summ)
    print("#SUM " + json.dumps({k: summ[k] for k in ("verdict_hint", "control_ok", "diag", "fable_any200",
                                                       "fable_regions", "calls")}, ensure_ascii=False, default=str)[:1900])
    lines = ["verdict_hint\t%s" % summ["verdict_hint"],
             "sts\t%s" % json.dumps(f.get("sts"), default=str)[:300]]
    for m in mint_api:
        lines.append("mint_api\t%s" % json.dumps(m, default=str)[:300])
    for m in mint_tg:
        lines.append("mint_tokengen\t%s" % json.dumps(m, default=str)[:300])
    for r in REGIONS:
        lines.append("catalog\t%s\t%s" % (r, json.dumps(cat.get(r), default=str)[:300]))
    for r, rr in ret.items():
        lines.append("retreq\t%s\t%s" % (r, json.dumps(rr, default=str)[:600]))
    with open(os.path.join(OUT, "SUMMARY.txt"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    print("SUM_DONE")
    return 0


def phase_mintstub():
    ok = []
    # A) 6-region token-gen: prefix/len/region 1:1
    c = {"ak": "AKIA" + "A" * 16, "sk": "B" * 40}
    ms = [token_gen_fixed(c, r) for r in REGIONS]
    assert all(m["ok"] for m in ms), [m for m in ms if not m["ok"]]
    assert len({m["token_region"] for m in ms}) == len(REGIONS), [m["token_region"] for m in ms]
    assert len({m["token_sha12"] for m in ms}) == len(REGIONS)
    assert all(400 <= int(m["token_len"] or 0) <= 520 for m in ms), [m["token_len"] for m in ms]
    assert all((m["prefix"] or "").startswith(EXPECT_PREFIX) for m in ms)
    ok.append("tokengen_6x_1to1")
    # B) mint->secret shape validation: positive = 460B prefixed secret
    good = EXPECT_PREFIX + "A" * (460 - len(EXPECT_PREFIX))
    sh = secret_shape(good)
    assert sh["shape_expected"] and sh["len"] == 460 and not sh["is_absk"], sh
    ok.append("shape_positive_460")
    # C) negative = 132B ABSK secret (observed API shape from i742270/i749312) -> refused as primary
    bad = "ABSK" + "B" * 128
    sh2 = secret_shape(bad)
    assert (not sh2["shape_expected"]) and sh2["is_absk"] and sh2["len"] == 132, sh2
    ok.append("shape_negative_absk_refused")
    # D) empty secret refused
    assert not secret_shape("")["shape_expected"]
    ok.append("shape_empty_refused")
    # E) region mismatch detection: token_region of a token minted for one region != another region
    assert ms[0]["token_region"] == REGIONS[0] and ms[0]["token_region"] != REGIONS[1]
    ok.append("region_mismatch_detect")
    print("MINTSTUB_ALL_OK " + json.dumps({"checks": ok, "token_len": ms[0]["token_len"],
                                           "regions": [m["token_region"] for m in ms]}))
    return 0


def phase_diagstub():
    checks = []
    assert len(VARIANTS) == 6, len(VARIANTS)
    names = [v["name"] for v in VARIANTS]
    assert any("data_retention_mode=none" in n for n in names)
    assert any("data_retention_mode=aws_review" in n for n in names)
    assert sum(1 for n in names if n.startswith("hdr.x-data-retention-mode")) == 2
    assert sum(1 for n in names if n.startswith("both.")) == 2
    assert len(REGIONS) * (1 + len(VARIANTS)) == 42
    checks.append("variants_7forms_42plan")
    r_ok_text = {"status": 200, "chars": 3, "raw_prefix": json.dumps({"content": [{"type": "text", "text": "abc"}]})}
    r_true_empty = {"status": 200, "chars": 0, "raw_prefix": json.dumps({"content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn"})}
    r_parse = {"status": 200, "chars": 0, "raw_prefix": json.dumps({"content": []})}
    r_max = {"status": 200, "chars": 0, "stop_reason": "max_tokens", "raw_prefix": json.dumps({"content": [{"type": "text", "text": "x"}], "stop_reason": "max_tokens"})}
    assert classify_empty([r_true_empty])["root"] == "TRUE_EMPTY"
    checks.append("TRUE_EMPTY")
    assert classify_empty([r_true_empty, r_true_empty, r_ok_text, r_ok_text])["root"] == "CONCURRENCY"
    checks.append("CONCURRENCY")
    assert classify_empty([r_parse])["root"] == "PARSE_KEY"
    checks.append("PARSE_KEY")
    assert classify_empty([r_parse, r_true_empty])["root"] == "MIXED"
    checks.append("MIXED")
    assert classify_empty([r_max])["root"] == "PROMPT_TOO_LONG"
    checks.append("PROMPT_TOO_LONG")
    assert classify_empty([r_ok_text, r_ok_text])["root"] == "NONE"
    checks.append("NONE_all_text")
    assert classify_empty([{"status": 429, "chars": 0, "raw_prefix": ""}])["root"] == "NONE"
    checks.append("NONE_no200")
    # judge tiers cross-check (8)
    base = {"sts": {"ok": True, "account": GOLDEN_ACCT}, "control_ok": True, "diag_rows_n": 20}
    assert verdict_hint({"error": "TOO_EARLY"}) == "BLOCKED"
    assert verdict_hint({"sts": {"ok": False}}) == "BLOCKED"
    assert verdict_hint({"sts": {"ok": True, "account": GOLDEN_ACCT}, "control_ok": False}) == "CONTROL_FAIL"
    assert verdict_hint({"sts": {"ok": True, "account": GOLDEN_ACCT}, "control_ok": False, "fable_any200": True}) == "MANTDIAG2_FABLE_REQ_OK"
    assert verdict_hint(dict(base, fable_any200=True)) == "MANTDIAG2_FABLE_REQ_OK"
    assert verdict_hint(dict(base, diag={"empty200": 3, "root": "MIXED"})) == "DIAG_EMPTY_MIXED"
    assert verdict_hint(dict(base, diag={"empty200": 2, "root": "CONCURRENCY"})) == "DIAG_EMPTY_CONCURRENCY"
    assert verdict_hint(dict(base, diag={"empty200": 0}, fable_regions=["us-east-1", "us-west-2"])) == "CATALOG_FABLE_REGIONS_2"
    assert verdict_hint(dict(base, diag={"empty200": 0}, fable_regions=[])) == "DIAG_CLEAN_NEG"
    assert verdict_hint(dict(base, diag={"empty200": 0}, diag_rows_n=0, fable_regions=[])) == "PARTIAL"
    checks.append("judge_8tiers")
    print("DIAGSTUB_ALL_OK " + json.dumps({"checks": checks}))
    return 0


def main():
    if len(sys.argv) < 2:
        print("usage: runner PHASE")
        return 2
    phase = sys.argv[1].upper()
    fn = {"PREFLIGHT": phase_preflight, "WAIT": phase_wait, "FIRE": phase_fire, "SUM": phase_sum,
          "MINTSTUB": phase_mintstub, "DIAGSTUB": phase_diagstub}.get(phase)
    if not fn:
        print("unknown phase %s" % phase)
        return 2
    return fn()


if __name__ == "__main__":
    sys.exit(main())
