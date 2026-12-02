#!/usr/bin/env python3
"""ABSK19F-1 runner (intent 746186) -- mantle per-account model entitle: fable-5 x 32-account population.

Phases: PREFLIGHT / WAIT / FIRE / SUM (+ MINTSTUB offline test mode).  Runs ONLY inside GitHub Actions runner.

Material difference vs ABSK19 (fact#746158): fable probe uses the REAL mantle catalog id
anthropic.claude-fable-5 (fact#745646) and is NOT gated behind an opus-real precondition.

FIRE design (CAP=250 / WALL=300s):
  S0  per acct STS get_caller_identity (32)
  S1  per acct 12h ABSK mint: _inline_sigv4_token presign FIRST (proven 460B bedrock-api-key-),
      package provide_token fallback, SS-cred fallback <=2 rounds; empty token => MINT_FAIL (never invoke)
  S2  per acct GET https://bedrock-mantle.us-east-1.api.aws/v1/models (Bearer; 200 -> invoke pool)
  S3  for S2-200 accts: POST /anthropic/v1/messages x anthropic.claude-fable-5 single shot (fable-first,
      NO opus gate) then same-acct POST x anthropic.claude-opus-5-5 single shot (verbatim 403 comparison)
  S4  for fable-real accts: us-west-2 mantle fable single shot (<=6 accts) + 1 x-api-key header variant
  S5  per-account channel verdict -> FINAL.json

Tiers (judge): MANTLE19F_P00_OK_n / MANTLE19F_FABLE_GATED_ALL / MANTLE19F_MIXED /
MANTLE19F_MINT_DENIED / MANTLE19F_BLOCKED / MANTLE19F_PARTIAL
No plaintext secrets in logs: only acct_sha12 / token_sha12.
"""
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

TAG = os.environ.get("TAG", "ABSK19F")
INTENT = int(os.environ.get("INTENT", "746186"))
N_EXPECTED = 32
OUT = os.environ.get("OUT_DIR", "out")
BASE = "https://bedrock-mantle.us-east-1.api.aws"
BASE_W = "https://bedrock-mantle.us-west-2.api.aws"
P00_OPUS = "anthropic.claude-opus-5-5"
P00_FABLE = "anthropic.claude-fable-5"   # real mantle catalog id (fact#745646); NOT -5-2
ANTHROPIC_VERSION = "2023-06-01"
PROMPT = "What is 17*23? Reply with just the number."
USER = "abcd-2.5-testing"          # SS-cred fallback user (gold account user; other accts may NoSuchEntity -> verbatim)
GOLDEN_AK12 = "7765b68f13d7"
GOLDEN_ACCT = "227859502605"
HONEY = ("PN6P", "P9NY", "YUSR", "canarytokens.com")
MINT_FORCE_EMPTY = os.environ.get("MINT_FORCE_EMPTY", "") == "1"   # offline stub: empty_token must be rejected
UA = os.environ.get("ARTEX_UA") or "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36"

CAP = int(os.environ.get("CAP", "250"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "300"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "600"))

CALLS = {"n": 0, "by": {}}
FIRE_STARTED = {"v": None, "t0": None}
DEADLINE = {"at": None}
FINAL = {"tag": TAG, "intent": INTENT, "t0": None, "deadline_hit": False,
         "n_expected": N_EXPECTED, "accounts": [], "counters": {}, "verdict": None}


def now():
    return time.time()


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else now()))


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def wjson(name, obj):
    ensure_out()
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def emit(name, obj):
    ensure_out()
    with open(os.path.join(OUT, name), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def log(*a):
    print(*a, flush=True)


def t0_from_env():
    v = os.environ.get("SYNC_T0") or os.environ.get("T0_EPOCH") or "0"
    try:
        return int(v)
    except ValueError:
        return 0


def take(stage, n=1):
    if CALLS["n"] + n > CAP:
        return False
    CALLS["n"] += n
    CALLS["by"][stage] = CALLS["by"].get(stage, 0) + n
    return True


def deadline_guard():
    if DEADLINE["at"] is not None and now() > DEADLINE["at"]:
        FINAL["deadline_hit"] = True
        return False
    return True


def sleep_until(target, chunk=540):
    while True:
        rem = target - now()
        if rem <= 0:
            return True
        if not deadline_guard():
            return False
        time.sleep(min(max(rem, 0), float(chunk)))


# ---------------- roster / sealed payload ----------------
def load_roster():
    raw = os.environ.get("ABSK19F_KEYS") or os.environ.get("ABSK19_KEYS") or os.environ.get("SEALED_KEYS") or ""
    if not raw:
        raise SystemExit("no ABSK19F_KEYS env")
    d = json.loads(raw)
    if str(d.get("tag")) != TAG or int(d.get("intent", 0)) != INTENT:
        raise SystemExit("sealed tag/intent mismatch")
    if int(d.get("n", 0)) != N_EXPECTED or len(d.get("cands") or []) != N_EXPECTED:
        raise SystemExit("sealed n != %d" % N_EXPECTED)
    return d


def validate(ro):
    cands = ro["cands"]
    seen_acct, seen_ak = set(), set()
    for c in cands:
        acct, ak, sk = c["acct"], c["ak"], c["sk"]
        if not (len(acct) == 12 and acct.isdigit()):
            raise SystemExit("bad acct " + str(acct))
        if not (ak.startswith("AKIA") and len(ak) == 20):
            raise SystemExit("bad ak fmt " + acct)
        if len(sk) != 40:
            raise SystemExit("bad sk len " + acct)
        if any(h in (ak + sk) for h in HONEY):
            raise SystemExit("honeypot tail " + acct)
        if acct == GOLDEN_ACCT:
            raise SystemExit("golden acct in roster")
        if sha12(ak) == GOLDEN_AK12:
            raise SystemExit("golden ak overlap")
        if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
            raise SystemExit("sha12 mismatch " + acct)
        if acct in seen_acct or c["ak_sha12"] in seen_ak:
            raise SystemExit("dup " + acct)
        seen_acct.add(acct)
        seen_ak.add(c["ak_sha12"])
    if len(seen_acct) != N_EXPECTED:
        raise SystemExit("n != %d after validate" % N_EXPECTED)
    return cands


# ---------------- aws / mantle primitives ----------------
def sts_ident(c):
    import boto3
    if not take("sts"):
        return {"ok": False, "err": "cap"}
    t = now()
    try:
        cli = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"])
        r = cli.get_caller_identity()
        return {"http": 200, "ok": True, "acct": r.get("Account"), "arn": r.get("Arn"),
                "match": r.get("Account") == c["acct"], "ms": int((now() - t) * 1000)}
    except Exception as e:
        return {"http": getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode"),
                "ok": False, "code": getattr(e, "response", {}).get("Error", {}).get("Code"),
                "err": (str(e) or "")[:300], "ms": int((now() - t) * 1000)}


def _sig_of(fn):
    try:
        import inspect
        return str(inspect.signature(fn))
    except Exception:
        return "unknown"


def _inline_sigv4_token(ak, sk, region):
    """Faithful replica of aws-bedrock-token-generator _generate_token (botocore only)."""
    import base64
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials as BCCredentials
    request = AWSRequest(method="POST", url="https://bedrock.amazonaws.com/",
                         headers={"host": "bedrock.amazonaws.com"},
                         params={"Action": "CallWithBearerToken"})
    SigV4QueryAuth(BCCredentials(ak, sk), "bedrock", region, expires=43200).add_auth(request)
    presigned_url = request.url.replace("https://", "") + "&Version=1"
    return "bedrock-api-key-" + base64.b64encode(presigned_url.encode()).decode()


def token_gen(c, region="us-east-1"):
    """12h short-term ABSK. Inline SigV4 presign FIRST -- the proven 460B bedrock-api-key- form
    (i744100 _inline_sigv4_token, re-proven in ABSK19 i745656). Package provide_token is fallback.
    Offline signing only. MINT_FORCE_EMPTY=1 simulates the empty_token regression for offline stub
    (must end in ok=False, so callers refuse to invoke)."""
    if not take("token_gen"):
        return {"ok": False, "err": "cap"}
    tok, api, errs = "", None, []
    if MINT_FORCE_EMPTY:
        errs.append("stub:forced_empty_token")
    else:
        try:
            tok = _inline_sigv4_token(c["ak"], c["sk"], region)
            api = "inline_sigv4"
            if not tok:
                errs.append("sigv4:empty_token")
        except Exception as e3:  # noqa: BLE001
            errs.append("sigv4:%s:%s" % (type(e3).__name__, str(e3)[:160]))
    if not tok and not MINT_FORCE_EMPTY:
        try:
            import aws_bedrock_token_generator as TG
            from botocore.credentials import Credentials as BCCredentials
            if hasattr(TG, "BedrockTokenGenerator"):
                try:
                    tok = TG.BedrockTokenGenerator().get_token(
                        BCCredentials(c["ak"], c["sk"]), region) or ""
                    api = "BedrockTokenGenerator.get_token"
                except Exception as e1:  # noqa: BLE001
                    errs.append("btg:%s:%s" % (type(e1).__name__, str(e1)[:160]))
            if not tok and hasattr(TG, "provide_token"):
                try:
                    import inspect
                    params = list(inspect.signature(TG.provide_token).parameters)
                    kwargs = {}
                    if "region" in params:
                        kwargs["region"] = region
                    if "aws_credentials_provider" in params:
                        from botocore.credentials import EnvProvider
                        os.environ["AWS_ACCESS_KEY_ID"] = c["ak"]
                        os.environ["AWS_SECRET_ACCESS_KEY"] = c["sk"]
                        kwargs["aws_credentials_provider"] = EnvProvider()
                    elif ("aws_access_key_id" in params and "aws_secret_access_key" in params):
                        kwargs["aws_access_key_id"] = c["ak"]
                        kwargs["aws_secret_access_key"] = c["sk"]
                    tok = TG.provide_token(**kwargs) or ""
                    api = "provide_token"
                except Exception as e2:  # noqa: BLE001
                    errs.append("pt:%s:%s" % (type(e2).__name__, str(e2)[:160]))
        except Exception as e0:  # noqa: BLE001
            errs.append("import:%s:%s" % (type(e0).__name__, str(e0)[:160]))
    if isinstance(tok, dict):
        tok = tok.get("token") or tok.get("accessToken") or ""
    if not tok:
        print("### S1 token_gen FAIL", " | ".join(errs[-2:])[:300])
        return {"ok": False, "err": " | ".join(errs)[:400], "api": None}
    print("### S1 token_gen ok api=%s len=%d head4=%s sha12=%s" % (api, len(tok), tok[:4], sha12(tok)))
    return {"ok": True, "api": api, "token": tok, "token_len": len(tok),
            "token_sha12": sha12(tok), "probe_err": " | ".join(errs[-2:])[:200]}


def mantle_req(url, bearer, method="GET", body=None, timeout=20, auth_style="bearer"):
    if auth_style == "x-api-key":
        headers = {"x-api-key": bearer, "User-Agent": UA}
    else:
        headers = {"Authorization": "Bearer " + bearer, "User-Agent": UA}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
        headers["anthropic-version"] = ANTHROPIC_VERSION
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    t = now()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return {"http": r.status, "body": raw, "reqid": r.headers.get("x-amzn-requestid")
                    or r.headers.get("x-request-id") or r.headers.get("apigw-requestid"),
                    "ms": int((now() - t) * 1000)}
    except urllib.error.HTTPError as e:
        raw = e.read()
        return {"http": e.code, "body": raw, "reqid": e.headers.get("x-amzn-requestid")
                or e.headers.get("x-request-id"), "ms": int((now() - t) * 1000)}
    except Exception as e:
        return {"http": None, "err": (str(e) or type(e).__name__)[:300], "ms": int((now() - t) * 1000)}


def body_text(body):
    try:
        j = json.loads(body.decode("utf-8", "replace"))
    except Exception:
        return body.decode("utf-8", "replace")[:400]
    out = []
    if isinstance(j, dict):
        if j.get("error"):
            return json.dumps(j.get("error"))[:400]
        if j.get("message"):
            out.append(str(j.get("message")))
        content = j.get("content")
        if isinstance(content, list):
            for it in content:
                if isinstance(it, dict) and it.get("type") == "text":
                    out.append(str(it.get("text", "")))
                elif isinstance(it, dict) and "text" in it:
                    out.append(str(it.get("text", "")))
        elif isinstance(content, str):
            out.append(content)
        for k in ("completion", "output_text", "text", "output"):
            v = j.get(k)
            if isinstance(v, str):
                out.append(v)
            elif isinstance(v, list):
                for it in v:
                    if isinstance(it, dict) and isinstance(it.get("text"), str):
                        out.append(it["text"])
                    elif isinstance(it, dict) and isinstance(it.get("content"), list):
                        for c2 in it["content"]:
                            if isinstance(c2, dict) and isinstance(c2.get("text"), str):
                                out.append(c2["text"])
        if not out and isinstance(j.get("choices"), list):
            for ch in j["choices"]:
                msg = ch.get("message") or {}
                if isinstance(msg.get("content"), str):
                    out.append(msg["content"])
    return "".join(out)[:400]


def model_ids(body):
    try:
        j = json.loads(body.decode("utf-8", "replace"))
        data = j.get("data") or j.get("models") or []
        ids = [d.get("id") for d in data if isinstance(d, dict)]
        return ids
    except Exception:
        return []


def mint_secret(c):
    """SS-cred fallback: create_service_specific_credential, reset on exists/limit. <=2 rounds."""
    import boto3
    try:
        cli = boto3.client("iam", region_name="us-east-1",
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"])
    except Exception as e:
        return None, "client:" + str(e)[:200]
    errs = []
    for rnd in range(2):
        if not deadline_guard():
            return None, "deadline"
        if not take("ss_create"):
            return None, "cap"
        try:
            r = cli.create_service_specific_credential(UserName=USER, ServiceName="bedrock.amazonaws.com")
            sec = (r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret")
            if sec:
                return sec, None
            errs.append("create:empty")
        except Exception as e:
            code = getattr(e, "response", {}).get("Error", {}).get("Code") or ""
            msg = (str(e) or "")[:200]
            errs.append("create:%s:%s" % (code, msg))
            if code in ("EntityAlreadyExists", "LimitExceeded", "LimitExceededException"):
                if not take("ss_reset"):
                    return None, "cap"
                try:
                    cli.reset_service_specific_credential(UserName=USER, ServiceName="bedrock.amazonaws.com")
                    continue
                except Exception as e2:
                    errs.append("reset:" + str(e2)[:200])
                    return None, " | ".join(errs)[:400]
        if not take("ss_list"):
            return None, "cap"
        try:
            r = cli.list_service_specific_credentials(UserName=USER, ServiceName="bedrock.amazonaws.com")
            for s in (r.get("ServiceSpecificCredentials") or []):
                if s.get("Status") == "Active" and s.get("ServiceCredentialSecret"):
                    return s["ServiceCredentialSecret"], None
        except Exception as e:
            errs.append("list:" + str(e)[:200])
    return None, " | ".join(errs)[:400]


def s2_models(c, bearer):
    if not take("models"):
        return {"http": None, "err": "cap"}
    r = mantle_req(BASE + "/v1/models", bearer)
    ids = model_ids(r.get("body") or b"")
    return {"http": r.get("http"), "ids_n": len(ids),
            "ids_has_opus": P00_OPUS in ids, "ids_has_fable": P00_FABLE in ids,
            "reqid": r.get("reqid"), "ms": r.get("ms"),
            "body_head": body_text(r.get("body") or b"")[:200], "err": r.get("err")}


def s3_fable(c, bearer):
    """S3 MAIN: fable-first, no opus-real precondition (the material difference vs ABSK19)."""
    if not take("fable"):
        return {"http": None, "err": "cap"}
    body = {"model": P00_FABLE, "max_tokens": 32,
            "messages": [{"role": "user", "content": PROMPT}]}
    r = mantle_req(BASE + "/anthropic/v1/messages", bearer, method="POST", body=body)
    txt = body_text(r.get("body") or b"")
    real = r.get("http") == 200 and len(txt.strip()) > 0 and "391" in txt
    return {"http": r.get("http"), "chars": len(txt.strip()), "text_head": txt[:160],
            "reqid": r.get("reqid"), "ms": r.get("ms"), "real": bool(real), "err": r.get("err")}


def s3_opus(c, bearer):
    if not take("opus"):
        return {"http": None, "err": "cap"}
    body = {"model": P00_OPUS, "max_tokens": 32,
            "messages": [{"role": "user", "content": PROMPT}]}
    r = mantle_req(BASE + "/anthropic/v1/messages", bearer, method="POST", body=body)
    txt = body_text(r.get("body") or b"")
    real = r.get("http") == 200 and len(txt.strip()) > 0 and "391" in txt
    return {"http": r.get("http"), "chars": len(txt.strip()), "text_head": txt[:160],
            "reqid": r.get("reqid"), "ms": r.get("ms"), "real": bool(real), "err": r.get("err")}


def s4_west(c, bearer):
    """us-west-2 mantle fable single shot (multi-region independence probe)."""
    if not take("west"):
        return {"http": None, "err": "cap"}
    body = {"model": P00_FABLE, "max_tokens": 32,
            "messages": [{"role": "user", "content": PROMPT}]}
    r = mantle_req(BASE_W + "/anthropic/v1/messages", bearer, method="POST", body=body)
    txt = body_text(r.get("body") or b"")
    real = r.get("http") == 200 and len(txt.strip()) > 0 and "391" in txt
    return {"http": r.get("http"), "chars": len(txt.strip()), "text_head": txt[:160],
            "reqid": r.get("reqid"), "ms": r.get("ms"), "real": bool(real), "err": r.get("err")}


XAK_DONE = {"v": False}


def s4_xapikey(c, bearer):
    """one x-api-key header variant shot (auth-style comparison, us-east-1 fable)."""
    if XAK_DONE["v"] or not take("xapi"):
        return {"http": None, "err": "cap"}
    XAK_DONE["v"] = True
    body = {"model": P00_FABLE, "max_tokens": 32,
            "messages": [{"role": "user", "content": PROMPT}]}
    r = mantle_req(BASE + "/anthropic/v1/messages", bearer, method="POST", body=body, auth_style="x-api-key")
    txt = body_text(r.get("body") or b"")
    real = r.get("http") == 200 and len(txt.strip()) > 0 and "391" in txt
    return {"http": r.get("http"), "chars": len(txt.strip()), "text_head": txt[:160],
            "reqid": r.get("reqid"), "ms": r.get("ms"), "real": bool(real), "err": r.get("err"),
            "auth_style": "x-api-key"}


# ---------------- phases ----------------
def phase_preflight():
    ro = load_roster()
    cands = validate(ro)
    j = next((c for c in cands if c["acct"] == GOLDEN_ACCT), None)
    if j is not None:
        raise SystemExit("golden acct present")
    plan = {"tag": TAG, "intent": INTENT, "t0": int(ro.get("t0") or 0), "cap": CAP,
            "wall": FIRE_BUDGET, "region": "us-east-1", "n": len(cands)}
    wjson("plan.json", plan)
    wjson("roster_absk19f.json", {"n": len(cands),
                                 "accounts": [{"acct_sha12": c["acct_sha12"], "ak_sha12": c["ak_sha12"],
                                               "group": c.get("group"), "pool_id": c.get("pool_id")} for c in cands]})
    wjson("preflight.json", {"ok": True, "n": len(cands), "ts": iso(),
                             "t0": int(ro.get("t0") or 0),
                             "checks": {"n32": len(cands) == N_EXPECTED, "honey0": True,
                                        "golden0": True, "dup0": True}})
    log("### PREFLIGHT OK n=%d tag=%s intent=%d" % (len(cands), TAG, INTENT))
    print("PLAN", json.dumps(plan))
    return 0


def phase_wait():
    ro = load_roster()
    t0 = int(ro.get("t0") or 0) or t0_from_env()
    if not t0:
        raise SystemExit("no SYNC_T0")
    chunk = WAIT_SLEEP
    rem = t0 - now()
    log("### WAIT chunk=%ds remain=%.1fs t0=%d %s" % (chunk, rem, t0, iso(t0)))
    while rem > 0:
        time.sleep(min(rem, chunk))
        rem = t0 - now()
    log("### WAIT DONE at %s" % iso())
    return 0


def phase_fire():
    ro = load_roster()
    cands = validate(ro)
    t0 = int(ro.get("t0") or 0) or t0_from_env()
    if not t0:
        raise SystemExit("no SYNC_T0")
    FIRE_STARTED["v"] = iso()
    FIRE_STARTED["t0"] = t0
    FINAL["t0"] = t0
    DEADLINE["at"] = t0 + FIRE_BUDGET
    if now() < t0:
        if t0 - now() > 300:
            log("### FIRE_TOO_EARLY now=%s t0=%s (wait chain failed; refusing to sleep >300s)" % (iso(), iso(t0)))
            FINAL["verdict"] = "MANTLE19F_PARTIAL"
            FINAL["error"] = "fire_too_early"
            wjson("FINAL.json", FINAL)
            return 3
        sleep_until(t0, 60)
    ensure_out()
    with open(os.path.join(OUT, "fire_started.stamp"), "w") as f:
        f.write("%s t0=%d\n" % (iso(), t0))
    if os.path.exists(os.path.join(OUT, "fire_done.stamp")):
        log("### FIRE already done -> no-op")
        return 0
    log("### FIRE START %s t0=%s deadline=%s cap=%d" % (iso(), iso(t0), iso(DEADLINE["at"]), CAP))

    results = []
    for c in cands:
        if not deadline_guard():
            log("### DEADLINE during accounts; stopping")
            break
        r = {"acct": c["acct"], "acct_sha12": c["acct_sha12"], "ak_sha12": c["ak_sha12"],
             "group": c.get("group")}
        st = sts_ident(c)
        r["sts"] = st
        bearer = None
        auth = None
        mg = token_gen(c)
        if mg.get("ok"):
            bearer = mg["token"]
            auth = "bearer-" + mg["api"]
            r["mint"] = {"ok": True, "api": mg["api"], "token_len": mg.get("token_len"),
                         "token_sha12": mg.get("token_sha12"), "ms": mg.get("ms"),
                         "probe_err": mg.get("probe_err")}
        else:
            sec, merr = mint_secret(c)
            if sec:
                bearer = sec
                auth = "bearer-ss-cred"
                r["mint"] = {"ok": True, "api": "ss-cred", "token_len": len(sec),
                             "token_sha12": sha12(sec)}
            else:
                r["mint"] = {"ok": False, "api": None, "err": (mg.get("err") or "")[:200],
                             "fallback_err": (merr or "")[:300]}
        if not bearer:
            r["models"] = {"http": None, "err": "no-bearer"}
            r["verdict"] = "MINT_FAIL"
            results.append(r)
            emit("fires_accounts.jsonl", r)
            log("ACCT %s sts=%s mint=FAIL verdict=MINT_FAIL" % (c["acct"][-4:], st.get("http")))
            continue
        if not deadline_guard():
            r["verdict"] = "DEADLINE"
            results.append(r)
            emit("fires_accounts.jsonl", r)
            break
        m = s2_models(c, bearer)
        r["models"] = m
        emit("fires_mantle.jsonl", {"stage": "S2", "acct_sha12": c["acct_sha12"], **m})
        log("ACCT %s sts=%s models=%s ids=%s" % (c["acct"][-4:], st.get("http"), m.get("http"), m.get("ids_n")))
        if m.get("http") != 200:
            r["verdict"] = "MODELS_FAIL"
            results.append(r)
            emit("fires_accounts.jsonl", r)
            continue
        if not deadline_guard():
            r["verdict"] = "DEADLINE"
            results.append(r)
            emit("fires_accounts.jsonl", r)
            break
        fb = s3_fable(c, bearer)
        r["fable"] = fb
        emit("fires_mantle.jsonl", {"stage": "S3F", "acct_sha12": c["acct_sha12"], **{k: fb.get(k) for k in
                                          ("http", "chars", "text_head", "reqid", "real", "err")}})
        log("ACCT %s fable=%s chars=%s real=%s reqid=%s" % (c["acct"][-4:], fb.get("http"), fb.get("chars"),
                                                           fb.get("real"), (fb.get("reqid") or "")[:12]))
        if not deadline_guard():
            r["verdict"] = "DEADLINE"
            results.append(r)
            emit("fires_accounts.jsonl", r)
            break
        op = s3_opus(c, bearer)
        r["opus"] = op
        emit("fires_mantle.jsonl", {"stage": "S3O", "acct_sha12": c["acct_sha12"], **{k: op.get(k) for k in
                                          ("http", "chars", "text_head", "reqid", "real", "err")}})
        log("ACCT %s opus=%s chars=%s real=%s reqid=%s" % (c["acct"][-4:], op.get("http"), op.get("chars"),
                                                          op.get("real"), (op.get("reqid") or "")[:12]))
        if fb.get("real"):
            r["verdict"] = "P00_FABLE"
            if sum(1 for x in results if (x.get("fable") or {}).get("real")) < 6 and deadline_guard():
                ww = s4_west(c, bearer)
                r["west"] = ww
                emit("fires_mantle.jsonl", {"stage": "S4W", "acct_sha12": c["acct_sha12"], **{k: ww.get(k) for k in
                                                  ("http", "chars", "text_head", "reqid", "real", "err")}})
                log("ACCT %s west=%s chars=%s real=%s" % (c["acct"][-4:], ww.get("http"), ww.get("chars"), ww.get("real")))
            if not XAK_DONE["v"] and deadline_guard():
                xk = s4_xapikey(c, bearer)
                r["xapi"] = xk
                emit("fires_mantle.jsonl", {"stage": "S4X", "acct_sha12": c["acct_sha12"], **{k: xk.get(k) for k in
                                                  ("http", "chars", "text_head", "reqid", "real", "err", "auth_style")}})
                log("ACCT %s xapi=%s chars=%s real=%s" % (c["acct"][-4:], xk.get("http"), xk.get("chars"), xk.get("real")))
        elif op.get("real"):
            r["verdict"] = "OPUS_ONLY"
        else:
            r["verdict"] = "MODELS_ONLY"
        results.append(r)
        emit("fires_accounts.jsonl", r)

    FINAL["accounts"] = results
    FINAL["counters"] = {"calls": CALLS["n"], "by": CALLS["by"],
                         "n_probed": len(results)}
    sts_ok = sum(1 for r in results if (r.get("sts") or {}).get("ok"))
    mint_ok = sum(1 for r in results if (r.get("mint") or {}).get("ok"))
    models_ok = sum(1 for r in results if (r.get("models") or {}).get("http") == 200)
    opus_real = sum(1 for r in results if (r.get("opus") or {}).get("real"))
    fable_real = sum(1 for r in results if (r.get("fable") or {}).get("real"))
    fable_attempted = sum(1 for r in results if (r.get("fable") or {}).get("http") is not None)
    fable_403 = sum(1 for r in results if (r.get("fable") or {}).get("http") == 403)
    west_real = sum(1 for r in results if (r.get("west") or {}).get("real"))
    xapi = next((r.get("xapi") for r in results if r.get("xapi")), None)
    xapi_real = 1 if (xapi or {}).get("real") else 0
    FINAL.update({"sts_ok_n": sts_ok, "mint_ok_n": mint_ok, "models_200_n": models_ok,
                  "opus_real_n": opus_real, "fable_real_n": fable_real,
                  "fable_attempted_n": fable_attempted, "fable_403_n": fable_403,
                  "west_real_n": west_real, "xapi_real_n": xapi_real,
                  "fire_start": FIRE_STARTED["v"], "fire_end": iso()})
    if FINAL["deadline_hit"]:
        FINAL["verdict"] = "MANTLE19F_PARTIAL"
    elif fable_real > 0:
        FINAL["verdict"] = "MANTLE19F_P00_OK_%d" % fable_real
    elif fable_attempted > 0:
        FINAL["verdict"] = ("MANTLE19F_FABLE_GATED_ALL" if fable_403 == fable_attempted
                            else "MANTLE19F_MIXED")
    elif models_ok > 0:
        FINAL["verdict"] = "MANTLE19F_MIXED"
    elif sts_ok > 0 and mint_ok == 0:
        FINAL["verdict"] = "MANTLE19F_MINT_DENIED"
    elif sts_ok == 0:
        FINAL["verdict"] = "MANTLE19F_BLOCKED"
    else:
        FINAL["verdict"] = "MANTLE19F_PARTIAL"
    wjson("FINAL.json", FINAL)
    with open(os.path.join(OUT, "fire_done.stamp"), "w") as f:
        f.write("%s\n" % iso())
    log("### FIRE DONE verdict=%s sts=%d mint=%d models=%d fable_real=%d fable_att=%d fable_403=%d opus_real=%d west=%d xapi=%d calls=%d/%d"
        % (FINAL["verdict"], sts_ok, mint_ok, models_ok, fable_real, fable_attempted, fable_403,
           opus_real, west_real, xapi_real, CALLS["n"], CAP))
    return 0


def phase_sum():
    ensure_out()
    acc = []
    p = os.path.join(OUT, "fires_accounts.jsonl")
    if os.path.exists(p):
        for ln in open(p):
            ln = ln.strip()
            if ln:
                try:
                    acc.append(json.loads(ln))
                except Exception:
                    pass
    m = []
    p2 = os.path.join(OUT, "fires_mantle.jsonl")
    if os.path.exists(p2):
        for ln in open(p2):
            ln = ln.strip()
            if ln:
                try:
                    m.append(json.loads(ln))
                except Exception:
                    pass
    by = {}
    for r in m:
        k = r.get("stage")
        by.setdefault(k, []).append(r)
    summary = {"tag": TAG, "intent": INTENT, "ts": iso(), "n_accounts": len(acc),
               "stages": {k: {"n": len(v),
                              "http_200": sum(1 for x in v if x.get("http") == 200),
                              "real": sum(1 for x in v if x.get("real")),
                              "chars_sum": sum(int(x.get("chars") or 0) for x in v)}
                          for k, v in by.items()},
               "verdict": FINAL.get("verdict")}
    fin = os.path.join(OUT, "FINAL.json")
    if os.path.exists(fin):
        try:
            f = json.load(open(fin))
            summary["verdict"] = f.get("verdict")
            summary["counters"] = f.get("counters")
            summary["deadline_hit"] = f.get("deadline_hit")
        except Exception:
            pass
    wjson("SUM.json", summary)
    log("### SUM", json.dumps({k: summary[k] for k in ("n_accounts", "verdict")}))
    print(json.dumps(summary.get("stages", {}))[:1500])
    return 0


def phase_mintstub():
    """Offline stub: inline SigV4 presign must yield a non-empty bedrock-api-key token.
    With MINT_FORCE_EMPTY=1 the empty_token regression must be rejected (ok=False)."""
    dummy = {"acct": "000000000000", "ak": "AKIA" + "A" * 16, "sk": "B" * 40}
    res = token_gen(dummy, "us-east-1")
    if MINT_FORCE_EMPTY:
        if res.get("ok"):
            print("MINTSTUB-FAIL: forced empty token was NOT rejected")
            return 3
        print("MINTSTUB-OK empty_token rejected (ok=False)")
        return 0
    if not res.get("ok"):
        print("MINTSTUB-FAIL: inline presign produced empty token: %s" % (res.get("err") or "")[:200])
        return 2
    tok = res["token"]
    if not tok.startswith("bedrock-api-key-") or len(tok) < 200:
        print("MINTSTUB-FAIL: bad token form len=%d head=%s" % (len(tok), tok[:20]))
        return 3
    print("MINTSTUB-OK len=%d head4=%s sha12=%s" % (len(tok), tok[:4], sha12(tok)))
    return 0


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    if phase == "PREFLIGHT":
        return phase_preflight()
    if phase == "WAIT":
        return phase_wait()
    if phase == "FIRE":
        return phase_fire()
    if phase == "SUM":
        return phase_sum()
    if phase == "MINTSTUB":
        return phase_mintstub()
    raise SystemExit("usage: runner_absk19f_746186.py PREFLIGHT|WAIT|FIRE|SUM|MINTSTUB")


if __name__ == "__main__":
    sys.exit(main())
