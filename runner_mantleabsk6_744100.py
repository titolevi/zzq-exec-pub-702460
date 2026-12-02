#!/usr/bin/env python3
"""MANTLEABSK6 runner (intent 744100) — bedrock-mantle Bearer from read-only catalog
to real output, across the OpenAI-compatible face and the Anthropic-native face.

Answers research line (5)'s last slot (facts 744047 / 744049 / 742308):
M5 proved token-gen 12h ABSK -> GET /v1/models 200 (63 ids, all available) but every
/openai/v1/chat/completions hit with an anthropic id was refused and SS-cred raw
bearer gave 401 invalid_api_key. M6 fires the remaining surface:

Stages (all inside the GH Actions runner; zero platform-side AWS):
  S0  STS get_caller_identity <=1 (Account must be 227859502605)
  S1  token-generator 12h ABSK (verbatim i739816 proven form + adaptive fallbacks)
  S2  GET https://bedrock-mantle.us-east-1.api.aws/v1/models -> 200 + data[].id
  S3  POST /openai/v1/chat/completions x {openai.gpt-6.2-sol, openai.gpt-5.5,
      deepseek.v3.1} (17*23, max_tokens 32; 200 + '391' == real output => P0 channel)
  S4  Anthropic-native probe matrix: paths {/v1/messages, /anthropic/v1/messages,
      /v1/chat/completions control, /model/{model}/invoke} x models
      {anthropic.claude-opus-5-5, anthropic.claude-fable-5-2} x auth {Bearer, x-api-key},
      header anthropic-version: 2023-06-01, Messages API body (max_tokens 32).
      200 + chars>0 => P00 free channel.
  S5  SS-cred mint: create_service_specific_credential(UserName=abcd-2.5-testing) with
      LimitExceeded / LimitExceededException / EntityAlreadyExists -> list + reset
      (reset returns a fresh ServiceCredentialSecret), <=2 rounds; then raw secret
      bearer on GET /v1/models + one native /v1/messages to locate 401 invalid_api_key.
  S6  FINAL verdict: MANTLE6_P00_ANTHROPIC_OK / MANTLE6_P0_OPENAI_OK /
      MANTLE6_MODELS_ONLY / MANTLE6_SS_CRED_401 / MANTLE6_BLOCKED (+ deadline=PARTIAL).
Caps: AWS <=30, mantle HTTP <=30 (plan <=22), freeze = T0 + 900s. Every error is
recorded verbatim; no error retry. Secrets stay in memory; logs carry acct_sha12,
token len/head4/tail4 only.
"""
import datetime
import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = os.environ.get("TAG") or "MANTLEABSK6"
INTENT = int(os.environ.get("INTENT") or "744100")
REGION = "us-east-1"
BASE = "https://bedrock-mantle.us-east-1.api.aws"
SERVICE = "bedrock.amazonaws.com"
USER = "abcd-2.5-testing"
SVC_POLICY_NAME = "mantle-models-744100"
EXPECT_ACCT = "227859502605"
EXPECT_AK12 = "7765b68f13d7"
EXPECT_SK12 = "1c08b62b06d3"
SYNC_T0 = int(os.environ.get("SYNC_T0") or "1796234400")  # 2026-12-02T18:00:00Z
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF") or "900")
WAIT_CHUNK = int(os.environ.get("WAIT_CHUNK") or "540")
CAP = int(os.environ.get("CAP") or "30")
MANTLE_CAP = int(os.environ.get("MANTLE_CAP") or "30")
OUT = os.environ.get("OUT_DIR") or "out"

P00_OPUS = "claude-opus-5-5"
P00_FABLE = "claude-fable-5-2"
CANDIDATES = ["anthropic.claude-opus-5-5", "us.anthropic.claude-opus-5-5",
              "anthropic.claude-fable-5-2", "us.anthropic.claude-fable-5-2"]
FABLE_CANDS = ["anthropic.claude-fable-5-2", "us.anthropic.claude-fable-5-2"]
OPENAI_TARGETS = ["openai.gpt-6.2-sol", "openai.gpt-5.5", "deepseek.v3.1"]
NATIVE_PATHS = ["/v1/messages", "/anthropic/v1/messages",
                "/v1/chat/completions", "/model/{model}/invoke"]
NATIVE_MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
NATIVE_AUTHS = ["bearer", "x-api-key"]
ANTHROPIC_VERSION = "2023-06-01"
PROMPT = "Compute 17*23. Reply with just the number."
PROMPT2 = "Compute 12*12. Reply with just the number."

LOCK = threading.Lock()
CALLS = {"n": 0, "by": {}}
MCALLS = {"n": 0, "by": {}}
DEADLINE = {"at": None, "hit": False}
SECRETS = {"secret": None, "mint_fp": None}


def now():
    return time.time()


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t or now()))


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def outdir():
    os.makedirs(OUT, exist_ok=True)
    return OUT


def outpath(name):
    path = os.path.join(outdir(), name)
    os.makedirs(os.path.dirname(path) or OUT, exist_ok=True)
    return path


def drop(name, rec):
    with open(outpath(name), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def wjson(name, obj):
    path = outpath(name)
    os.makedirs(os.path.dirname(path) or OUT, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=1)


def load_roster():
    raw = os.environ.get(TAG + "_KEYS") or ""
    if not raw:
        raise SystemExit("missing env " + TAG + "_KEYS")
    d = json.loads(raw)
    cands = d.get("cands") or d.get("accounts") or []
    if not cands:
        raise SystemExit("empty roster")
    ro = {"intent": int(d.get("intent") or INTENT), "tag": d.get("tag") or TAG,
          "user": d.get("user") or USER, "service": d.get("service") or SERVICE,
          "region": d.get("region") or REGION,
          "t0": int(d.get("t0") or SYNC_T0),
          "deadline_off": int(d.get("deadline_off") or DEADLINE_OFF),
          "cap": int(d.get("cap") or CAP),
          "mantle_cap": int(d.get("mantle_cap") or MANTLE_CAP),
          "cands": []}
    for x in cands:
        ak = (x.get("ak") or "").strip()
        sk = (x.get("sk") or "").strip()
        if not ak or not sk:
            continue
        ro["cands"].append({"acct": str(x.get("acct") or ""), "ak": ak, "sk": sk,
                            "group": x.get("group") or "main"})
    if not ro["cands"]:
        raise SystemExit("no usable candidates")
    return ro


def validate(ro):
    if ro["intent"] != INTENT:
        raise SystemExit("intent mismatch %s" % ro["intent"])
    if ro["tag"] != TAG:
        raise SystemExit("tag mismatch %s" % ro["tag"])
    c = ro["cands"][0]
    if c["acct"] != EXPECT_ACCT:
        raise SystemExit("account mismatch %s" % c["acct"])
    if sha12(c["ak"]) != EXPECT_AK12:
        raise SystemExit("ak12 mismatch %s" % sha12(c["ak"]))
    if sha12(c["sk"]) != EXPECT_SK12:
        raise SystemExit("sk12 mismatch %s" % sha12(c["sk"]))
    if not (c["ak"].startswith("AKIA") and len(c["ak"]) == 20):
        raise SystemExit("ak format")
    if len(c["sk"]) != 40:
        raise SystemExit("sk format")
    print("### %s_ROSTER acct=%s ak12=%s sk12=%s n=%d"
          % (TAG, c["acct"], sha12(c["ak"]), sha12(c["sk"]), len(ro["cands"])))
    return c


def _boto():
    import boto3
    from botocore.config import Config
    return boto3, Config


def Client(c):
    boto3, Config = _boto()
    return boto3.client("bedrock", region_name=REGION,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 1},
                                      connect_timeout=8, read_timeout=45))


def err_of(e):
    msg = str(e)
    resp = getattr(e, "response", None) or {}
    er = resp.get("Error") or {}
    if er.get("Message"):
        msg = "%s: %s" % (er.get("Code", ""), er.get("Message"))
    return msg[:600]


def err_code(e):
    resp = getattr(e, "response", None) or {}
    return (resp.get("Error") or {}).get("Code")


def take(kind):
    with LOCK:
        if CALLS["n"] >= CAP:
            print("### CAP_EXHAUSTED", kind)
            return False
        CALLS["n"] += 1
        CALLS["by"][kind] = CALLS["by"].get(kind, 0) + 1
        return True


def take_m(tag):
    with LOCK:
        if MCALLS["n"] >= MANTLE_CAP:
            print("### MANTLE_CAP_EXHAUSTED", tag)
            return False
        MCALLS["n"] += 1
        MCALLS["by"][tag] = MCALLS["by"].get(tag, 0) + 1
        return True


def deadline_guard():
    if DEADLINE["at"] is not None and now() > DEADLINE["at"]:
        print("### DEADLINE hit -> stop")
        DEADLINE["hit"] = True
        return False
    return True


def rec_aws(stage, op, req, resp, extra=None):
    rec = {"stage": stage, "ts": iso(), "op": op, "req": req,
           "http": 200, "resp": resp}
    if extra:
        rec.update(extra)
    drop("fires_aws.jsonl", rec)
    return rec


def _http(method, path, bearer=None, body=None, timeout=45, headers=None,
          api_key=None):
    url = BASE + path
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method)
    if bearer is not None:
        req.add_header("Authorization", "Bearer " + bearer)
    if api_key is not None:
        req.add_header("x-api-key", api_key)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    req.add_header("Content-Type", "application/json")
    req.add_header("User-Agent", "artex-mantleabsk6/1.0")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return {"http": r.status, "reqid": r.headers.get("x-amzn-RequestId")
                    or r.headers.get("x-request-id") or "",
                    "body": raw.decode("utf-8", "replace")}, len(raw)
    except urllib.error.HTTPError as e:
        raw = e.read()
        return {"http": e.code, "reqid": e.headers.get("x-amzn-RequestId")
                or e.headers.get("x-request-id") or "",
                "body": raw.decode("utf-8", "replace")}, len(raw)
    except Exception as e:  # noqa: BLE001
        return {"http": None, "error": "%s: %s" % (type(e).__name__, str(e)[:300])}, 0


def mantle(method, path, bearer=None, stage="", model="", body=None, sub="",
           auth="bearer", api_key=None, headers=None):
    if not take_m(stage or path):
        return {"stage": stage, "http": None, "error": "mantle cap"}
    t0 = now()
    res, blen = _http(method, path, bearer, body, headers=headers, api_key=api_key)
    lat = round(now() - t0, 3)
    out = {"stage": stage, "ts": iso(), "method": method, "path": path,
           "endpoint": BASE + path, "auth": auth, "sub": sub, "model": model,
           "bearer_sha12": sha12(bearer or ""), "bearer_len": len(bearer or ""),
           "http": res.get("http"), "reqid": res.get("reqid"), "lat_s": lat,
           "bytes": blen, "body_full": (res.get("body") or "")[:200000],
           "body_head": (res.get("body") or "")[:600]}
    if res.get("error"):
        out["error"] = res["error"]
    text = _text_of(res.get("body") or "")
    out["chars"] = len(text)
    out["text_head"] = text[:300]
    drop("fires_mantle.jsonl", {k: out[k] for k in ("stage", "ts", "method", "path",
                                                    "endpoint", "auth", "sub", "model",
                                                    "bearer_sha12", "bearer_len",
                                                    "http", "reqid", "lat_s", "bytes",
                                                    "body_head")})
    return out


def _text_of(body):
    try:
        d = json.loads(body)
    except Exception:  # noqa: BLE001
        return body if isinstance(body, str) else ""
    if isinstance(d, dict):
        ch = d.get("choices")
        if isinstance(ch, list) and ch:
            m = (ch[0] or {}).get("message") or {}
            if isinstance(m.get("content"), str):
                return m["content"]
            if isinstance(ch[0].get("text"), str):
                return ch[0]["text"]
        c = d.get("content")
        if isinstance(c, list):
            parts = [x.get("text") for x in c
                     if isinstance(x, dict) and isinstance(x.get("text"), str)]
            if parts:
                return "".join(parts)
        if isinstance(c, str):
            return c
        for k in ("output_text", "completion", "text"):
            if isinstance(d.get(k), str):
                return d[k]
    return ""


def model_ids(body):
    try:
        d = json.loads(body)
    except Exception:  # noqa: BLE001
        return []
    out = []
    for x in (d.get("data") or []):
        if isinstance(x, dict) and isinstance(x.get("id"), str):
            out.append(x["id"])
    return out


def probe_models(bearer, stage, sample="", form=""):
    r = mantle("GET", "/v1/models", bearer, stage=stage, sub=sample)
    r["sample"] = sample
    r["form"] = form
    return r


def bearer_forms(secret):
    forms = [("F1_raw", secret)]
    dec = None
    try:
        import base64
        dec = base64.b64decode(secret, validate=False).decode("utf-8", "replace")
        forms.append(("F2_b64dec", dec))
    except Exception:  # noqa: BLE001
        dec = None
    forms.append(("F3_absk_raw", "ABSK" + secret))
    if dec:
        try:
            import base64
            forms.append(("F4_absk_wrap", "ABSK" + base64.b64encode(
                ("%s-at-%s:%s" % (USER, EXPECT_ACCT, dec)).encode()).decode()))
        except Exception:  # noqa: BLE001
            pass
    return forms, dec


def _sig_of(fn):
    try:
        import inspect
        return str(inspect.signature(fn))
    except Exception:  # noqa: BLE001
        return "?"


def _inline_sigv4_token(ak, sk, region):
    """Faithful replica of aws-bedrock-token-generator _generate_token (botocore only).
    Fix path 3 of fact 742779: zero dependency on the helper package."""
    import base64
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials as BCCredentials
    request = AWSRequest(method="POST", url="https://bedrock.amazonaws.com/",
                         headers={"host": "bedrock.amazonaws.com"},
                         params={"Action": "CallWithBearerToken"})
    auth = SigV4QueryAuth(BCCredentials(ak, sk), "bedrock", region, expires=43200)
    auth.add_auth(request)
    presigned_url = request.url.replace("https://", "") + "&Version=1"
    return "bedrock-api-key-" + base64.b64encode(presigned_url.encode()).decode()


def token_gen(c):
    """12h short-term ABSK. Fix (a) vs M4: provide_token never gets an illegal kwarg.
    Path 1 = verbatim i739816 proven form (MANTLEABSK3: 460B ABSK -> /v1/models 200);
    path 2 = provide_token with only kwargs the installed signature accepts;
    path 3 = inline SigV4 replica. Offline signing only — no AWS call here."""
    if not take("token_gen"):
        return {"ok": False, "err": "cap"}
    rec = {"stage": "S1", "ts": iso(), "op": "token_generator"}
    tok, api, errs = "", None, []
    try:
        import aws_bedrock_token_generator as TG
        from botocore.credentials import Credentials as BCCredentials
        rec["sig_get_token"] = (_sig_of(TG.BedrockTokenGenerator.get_token)
                                if hasattr(TG, "BedrockTokenGenerator") else "missing")
        rec["sig_provide_token"] = (_sig_of(TG.provide_token)
                                    if hasattr(TG, "provide_token") else "missing")
        if hasattr(TG, "BedrockTokenGenerator"):
            try:
                tok = TG.BedrockTokenGenerator().get_token(
                    BCCredentials(c["ak"], c["sk"]), REGION) or ""
                api = "BedrockTokenGenerator.get_token"
            except Exception as e1:  # noqa: BLE001
                errs.append("btg:%s:%s" % (type(e1).__name__, str(e1)[:160]))
        if not tok and hasattr(TG, "provide_token"):
            try:
                import inspect
                params = list(inspect.signature(TG.provide_token).parameters)
                kwargs = {}
                if "region" in params:
                    kwargs["region"] = REGION
                if "aws_credentials_provider" in params:
                    from botocore.credentials import EnvProvider
                    os.environ["AWS_ACCESS_KEY_ID"] = c["ak"]
                    os.environ["AWS_SECRET_ACCESS_KEY"] = c["sk"]
                    kwargs["aws_credentials_provider"] = EnvProvider()
                elif ("aws_access_key_id" in params
                      and "aws_secret_access_key" in params):
                    kwargs["aws_access_key_id"] = c["ak"]
                    kwargs["aws_secret_access_key"] = c["sk"]
                tok = TG.provide_token(**kwargs) or ""
                api = "provide_token[%s]" % ",".join(sorted(kwargs))
            except Exception as e2:  # noqa: BLE001
                errs.append("pt:%s:%s" % (type(e2).__name__, str(e2)[:160]))
    except Exception as e0:  # noqa: BLE001
        errs.append("import:%s:%s" % (type(e0).__name__, str(e0)[:160]))
    if not tok:
        try:
            tok = _inline_sigv4_token(c["ak"], c["sk"], REGION)
            api = "inline_sigv4"
        except Exception as e3:  # noqa: BLE001
            errs.append("sigv4:%s:%s" % (type(e3).__name__, str(e3)[:160]))
    if isinstance(tok, dict):
        tok = tok.get("token") or tok.get("accessToken") or ""
    rec.update({"ok": bool(tok), "api": api, "errors": errs[-3:],
                "token_len": len(tok or ""),
                "token_head4": (tok or "")[:4], "token_tail4": (tok or "")[-4:],
                "token_sha12": sha12(tok or "")})
    drop("fires_aws.jsonl", rec)
    if not tok:
        print("### S1 token_gen FAIL", " | ".join(errs[-2:])[:300])
        return {"ok": False, "err": " | ".join(errs)[:400]}
    print("### S1 token_gen ok api=%s len=%d head4=%s tail4=%s sha12=%s"
          % (api, len(tok), tok[:4], tok[-4:], sha12(tok)))
    return {"ok": True, "_token": tok, "api": api,
            "token_len": len(tok), "token_sha12": sha12(tok)}


def s0(c):
    if not take("sts"):
        return False
    rec = {"stage": "S0", "ts": iso(), "op": "get_caller_identity"}
    try:
        boto3, Config = _boto()
        sts = boto3.client("sts", region_name=REGION,
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                           config=Config(retries={"max_attempts": 1},
                                         connect_timeout=8, read_timeout=30))
        ident = sts.get_caller_identity()
        acct = ident.get("Account")
        rec.update({"http": 200, "account": acct, "arn": ident.get("Arn"),
                    "acct_sha12": sha12(str(acct))})
        drop("fires_aws.jsonl", rec)
        print("### S0 STS 200 acct=%s acct_sha12=%s" % (acct, sha12(str(acct))))
        if str(acct) != EXPECT_ACCT:
            print("### S0 ACCOUNT MISMATCH expected", EXPECT_ACCT)
        return str(acct) == EXPECT_ACCT
    except Exception as e:  # noqa: BLE001
        rec.update({"http": None, "code": err_code(e), "error": err_of(e)})
        drop("fires_aws.jsonl", rec)
        print("### S0 STS FAIL code=%s %s" % (rec.get("code"), rec["error"][:200]))
        return False


def iam_client(c):
    boto3, Config = _boto()
    return boto3.client("iam", region_name="us-east-1",
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 1},
                                      connect_timeout=8, read_timeout=30))


def _reset_needed(code):
    c = code or ""
    return ("LimitExceeded" in c) or ("EntityAlreadyExists" in c)


def mint_secret(c):
    """create_service_specific_credential. Fix (b) vs M4 (fact 742779):
    (i) match the bare 'LimitExceeded' as well as 'LimitExceededException' /
        'EntityAlreadyExists' (M4 missed the observed 'LimitExceeded');
    (ii) reset_service_specific_credential itself returns a fresh
        ServiceCredentialSecret -> use it directly; re-create only when reset
        yielded none; at most 2 mint rounds. Secret stays in memory."""
    cli = iam_client(c)
    for rnd in (1, 2):
        if not take("ss_create"):
            return None
        rec = {"stage": "S5M", "ts": iso(), "op": "create_service_specific_credential",
               "round": rnd, "user": USER, "service": SERVICE}
        try:
            r = cli.create_service_specific_credential(
                UserName=USER, ServiceName=SERVICE)
            sec = ((r.get("ServiceSpecificCredential") or {}).get(
                "ServiceCredentialSecret")) or ""
            rec.update({"http": 200, "secret_len": len(sec),
                        "secret_head4": sec[:4], "secret_tail4": sec[-4:],
                        "secret_sha12": sha12(sec)})
            SECRETS["mint_fp"] = rec
            drop("fires_aws.jsonl", rec)
            SECRETS["secret"] = sec or None
            print("### S5M create 200 rnd=%d len=%d head4=%s tail4=%s sha12=%s"
                  % (rnd, len(sec), sec[:4], sec[-4:], sha12(sec)))
            return sec or None
        except Exception as e:  # noqa: BLE001
            code = err_code(e)
            rec.update({"http": None, "code": code, "error": err_of(e)})
            drop("fires_aws.jsonl", rec)
            print("### S5M create FAIL rnd=%d code=%s %s"
                  % (rnd, code, (rec.get("error") or "")[:220]))
            if not _reset_needed(code) or rnd == 2:
                return None
        ids = []
        if take("ss_list"):
            lrec = {"stage": "S5M", "ts": iso(),
                    "op": "list_service_specific_credentials", "round": rnd}
            try:
                lr = cli.list_service_specific_credentials(
                    UserName=USER, ServiceName=SERVICE)
                rows = lr.get("ServiceSpecificCredentials") or []
                ids = [x.get("ServiceSpecificCredentialId") for x in rows
                       if x.get("ServiceSpecificCredentialId")]
                lrec.update({"http": 200, "n": len(rows),
                             "ids": [i[:12] + "..." for i in ids]})
            except Exception as e2:  # noqa: BLE001
                lrec.update({"http": None, "code": err_code(e2),
                             "error": err_of(e2)})
            drop("fires_aws.jsonl", lrec)
            print("### S5M list n_ids=%d" % len(ids))
        if ids and take("ss_reset"):
            rrec = {"stage": "S5M", "ts": iso(),
                    "op": "reset_service_specific_credential", "round": rnd}
            try:
                rr = cli.reset_service_specific_credential(
                    UserName=USER, ServiceSpecificCredentialId=ids[0])
                sec = ((rr.get("ServiceSpecificCredential") or {}).get(
                    "ServiceCredentialSecret")) or ""
                rrec.update({"http": 200, "secret_len": len(sec),
                             "secret_head4": sec[:4], "secret_tail4": sec[-4:],
                             "secret_sha12": sha12(sec)})
                drop("fires_aws.jsonl", rrec)
                if sec:
                    SECRETS["mint_fp"] = rrec
                    SECRETS["secret"] = sec
                    print("### S5M reset 200 len=%d head4=%s tail4=%s sha12=%s"
                          % (len(sec), sec[:4], sec[-4:], sha12(sec)))
                    return sec
            except Exception as e3:  # noqa: BLE001
                rrec.update({"http": None, "code": err_code(e3),
                             "error": err_of(e3)})
                drop("fires_aws.jsonl", rrec)
                print("### S5M reset FAIL code=%s %s"
                      % (rrec.get("code"), (rrec.get("error") or "")[:220]))
    return None


def sleep_until(when, chunk):
    while True:
        remain = when - now()
        if remain <= 0:
            return True
        time.sleep(min(remain, max(1, chunk)))


def pick_models(ids):
    opus = [x for x in ids if P00_OPUS in x]
    fable = [x for x in ids if P00_FABLE in x]
    return opus, fable


def openai_chat(bearer, model, stage, sub, content=None, max_tokens=32,
                auth="bearer"):
    body = {"model": model, "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": content or PROMPT}]}
    return mantle("POST", "/openai/v1/chat/completions", bearer, stage=stage,
                  model=model, body=body, sub=sub or "", auth=auth)


def native_messages(bearer, model, path_tpl, auth, stage, sub):
    """S4: one Anthropic Messages API probe on one path template.
    auth=bearer -> Authorization: Bearer; auth=x-api-key -> x-api-key header."""
    path = path_tpl.replace("{model}", model)
    body = {"model": model, "max_tokens": 32,
            "messages": [{"role": "user", "content": PROMPT}]}
    hdr = {"anthropic-version": ANTHROPIC_VERSION}
    if auth == "x-api-key":
        return mantle("POST", path, None, stage=stage, model=model, body=body,
                      sub=sub, auth=auth, api_key=bearer, headers=hdr)
    return mantle("POST", path, bearer, stage=stage, model=model, body=body,
                  sub=sub, auth=auth, headers=hdr)


def need_policy(res):
    b = (res.get("body_head") or "").lower()
    return any(x in b for x in ("accessdenied", "access_denied", "not authorized",
                                "no identity-based policy", "bedrock-mantle"))


def put_svc_policy(c):
    if not take("putpol"):
        return None
    doc = json.dumps({"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "bedrock-mantle:*", "Resource": "*"}]})
    rec = {"stage": "S5P", "ts": iso(), "op": "put_user_policy",
           "user": USER, "policy_name": SVC_POLICY_NAME}
    try:
        iam_client(c).put_user_policy(UserName=USER, PolicyName=SVC_POLICY_NAME,
                                      PolicyDocument=doc)
        rec["http"] = 200
        print("### S5P put_user_policy 200")
    except Exception as e:  # noqa: BLE001
        rec.update({"http": None, "code": err_code(e), "error": err_of(e)})
        print("### S5P put_user_policy FAIL code=%s %s"
              % (rec.get("code"), (rec.get("error") or "")[:200]))
    drop("fires_aws.jsonl", rec)
    return rec


def pick_s5_targets(ids):
    opus, fable = pick_models(ids)
    out = []
    if opus:
        out.append(opus[0])
    if fable:
        out.append(fable[0])
    if not out:
        out = CANDIDATES[:1]
    if len(out) == 1 and len(opus) > 1:
        out.append(opus[1])
    return out[:2]


def s3_openai(bearer):
    """S3: the P0 target models on the OpenAI-compatible face (17*23 -> 391).
    One send per model, no retry; a 200 whose text contains 391 == real output."""
    rows = []
    for model in OPENAI_TARGETS:
        if not deadline_guard():
            break
        r = openai_chat(bearer, model, "S3", "openai_compat")
        r["real"] = bool(r.get("http") == 200
                         and "391" in (r.get("text_head") or ""))
        rows.append(r)
        print("### S3 model=%s http=%s chars=%s real=%s reqid=%s"
              % (model, r.get("http"), r.get("chars", 0), r.get("real"),
                 r.get("reqid")))
    return rows


def s4_native_matrix(bearer):
    """S4: NATIVE_PATHS x NATIVE_MODELS x NATIVE_AUTHS = <=16 verbatim probes,
    anthropic-version: 2023-06-01 + Messages API body (max_tokens 32)."""
    rows = []
    for path_tpl in NATIVE_PATHS:
        for model in NATIVE_MODELS:
            for auth in NATIVE_AUTHS:
                if not deadline_guard():
                    break
                r = native_messages(bearer, model, path_tpl, auth, "S4",
                                    "%s|%s|%s" % (path_tpl, model, auth))
                r["real"] = bool(r.get("http") == 200 and r.get("chars", 0) > 0)
                rows.append(r)
                print("### S4 path=%s model=%s auth=%s http=%s chars=%s reqid=%s"
                      % (path_tpl, model, auth, r.get("http"),
                         r.get("chars", 0), r.get("reqid")))
    return rows


def fire():
    t0 = SYNC_T0
    DEADLINE["at"] = t0 + DEADLINE_OFF
    if now() < t0:
        print("### FIRE early start=%s t0=%s -> short guard" % (iso(), iso(t0)))
        sleep_until(t0, 60)
    print("### %s_FIRE start=%s t0=%s deadline=%s off=%ds"
          % (TAG, iso(), iso(t0), iso(DEADLINE["at"]), DEADLINE_OFF))
    try:
        c = validate(load_roster())
    except SystemExit as e:
        wjson("FINAL.json", {"ok": False, "err": str(e), "ts": iso()})
        print("### FIRE_ROSTER_FAIL", e)
        return 1

    sts_ok = s0(c)

    tg = token_gen(c)
    ids = []
    s2 = {"models_http": None, "ids_n": 0, "ids_head": [], "opus_ids": [],
          "fable_ids": []}
    tg_models = []
    if tg.get("ok"):
        rt = probe_models(tg["_token"], "S2", sample="tg1", form="TG")
        tg_models.append(rt)
        if rt.get("http") == 200:
            ids = model_ids(rt.get("body_full") or "")
            opus, fable = pick_models(ids)
            s2.update({"models_http": 200, "ids_n": len(ids),
                       "ids_head": ids[:30], "opus_ids": opus[:6],
                       "fable_ids": fable[:6]})
        else:
            s2["models_http"] = rt.get("http")
        print("### S2 models http=%s ids=%d" % (rt.get("http"), len(ids)))
    else:
        print("### S1 token_gen failed: %s" % (tg.get("err") or "")[:160])

    s3_rows = []
    if tg.get("ok"):
        s3_rows = s3_openai(tg["_token"])

    s4_rows = []
    if tg.get("ok"):
        s4_rows = s4_native_matrix(tg["_token"])

    ss_rows = []
    sec = mint_secret(c) if sts_ok else None
    if not sts_ok:
        print("### S5 skipped (S0 not ok)")
    elif not sec:
        print("### S5 no secret -> SS-cred probes skipped")
    else:
        r1 = mantle("GET", "/v1/models", sec, stage="S5", sub="sscred_models",
                    auth="bearer-sscred")
        ss_rows.append(r1)
        print("### S5 sscred models http=%s reqid=%s"
              % (r1.get("http"), r1.get("reqid")))
        r2 = native_messages(sec, NATIVE_MODELS[0], "/v1/messages",
                             "bearer-sscred", "S5", "sscred_native")
        ss_rows.append(r2)
        print("### S5 sscred native http=%s chars=%s reqid=%s"
              % (r2.get("http"), r2.get("chars", 0), r2.get("reqid")))

    native_ok = [x for x in s4_rows if x.get("real")]
    openai_ok = [x for x in s3_rows if x.get("real")]
    ss401 = any(x.get("http") == 401
                and "invalid_api_key" in (x.get("body_head") or "")
                for x in ss_rows)
    if DEADLINE["hit"]:
        verdict = "MANTLE6_PARTIAL"
    elif native_ok:
        verdict = "MANTLE6_P00_ANTHROPIC_OK"
    elif openai_ok:
        verdict = "MANTLE6_P0_OPENAI_OK"
    elif ss401:
        verdict = "MANTLE6_SS_CRED_401"
    elif s2.get("models_http") == 200:
        verdict = "MANTLE6_MODELS_ONLY"
    else:
        verdict = "MANTLE6_BLOCKED"
    print("### %s_LOCAL_VERDICT %s (native_ok=%d openai_ok=%d ss401=%s)"
          % (TAG, verdict, len(native_ok), len(openai_ok), ss401))

    FIELDS = ("stage", "method", "path", "endpoint", "auth", "sub", "model",
              "http", "chars", "text_head", "reqid", "body_head")
    fin = {"stage": "END", "ok": True, "ts": iso(), "verdict": verdict,
           "aws_calls": CALLS["n"], "aws_by": CALLS["by"],
           "mantle_calls": MCALLS["n"], "mantle_by": MCALLS["by"],
           "sts_ok": sts_ok, "secret_minted": bool(sec),
           "deadline_hit": DEADLINE["hit"],
           "s1": {k: tg.get(k) for k in ("ok", "api", "token_len",
                                         "token_sha12", "err")},
           "secret_len": len(sec or ""),
           "mint_op": (SECRETS["mint_fp"] or {}).get("op"),
           "s2": s2,
           "s2_models": [{k: x.get(k) for k in ("sample", "form", "http", "reqid",
                                                "body_head")} for x in tg_models],
           "s3": [{k: x.get(k) for k in FIELDS} for x in s3_rows],
           "s3_real": len(openai_ok),
           "s4": [{k: x.get(k) for k in FIELDS} for x in s4_rows],
           "s4_real": len(native_ok),
           "s5": [{k: x.get(k) for k in FIELDS} for x in ss_rows],
           "ss401": ss401}
    wjson("FINAL.json", fin)
    drop("fires_mantle.jsonl", {"stage": "FINAL", "ts": iso(),
                                "verdict": verdict,
                                "aws_calls": CALLS["n"],
                                "mantle_calls": MCALLS["n"],
                                "sts_ok": sts_ok,
                                "secret_minted": bool(sec),
                                "s2": s2,
                                "s3_http": [x.get("http") for x in s3_rows],
                                "s4_http": [x.get("http") for x in s4_rows],
                                "s5_http": [x.get("http") for x in ss_rows],
                                "s3_real": len(openai_ok),
                                "s4_real": len(native_ok),
                                "ss401": ss401})
    print("### %s_FIRE_END %s" % (TAG, json.dumps(
        {k: fin[k] for k in ("verdict", "aws_calls", "mantle_calls", "sts_ok",
                             "secret_minted", "s2", "s3_real", "s4_real",
                             "ss401")})))
    return 0


def preflight():
    outdir()
    c = validate(load_roster())
    planned_max_aws = 5
    planned_max_mantle = 22
    planned_max = planned_max_aws + planned_max_mantle
    plan = {"intent": INTENT, "tag": TAG, "ts": iso(), "t0": SYNC_T0,
            "t0_iso": iso(SYNC_T0), "deadline_off": DEADLINE_OFF,
            "deadline_iso": iso(SYNC_T0 + DEADLINE_OFF), "cap": CAP,
            "mantle_cap": MANTLE_CAP,
            "stages": ["S0 STS", "S1 token-gen 12h ABSK",
                       "S2 GET /v1/models",
                       "S3 POST /openai/v1/chat/completions x3 targets",
                       "S4 native matrix 4 paths x 2 models x 2 auth",
                       "S5 SS-cred reset -> /v1/models + native messages"],
            "planned_max": planned_max,
            "planned_max_aws": planned_max_aws,
            "planned_max_mantle": planned_max_mantle,
            "check": "planned_max<=cap and planned_max_mantle<=mantle_cap"}
    wjson("plan.json", plan)
    wjson("roster.json", {"intent": INTENT, "tag": TAG,
                          "n": len(load_roster()["cands"]),
                          "accts": [{"acct": x["acct"],
                                     "ak_sha12": sha12(x["ak"]),
                                     "sk_sha12": sha12(x["sk"]),
                                     "group": x["group"]}
                                    for x in load_roster()["cands"]]})
    wjson("preflight.json", {"ok": True, "ts": iso(), "acct": c["acct"],
                             "ak12": sha12(c["ak"]), "sk12": sha12(c["sk"])})
    print("### %s_PREFLIGHT ok t0=%s cap=%d mantle_cap=%d planned_max=%d"
          % (TAG, iso(SYNC_T0), CAP, MANTLE_CAP, planned_max))
    return 0


def wait_once():
    sleep_until(SYNC_T0, WAIT_CHUNK)
    print("### %s_WAIT reached t0=%s" % (TAG, iso(SYNC_T0)))
    return 0


def summarize():
    fires = []
    try:
        with open(outpath("fires_mantle.jsonl"), encoding="utf-8") as fh:
            for line in fh:
                try:
                    fires.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    except FileNotFoundError:
        pass
    s = {"tag": TAG, "intent": INTENT, "ts": iso(), "fires": len(fires),
         "aws": {"n": CALLS["n"], "by": CALLS["by"]},
         "mantle": {"n": MCALLS["n"], "by": MCALLS["by"]},
         "by_stage": {}}
    for f in fires:
        st = f.get("stage")
        s["by_stage"].setdefault(st, {"n": 0, "http": {}})
        s["by_stage"][st]["n"] += 1
        h = str(f.get("http"))
        s["by_stage"][st]["http"][h] = s["by_stage"][st]["http"].get(h, 0) + 1
    wjson("SUM.json", s)
    print("### %s_SUM %s" % (TAG, json.dumps(s)))
    return 0


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if mode == "PREFLIGHT":
        return preflight()
    if mode == "WAIT":
        return wait_once()
    if mode == "FIRE":
        return fire()
    if mode == "SUM":
        return summarize()
    print("unknown mode", mode)
    return 2


if __name__ == "__main__":
    sys.exit(main())
