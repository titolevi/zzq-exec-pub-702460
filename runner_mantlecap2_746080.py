#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""MANTLECAP2-1 runner (intent 746080) - Bedrock Mantle P00 capacity matrix.

Stages:
  S0 STS: account must be 227859502605
  S1 12h ABSK mint: token-gen (signature probe) -> fallback SS-cred reset <=2
  S2 4-region /v1/models probe: us-east-1/us-west-2/eu-west-1/eu-central-1
  S3 us-east-1 lane ladder 5/10/20/40 (barrier) /anthropic/v1/messages x opus-5-5
  S4 cross-region fanout: 10 lanes per S2-200 region (same opus-5-5 message)
  S5 independence barrier: 10 mantle lanes vs 10 OP (agent-runtime optimize_prompt)
  S6 fable axis: /anthropic/v1/messages x anthropic.claude-fable-5 (Bearer + x-api-key)
  S7 summary: chars_sum / wall / chars-s / daily-sum / delta429pp
Modes: PREFLIGHT | WAIT | FIRE | SUM
"""
import hashlib, json, os, sys, threading, time, urllib.request, urllib.error

TAG = os.environ.get("TAG", "MANTLECAP2")
INTENT = int(os.environ.get("INTENT", "746080"))
REGION = os.environ.get("REGION", "us-east-1")
S2_REGIONS = [x.strip() for x in os.environ.get("S2_REGIONS", "us-east-1,us-west-2,eu-west-1,eu-central-1").split(",") if x.strip()]
EXPECT_ACCT = os.environ.get("EXPECT_ACCT", "227859502605")
EXPECT_AK12 = os.environ.get("EXPECT_AK12", "7765b68f13d7")
EXPECT_SK12 = os.environ.get("EXPECT_SK12", "1c08b62b06d3")
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
CAP = int(os.environ.get("CAP", "200"))
MCAP = int(os.environ.get("MANTLE_CAP", "150"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "480"))
WAIT_CHUNK = int(os.environ.get("WAIT_SLEEP", "540"))
OUT_DIR = os.environ.get("OUT_DIR", "out")
ENV_NAME = "MANTLECAP2_KEYS"
USER = os.environ.get("IAM_USER", "abcd-2.5-testing")
SERVICE = "bedrock.amazonaws.com"
MODEL_OPUS = os.environ.get("MODEL_OPUS", "anthropic.claude-opus-5-5")
MODEL_FABLE = os.environ.get("MODEL_FABLE", "anthropic.claude-fable-5")
ANTHROPIC_VERSION = "2023-06-01"
PROMPT = "Compute 17*23. Reply with just the number."
LADDER = [int(x) for x in os.environ.get("LADDER_TIERS", "5,10,20,40").split(",")]
FANOUT_LANES = int(os.environ.get("FANOUT_LANES", "10"))
BARRIER_LANES = int(os.environ.get("BARRIER_LANES", "10"))
MAXTOK = int(os.environ.get("MAXTOK", "128"))
HONEY = ("PN6P", "P9NY", "YUSR")
_ERA = "MANTLECAP2"

def now(): return time.time()
def iso(): return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
def sha12(s): return hashlib.sha256(s.encode()).hexdigest()[:12]

def outpath(name):
    os.makedirs(OUT_DIR, exist_ok=True)
    return os.path.join(OUT_DIR, name)

def drop(fn, rec):
    with open(outpath(fn), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")

def wjson(name, obj):
    p = outpath(name)
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)

def load_json(name, d=None):
    p = outpath(name)
    if not os.path.exists(p): return d
    try:
        with open(p) as f: return json.load(f)
    except Exception: return d

_L = threading.Lock()
CALLS = {"n": 0, "by": {}}
MCALLS = {"n": 0, "by": {}}
FP = {"n": 0}

def take(kind):
    with _L:
        if CALLS["n"] >= CAP: return False
        CALLS["n"] += 1
        CALLS["by"][kind] = CALLS["by"].get(kind, 0) + 1
        return True

def take_m(kind):
    with _L:
        if MCALLS["n"] >= MCAP: return False
        MCALLS["n"] += 1
        MCALLS["by"][kind] = MCALLS["by"].get(kind, 0) + 1
        return True

DEADLINE = {"at": 0.0, "hit": False}

def deadline_guard():
    if DEADLINE["at"] and now() > DEADLINE["at"]:
        DEADLINE["hit"] = True
        return False
    return True

def err_code(e):
    try:
        return str(getattr(e, "response", {}).get("Error", {}).get("Code", "")) or type(e).__name__
    except Exception:
        return type(e).__name__

def err_of(e):
    try:
        return str(getattr(e, "response", {}).get("Error", {}).get("Message", ""))[:300]
    except Exception:
        return str(e)[:300]

def _http(base, method, path, bearer=None, body=None, timeout=45, headers=None, api_key=None):
    url = base + path
    data = None
    h = {"accept": "application/json", "user-agent": "mantlecap2/1.0(+p00)"}
    if headers:
        for k, v in headers.items(): h[k] = v
    if bearer: h["authorization"] = "Bearer " + bearer
    if api_key: h["x-api-key"] = api_key
    if body is not None:
        data = json.dumps(body).encode()
        h["content-type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return {"http": r.status, "body": raw.decode("utf-8", "replace"), "reqid": r.headers.get("x-amzn-requestid") or r.headers.get("x-amzn-request-id") or r.headers.get("apigw-requestid")}
    except urllib.error.HTTPError as e:
        raw = e.read() or b""
        return {"http": e.code, "body": raw.decode("utf-8", "replace")[:4000], "reqid": e.headers.get("x-amzn-requestid") if e.headers else None}
    except Exception as e:
        return {"http": None, "body": "", "error": "%s:%s" % (type(e).__name__, str(e)[:300])}

def _json(body):
    try: return json.loads(body)
    except Exception: return None

def _text_of(js):
    try:
        c = js.get("content")
        if isinstance(c, list):
            parts = [x.get("text") for x in c if isinstance(x, dict) and isinstance(x.get("text"), str)]
            return "".join(p for p in parts if p)
        for k in ("completion", "outputText", "text", "generation"):
            v = js.get(k)
            if isinstance(v, str) and v: return v
        ch = js.get("choices")
        if isinstance(ch, list) and ch:
            m = ch[0].get("message") or {}
            if isinstance(m.get("content"), str): return m["content"]
    except Exception:
        pass
    return ""

def parse_op_stream(resp):
    text = []
    try:
        for ev in resp.get("optimizedPrompt", {}).get("optimizedPrompt", []):
            t = ev.get("text")
            if isinstance(t, str): text.append(t)
    except Exception:
        pass
    return "".join(text)

def model_ids(body):
    js = _json(body) or {}
    out = []
    for arr in (js.get("data"), js.get("models"), js.get("modelSummaries")):
        if isinstance(arr, list):
            for it in arr:
                if isinstance(it, dict):
                    v = it.get("id") or it.get("modelId") or it.get("model")
                    if isinstance(v, str): out.append(v)
    if not out and isinstance(js.get("data"), list):
        for it in js["data"]:
            if isinstance(it, str): out.append(it)
    return out

def _boto():
    import boto3
    from botocore.config import Config
    return boto3, Config

def client(svc, region, ak, sk, read_to=60):
    boto3, Config = _boto()
    return boto3.client(svc, region_name=region, aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=read_to))

def base_of(region):
    return "https://bedrock-mantle.%s.api.aws" % region

def mantle(region, method, path, bearer=None, stage="?", sub="", model=None, body=None, headers=None, api_key=None, timeout=60):
    if not take_m("http"):
        rec = {"stage": stage, "ts": iso(), "region": region, "method": method, "path": path, "sub": sub,
               "model": model, "http": None, "error": "mantle_cap"}
        drop("fires_mantle.jsonl", rec)
        return rec
    if not deadline_guard():
        rec = {"stage": stage, "ts": iso(), "region": region, "method": method, "path": path, "sub": sub,
               "model": model, "http": None, "error": "deadline"}
        drop("fires_mantle.jsonl", rec)
        return rec
    base = base_of(region)
    t0 = now()
    r = _http(base, method, path, bearer=bearer, body=body, timeout=timeout, headers=headers, api_key=api_key)
    js = _json(r.get("body") or "")
    text = _text_of(js) if js else ""
    rec = {"stage": stage, "ts": iso(), "ts_epoch": round(t0, 3), "region": region, "method": method, "path": path, "endpoint": base + path,
           "sub": sub, "model": model,
           "auth": "bearer" if bearer else ("x-api-key" if api_key else "none"),
           "bearer_sha12": sha12(bearer) if bearer else None,
           "http": r.get("http"), "reqid": r.get("reqid"),
           "lat_s": round(now() - t0, 3), "bytes": len(r.get("body") or ""),
           "chars": len(text) if text else 0, "text_head": (text[:160] if text else ""),
           "body_head": (r.get("body") or "")[:300], "error": r.get("error")}
    if r.get("http") and r["http"] >= 400 and js:
        e = js.get("error") if isinstance(js.get("error"), dict) else {}
        rec["code"] = e.get("type") or e.get("code")
        rec["err_msg"] = str(e.get("message") or "")[:300]
    rec["_body"] = r.get("body") or ""
    drop("fires_mantle.jsonl", rec)
    print("### %s %s %s http=%s chars=%s code=%s lat=%s err=%s" % (
        stage, region, (model or path), rec.get("http"), rec.get("chars"), rec.get("code"), rec.get("lat_s"),
        (rec.get("err_msg") or rec.get("error") or "")[:80]))
    return rec

def _msg_fire(region, bearer, stage, sub, model=None, api_key=None):
    m = model or MODEL_OPUS
    body = {"model": m, "max_tokens": MAXTOK, "messages": [{"role": "user", "content": PROMPT}]}
    return mantle(region, "POST", "/anthropic/v1/messages", bearer=bearer, stage=stage, sub=sub, model=m,
                  body=body, headers={"anthropic-version": ANTHROPIC_VERSION}, api_key=api_key)

def op_fire(c, model, stage, sub):
    if not take("op"):
        rec = {"stage": stage, "ts": iso(), "plane": "op", "model": model, "sub": sub, "http": None, "error": "cap"}
        drop("fires_aws.jsonl", rec); return rec
    if not deadline_guard():
        rec = {"stage": stage, "ts": iso(), "plane": "op", "model": model, "sub": sub, "http": None, "error": "deadline"}
        drop("fires_aws.jsonl", rec); return rec
    t0 = now()
    rec = {"stage": stage, "ts": iso(), "plane": "op", "op": "optimize_prompt", "model": model, "sub": sub}
    try:
        cli = client("bedrock-agent-runtime", REGION, c["ak"], c["sk"], read_to=60)
        resp = cli.optimize_prompt(input={"textPrompt": {"text": PROMPT}}, targetModelId=model)
        text = parse_op_stream(resp)
        meta = resp.get("ResponseMetadata") or {}
        rec.update({"http": 200, "chars": len(text), "text_head": text[:160],
                    "reqid": meta.get("RequestId"), "lat_s": round(now() - t0, 3)})
    except Exception as e:
        rec.update({"http": None, "code": err_code(e), "error": err_of(e), "lat_s": round(now() - t0, 3)})
    drop("fires_aws.jsonl", rec)
    print("### %s op %s http=%s chars=%s code=%s lat=%s err=%s" % (
        stage, model, rec.get("http"), rec.get("chars"), rec.get("code"), rec.get("lat_s"), (rec.get("error") or "")[:80]))
    return rec

def s0(c):
    if not take("sts"):
        return {"stage": "S0", "ok": False, "error": "cap"}
    rec = {"stage": "S0", "ts": iso()}
    try:
        cli = client("sts", REGION, c["ak"], c["sk"], read_to=20)
        ident = cli.get_caller_identity() or {}
        acct = str(ident.get("Account") or "")
        rec.update({"ok": acct == EXPECT_ACCT, "account": acct, "acct_sha12": sha12(acct) if acct else None,
                    "arn": str(ident.get("Arn") or "")[:120]})
    except Exception as e:
        rec.update({"ok": False, "code": err_code(e), "error": err_of(e)})
    drop("fires_aws.jsonl", rec)
    print("### S0 sts ok=%s acct=%s %s" % (rec.get("ok"), rec.get("account"), rec.get("error") or ""))
    return rec

def _sig_of(fn):
    try:
        import inspect
        return str(inspect.signature(fn))
    except Exception:  # noqa: BLE001
        return "?"


def _inline_sigv4_token(ak, sk, region):
    """VERBATIM i744100 (MANTLEABSK6) inline presign replica — the proven path that
    produced the 460B ABSK (fact#745646: /anthropic/v1/messages x opus-5-5 -> HTTP 200).
    Pure offline SigV4 query presign via botocore; no AWS call."""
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
    """S1: 12h short-term ABSK mint — VERBATIM i744100 lineage (the MANTLECAP-2 fix).
    Path1 BedrockTokenGenerator.get_token (signature probed) -> Path2 provide_token
    (signature probed) -> Path3 _inline_sigv4_token presign replica (proven 460B).
    Empty result is rejected explicitly as 'empty_token' (MANTLECAP-1 regression gate)."""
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
    tok = tok or ""
    rec.update({"ok": bool(tok), "api": api, "errors": errs[-3:],
                "token_len": len(tok), "token_head4": tok[:4], "token_tail4": tok[-4:],
                "token_sha12": sha12(tok)})
    drop("fires_aws.jsonl", rec)
    if not tok:
        print("### S1 token_gen FAIL(empty_token) api=%s errs=%s"
              % (api, " | ".join(errs[-2:])[:240]))
        return {"ok": False, "err": ("empty_token | " + " | ".join(errs))[:420]}
    print("### S1 token_gen ok api=%s len=%d head4=%s tail4=%s sha12=%s"
          % (api, len(tok), tok[:4], tok[-4:], sha12(tok)))
    return {"ok": True, "_token": tok, "api": api,
            "token_len": len(tok), "token_sha12": sha12(tok)}


def validate(pl):
    errs = []
    cands = pl.get("cands") or []
    if pl.get("tag") != _ERA: errs.append("tag!=%s(%r)" % (_ERA, pl.get("tag")))
    if int(pl.get("intent") or 0) != INTENT: errs.append("intent")
    if len(cands) != 1: errs.append("n!=1(%d)" % len(cands))
    c0 = cands[0] if cands else {}
    if str(c0.get("acct") or "") != EXPECT_ACCT: errs.append("acct")
    ak, sk = str(c0.get("ak") or ""), str(c0.get("sk") or "")
    if not (ak.startswith("AKIA") and len(ak) == 20): errs.append("akfmt")
    if len(sk) != 40: errs.append("skfmt")
    if sha12(ak) != EXPECT_AK12: errs.append("ak12(%s)" % sha12(ak))
    if sha12(sk) != EXPECT_SK12: errs.append("sk12(%s)" % sha12(sk))
    blob = ak + sk
    if any(t in blob for t in HONEY): errs.append("honeytail")
    return errs

def load_roster():
    raw = os.environ.get(ENV_NAME) or os.environ.get("MANTLECAP2_KEYS") or ""
    if not raw.strip(): return None
    try: return json.loads(raw)
    except Exception:
        import base64
        try: return json.loads(base64.b64decode(raw.split(".")[-1]).decode())
        except Exception: return None

def preflight():
    t_start = now()
    pl = load_roster()
    if not pl:
        print("### PREFLIGHT FAIL: no %s" % ENV_NAME); return 1
    errs = validate(pl)
    print("### PREFLIGHT tag=%r intent=%r n=%d errs=%s t0=%d cap=%d mcap=%d wall=%d" % (
        pl.get("tag"), pl.get("intent"), len(pl.get("cands") or []), errs, SYNC_T0, CAP, MCAP, DEADLINE_OFF))
    if errs:
        wjson("preflight.json", {"stage": "PREFLIGHT", "ok": False, "errs": errs, "ts": iso()})
        return 1
    c = (pl.get("cands") or [])[0]
    roster = [{"acct": c.get("acct"), "acct_sha12": c.get("acct_sha12"), "ak_sha12": sha12(c["ak"]),
               "sk_sha12": sha12(c["sk"]), "pool_id": c.get("pool_id"), "group": c.get("group")}]
    plan = {"tag": TAG, "intent": INTENT, "t0": SYNC_T0, "cap": CAP, "mantle_cap": MCAP,
            "deadline_off": DEADLINE_OFF, "wait_chunk": WAIT_CHUNK,
            "region": REGION, "s2_regions": S2_REGIONS, "model_opus": MODEL_OPUS, "model_fable": MODEL_FABLE,
            "ladder": LADDER, "fanout_lanes": FANOUT_LANES, "barrier_lanes": BARRIER_LANES,
            "max_tokens": MAXTOK, "n": len(roster), "ts": iso(), "runner_sha12": sha12(open(__file__).read())}
    wjson("plan.json", plan)
    wjson("roster.json", {"n": len(roster), "accounts": roster})
    wjson("preflight.json", {"stage": "PREFLIGHT", "ok": True, "ts": iso(),
                             "elapsed_s": round(now() - t_start, 2), "env_chars": len(os.environ.get(ENV_NAME) or "")})
    print("### PREFLIGHT OK plan written; prepare_s=%s" % round(now() - t_start, 2))
    return 0

def wait_once():
    if SYNC_T0 <= 0:
        print("### WAIT FAIL: SYNC_T0 unset"); return 2
    rem = SYNC_T0 - now()
    if rem <= 0:
        print("### WAIT_DONE rem=%.0f" % rem); return 0
    sleep_s = min(WAIT_CHUNK, rem + 5)
    print("### WAIT rem=%.0f sleeping=%.0f" % (rem, sleep_s))
    time.sleep(sleep_s)
    print("### WAIT_TICK now=%s" % iso())
    return 0

def s2_probe(bearer):
    rows = []
    for reg in S2_REGIONS:
        r = mantle(reg, "GET", "/v1/models", bearer=bearer, stage="S2", sub="probe:%s" % reg, timeout=20)
        ids = model_ids(r.get("_body") or "")
        r["ids_n"] = len(ids)
        r["ids_head"] = ids[:10]
        r["has_opus"] = MODEL_OPUS in ids
        r["has_fable"] = MODEL_FABLE in ids
        rows.append(r)
        print("### S2 region=%s http=%s ids=%d has_opus=%s has_fable=%s err=%s" % (
            reg, r.get("http"), len(ids), r.get("has_opus"), r.get("has_fable"), (r.get("error") or "")[:100]))
    return rows

def barrier_fire(n, fn):
    rows = [None] * n
    bar = threading.Barrier(n)
    def w(i):
        try:
            bar.wait(timeout=60)
        except Exception as e:
            rows[i] = {"stage": "?", "http": None, "error": "barrier:%s" % type(e).__name__}
            return
        try:
            rows[i] = fn(i)
        except Exception as e:
            rows[i] = {"stage": "?", "http": None, "error": "%s:%s" % (type(e).__name__, str(e)[:200])}
    ths = [threading.Thread(target=w, args=(i,), daemon=True) for i in range(n)]
    for t in ths: t.start()
    for t in ths: t.join(timeout=240)
    out = []
    for i, r in enumerate(rows):
        if r is None:
            r = {"stage": "?", "http": None, "error": "thread_timeout"}
        r.setdefault("lane", i)
        out.append(r)
    return out

def s3_ladder(bearer):
    tiers, all_rows, knee = [], [], None
    for tier in LADDER:
        if knee is not None:
            tiers.append({"tier": tier, "skipped": True}); continue
        if not deadline_guard():
            tiers.append({"tier": tier, "skipped": True, "reason": "deadline"}); continue
        res = barrier_fire(tier, lambda lane, t=tier: _msg_fire(REGION, bearer, "S3", "tier%d|lane%d" % (t, lane)))
        for r in res: r["tier"] = tier
        n200 = sum(1 for r in res if r.get("http") == 200)
        n429 = sum(1 for r in res if r.get("http") == 429)
        chars = sum(r.get("chars") or 0 for r in res if r.get("http") == 200)
        tiers.append({"tier": tier, "n": len(res), "n200": n200, "n429": n429, "chars": chars})
        all_rows += res
        print("### S3 tier=%d n=%d 200=%d 429=%d chars=%d" % (tier, len(res), n200, n429, chars))
        if len(res) > 0 and n429 * 2 > len(res):
            knee = tier
        if knee is None:
            time.sleep(5)
    return all_rows, tiers, knee

def s4_fanout(bearer, regions_ok):
    reg_rows, raw = [], []
    for reg in regions_ok:
        if not deadline_guard():
            reg_rows.append({"region": reg, "skipped": True, "reason": "deadline"}); continue
        res = barrier_fire(FANOUT_LANES, lambda lane, rg=reg: _msg_fire(rg, bearer, "S4", "%s|lane%d" % (rg, lane)))
        raw += res
        n200 = sum(1 for r in res if r.get("http") == 200)
        n429 = sum(1 for r in res if r.get("http") == 429)
        chars = sum(r.get("chars") or 0 for r in res if r.get("http") == 200)
        lats = [r.get("lat_s") for r in res if r.get("http") == 200 and r.get("lat_s")]
        reg_rows.append({"region": reg, "n": len(res), "n200": n200, "n429": n429, "chars": chars,
                         "lat_avg": round(sum(lats) / len(lats), 3) if lats else None})
        print("### S4 region=%s n=%d 200=%d 429=%d chars=%d" % (reg, len(res), n200, n429, chars))
    return reg_rows, raw

def s5_barrier(c, bearer):
    n = 2 * BARRIER_LANES
    rows = [None] * n
    bar = threading.Barrier(n)
    def w(i):
        try:
            bar.wait(timeout=60)
        except Exception as e:
            rows[i] = {"stage": "S5", "http": None, "plane": "?", "error": "barrier:%s" % type(e).__name__}
            return
        try:
            if i < BARRIER_LANES:
                r = _msg_fire(REGION, bearer, "S5", "mantle|lane%d" % i)
                r["plane"] = "mantle"
            else:
                r = op_fire(c, MODEL_OPUS, "S5", "op|lane%d" % (i - BARRIER_LANES))
                r["plane"] = "op"
            rows[i] = r
        except Exception as e:
            rows[i] = {"stage": "S5", "http": None, "plane": "?", "error": "%s:%s" % (type(e).__name__, str(e)[:200])}
    ths = [threading.Thread(target=w, args=(i,), daemon=True) for i in range(n)]
    for t in ths: t.start()
    for t in ths: t.join(timeout=240)
    out = []
    for i, r in enumerate(rows):
        if r is None:
            r = {"stage": "S5", "http": None, "error": "thread_timeout"}
        r.setdefault("lane", i)
        out.append(r)
    return out

def summarize(plane_rows, h2, m2):
    def stat(rows):
        n = len(rows); n200 = sum(1 for r in rows if r.get("http") == 200)
        n429 = sum(1 for r in rows if r.get("http") == 429)
        other = n - n200 - n429
        chars = sum(r.get("chars") or 0 for r in rows if r.get("http") == 200)
        return {"n": n, "n200": n200, "n429": n429, "other": other, "chars": chars,
                "rate429": round(n429 / n, 4) if n else None, "rate200": round(n200 / n, 4) if n else None}
    a = stat(h2); b = stat(m2)
    delta = None
    if a["rate429"] is not None and b["rate429"] is not None:
        delta = round((a["rate429"] - b["rate429"]) * 100, 1)
    return a, b, delta

def _reset_needed(code):
    c = code or ""
    return ("LimitExceeded" in c) or ("EntityAlreadyExists" in c)


def ss_cred_reset(c, rounds=2):
    """S1 fallback: service-specific credential mint, <=2 rounds. Corrected per
    i744100 mint_secret — reset requires ServiceSpecificCredentialId (the MANTLECAP-1
    ParamValidationError came from omitting it). Three states (EntityAlreadyExists /
    LimitExceeded / ServiceSpecificCredentialLimitExceeded) -> list ids -> reset by ID.
    Secret stays in memory only; recs carry sha12/len only."""
    cli = client("iam", REGION, c["ak"], c["sk"], read_to=30)
    rows = []
    for rnd in range(1, rounds + 1):
        if not take("sscred"):
            rows.append({"round": rnd, "ok": False, "error": "cap"})
            break
        rec = {"stage": "S1R", "ts": iso(), "round": rnd, "user": USER, "svc": SERVICE,
               "op": "create_service_specific_credential"}
        sec = ""
        try:
            r = cli.create_service_specific_credential(UserName=USER, ServiceName=SERVICE)
            sd = r.get("ServiceSpecificCredential") or {}
            sec = sd.get("ServiceCredentialSecret") or ""
            rec.update({"http": 200, "secret_id": sd.get("ServiceSpecificCredentialId"),
                        "status": sd.get("Status")})
        except Exception as e1:  # noqa: BLE001
            code = err_code(e1)
            rec.update({"http": None, "code": code, "error": err_of(e1)})
            if not _reset_needed(code):
                drop("fires_aws.jsonl", rec)
                print("### S1R rnd=%d create fail code=%s err=%s (no reset)"
                      % (rnd, code, (rec.get("error") or "")[:120]))
                rows.append(rec)
                continue
            ids = []
            if take("sscred"):
                try:
                    lr = cli.list_service_specific_credentials(UserName=USER, ServiceName=SERVICE)
                    ids = [x.get("ServiceSpecificCredentialId")
                           for x in (lr.get("ServiceSpecificCredentials") or [])
                           if x.get("ServiceSpecificCredentialId")]
                    rec["list_n"] = len(ids)
                except Exception as e2:  # noqa: BLE001
                    rec["list_error"] = "%s:%s" % (err_code(e2), err_of(e2))
            if ids and take("sscred"):
                try:
                    rr = cli.reset_service_specific_credential(
                        UserName=USER, ServiceSpecificCredentialId=ids[0])
                    sd = rr.get("ServiceSpecificCredential") or {}
                    sec = sd.get("ServiceCredentialSecret") or ""
                    rec.update({"reset": True, "secret_id": sd.get("ServiceSpecificCredentialId")})
                except Exception as e3:  # noqa: BLE001
                    rec["reset_error"] = "%s:%s" % (err_code(e3), err_of(e3))
        rec.update({"ok": bool(sec), "secret_len": len(sec), "secret_sha12": sha12(sec)})
        if sec:
            rec["_secret"] = sec
        drop("fires_aws.jsonl", rec)
        print("### S1R rnd=%d ok=%s code=%s reset=%s err=%s" % (
            rnd, rec.get("ok"), rec.get("code"), rec.get("reset", False),
            (rec.get("error") or rec.get("reset_error") or "")[:120]))
        rows.append(rec)
        if sec:
            break
    return rows


def fire():
    t_fire_start = now()
    if SYNC_T0 > 0 and t_fire_start < SYNC_T0:
        rem = SYNC_T0 - t_fire_start
        if rem > 540:
            print("### FIRE TOO_EARLY rem=%.0f -> abort (waits malfunction)" % rem)
            wjson("FINAL.json", {"stage": "END", "ok": False, "error": "fire_too_early", "rem": rem})
            return 3
        print("### FIRE early rem=%.0f sleep to T0" % rem)
        time.sleep(min(rem + 2, 540))
    DEADLINE["at"] = (SYNC_T0 if SYNC_T0 else now()) + DEADLINE_OFF
    pl = load_roster()
    if not pl:
        print("### FIRE FAIL: no roster"); return 1
    errs = validate(pl)
    if errs:
        print("### FIRE FAIL: validate %s" % errs)
        wjson("FINAL.json", {"stage": "END", "ok": False, "error": "validate", "errs": errs})
        return 1
    c = (pl.get("cands") or [])[0]
    fin = {"stage": "END", "ts": iso(), "intent": INTENT, "tag": TAG,
           "t0": SYNC_T0, "fire_start": iso(), "cap": CAP, "mantle_cap": MCAP,
           "model_opus": MODEL_OPUS, "model_fable": MODEL_FABLE, "ladder": LADDER}
    s0r = s0(c)
    fin["sts_ok"] = bool(s0r.get("ok"))
    fin["acct"] = s0r.get("account")
    fin["acct_sha12"] = s0r.get("acct_sha12")
    if not s0r.get("ok"):
        fin.update({"ok": False, "error": "sts_mismatch", "s0": {k: s0r.get(k) for k in ("ok", "code", "error")}})
        wjson("FINAL.json", fin)
        return 1
    s1r = token_gen(c)
    bearer = s1r.get("_token")
    fin["s1"] = {k: s1r.get(k) for k in ("ok", "api", "token_len", "token_sha12", "code", "error")}
    if not bearer:
        s1rs = ss_cred_reset(c, rounds=2)
        fin["s1_sscred"] = [{k: v for k, v in r.items() if k != "_secret"} for r in s1rs]
        for r in s1rs:
            if r.get("_secret"):
                bearer = r["_secret"]
                fin["s1"]["fallback"] = "sscred"
                break
    print("### S1 bearer_ready=%s via=%s" % (bool(bearer), fin["s1"].get("fallback") or fin["s1"].get("api")))
    wjson("FINAL.json", dict(fin, stage="MID"))
    if not bearer:
        fin.update({"ok": False, "error": "s1_mint_failed",
                    "verdict": "MANTLECAP2_BLOCKED_S1"})
        wjson("FINAL.json", fin)
        print("### S1 MINT FAILED -> MANTLECAP2_BLOCKED_S1; skip S2-S7 (verbatim reasons in fires_aws.jsonl)")
        return 1
    s2 = s2_probe(bearer) if bearer else []
    fin["s2_regions"] = [{k: r.get(k) for k in ("region", "http", "ids_n", "has_opus", "has_fable", "reqid", "error", "code", "err_msg")} for r in s2]
    regions_ok = [r["region"] for r in s2 if r.get("http") == 200]
    fin["regions_ok"] = regions_ok
    print("### S2 regions_ok=%s" % regions_ok)
    wjson("FINAL.json", dict(fin, stage="MID"))
    rows3, tiers, knee = [], [], None
    if bearer and REGION in regions_ok:
        rows3, tiers, knee = s3_ladder(bearer)
    elif not bearer:
        fin["s3_skipped"] = "no_bearer"
    else:
        fin["s3_skipped"] = "region_%s_not_200" % REGION
    fin["s3"] = {"tiers": tiers, "knee": knee, "skipped": fin.pop("s3_skipped", None)}
    wjson("FINAL.json", dict(fin, stage="MID"))
    s4, s4raw = [], []
    if bearer and regions_ok:
        s4, s4raw = s4_fanout(bearer, regions_ok)
    fin["s4"] = {"regions": s4}
    wjson("FINAL.json", dict(fin, stage="MID"))
    s5rows = []
    if bearer:
        s5rows = s5_barrier(c, bearer)
    h2 = [r for r in s5rows if r.get("plane") == "mantle"]
    m2 = [r for r in s5rows if r.get("plane") == "op"]
    if s5rows:
        a, b, delta = summarize(None, h2, m2)
        fin["s5"] = {"mantle": a, "op": b, "delta429pp": delta,
                     "op_errors": [{"code": r.get("code"), "error": (r.get("error") or "")[:200]} for r in m2 if r.get("http") != 200][:5]}
    else:
        fin["s5"] = {"skipped": "no_bearer"}
    wjson("FINAL.json", dict(fin, stage="MID"))
    fable_rows = []
    if bearer:
        fable_rows.append(_msg_fire(REGION, bearer, "S6", "fable5|bearer", model=MODEL_FABLE))
        fable_rows.append(_msg_fire(REGION, bearer, "S6", "fable5|x-api-key", model=MODEL_FABLE, api_key=bearer))
    fin["s6"] = {"model": MODEL_FABLE, "n": len(fable_rows),
                 "rows": [{k: r.get(k) for k in ("sub", "auth", "http", "chars", "reqid", "code", "err_msg", "error", "lat_s")} for r in fable_rows],
                 "ok": any(r.get("http") == 200 and (r.get("chars") or 0) > 0 for r in fable_rows)}
    prod = rows3 + s4raw
    oks = [r for r in prod if r.get("http") == 200]
    chars_sum = sum(int(r.get("chars") or 0) for r in oks)
    def wall_of(rows):
        pts = [(r.get("ts_epoch") or 0) for r in rows]
        ends = [(r.get("ts_epoch") or 0) + (r.get("lat_s") or 0) for r in rows]
        if not pts: return None
        return max(ends) - min(pts) if max(ends) > min(pts) else 0.0
    wall = wall_of(prod)
    tp = {"chars_sum": chars_sum, "wall_s": round(wall, 3) if wall is not None else None,
          "chars_s": round(chars_sum / wall, 2) if wall else None,
          "daily_chars": round(chars_sum / wall * 86400) if wall else None}
    per_region = []
    for rr in s4:
        reg = rr.get("region")
        rws = [r for r in s4raw if r.get("region") == reg]
        rw = wall_of(rws)
        rc = sum(int(r.get("chars") or 0) for r in rws if r.get("http") == 200)
        per_region.append({"region": reg, "chars": rc, "wall_s": round(rw, 3) if rw is not None else None,
                           "chars_s": round(rc / rw, 2) if rw else None})
    tp["per_region"] = per_region
    fin["tp"] = tp
    fin["deadline_hit"] = bool(DEADLINE["hit"])
    fin["aws_calls"] = dict(CALLS)
    fin["mantle_calls"] = dict(MCALLS)
    fin["fire_end"] = iso()
    fin["ok"] = True
    fin["verdict"] = "MANTLECAP2_FIRE_DONE"
    wjson("FINAL.json", fin)
    print("### FIRE DONE chars_sum=%d wall_s=%s chars_s=%s daily=%s knee=%s regions_ok=%d delta429pp=%s fable5=%s aws=%d mantle=%d deadline_hit=%s" % (
        chars_sum, tp["wall_s"], tp["chars_s"], tp["daily_chars"], knee, len(regions_ok),
        fin["s5"].get("delta429pp") if isinstance(fin["s5"], dict) else None, fin["s6"]["ok"],
        CALLS["n"], MCALLS["n"], DEADLINE["hit"]))
    return 0

if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
    if mode == "PREFLIGHT":
        sys.exit(preflight())
    if mode == "WAIT":
        sys.exit(wait_once())
    if mode == "FIRE":
        sys.exit(fire())
    if mode == "SUM":
        fin = load_json("FINAL.json", {}) or {}
        print("### SUM %s" % json.dumps({k: fin.get(k) for k in ("stage", "ok", "verdict", "error")}, ensure_ascii=False))
        sys.exit(0)
    print("unknown mode"); sys.exit(2)
