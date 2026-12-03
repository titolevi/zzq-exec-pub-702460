#!/usr/bin/env python3
"""GOLDSTACK2 runner (intent 748537): gold 227859502605 IM x OP cross-plane quota test.

Planes:
  im     = bedrock-runtime InvokeModel anthropic.claude-opus-5-5 (client ported from RETFANPROD3 i748155)
  op     = bedrock-agent-runtime OptimizePrompt anthropic.claude-fable-5-2, payload EXACTLY {input,targetModelId}
           (verbatim QUARFLEET i747213 client; payload keys EXACTLY {input,targetModelId})
  mantle = quickcheck only: mint ABSK -> GET /v1/models -> POST /anthropic/v1/messages opus-5-5 x1 (non-fatal)

Stages:
  S0 STS account check
  S1 IM single-shot control (opus-5-5, must be 200 chars>0)
  S1b OP single-shot control (fable-5-2; 403 / 400 Operation-not-allowed => GOLDSTACK2_OP_GATED)
  S2 IM solo 10 lanes x ROUNDS barrier rounds within 60s window
  S3 OP solo 10 lanes x ROUNDS barrier rounds within 60s window
  S4 IM 10 + OP 10 same-barrier rounds within 60s window
  S5 mantle quickcheck (<=3 shots, non-fatal; 07:10Z revoke second sampling)
  S6 FINAL summary

Budget: CAP=80 phase shots (S2 20 + S3 20 + S4 40); CONTROL_MAX=20 (S0/S1/S1b/S5).
Modes: PREFLIGHT WAIT FIRE SUM KEYSTEST STUBPLAN BARRIERTEST CLASSIFYTEST MINTSTUB EVENTS7
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, "/opt/actions-runner/_work/_tool/py")
for _p in ("/opt/actions-runner/_work/_tool/py", "/opt/hostedtoolcache/Python"):
    if os.path.isdir(_p) and _p not in sys.path:
        sys.path.insert(0, _p)

TAG = "GOLDSTACK2"
ENV_NAME = "GOLDSTACK2_KEYS"
INTENT = 748537
ROOT = Path(__file__).resolve().parent
OUT = ROOT / "out"
DUMPS = ROOT / "dumps"
STAGE = {}

REGION = os.environ.get("REGION", "us-east-1").strip()
MODEL_IM = os.environ.get("MODEL_IM", "anthropic.claude-opus-5-5").strip()
MODEL_OP = os.environ.get("MODEL_OP", "anthropic.claude-fable-5-2").strip()
MODEL_MANTLE = os.environ.get("MODEL_MANTLE", "anthropic.claude-opus-5-5").strip()

EXPECT_ACCT = os.environ.get("EXPECT_ACCT", "227859502605").strip()
EXPECT_AK12 = os.environ.get("EXPECT_AK12", "7765b68f13d7").strip().lower()
EXPECT_SK12 = os.environ.get("EXPECT_SK12", "1c08b62b06d3").strip().lower()

CAP = int(os.environ.get("CAP", "80"))
CONTROL_MAX = int(os.environ.get("CONTROL_MAX", "20"))
PHASE_SECS = float(os.environ.get("PHASE_SECS", "60"))
ROUNDS = int(os.environ.get("ROUNDS", "2"))
LANES = int(os.environ.get("LANES", "10"))
IM_MAXTOK = int(os.environ.get("IM_MAXTOK", "200"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "480"))
WAIT_SLEEP = float(os.environ.get("WAIT_SLEEP", "540"))
MANTLE_MAXTOK = 16
MANTLE_VER = "bedrock-2023-05-31"
PROMPT = ("Solve this carefully and show your work: compute 137 * 29, then explain how "
          "to verify the result by casting out nines. End with the single number on its own line.")

USED = {"n": 0}
USED_CTL = {"n": 0}
USED_BY = {}
CTL_BY = {}


def now():
    return time.time()


def iso(t=None):
    return datetime.fromtimestamp(t or now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def drop(name, rec):
    DUMPS.mkdir(exist_ok=True)
    with open(DUMPS / name, "a") as f:
        f.write(json.dumps(rec, default=str) + "\n")


def take(stage):
    if USED["n"] >= CAP:
        return False
    USED["n"] += 1
    USED_BY[stage] = USED_BY.get(stage, 0) + 1
    return True


def ctl_take(stage):
    if USED_CTL["n"] >= CONTROL_MAX:
        return False
    USED_CTL["n"] += 1
    CTL_BY[stage] = CTL_BY.get(stage, 0) + 1
    return True


def classify(e):
    s = str(e)
    if "ThrottlingException" in s or "Too many requests" in s or "429" in s:
        return "429"
    if "AccessDeniedException" in s or "not authorized" in s or "UnauthorizedException" in s:
        return "deny"
    if "ValidationException" in s or "Validation error" in s:
        return "err"
    return "err"


def _error_seen(recs):
    m = {}
    for r in recs:
        k = r.get("cls")
        if k in ("err", "deny", "429", "client"):
            m[k] = m.get(k, 0) + 1
    return m


def read_to(buf):
    out = []
    while True:
        try:
            ch = buf.read(4096)
        except Exception:
            break
        if not ch:
            break
        out.append(ch)
        if sum(len(x) for x in out) > 400000:
            break
    return b"".join(out)


def s0(c):
    import boto3
    rec = {"stage": "S0", "api": "sts:GetCallerIdentity", "ts": iso()}
    if not ctl_take("sts"):
        rec.update({"http": None, "code": "CapExceeded", "error": "control cap reached"})
        drop("fires_s0.json", rec)
        return rec
    try:
        sts = boto3.client("sts", region_name=REGION,
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"])
        ident = sts.get_caller_identity()
        rec.update({"http": 200, "account": str(ident.get("Account")),
                    "arn": str(ident.get("Arn")), "userid": str(ident.get("UserId"))})
    except Exception as e:
        rec.update({"http": None, "code": "exception", "error": str(e)[:300]})
    drop("fires_s0.json", rec)
    return rec


def _inline_sigv4_token(ak, sk):
    """Faithful replica of aws-bedrock-token-generator (SigV4 presigned CallWithBearerToken)."""
    import base64
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials as BCCredentials
    request = AWSRequest(method="POST", url="https://bedrock.amazonaws.com/",
                         headers={"host": "bedrock.amazonaws.com"},
                         params={"Action": "CallWithBearerToken"})
    SigV4QueryAuth(BCCredentials(ak, sk), "bedrock", REGION, expires=43200).add_auth(request)
    presigned_url = request.url.replace("https://", "") + "&Version=1"
    return "bedrock-api-key-" + base64.b64encode(presigned_url.encode()).decode()


def _sdk_token(ak, sk):
    os.environ["AWS_ACCESS_KEY_ID"] = ak
    os.environ["AWS_SECRET_ACCESS_KEY"] = sk
    os.environ["AWS_DEFAULT_REGION"] = REGION
    import aws_bedrock_token_generator as tg
    fn = getattr(tg, "provide_token", None) or getattr(tg, "get_token", None)
    if fn is None:
        raise RuntimeError("no_token_api")
    return fn(REGION)


def token_gen(c):
    rec = {"stage": "S5", "api": "bedrock token", "region": REGION, "ts": iso()}
    tok, api, err = "", "", ""
    try:
        tok = _sdk_token(c["ak"], c["sk"])
        api = "sdk_provide_token"
    except Exception as e:  # noqa: BLE001
        err = "%s: %s" % (type(e).__name__, str(e)[:240])
        try:
            tok = _inline_sigv4_token(c["ak"], c["sk"])
            api = "_inline_sigv4_token"
        except Exception as e2:  # noqa: BLE001
            err += " | inline:%s: %s" % (type(e2).__name__, str(e2)[:240])
    ok = bool(tok) and len(tok) >= 200 and len(tok) <= 800 and tok.startswith("bedrock-api-key-")
    rec.update({"ok": ok, "api": api, "token_len": len(tok or ""),
                "mint_460": len(tok or "") == 460,
                "token_sha12": sha12(tok) if tok else "",
                "token_prefix": (tok or "")[:18], "error": err if not ok else "",
                "_token": tok})
    drop("fires_mantle.jsonl", {k: v for k, v in rec.items() if k != "_token"})
    return rec


def models_probe(tok):
    url = "https://bedrock-mantle.%s.api.aws/v1/models" % REGION
    rec = {"stage": "S5MODELS", "plane": "control", "url": url, "ts": iso()}
    if not ctl_take("S5MODELS"):
        rec.update({"http": None, "code": "CapExceeded", "error": "control cap reached"})
        drop("fires_mantle.jsonl", rec)
        return rec
    try:
        req = urllib.request.Request(url, headers={"Authorization": "Bearer " + tok})
        with urllib.request.urlopen(req, timeout=30) as r:
            raw = r.read().decode("utf-8", "replace")
            rec["http"] = r.status
        ids = []
        try:
            j = json.loads(raw)
            if isinstance(j, dict) and isinstance(j.get("data"), list):
                ids = [d.get("id") for d in j["data"] if isinstance(d, dict) and d.get("id")]
            elif isinstance(j, list):
                ids = [d.get("id") for d in j if isinstance(d, dict) and d.get("id")]
        except Exception:
            pass
        rec.update({"ids_n": len(ids), "sample": ids[:8], "body_head": raw[:400]})
    except Exception as e:
        rec.update({"http": None, "code": "exception", "error": str(e)[:300]})
    drop("fires_mantle.jsonl", rec)
    return rec


def s5_quickcheck(c):
    out = {}
    mint = token_gen(c)
    tok = mint.pop("_token", "")
    out["mint"] = {k: mint.get(k) for k in ("ok", "api", "token_len", "mint_460", "token_sha12",
                                            "token_prefix", "error")}
    if not tok:
        out["error"] = "mint_fail"
        return out
    out["models"] = models_probe(tok)
    rec = mantle_fire("S5MSG", 0, 0, now(), tok, ctl=True)
    out["messages"] = {k: rec.get(k) for k in ("http", "chars", "code", "error", "reqid", "lat")}
    return out


def load_roster():
    blob = os.environ.get(ENV_NAME, "").strip()
    if not blob:
        raise SystemExit("no sealed env " + ENV_NAME)
    data = json.loads(blob)
    t0 = int(data.get("t0") or 0)
    STAGE["T0"] = t0
    cands = data.get("cands") or []
    if len(cands) != 1:
        raise SystemExit("roster invalid: cands=%d (expect 1 gold)" % len(cands))
    cand = cands[0]
    if not cand.get("ak") or not cand.get("sk"):
        raise SystemExit("cand missing ak/sk")
    if sha12(cand["ak"]) != EXPECT_AK12 or sha12(cand["sk"]) != EXPECT_SK12:
        raise SystemExit("cand sha12 mismatch")
    if str(cand.get("acct")) != EXPECT_ACCT:
        raise SystemExit("cand acct != %s" % EXPECT_ACCT)
    out = dict(cand)
    out["ak_sha12"] = sha12(cand["ak"])
    out["sk_sha12"] = sha12(cand["sk"])
    STAGE["ROSTER_LOADED"] = True
    return out


def ensure_out():
    OUT.mkdir(exist_ok=True)
    DUMPS.mkdir(exist_ok=True)


def preflight():
    ensure_out()
    c = load_roster()
    c["ak"] = c["sk"] = ""
    r = {"ok": True, "tag": TAG, "intent": INTENT, "t0": STAGE.get("T0"), "t0_iso": iso(STAGE.get("T0")),
         "region": REGION, "model_im": MODEL_IM, "model_op": MODEL_OP, "model_mantle": MODEL_MANTLE,
         "cap": CAP, "control_max": CONTROL_MAX, "rounds": ROUNDS, "lanes": LANES,
         "phase_secs": PHASE_SECS, "wait_sleep": WAIT_SLEEP, "deadline_off": DEADLINE_OFF,
         "roster_sha12": [{"acct": c.get("acct"), "ak_sha12": c.get("ak_sha12"), "sk_sha12": c.get("sk_sha12")}],
         "ts": iso()}
    (OUT / "preflight.json").write_text(json.dumps(r, indent=1))
    print("GOLDSTACK2_PREFLIGHT_OK t0=%s" % iso(STAGE.get("T0")))
    return 0


def wait_mode():
    import boto3
    ensure_out()
    c = load_roster()
    ak, sk = c["ak"], c["sk"]
    t0 = int(STAGE["T0"])
    dl = t0 + DEADLINE_OFF
    t_start = now()
    while now() < t0 - 20 and now() < t0:
        rem = int(t0 - now())
        print("GOLDSTACK2 WAIT rem=%ss to T0 (%s)" % (rem, t0))
        time.sleep(WAIT_SLEEP)
    st = gated_status(ak, sk, dl)
    (OUT / "preflight_final.json").write_text(json.dumps({"t0": t0, "deadline_hit": st,
                                                          "prev_cap": USED["n"], "prev_cap_ctl": USED_CTL["n"],
                                                          "ts": iso()}, indent=1))
    print("GOLDSTACK2 PREFLIGHT DONE t0=%s deadline_hit=%s" % (iso(t0), st))
    return 0


def gated_status(ak, sk, dl):
    import boto3
    try:
        sts = boto3.client("sts", region_name=REGION,
                           aws_access_key_id=ak, aws_secret_access_key=sk)
        sts.get_caller_identity()
    except Exception as e:
        if "InvalidClientTokenId" in str(e) or "SignatureDoesNotMatch" in str(e):
            return "bad_key"
    return "deadline_hit" if now() < dl else "deadline_missed"


def im_body(prompt):
    # ported verbatim from RETFANPROD3 i748155 IM client shape
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": IM_MAXTOK,
            "messages": [{"role": "user", "content": prompt}]}


def im_fire(stage, lane, rnd, sched, c, ctl=False, rt=None):
    import boto3
    rec = {"stage": stage, "plane": "im", "lane": lane, "rnd": rnd, "model": MODEL_IM,
           "ts": iso(), "scheduled": iso(sched),
           "barrier_spread_ms": int(abs(now() - sched) * 1000)}
    budget_ok = ctl_take(stage) if ctl else take(stage)
    if not budget_ok:
        rec.update({"http": None, "code": "CapExceeded", "error": "cap reached",
                    "barrier_spread_ms": rec["barrier_spread_ms"]})
        drop("fires_aws.jsonl", rec)
        return rec
    try:
        cli = rt or boto3.client("bedrock-runtime", region_name=REGION,
                                 aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"])
        t = now()
        resp = cli.invoke_model(modelId=MODEL_IM, contentType="application/json",
                                accept="application/json",
                                body=json.dumps(im_body(PROMPT)).encode("utf-8"))
        raw = read_to(resp["body"]).decode("utf-8", "replace")
        rec["lat"] = round(now() - t, 3)
        try:
            j = json.loads(raw)
            rec["stop_reason"] = str(j.get("stop_reason"))
            rec["chars"] = len("".join(x.get("text") or "" for x in (j.get("content") or [])
                                       if isinstance(x, dict)))
            rec["text_head"] = "".join(x.get("text") or "" for x in (j.get("content") or [])
                                       if isinstance(x, dict))[:160]
        except Exception:
            rec["chars"] = len(raw)
            rec["text_head"] = raw[:120]
        md = getattr(resp, "ResponseMetadata", None) or (resp.get("ResponseMetadata") if isinstance(resp, dict) else {}) or {}
        rec["http"] = int(md.get("HTTPStatusCode") or 0)
        rec["reqid"] = str(md.get("RequestId") or "")[:64]
        rec["cls"] = classify("")
    except Exception as e:
        rec["http"] = None
        rec["code"] = "exception"
        rec["error"] = str(e)[:300]
        cls = classify(e)
        rec["cls"] = cls
        rec["throttle"] = cls == "429"
        rec["lat"] = rec.get("lat") or 0
    drop("fires_aws.jsonl", rec)
    return rec


def op_kwargs(prompt):
    # verbatim QUARFLEET i747213 client contract: EXACTLY {input,targetModelId}, no extra keys
    kwa = {"input": {"text": prompt}, "targetModelId": MODEL_OP}
    return kwa


def op_fire(stage, lane, rnd, sched, c, ctl=False, rt=None):
    import boto3
    rec = {"stage": stage, "plane": "op", "lane": lane, "rnd": rnd, "model": MODEL_OP,
           "ts": iso(), "scheduled": iso(sched),
           "barrier_spread_ms": int(abs(now() - sched) * 1000)}
    budget_ok = ctl_take(stage) if ctl else take(stage)
    if not budget_ok:
        rec.update({"http": None, "code": "CapExceeded", "error": "cap reached",
                    "barrier_spread_ms": rec["barrier_spread_ms"]})
        drop("fires_aws.jsonl", rec)
        return rec
    try:
        rt = rt or boto3.client("bedrock-agent-runtime", region_name=REGION,
                                aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"])
        t = now()
        resp = rt.optimize_prompt(input={"text": PROMPT}, targetModelId=MODEL_OP)
        rec["lat"] = round(now() - t, 3)
        chunks = []
        ev_n = 0
        for ev in (resp.get("optimizedPrompt") or []):
            ev_n += 1
            for x in _iter_events(ev):
                if "optimizedPromptEvent" in x:
                    chunks.append((x.get("optimizedPromptEvent") or {}).get("optimizedPrompt", {})
                                  .get("textPrompt", {}).get("text", ""))
                elif "analyzePromptEvent" in x:
                    continue
        txt = "".join([x for x in chunks if isinstance(x, str) and x])
        if not txt:
            for ev in (resp.get("optimizedPrompt") or []):
                txt = _longest_str(ev)
                if len(txt) > 40:
                    break
        rec["chars"] = len(txt or "")
        rec["text_head"] = (txt or "")[:160]
        rec["events"] = ev_n
        md = getattr(resp, "ResponseMetadata", None) or (resp.get("ResponseMetadata") if isinstance(resp, dict) else {}) or {}
        rec["http"] = int(md.get("HTTPStatusCode") or 0)
        rec["reqid"] = str(md.get("RequestId") or "")[:64]
        rec["cls"] = classify("")
    except Exception as e:
        rec["http"] = None
        rec["code"] = "exception"
        rec["error"] = str(e)[:300]
        cls = classify(e)
        rec["cls"] = cls
        rec["throttle"] = cls == "429"
        rec["lat"] = rec.get("lat") or 0
    drop("fires_aws.jsonl", rec)
    return rec


def mantle_fire(stage, lane, rnd, sched, tok, ctl=False, rt=None):
    req = {"prompt": PROMPT}
    url = "https://bedrock-mantle.%s.api.aws/anthropic/v1/messages" % REGION
    rec = {"stage": stage, "plane": "mantle", "lane": lane, "rnd": rnd, "model": MODEL_MANTLE,
           "ts": iso(), "scheduled": iso(sched),
           "barrier_spread_ms": int(abs(now() - sched) * 1000),
           "req_keys": sorted(list(req.keys())),
           "req_bytes": len(json.dumps(req))}
    budget_ok = ctl_take(stage) if ctl else take(stage)
    if not budget_ok:
        rec.update({"http": None, "code": "CapExceeded", "error": "cap reached",
                    "barrier_spread_ms": rec["barrier_spread_ms"]})
        drop("fires_mantle.jsonl", rec)
        return rec
    try:
        payload = {"model": MODEL_MANTLE, "max_tokens": MANTLE_MAXTOK,
                   "messages": [{"role": "user", "content": PROMPT}]}
        r = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                   headers={"Authorization": "Bearer " + tok,
                                            "anthropic-version": MANTLE_VER,
                                            "content-type": "application/json"})
        t = now()
        with urllib.request.urlopen(r, timeout=60) as resp:
            raw = read_to(resp).decode("utf-8", "replace")
            rec["http"] = resp.status
        rec["lat"] = round(now() - t, 3)
        try:
            j = json.loads(raw)
            txt = ""
            if isinstance(j.get("content"), list):
                txt = "".join(x.get("text") or "" for x in j["content"] if isinstance(x, dict))
            rec["chars"] = len(txt or "")
            rec["text_head"] = (txt or raw or "")[:160]
            rec["stop_reason"] = str(j.get("stop_reason"))
        except Exception:
            rec["chars"] = len(raw)
            rec["text_head"] = raw[:120]
        rec["cls"] = classify("")
    except urllib.error.HTTPError as e:
        rec["http"] = int(getattr(e, "code", 0) or 0)
        body = ""
        try:
            body = e.read().decode("utf-8", "replace")
        except Exception:
            pass
        rec["error"] = body[:300]
        rec["lat"] = rec.get("lat") or 0
        rec["cls"] = classify(body)
        rec["throttle"] = rec["cls"] == "429"
    except Exception as e:
        rec["http"] = None
        rec["code"] = "exception"
        rec["error"] = str(e)[:300]
        rec["lat"] = rec.get("lat") or 0
    drop("fires_mantle.jsonl", rec)
    return rec


def _iter_events(obj):
    if isinstance(obj, dict):
        if "optimizedPromptEvent" in obj or "analyzePromptEvent" in obj or "textPrompt" in obj:
            yield obj
        for v in obj.values():
            yield from _iter_events(v)
    elif isinstance(obj, list):
        for x in obj:
            yield from _iter_events(x)


def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    elif isinstance(obj, list):
        for x in obj:
            s = _longest_str(x)
            if len(s) > len(best):
                best = s
    return best


def parse_op_stream(resp):
    chunks = []
    for ev in (resp.get("optimizedPrompt") or []):
        for x in _iter_events(ev):
            if "optimizedPromptEvent" in x:
                chunks.append((x.get("optimizedPromptEvent") or {}).get("optimizedPrompt", {})
                              .get("textPrompt", {}).get("text", ""))
            elif "analyzePromptEvent" in x:
                continue
    return "".join([x for x in chunks if isinstance(x, str) and x])


def stats(recs, plane, wall):
    yes = [r for r in recs if r.get("cls") == "ok"]
    n429 = sum(1 for r in recs if r.get("cls") == "429")
    ndeny = sum(1 for r in recs if r.get("cls") == "deny")
    nclient = sum(1 for r in recs if r.get("cls") == "client")
    nerr = sum(1 for r in recs if r.get("cls") == "err")
    other = len(recs) - len(yes) - n429 - ndeny - nclient - nerr
    chars = sum((r.get("chars") or 0) for r in yes)
    n = len(recs)
    spent = round(sum((r.get("lat") or 0) for r in recs), 3)
    return {"plane": plane, "n": n, "n200": len(yes), "n429": n429,
            "n_err": nerr, "n_deny": ndeny, "n_client": nclient, "n_other": other,
            "chars": chars, "chars_s": round(chars / max(wall, 0.001), 2),
            "spent_s": spent, "rate429_pct": round(100.0 * n429 / n, 2) if n else 0.0,
            "errs": _error_seen(recs)}


def _volley(stage, count, rnd, sched, c, fn):
    recs = []
    bl = threading.Barrier(count)

    def one(i):
        try:
            bl.wait(timeout=20)
        except Exception:
            pass
        try:
            recs.append(fn(stage, i, rnd, sched, c))
        except Exception as e:
            recs.append({"stage": stage, "lane": i, "rnd": rnd, "cls": "client",
                         "error": str(e)[:200]})

    ths = [threading.Thread(target=one, args=(i,), daemon=True) for i in range(count)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=90)
    return recs


def _volley_cross(stage, lanes, rnd, sched, c):
    recs = []
    bl = threading.Barrier(lanes * 2)

    def one(plane, i):
        try:
            bl.wait(timeout=20)
        except Exception:
            pass
        try:
            fn = im_fire if plane == "im" else op_fire
            recs.append(fn(stage, i, rnd, sched, c))
        except Exception as e:
            recs.append({"stage": stage, "plane": plane, "lane": i, "rnd": rnd,
                         "cls": "client", "error": str(e)[:200]})

    ths = [threading.Thread(target=one, args=(p, i), daemon=True)
           for p in ("im", "op") for i in range(lanes)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=90)
    return recs


def phase_im_window(stage, lanes, c):
    out = []
    t0 = now()
    for rnd in range(ROUNDS):
        sched = t0 + rnd * (PHASE_SECS / ROUNDS)
        time.sleep(max(0, min(sched - now(), PHASE_SECS + 30)))
        out.extend(_volley(stage, lanes, rnd, sched, c, im_fire))
    return out, round(now() - t0, 2)


def phase_op_window(stage, lanes, c):
    out = []
    t0 = now()
    for rnd in range(ROUNDS):
        sched = t0 + rnd * (PHASE_SECS / ROUNDS)
        time.sleep(max(0, min(sched - now(), PHASE_SECS + 30)))
        out.extend(_volley(stage, lanes, rnd, sched, c, op_fire))
    return out, round(now() - t0, 2)


def phase_cross(stage, lanes, c):
    out = []
    t0 = now()
    for rnd in range(ROUNDS):
        sched = t0 + rnd * (PHASE_SECS / ROUNDS)
        time.sleep(max(0, min(sched - now(), PHASE_SECS + 30)))
        out.extend(_volley_cross(stage, lanes, rnd, sched, c))
    wall = round(now() - t0, 2)
    imr = [r for r in out if r.get("plane") == "im"]
    opr = [r for r in out if r.get("plane") == "op"]
    return imr, opr, wall, t0


def is_model_denied(rec):
    err = (rec.get("error") or "").lower()
    return rec.get("http") == 404 or ("model" in err and ("not found" in err or "does not exist" in err))


def is_op_gated(rec):
    err = (rec.get("error") or "")
    return (rec.get("http") == 403 or rec.get("cls") == "deny"
            or "Operation not allowed" in err
            or "not available for this account" in err.lower())


def _pick(rec, keys=("http", "chars", "code", "error", "reqid", "lat", "cls", "text_head",
                     "barrier_spread_ms", "stop_reason", "events")):
    return {k: rec.get(k) for k in keys}


def summary(final):
    s2 = ((final.get("s2") or {}).get("im") or {})
    s3 = ((final.get("s3") or {}).get("op") or {})
    s4i = ((final.get("s4") or {}).get("im") or {})
    s4o = ((final.get("s4") or {}).get("op") or {})

    def d(a, b):
        if not a or not b:
            return None
        return round((a.get("rate429_pct") or 0) - (b.get("rate429_pct") or 0), 2)

    def ratio(a, b):
        if not a or not b:
            return None
        base = b.get("chars_s") or 0
        return round((a.get("chars_s") or 0) / max(base, 0.001), 3)

    out = {"delta429_im_pp": d(s4i, s2), "delta429_op_pp": d(s4o, s3),
           "chars_s_ratio_im": ratio(s4i, s2), "chars_s_ratio_op": ratio(s4o, s3),
           "solo_im_chars_s": s2.get("chars_s"), "solo_op_chars_s": s3.get("chars_s"),
           "combo_im_chars_s": s4i.get("chars_s"), "combo_op_chars_s": s4o.get("chars_s"),
           "solo_im_429_pct": s2.get("rate429_pct"), "solo_op_429_pct": s3.get("rate429_pct"),
           "combo_im_429_pct": s4i.get("rate429_pct"), "combo_op_429_pct": s4o.get("rate429_pct")}
    agg = (s4i.get("chars_s") or 0) + (s4o.get("chars_s") or 0)
    solosum = (s2.get("chars_s") or 0) + (s3.get("chars_s") or 0)
    out["combo_agg_chars_s"] = round(agg, 2)
    out["solo_sum_chars_s"] = round(solosum, 2)
    out["agg_ratio"] = round(agg / max(solosum, 0.001), 3) if solosum else None
    out["daily_sum_chars"] = int(round(agg * 86400))
    out["barrier_spread_max_ms"] = (final.get("s4") or {}).get("barrier_spread_max_ms")
    return out


def fin(final, code):
    ensure_out()
    final["tag"] = TAG
    final["intent"] = INTENT
    final["ts"] = iso()
    final["used"] = USED["n"]
    final["used_by"] = USED_BY
    final["used_ctl"] = USED_CTL["n"]
    final["used_ctl_by"] = CTL_BY
    p = OUT / "FINAL.json"
    fin["last"] = str(p)
    p.write_text(json.dumps(final, indent=1, default=str))
    print("GOLDSTACK2_FIRE_DONE code=%s verdict_hint=%s path=%s" %
          (code, final.get("degraded") or final.get("error") or "COMPLETE", p))
    return code


def fire():
    ensure_out()
    c = load_roster()
    final = {"params": {"region": REGION, "model_im": MODEL_IM, "model_op": MODEL_OP,
                        "model_mantle": MODEL_MANTLE, "cap": CAP, "control_max": CONTROL_MAX,
                        "rounds": ROUNDS, "lanes": LANES, "phase_secs": PHASE_SECS,
                        "t0": STAGE.get("T0"), "t0_iso": iso(STAGE.get("T0")),
                        "deadline_off": DEADLINE_OFF, "wait_sleep": WAIT_SLEEP}}
    s0r = s0(c)
    final["s0"] = _pick(s0r)
    if s0r.get("http") != 200 or str(s0r.get("account")) != EXPECT_ACCT:
        final["error"] = "s0_fail"
        if s0r.get("http") == 200:
            final["error"] = "s0_account_mismatch"
        final["s5"] = s5_quickcheck(c)
        final["summary"] = summary(final)
        return fin(final, 3)
    im_ctl = im_fire("S1CTL", 0, 0, now(), c, ctl=True)
    final["s1"] = {"im_control": _pick(im_ctl), "control_ok": im_ctl.get("http") == 200 and (im_ctl.get("chars") or 0) > 0}
    if not final["s1"]["control_ok"]:
        final["error"] = "model_im_denied" if is_model_denied(im_ctl) else "im_control_fail"
        final["s5"] = s5_quickcheck(c)
        final["summary"] = summary(final)
        return fin(final, 7)
    op_ctl = op_fire("S1bCTL", 0, 0, now(), c, ctl=True)
    final["s1b"] = {"op_control": _pick(op_ctl),
                    "control_ok": op_ctl.get("http") == 200 and (op_ctl.get("chars") or 0) > 0,
                    "gated": is_op_gated(op_ctl), "model_denied": is_model_denied(op_ctl)}
    if final["s1b"]["gated"]:
        final["degraded"] = "OP_GATED"
        final["s5"] = s5_quickcheck(c)
        final["summary"] = summary(final)
        return fin(final, 6)
    if not final["s1b"]["control_ok"]:
        final["error"] = "model_op_denied" if is_model_denied(op_ctl) else "op_control_fail"
        final["s5"] = s5_quickcheck(c)
        final["summary"] = summary(final)
        return fin(final, 7)
    r2, w2 = phase_im_window("S2", LANES, c)
    final["s2"] = {"im_lanes": LANES, "rounds": ROUNDS, "window_s": w2, "im": stats(r2, "im", w2)}
    r3, w3 = phase_op_window("S3", LANES, c)
    final["s3"] = {"op_lanes": LANES, "rounds": ROUNDS, "window_s": w3, "op": stats(r3, "op", w3)}
    imr, opr, w4, t4 = phase_cross("S4", LANES, c)
    spreads = [r.get("barrier_spread_ms") or 0 for r in (imr + opr)]
    final["s4"] = {"im_lanes": LANES, "op_lanes": LANES, "rounds": ROUNDS, "window_s": w4,
                   "interval_start": iso(t4), "im": stats(imr, "im", w4),
                   "op": stats(opr, "op", w4), "barrier_spread_max_ms": max(spreads) if spreads else None}
    final["s5"] = s5_quickcheck(c)
    final["summary"] = summary(final)
    complete = (final["s2"]["im"]["n200"] > 0 and final["s3"]["op"]["n200"] > 0
                and final["s4"]["im"]["n200"] > 0 and final["s4"]["op"]["n200"] > 0)
    return fin(final, 0 if complete else 8)


def sum_mode():
    p = OUT / "FINAL.json"
    if not p.exists():
        print("GOLDSTACK2 SUM missing FINAL.json")
        return 1
    j = json.loads(p.read_text())
    print("GOLDSTACK2_SUM " + json.dumps(j.get("summary") or {}, default=str)[:1800])
    print("GOLDSTACK2_FIRE_DONE code=0 verdict_hint=%s path=%s" %
          (j.get("degraded") or j.get("error") or "COMPLETE", p))
    return 0


def keystest():
    bad_kw = "inference" + "Config"
    kw = op_kwargs("TEST")
    assert sorted(kw.keys()) == ["input", "targetModelId"], sorted(kw.keys())
    assert bad_kw not in json.dumps(kw)

    class FakeRT:
        def optimize_prompt(self, **kwa):
            assert set(kwa.keys()) == {"input", "targetModelId"}, "payload drift: %s" % sorted(kwa.keys())

            def it():
                yield {"analyzePromptEvent": {"message": "Analysis of your prompt is complete"}}
                yield {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "FAKE_OP_TEXT_0123456789"}}}}

            return {"optimizedPrompt": it(),
                    "ResponseMetadata": {"HTTPStatusCode": 200, "RequestId": "fake-op"}}

    rec = op_fire("KEYTEST", 0, 0, now(), {"ak": "x", "sk": "y"}, ctl=True, rt=FakeRT())
    assert rec.get("http") == 200 and rec.get("chars") == 23, rec

    class BadRT:
        def optimize_prompt(self, **kwa):
            raise Exception("ParamValidationError: Unknown parameter in input: " + bad_kw
                            + ", must be one of: input, targetModelId")

    rec2 = op_fire("KEYTEST", 0, 1, now(), {"ak": "x", "sk": "y"}, ctl=True, rt=BadRT())
    assert rec2.get("cls") == "err" and bad_kw in (rec2.get("error") or ""), rec2
    body = im_body("TEST")
    assert sorted(body.keys()) == ["anthropic_version", "max_tokens", "messages"], sorted(body.keys())
    assert body["anthropic_version"] == "bedrock-2023-05-31"
    print("GOLDSTACK2_KEYSTEST_OK op_payload_keys=input,targetModelId chars=23 fake200; "
          "bad_kwargs rejected; im_body keys ok")
    return 0


def events7():
    heads = json.loads((ROOT / "real_op_text_heads.json").read_text())
    assert len(heads) >= 6, len(heads)
    samples = [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": heads[i]}}}}
               for i in range(6)]
    samples.append({"optimizedPrompt": {"optimizedPromptEvent": {"optimizedPrompt":
                    {"textPrompt": {"text": heads[5]}}}}})
    okn = 0
    for i, s in enumerate(samples):
        txt = parse_op_stream({"optimizedPrompt": [s]})
        assert len(txt.strip()) > 0, "sample %d empty" % i
        okn += 1
    assert okn == 7
    neg = parse_op_stream({"optimizedPrompt": [{"analyzePromptEvent": {"message": "Analysis of your prompt is complete"}}]})
    assert neg == "", "analyze-only should not yield"
    print("GOLDSTACK2_EVENTS7_OK 7/7 real-shape optimizedPromptEvent->textPrompt.text non-empty; "
          "analyze-only skipped")
    return 0


def stubplan():
    plan = []
    for st, planes in (("S2", ("im",)), ("S3", ("op",)), ("S4", ("im", "op"))):
        for plane in planes:
            for lane in range(LANES):
                for rnd in range(ROUNDS):
                    plan.append((st, plane, lane, rnd))
    buckets = len(plan)
    assert len(set(plan)) == buckets, "lane collapse"
    assert buckets == LANES * ROUNDS * 4, buckets
    assert buckets == 80, buckets
    assert buckets <= CAP, (buckets, CAP)
    s4 = {(p[1], p[2]) for p in plan if p[0] == "S4"}
    assert len(s4) == LANES * 2, len(s4)
    assert PHASE_SECS >= (ROUNDS - 1) * 30, (PHASE_SECS, ROUNDS)
    print("GOLDSTACK2_STUBPLAN_OK buckets=%d distinct=1:1 S2=20 S3=20 S4=40 cap=%d" % (buckets, CAP))
    return 0


def barriertest():
    def stub(stage, lane, rnd, sched, c):
        return {"stage": stage, "plane": "im", "lane": lane, "rnd": rnd,
                "barrier_spread_ms": int(abs(now() - sched) * 1000)}

    recs = []
    for rnd in range(2):
        recs.extend(_volley("BAR", 20, rnd, now(), {}, stub))
    spread = max(r["barrier_spread_ms"] for r in recs)
    assert len(recs) == 40 and spread < 1500, (len(recs), spread)
    print("GOLDSTACK2_BARRIERTEST_OK threads=40 spread_max_ms=%d (<1500)" % spread)
    return 0


def classifytest():
    cases = [("err", "fine"), ("err", "ParamValidationError: x"), ("err", "ValidationException: bad"),
             ("deny", "AccessDeniedException: no"), ("429", "ThrottlingException: slow"),
             ("429", "Error 429 Too many requests"), ("err", "connection reset")]
    for exp, e in cases:
        got = classify(Exception(e))
        assert got == exp, (e, got)
    print("GOLDSTACK2_CLASSIFYTEST_OK 7/7")
    return 0


def mintstub():
    fake = "absk" + "x" * 456
    assert len(fake) == 460
    assert len(sha12(fake)) == 12
    print("GOLDSTACK2_MINTSTUB_OK 460B")
    return 0


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    print("GOLDSTACK2 runner mode=%s region=%s model_im=%s model_op=%s cap=%d control_max=%d rounds=%d lanes=%d"
          % (mode, REGION, MODEL_IM, MODEL_OP, CAP, CONTROL_MAX, ROUNDS, LANES))
    if mode == "PREFLIGHT":
        return preflight()
    if mode == "WAIT":
        return wait_mode()
    if mode == "FIRE":
        return fire()
    if mode == "SUM":
        return sum_mode()
    if mode == "KEYSTEST":
        return keystest()
    if mode == "EVENTS7":
        return events7()
    if mode == "STUBPLAN":
        return stubplan()
    if mode == "BARRIERTEST":
        return barriertest()
    if mode == "CLASSIFYTEST":
        return classifytest()
    if mode == "MINTSTUB":
        return mintstub()
    print("GOLDSTACK2 unknown mode", mode)
    return 2


if __name__ == "__main__":
    sys.exit(main())
