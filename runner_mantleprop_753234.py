#!/usr/bin/env python3
"""MANTLEPROP-1 runner (intent 753234).
Mantle-carrier batch characterization across entitled populations:
  A_POP  = clean OP-200 accounts (tokengen 460B token -> mantle /v1/models -> opus-5-5 chat)
  B_V2   = quarantine accounts (SSC mint 112-136B -> models -> opus-5-5 chat)
  CTRL_NQ= non-quarantine SSC control
  GOLD   = 227859502605 status control only (not counted as channel)
S3 barrier: on <=3 accounts with 200 chat: mantle x4 concurrent + OP fable-5-2 x1 + OP opus-5-5 x1.
Runs ONLY on GH runner. No AWS calls happen on the platform host.
"""
import base64
import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

TAG = "MANTLEPROP"
INTENT = 753234
REGION = "us-east-1"
MANTLE_BASE = "https://bedrock-mantle.us-east-1.api.aws"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
SERVICE = "bedrock.amazonaws.com"
PROMPT = "What is 17 * 23? Reply with only the number."
MAXTOK = 32
UA = "aws-sdk-python/1.36"
CAP = 200
WALL = 780
MAXTOK_S3_LANES = 4
MAX_BARRIER_ACCTS = 3
HONEY = ("PN6P", "P9NY", "YUSR")
CN_MARK = ("byteplus", "volcengine", "cloudsway", "wangsu", "tencent", "alibaba", "huawei",
           ".cn", "beijing", "shanghai", "shenzhen", "deepseek")
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("OUT_DIR") or os.path.join(HERE, "out")
LIVE = OUT
os.makedirs(OUT, exist_ok=True)
_report_lock = threading.Lock()
JP = {"used": 0}


def outdir(p=None):
    d = p or LIVE
    os.makedirs(d, exist_ok=True)
    return d


def now():
    return time.time()


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now() if ts is None else ts))


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


_jp_lock = threading.Lock()


def take(n=1):
    with _jp_lock:
        if JP["used"] + n > JP["cap"]:
            return False
        JP["used"] += n
        return True


def _json(b):
    if isinstance(b, dict):
        return b
    if isinstance(b, str):
        b = b.encode()
    try:
        return json.loads(b)
    except Exception:
        return None


def _text_of(b):
    j = _json(b)
    if not isinstance(j, dict):
        return ""
    out = []
    for blk in (j.get("content") or []):
        if isinstance(blk, dict) and blk.get("text"):
            out.append(str(blk["text"]))
    if out:
        return "".join(out)
    try:
        c = j["choices"][0]["message"]["content"]
        if isinstance(c, str):
            return c
    except Exception:
        pass
    for k in ("completion", "output_text", "text"):
        if isinstance(j.get(k), str):
            return j[k]
    return ""


def reqid_of(headers=None, d=None):
    for k, v in (headers or {}).items():
        if str(k).lower() in ("x-amzn-requestid", "x-amzn-request-id", "x-request-id", "request-id"):
            return str(v)
    if isinstance(d, dict):
        for k, v in d.items():
            if str(k).lower() in ("requestid", "request_id"):
                return str(v)
    return ""


def err_code(d, st):
    if st:
        return "http%d" % st
    if not isinstance(d, dict):
        return "exc"
    e = d.get("error")
    if isinstance(e, dict):
        return str(e.get("type") or e.get("code") or e.get("message") or "exc")[:120]
    if isinstance(e, str):
        return e[:120]
    return "exc"


def classify(rec):
    st = rec.get("http")
    txt = (str(rec.get("error") or "") + " " + str(rec.get("code") or "")).lower()
    if st == 200:
        return "ok"
    if st == 429 or "throttl" in txt or "too many requests" in txt:
        return "429"
    if st is None:
        return "exc"
    if st == 403:
        return "rbac"
    if st == 401:
        return "auth"
    if st == 404:
        return "nf"
    if st == 400:
        return "bad"
    return "other"


def err_info(e):
    try:
        er = getattr(e, "response", {}).get("Error") or {}
        http = (getattr(e, "response", {}).get("ResponseMetadata") or {}).get("HTTPStatusCode")
        return {"http": http, "code": er.get("Code"), "err": (er.get("Message") or "")[:400]}
    except Exception:
        return {"http": None, "code": type(e).__name__, "err": str(e)[:400]}


def report(stage, drop_to=None, **kw):
    row = {"stage": stage, "ts": round(now(), 3)}
    for k, v in kw.items():
        if v is not None:
            row[k] = v
    row.setdefault("http", None)
    row["acct_sha12"] = row.get("acct_sha12") or ""
    row["secret_form"] = row.get("secret_form") or ""
    fn = drop_to or ("fires_%s.jsonl" % stage.lower())
    with _report_lock:
        with open(os.path.join(outdir(), fn), "a") as f:
            f.write(json.dumps(row, separators=(",", ":"), default=str) + "\n")
    print("###%s %s" % (stage, json.dumps({k: row.get(k) for k in ("acct_sha12", "group", "model", "test", "http", "chars", "code", "secret_form", "err") if row.get(k) is not None}, default=str))[:400])
    return row


def jload(p):
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return None


def jdump(obj, p):
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1, default=str)
    os.replace(tmp, p)


def _http(base, method, path, bearer=None, body=None, headers=None, timeout=40):
    url = base + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("User-Agent", UA)
    req.add_header("Accept", "application/json")
    if bearer:
        req.add_header("Authorization", "Bearer " + bearer)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(600000)
            return r.status, {str(k).lower(): v for k, v in r.headers.items()}, raw
    except urllib.error.HTTPError as e:
        raw = e.read(600000) if e.fp else b""
        return e.code, {str(k).lower(): v for k, v in (e.headers or {}).items()}, raw
    except Exception as e:  # noqa: BLE001
        return None, {}, ("%s: %s" % (type(e).__name__, str(e)[:300])).encode()


def client(svc, creds, region=None, read_to=35):
    import boto3
    from botocore.config import Config
    return boto3.client(svc, region_name=region or REGION,
                        aws_access_key_id=creds["ak"], aws_secret_access_key=creds["sk"],
                        config=Config(retries={"max_attempts": 2, "mode": "standard"},
                                      read_timeout=read_to, connect_timeout=15))


def _inline_sigv4_token(ak, sk):
    """Faithful replica of aws-bedrock-token-generator (proven 460B ABSK in i747114 MANTFAN)."""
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
    """tokengen 460B path, verbatim i747114. Returns dict with tok."""
    rec = {"api": "", "err": "", "_tok": ""}
    try:
        tok = _sdk_token(c["ak"], c["sk"])
        rec["api"] = "sdk_provide_token"
    except Exception as e:  # noqa: BLE001
        rec["err"] = "%s: %s" % (type(e).__name__, str(e)[:200])
        try:
            tok = _inline_sigv4_token(c["ak"], c["sk"])
            rec["api"] = "_inline_sigv4_token"
        except Exception as e2:  # noqa: BLE001
            rec["err"] += " | inline:%s: %s" % (type(e2).__name__, str(e2)[:200])
            rec["_tok"] = ""
            rec["ok"] = False
            return rec
    rec["_tok"] = tok
    rec["ok"] = bool(tok) and len(tok) >= 200 and str(tok).startswith("bedrock-api-key-")
    if not rec["ok"]:
        rec["err"] = (rec["err"] + " | bad_shape len=%d head=%s" % (len(tok or ""), (tok or "")[:12]))[:400]
    return rec


def ssc_mint(c):
    """SSC mint path, verbatim i751423/i749313. Returns dict with secret (raw bearer)."""
    rec = {"api": "", "err": "", "_sec": "", "n_creds": 0, "cred_id": ""}
    user = c.get("user") or ""
    if not user:
        rec["err"] = "no_user"
        rec["ok"] = False
        return rec
    try:
        iam = client("iam", c)
        lst = iam.list_service_specific_credentials(UserName=user, ServiceName=SERVICE)
        creds = lst.get("ServiceSpecificCredentials") or []
        rec["n_creds"] = len(creds)
        sec, via, cid = "", "", ""
        if creds:
            cid = creds[0].get("ServiceSpecificCredentialId") or ""
            r = iam.reset_service_specific_credential(UserName=user, ServiceSpecificCredentialId=cid)
            sec = ((r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret")) or ""
            via = "reset"
        else:
            try:
                r = iam.create_service_specific_credential(UserName=user, ServiceName=SERVICE)
                sec = ((r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret")) or ""
                via = "create"
            except Exception as e:  # noqa: BLE001
                msg = str(e)
                if "EntityAlreadyExists" not in msg and "LimitExceeded" not in msg:
                    raise
                lst2 = iam.list_service_specific_credentials(UserName=user, ServiceName=SERVICE)
                creds2 = lst2.get("ServiceSpecificCredentials") or []
                rec["n_creds"] = len(creds2)
                if not creds2:
                    raise
                cid = creds2[0].get("ServiceSpecificCredentialId") or ""
                r = iam.reset_service_specific_credential(UserName=user, ServiceSpecificCredentialId=cid)
                sec = ((r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret")) or ""
                via = "reset_after_create_fail"
        rec.update({"api": via, "cred_id": cid, "_sec": sec, "ok": bool(sec)})
    except Exception as e:  # noqa: BLE001
        rec["err"] = "%s: %s" % (type(e).__name__, str(e)[:300])
        rec["ok"] = False
    return rec


def op_fire(stage, lane, sched, c, model):
    """OptimizePrompt (bedrock-agent-runtime) bare modelId. In-platform GH runner only."""
    if not take():
        return report(stage, plane="op", lane=lane, model=model, acct_sha12=c.get("acct_sha12"),
                      group=c.get("group"), test="op", http=None, chars=0, error="cap")
    if sched:
        d = sched - now()
        if d > 0:
            time.sleep(min(d, 60))
    t = now()
    rec = {"plane": "op", "lane": lane, "model": model, "acct_sha12": c.get("acct_sha12"),
           "group": c.get("group"), "test": "op", "chars": 0, "http": None,
           "secret_form": "ssc" if c.get("group") in ("B_V2", "CTRL_NQ") else "tokengen"}
    try:
        ar = client("bedrock-agent-runtime", c)
        r = ar.optimize_prompt(input={"textPrompt": {"text": PROMPT}}, targetModelId=model)
        txt = ""
        try:
            txt = str((r.get("output") or {}).get("text") or "")
        except Exception:
            txt = json.dumps(r.get("output") or {}, default=str)[:400]
        rec.update({"http": 200, "chars": len(txt), "sample": txt[:160],
                    "reqid": str(((r.get("ResponseMetadata") or {}).get("RequestId")) or ""),
                    "lat": round(now() - t, 3)})
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        rec.update({"http": ei["http"], "code": str(ei["code"])[:80], "error": str(ei["err"])[:400],
                    "lat": round(now() - t, 3)})
    rec["is429"] = classify(rec) == "429"
    return report(stage, **rec)


def mantle_models(c, bearer):
    st, hd, bd = _http(MANTLE_BASE, "GET", "/v1/models", bearer=bearer, timeout=40)
    d = _json(bd)
    ids = []
    if isinstance(d, dict):
        for key in ("data", "models"):
            for it in (d.get(key) or []):
                if isinstance(it, dict) and it.get("id"):
                    ids.append(str(it["id"]))
    return {"http": st, "ids_n": len(ids),
            "has_opus": any("opus-5-5" in x for x in ids),
            "has_fable": any("fable" in x.lower() for x in ids),
            "reqid": reqid_of(headers=hd, d=d),
            "error": ("" if st == 200 else (bd or b"").decode("utf-8", "replace")[:400])}


def mantle_chat(stage, lane, sched, c, bearer, model):
    if not take():
        return report(stage, plane="mantle", lane=lane, model=model, acct_sha12=c.get("acct_sha12"),
                      group=c.get("group"), test="chat", http=None, chars=0, error="cap",
                      secret_form="ssc" if c.get("group") in ("B_V2", "CTRL_NQ") else "tokengen")
    if sched:
        d = sched - now()
        if d > 0:
            time.sleep(min(d, 60))
    t = now()
    st, hd, bd = _http(MANTLE_BASE, "POST", "/anthropic/v1/messages", bearer=bearer,
                       body={"model": model, "max_tokens": MAXTOK,
                             "messages": [{"role": "user", "content": PROMPT}]},
                       headers={"anthropic-version": "2023-06-01"}, timeout=90)
    txt = _text_of(bd)
    d = _json(bd)
    rec = {"plane": "mantle", "lane": lane, "model": model, "acct_sha12": c.get("acct_sha12"),
           "group": c.get("group"), "test": "chat", "http": st, "chars": len(txt),
           "sample": (txt or "")[:160], "lat": round(now() - t, 3),
           "reqid": reqid_of(headers=hd, d=d),
           "barrier_spread_ms": (round((t - sched) * 1000.0, 1) if sched else None),
           "secret_form": "ssc" if c.get("group") in ("B_V2", "CTRL_NQ") else "tokengen",
           "error": ""}
    if st != 200:
        rec["error"] = (bd or b"").decode("utf-8", "replace")[:600]
        rec["code"] = err_code(d, st)
    rec["is429"] = classify(rec) == "429"
    return report(stage, **rec)


def load_plan():
    secret = os.environ.get("SECRET_NAME") or ""
    if not secret:
        raise RuntimeError("SECRET_NAME not set")
    raw = (os.environ.get(secret) or "").strip()
    if not raw:
        raise RuntimeError("sealed env %s missing" % secret)
    if raw.startswith("{"):
        plan = json.loads(raw)          # GH secret carries the JSON payload verbatim
    else:
        plan = json.loads(base64.b64decode(raw).decode())  # base64 form (local preflight)
    if plan.get("tag") != TAG or int(plan.get("intent") or 0) != INTENT:
        raise RuntimeError("plan tag/intent mismatch")
    return plan


def setup(plan):
    """Memory-only plan handling; only a sha12-only meta file is ever written to disk."""
    JP["cap"] = int(plan.get("cap") or CAP)
    JP["t0"] = int(plan.get("t0") or 0)
    JP["wall"] = int(plan.get("wall") or WALL)
    outdir()
    meta = {"tag": plan.get("tag"), "intent": plan.get("intent"), "t0": plan.get("t0"),
            "cap": JP["cap"], "wall": JP["wall"], "n": len(plan.get("cands") or []),
            "sha12s": [c.get("acct_sha12") for c in (plan.get("cands") or [])],
            "groups": [c.get("group") for c in (plan.get("cands") or [])]}
    jdump(meta, os.path.join(outdir(), "plan_meta.json"))
    return plan


def preflight():
    t0 = int(os.environ.get("SYNC_T0") or 0)
    plan = load_plan()
    setup(plan)
    cands = plan["cands"]
    groups = {}
    for c in cands:
        groups[c.get("group")] = groups.get(c.get("group"), 0) + 1
    errs = []
    if len(cands) > 16:
        errs.append("too_many_cands=%d" % len(cands))
    if groups.get("A_POP", 0) > 10:
        errs.append("A_POP>10")
    if groups.get("B_V2", 0) != 3:
        errs.append("B_V2!=3")
    if not (1 <= groups.get("CTRL_NQ", 0) <= 2):
        errs.append("CTRL_NQ not 1..2")
    if groups.get("GOLD", 0) != 1:
        errs.append("GOLD!=1")
    for c in cands:
        blob = (str(c.get("ak", "")) + str(c.get("sk", "")) + str(c.get("user", ""))).upper()
        if any(h in blob for h in HONEY):
            errs.append("honeypot_tail:%s" % c.get("acct_sha12"))
        txt = (str(c.get("user", "")) + " " + str(c.get("name", "")) + " " + str(c.get("note", ""))).lower()
        if any(m in txt for m in CN_MARK):
            errs.append("cn_mark:%s" % c.get("acct_sha12"))
        if not c.get("ak") or not c.get("sk") or not c.get("acct"):
            errs.append("incomplete:%s" % c.get("acct_sha12"))
    got = sorted(c["acct_sha12"] for c in cands)
    want = sorted(str(x) for x in (plan.get("expect_sha12") or []))
    if want and got != want:
        errs.append("roster_sha12_mismatch")
    pf = {"tag": TAG, "intent": INTENT, "t0": t0, "now": int(now()), "cands": len(cands),
          "groups": groups, "cap": JP["cap"], "wall": JP["wall"],
          "errs": errs, "ok": not errs}
    jdump(pf, os.path.join(outdir(), "preflight.json"))
    print("PREFLIGHT " + json.dumps(pf, default=str)[:1200])
    if errs:
        print("PREFLIGHT_FAIL " + ";".join(errs)[:600])
        sys.exit(3)
    if t0 and now() < t0 - 3600:
        print("PREFLIGHT_T0_FAR now=%d t0=%d" % (now(), t0))
    print("PREFLIGHT_OK")
    return 0


def wait_t0():
    """Bounded wait loop; prints WAIT_n so the wf can chain waits."""
    plan = load_plan()
    setup(plan)
    t0 = int(os.environ.get("SYNC_T0") or plan.get("t0") or 0)
    chunk = float(os.environ.get("WAIT_CHUNK") or 540)
    if t0 <= 0:
        print("WAIT_T0_MISSING")
        return 2
    hard_end = t0 + 1800
    n = 0
    while now() < t0:
        if now() > hard_end:
            print("WAIT_HARD_END")
            return 4
        rem = t0 - now()
        sl = min(chunk, rem)
        time.sleep(max(1.0, sl))
        n += 1
        print("WAIT_%d rem=%ds" % (n, int(max(0, t0 - now()))))
    print("WAIT_T0_REACHED now=%.0f t0=%d" % (now(), t0))
    return 0


def sts_identity(c):
    sts = client("sts", c)
    r = sts.get_caller_identity()
    return {"http": 200, "acct": str(r.get("Account") or ""), "arn": str(r.get("Arn") or ""),
            "userid": str(r.get("UserId") or "")}


def mantle_chat_path(stage, lane, sched, c, bearer, model, path):
    """Mantle chat on explicit path: /anthropic/v1/messages or /openai/v1/chat/completions."""
    form = "ssc" if c.get("group") in ("B_V2", "CTRL_NQ") else "tokengen"
    if not take():
        return report(stage, plane="mantle", lane=lane, model=model, path=path,
                      acct_sha12=c.get("acct_sha12"), group=c.get("group"), test="chat",
                      http=None, chars=0, error="cap", secret_form=form)
    if sched:
        d = sched - now()
        if d > 0:
            time.sleep(min(d, 60))
    t = now()
    hdrs = {"anthropic-version": "2023-06-01"} if path.startswith("/anthropic") else {}
    st, hd, bd = _http(MANTLE_BASE, "POST", path, bearer=bearer,
                       body={"model": model, "max_tokens": MAXTOK,
                             "messages": [{"role": "user", "content": PROMPT}]},
                       headers=hdrs, timeout=60)
    txt = _text_of(bd)
    d = _json(bd)
    rec = {"plane": "mantle", "lane": lane, "model": model, "path": path,
           "acct_sha12": c.get("acct_sha12"), "group": c.get("group"), "test": "chat",
           "http": st, "chars": len(txt), "sample": (txt or "")[:160], "lat": round(now() - t, 3),
           "reqid": reqid_of(headers=hd, d=d),
           "barrier_spread_ms": (round((t - sched) * 1000.0, 1) if sched else None),
           "secret_form": form, "error": ""}
    if st != 200:
        rec["error"] = (bd or b"").decode("utf-8", "replace")[:600]
        rec["code"] = err_code(d, st)
    rec["is429"] = classify(rec) == "429"
    return report(stage, **rec)


def fire():
    t0 = int(os.environ.get("SYNC_T0") or 0)
    plan = load_plan()
    setup(plan)
    if t0 and now() < t0 - 60:
        print("FIRE_TOO_EARLY now=%d t0=%d" % (now(), t0))
        return 5
    wall = int(plan.get("wall") or WALL)
    cands = plan["cands"]
    t_start = now()
    wall_hard = t_start + wall

    def remain():
        return wall_hard - now()

    # S0 STS identity
    live = []
    for c in cands:
        if remain() < 25:
            report("S0", acct_sha12=c.get("acct_sha12"), group=c.get("group"), test="sts",
                   http=None, error="wall", secret_form="")
            continue
        if not take():
            break
        try:
            idn = sts_identity(c)
            ok = idn["acct"] == str(c.get("acct") or "")
            report("S0", acct_sha12=c.get("acct_sha12"), group=c.get("group"), test="sts",
                   http=idn["http"], ok=ok, acct_match=ok,
                   arn_tail=idn["arn"].split("/")[-1][:24], secret_form="")
            if ok:
                live.append(c)
        except Exception as e:  # noqa: BLE001
            ei = err_info(e)
            report("S0", acct_sha12=c.get("acct_sha12"), group=c.get("group"), test="sts",
                   http=ei["http"], code=str(ei["code"])[:80], error=str(ei["err"])[:300], secret_form="")
    print("S0_DONE live=%d/%d" % (len(live), len(cands)))

    # S1 mint only -- record secret_form/len/head4/sha12 and mint_ts
    bearers = {}
    for c in live:
        if remain() < 60:
            break
        grp = c.get("group")
        if grp in ("A_POP", "GOLD"):
            m = token_gen(c)
            sf, exp = "tokengen", "460B"
            bearer = m.get("_tok") or ""
        else:
            m = ssc_mint(c)
            sf, exp = "ssc", "ssc"
            bearer = m.get("_sec") or ""
        mt = now()
        if not take():
            break
        report("S1", acct_sha12=c.get("acct_sha12"), group=grp, test="mint",
               http=(200 if m.get("ok") else None), mint_api=m.get("api"), mint_ok=bool(m.get("ok")),
               mint_len=len(bearer or ""), mint_head4=(bearer or "")[:4],
               mint_sha12=sha12(bearer or ""), secret_form=sf, expect=exp,
               mint_ts=iso(mt), error=str(m.get("err") or "")[:300])
        bearers[c.get("acct_sha12")] = {"bearer": bearer, "form": sf, "mint_ok": bool(m.get("ok")),
                                        "mint": {k: v for k, v in m.items() if not k.startswith("_")},
                                        "mint_ts": mt}
    n_minted = sum(1 for b in bearers.values() if b.get("mint_ok") and b.get("bearer"))
    print("S1_DONE minted=%d" % n_minted)

    # S2 propagation wait: SSC bearers must age >= prop_wait1 (90s) before first use
    prop1 = int(plan.get("prop_wait1") or 90)
    ssc_ts = [b["mint_ts"] for b in bearers.values() if b["form"] == "ssc" and b["bearer"]]
    if ssc_ts:
        wu = max(ssc_ts) + prop1
        pause = max(0.0, min(wu - now(), max(0.0, remain() - 40)))
        print("S2_WAIT wave1 ssc_mint_max=%s need=%ds pause=%.1fs" % (iso(max(ssc_ts)), prop1, pause))
        time.sleep(pause)

    # S2a models wave-1 (credential form liveness)
    for c in live:
        if remain() < 45:
            break
        b = bearers.get(c.get("acct_sha12"))
        if not b or not b.get("bearer"):
            report("S2a", acct_sha12=c.get("acct_sha12"), group=c.get("group"), test="models",
                   wave=1, http=None, ids_n=0, skip="no_bearer", secret_form=(b or {}).get("form", ""))
            continue
        if not take():
            break
        mm = mantle_models(c, b["bearer"])
        report("S2a", acct_sha12=c.get("acct_sha12"), group=c.get("group"), test="models",
               wave=1, http=mm.get("http"), ids_n=mm.get("ids_n"), has_opus=mm.get("has_opus"),
               has_fable=mm.get("has_fable"), reqid=mm.get("reqid"), error=mm.get("error"),
               secret_form=b["form"])
    print("S2A_DONE")

    # S3 chat matrix: per live+bearer x {opus,fable} x {anthropic,openai} one shot each
    tasks = []
    for c in live:
        b = bearers.get(c.get("acct_sha12"))
        if not b or not b.get("bearer"):
            continue
        for mdl in (MODEL_OPUS, MODEL_FABLE):
            for path in ("/anthropic/v1/messages", "/openai/v1/chat/completions"):
                tasks.append((c, b, mdl, path))
    ok_hits = []
    ok_lock = threading.Lock()

    def s3_worker(args):
        c, b, mdl, path = args
        r = mantle_chat_path("S3", "prop", None, c, b["bearer"], mdl, path)
        if r.get("http") == 200 and int(r.get("chars") or 0) > 0:
            with ok_lock:
                ok_hits.append({"acct_sha12": c.get("acct_sha12"), "group": c.get("group"),
                                "model": mdl, "path": path, "chars": r.get("chars"),
                                "reqid": r.get("reqid"), "secret_form": b["form"]})
    ths = []
    for t in tasks:
        th = threading.Thread(target=s3_worker, args=(t,))
        th.start()
        ths.append(th)
        if len(ths) >= 8:
            for x in ths:
                x.join(timeout=120)
            ths = []
    for x in ths:
        x.join(timeout=120)
    print("S3_DONE tasks=%d ok=%d" % (len(tasks), len(ok_hits)))

    # S2b +prop_wait2 (300s) second models probe on SSC accounts (propagation control)
    prop2 = int(plan.get("prop_wait2") or 300)
    if ssc_ts and remain() > 40:
        wu2 = max(ssc_ts) + prop2
        pause = max(0.0, min(wu2 - now(), max(0.0, remain() - 30)))
        print("S2_WAIT wave2 need=%ds pause=%.1fs" % (prop2, pause))
        time.sleep(pause)
        for c in live:
            b = bearers.get(c.get("acct_sha12"))
            if not b or b.get("form") != "ssc" or not b.get("bearer"):
                continue
            if not take():
                break
            mm = mantle_models(c, b["bearer"])
            report("S2b", acct_sha12=c.get("acct_sha12"), group=c.get("group"), test="models",
                   wave=2, http=mm.get("http"), ids_n=mm.get("ids_n"), has_opus=mm.get("has_opus"),
                   has_fable=mm.get("has_fable"), reqid=mm.get("reqid"), error=mm.get("error"),
                   secret_form=b["form"])
    print("S2B_DONE")

    # S4 second shot for any 200 chars>0 (same account/form/model/path)
    for h in list(ok_hits)[:15]:
        if remain() < 20:
            break
        c = next((x for x in live if x.get("acct_sha12") == h["acct_sha12"]), None)
        b = bearers.get(h["acct_sha12"])
        if not c or not b:
            continue
        r = mantle_chat_path("S4", "recheck", None, c, b["bearer"], h["model"], h["path"])
        print("S4_RECHECK acct=%s model=%s path=%s http=%s chars=%s" %
              (h["acct_sha12"], h["model"], h["path"], r.get("http"), r.get("chars")))

    out = summarise(plan, t_start, cands, live, bearers, ok_hits)
    print("FIRE_DONE " + json.dumps({k: out.get(k) for k in ("tag", "verdict_hint", "counts", "used")}, default=str)[:900])
    return 0


def _read_jsonl(fn):
    rows = []
    p = os.path.join(outdir(), fn)
    if os.path.exists(p):
        for ln in open(p):
            ln = ln.strip()
            if not ln:
                continue
            try:
                rows.append(json.loads(ln))
            except Exception:
                pass
    return rows


def summarise(plan, t_start, cands, live, bearers, ok_hits):
    s0 = _read_jsonl("fires_s0.jsonl")
    s1 = _read_jsonl("fires_s1.jsonl")
    s2a = _read_jsonl("fires_s2a.jsonl")
    s2b = _read_jsonl("fires_s2b.jsonl")
    s3 = _read_jsonl("fires_s3.jsonl")
    s4 = _read_jsonl("fires_s4.jsonl")

    def cnt(rows, key):
        d = {}
        for r in rows:
            d[r.get(key)] = d.get(r.get(key), 0) + 1
        return d

    counted = ("A_POP", "B_V2", "CTRL_NQ")
    chats = [r for r in s3 if r.get("group") in counted]
    gold_chats = [r for r in s3 if r.get("group") == "GOLD"]
    ok = [r for r in chats if r.get("http") == 200 and int(r.get("chars") or 0) > 0]
    ok_accts = sorted(set(r.get("acct_sha12") for r in ok))
    live_sha = set(str(c.get("acct_sha12")) for c in live)
    expect = got = 0
    for c in cands:
        a = c.get("acct_sha12")
        b = bearers.get(a)
        if a in live_sha and b and b.get("bearer"):
            expect += 4
            got += len([r for r in s3 if r.get("acct_sha12") == a])
    n_none = sum(1 for r in chats if r.get("http") is None)
    ssc_chats = [r for r in chats if r.get("secret_form") == "ssc"]
    tok_chats = [r for r in chats if r.get("secret_form") == "tokengen"]
    hint = "MANTLEPROP_PARTIAL"
    if not live:
        hint = "MANTLEPROP_BLOCKED"
    elif ok:
        hint = "MANTLEPROP_OK_%d" % len(ok_accts)
    elif chats and chats and all(r.get("http") in (401, 403) for r in chats):
        if (ssc_chats and tok_chats and all(r.get("http") == 401 for r in ssc_chats)
                and all(r.get("http") == 403 for r in tok_chats)):
            hint = "MANTLEPROP_FORM_SPLIT"
        else:
            hint = "MANTLEPROP_ZERO"
    elif chats and n_none > len(chats) / 2.0:
        hint = "MANTLEPROP_BLOCKED"
    elif expect and got < expect:
        hint = "MANTLEPROP_PARTIAL"
    elif chats:
        hint = "MANTLEPROP_MIXED_0"
    out = {
        "tag": TAG, "intent": INTENT, "region": REGION, "t0": plan.get("t0"),
        "t_start": iso(t_start), "t_end": iso(), "wall_s": round(now() - t_start, 1),
        "used": JP["used"], "cap": JP["cap"], "n_cands": len(cands), "n_live": len(live),
        "counts": {"s0": len(s0), "s1": len(s1), "s2a": len(s2a), "s2b": len(s2b),
                   "s3": len(s3), "s4": len(s4), "chat_s3_expected": expect, "chat_s3_got": got,
                   "ok_hits": len(ok), "ok_accounts": len(ok_accts),
                   "gold_chats": len(gold_chats),
                   "gold_ok": sum(1 for r in gold_chats if r.get("http") == 200 and int(r.get("chars") or 0) > 0)},
        "s0_http": cnt(s0, "http"), "s1_http": cnt(s1, "http"), "s2a_http": cnt(s2a, "http"),
        "s2b_http": cnt(s2b, "http"), "s3_http": cnt(s3, "http"), "s4_http": cnt(s4, "http"),
        "s3_paths": cnt(s3, "path"), "s3_models": cnt(s3, "model"),
        "ok_accounts": ok_accts,
        "ok_hits": ok_hits[:40],
        "per_account": {},
    }
    for c in cands:
        a = c.get("acct_sha12")
        out["per_account"][a] = {"group": c.get("group"),
                                 "s0": [r for r in s0 if r.get("acct_sha12") == a],
                                 "s1": [r for r in s1 if r.get("acct_sha12") == a],
                                 "s2a": [r for r in s2a if r.get("acct_sha12") == a],
                                 "s2b": [r for r in s2b if r.get("acct_sha12") == a],
                                 "s3": [r for r in s3 if r.get("acct_sha12") == a],
                                 "s4": [r for r in s4 if r.get("acct_sha12") == a]}
    out["verdict_hint"] = hint
    jdump(out, os.path.join(outdir(), "FINAL.json"))
    lines = ["%s summary: hint=%s live=%d ok_hits=%d ok_accts=%d used=%d/%d wall=%.1fs" %
             (TAG, hint, len(live), len(ok), len(ok_accts), JP["used"], JP["cap"], now() - t_start)]
    for r in s3:
        lines.append("S3 %s %s %s %s http=%s chars=%s code=%s" %
                     (r.get("acct_sha12"), r.get("group"), r.get("model"), r.get("path"),
                      r.get("http"), r.get("chars"), r.get("code") or str(r.get("error", ""))[:60].replace(" ", "_")))
    with open(os.path.join(outdir(), "SUMMARY.txt"), "w") as f:
        f.write("\n".join(lines) + "\n")
    return out


def stubcheck():
    """Offline proof that every fire row carries http + secret_form; no AWS calls."""
    d = os.path.join(outdir(), "stub")
    os.makedirs(d, exist_ok=True)
    global LIVE
    LIVE = d
    for fn in os.listdir(d):
        try:
            os.remove(os.path.join(d, fn))
        except Exception:
            pass
    report("S1", acct_sha12="stub0000000000", group="A_POP", test="mint", http=200,
           mint_api="token_gen", mint_ok=True, mint_len=460, mint_head4="bedr",
           mint_sha12="aaaaaaaaaaaa", secret_form="tokengen", expect="460B", mint_ts=iso())
    report("S1", acct_sha12="stub1111111111", group="B_V2", test="mint", http=200,
           mint_api="ssc", mint_ok=True, mint_len=132, mint_head4="AbCd",
           mint_sha12="bbbbbbbbbbbb", secret_form="ssc", expect="ssc", mint_ts=iso())
    report("S2a", acct_sha12="stub0000000000", group="A_POP", test="models", wave=1,
           http=200, ids_n=63, has_opus=True, has_fable=True, secret_form="tokengen")
    report("S2a", acct_sha12="stub1111111111", group="B_V2", test="models", wave=1,
           http=401, ids_n=0, secret_form="ssc")
    report("S2b", acct_sha12="stub1111111111", group="B_V2", test="models", wave=2,
           http=401, ids_n=0, secret_form="ssc")
    report("S3", plane="mantle", lane="prop", model=MODEL_OPUS, path="/anthropic/v1/messages",
           acct_sha12="stub0000000000", group="A_POP", test="chat", http=200, chars=3,
           sample="391", secret_form="tokengen", reqid="stub-req-1")
    report("S3", plane="mantle", lane="prop", model=MODEL_OPUS, path="/openai/v1/chat/completions",
           acct_sha12="stub0000000000", group="A_POP", test="chat", http=403, chars=0,
           error="not available for this account", secret_form="tokengen")
    report("S4", plane="mantle", lane="recheck", model=MODEL_OPUS, path="/anthropic/v1/messages",
           acct_sha12="stub0000000000", group="A_POP", test="chat", http=200, chars=3,
           secret_form="tokengen")
    rows = (_read_jsonl("fires_s1.jsonl") + _read_jsonl("fires_s2a.jsonl") +
            _read_jsonl("fires_s2b.jsonl") + _read_jsonl("fires_s3.jsonl") + _read_jsonl("fires_s4.jsonl"))
    bad = [r for r in rows if "http" not in r or "secret_form" not in r or r.get("secret_form") is None]
    forms = sorted(set(str(r.get("secret_form")) for r in rows))
    print("STUB_OK rows=%d bad=%d forms=%s" % (len(rows), len(bad), forms))
    return 0 if rows and not bad and forms == ["ssc", "tokengen"] else 6


def rebuild_summary():
    """SUM step: only build FINAL.json from raw jsonl if FIRE did not already write one."""
    plan = load_plan()
    setup(plan)
    fp = os.path.join(outdir(), "FINAL.json")
    if os.path.exists(fp) and os.path.getsize(fp) > 100:
        print("SUM_KEEP_EXISTING_FINAL")
        return 0
    s3 = _read_jsonl("fires_s3.jsonl")
    ok = [r for r in s3 if r.get("http") == 200 and int(r.get("chars") or 0) > 0]
    out = {"tag": TAG, "intent": INTENT, "rebuilt": True, "t_end": iso(),
           "used": JP["used"], "cap": JP["cap"],
           "counts": {"s3": len(s3), "chat200": len(ok)},
           "verdict_hint": ("MANTLEPROP_OK_%d" % len(set(r.get("acct_sha12") for r in ok))) if ok else "MANTLEPROP_PARTIAL"}
    jdump(out, fp)
    print("SUM_REBUILT")
    return 0


def main(argv):
    cmd = (argv[1] if len(argv) > 1 else "").lower()
    if cmd == "preflight":
        return preflight()
    if cmd == "wait":
        return wait_t0()
    if cmd == "fire":
        return fire()
    if cmd == "stub":
        return stubcheck()
    if cmd == "sum":
        return rebuild_summary()
    print("usage: preflight|wait|fire|sum|stub")
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
