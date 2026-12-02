#!/usr/bin/env python3
"""MANTFAN runner (intent 747114): gold mantle fable-5 matrix gap on gold 227859502605.
S0 STS Account -> S1 mint 12h ABSK (assert 460B bedrock-api-key) + GET /v1/models 200 (catalog has fable)
-> S2 opus-5-5 control via /anthropic/v1/messages (must 200 else CONTROL_FAIL)
-> S3 fable pre-retention: anthropic.claude-fable-5 x2 + anthropic.claude-fable-5-2 x1 (verbatim classify)
-> S4 only when S3 is account-gate 403: PutAccountDataRetention(us-east-1, aws_review)+get readback
   -> fable-5 x2 -> opus-5-5 x1 control retest
-> S5 if any fable 200: ladder 10/20/40 lane (60s window cap) -> chars/s/429/reqid/daily Sigma
-> S6 RESTORE mode (separate wf step if:always): restore inherit + readback, no-debt
-> S7 FINAL.json. Fire only in GH runner (platform-side zero AWS).
Adapted from i746982 runner_mantleopbar_746982.py + i746291 per-region retention.
"""
import base64
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

TAG = os.environ.get("TAG") or "MANTFAN"
INTENT = int(os.environ.get("INTENT") or "747114")
HERE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.environ.get("OUT_DIR") or os.path.join(HERE, "out")
REPORT = os.path.join(HERE, "report.json")
ENV_NAME = os.environ.get("ENV_NAME") or "MANTFAN_KEYS"
REGION = "us-east-1"
MANTLE_BASE = "https://bedrock-mantle.us-east-1.api.aws"
EXPECT_ACCT = "227859502605"
EXPECT_AK12 = "7765b68f13d7"
EXPECT_SK12 = "1c08b62b06d3"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_F5 = "anthropic.claude-fable-5"
MODEL_F52 = "anthropic.claude-fable-5-2"
RET_MODE = "aws_review"
RET_RESTORE = "inherit"
CAP = int(os.environ.get("CAP") or "80")
DEADLINE_OFF = float(os.environ.get("DEADLINE_OFF") or "300")
WAIT_SLEEP = float(os.environ.get("WAIT_SLEEP") or "540")
MAXTOK = int(os.environ.get("MAXTOK") or "96")
LADDER = [10, 20, 40]
LADDER_WINDOW = float(os.environ.get("LADDER_WINDOW") or "60")
PROMPT = "In two short sentences, describe the sea and the sky."
USED = {"n": 0}
DEADLINE = {"at": None}
ACCT_SHA12 = ""
LOCK = threading.Lock()


def now():
    return time.time()


def iso(t=None):
    return datetime.fromtimestamp(t or now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    import hashlib
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def jdump(o, path):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    open(tmp, "w").write(json.dumps(o, ensure_ascii=False, indent=1, sort_keys=True))
    os.replace(tmp, path)


def jload(path):
    try:
        return json.load(open(path))
    except Exception:
        return None


def drop(name, rec):
    os.makedirs(OUT_DIR, exist_ok=True)
    with LOCK:
        with open(os.path.join(OUT_DIR, name), "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n")


def take(kind="x"):
    with LOCK:
        if USED["n"] >= CAP:
            return False
        USED["n"] += 1
        return True


def deadline_hit():
    return DEADLINE["at"] is not None and now() >= DEADLINE["at"]


def _http(base, method, path, bearer=None, body=None, headers=None, timeout=30):
    url = base.rstrip("/") + path
    data = body
    if body is not None and not isinstance(body, (bytes, bytearray)):
        data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("User-Agent", "aws-sdk-python/1.36")
    if data is not None:
        req.add_header("Content-Type", "application/json")
    if bearer:
        req.add_header("Authorization", "Bearer " + bearer)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        try:
            r = urllib.request.urlopen(req, timeout=timeout)
            return r.getcode(), dict(r.headers), r.read()
        except urllib.error.HTTPError as e:
            return e.code, dict(e.headers or {}), e.read()
    except Exception as e:
        return None, {}, str(e).encode()


def _json(b):
    try:
        return json.loads(b.decode("utf-8", "replace"))
    except Exception:
        return None


def _longest_str(o):
    best = ""
    if isinstance(o, str):
        return o
    if isinstance(o, dict):
        for v in o.values():
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    elif isinstance(o, list):
        for v in o:
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    return best


def _text_of(b):
    d = _json(b)
    if not isinstance(d, dict):
        return ""
    if isinstance(d.get("content"), list):
        txt = []
        for blk in d["content"]:
            if isinstance(blk, dict):
                if isinstance(blk.get("text"), str):
                    txt.append(blk["text"])
                elif blk.get("type") == "text" and isinstance(blk.get("content"), str):
                    txt.append(blk["content"])
        return "".join(txt)
    for k in ("completion", "output_text", "text", "generatedText", "result"):
        v = d.get(k)
        if isinstance(v, str) and v:
            return v
    return _longest_str(d)[:2000]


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


def err_of(e):
    return "%s: %s" % (type(e).__name__, str(e)[:220])


def reqid_of(headers=None, d=None):
    for k, v in (headers or {}).items():
        if k.lower() in ("x-amzn-requestid", "x-amzn-request-id", "x-request-id"):
            return str(v)
    if isinstance(d, dict):
        for k, v in d.items():
            if k.lower() in ("requestid", "request_id"):
                return str(v)
    return ""


def classify(plane, rec):
    st = rec.get("http")
    txt = (rec.get("error") or "").lower()
    if st == 200:
        return "ok"
    if st == 429:
        return "429"
    if "throttl" in txt or "too many requests" in txt or ("rate" in txt and "exceed" in txt):
        return "429"
    if st is None:
        return "exc"
    if st == 403:
        return "rbac"
    if st == 401:
        return "auth"
    if st == 400:
        return "bad"
    return "other"


def load_roster():
    raw = os.environ.get(ENV_NAME) or ""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except Exception:
        pass
    try:
        return json.loads(base64.b64decode(raw).decode())
    except Exception:
        return None


def validate(pl):
    if not isinstance(pl, dict):
        return ["no_roster"]
    errs = []
    if str(pl.get("tag") or "") != TAG:
        errs.append("tag")
    if int(pl.get("intent") or 0) not in (0, INTENT):
        errs.append("intent")
    if float(pl.get("t0") or 0) <= 0:
        errs.append("t0")
    cap = int(pl.get("cap") or 0)
    if cap <= 0 or cap > 400:
        errs.append("cap")
    c = (pl.get("cands") or [])
    if len(c) < 1:
        errs.append("cands_n")
        return errs
    for x in c:
        if not x.get("ak") or not x.get("sk"):
            errs.append("no_creds")
        if str(x.get("acct") or "") != EXPECT_ACCT:
            errs.append("acct")
        if str(x.get("ak_sha12") or "") != EXPECT_AK12:
            errs.append("ak12")
        if str(x.get("sk_sha12") or "") != EXPECT_SK12:
            errs.append("sk12")
    return errs


def client(svc, ak, sk, region=REGION, read_to=35):
    import boto3
    from botocore.config import Config
    return boto3.client(svc, region_name=region, aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=Config(retries={"max_attempts": 2, "mode": "standard"},
                                      read_timeout=read_to, connect_timeout=15))


def _inline_sigv4_token(ak, sk):
    """Faithful replica of aws-bedrock-token-generator (botocore only), proven 460B ABSK in i744100/i746343."""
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
    """Primary: aws-bedrock-token-generator provide_token/get_token (proven 460B on MANTLECAP2)."""
    os.environ["AWS_ACCESS_KEY_ID"] = ak
    os.environ["AWS_SECRET_ACCESS_KEY"] = sk
    os.environ["AWS_DEFAULT_REGION"] = REGION
    import aws_bedrock_token_generator as tg
    fn = getattr(tg, "provide_token", None) or getattr(tg, "get_token", None)
    if fn is None:
        raise RuntimeError("no_token_api")
    return fn(REGION)


def token_gen(c):
    rec = {"stage": "S1", "plane": "control", "ts": iso()}
    if os.environ.get("MINTSTUB") == "empty":
        rec.update({"ok": False, "api": "stub-empty", "error": "empty_token_refused"})
        return rec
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
    ok = bool(tok) and len(tok) >= 200 and tok.startswith("bedrock-api-key-")
    rec.update({"ok": ok, "api": api, "token_len": len(tok or ""),
                "token_sha12": sha12(tok) if tok else "",
                "token_prefix": (tok or "")[:18], "error": err if not ok else ""})
    rec["_token"] = tok
    return rec


def s0(c):
    rec = {"stage": "S0", "plane": "control", "ts": iso()}
    try:
        if not take("sts"):
            rec.update({"ok": False, "error": "cap"})
            drop("fires_aws.jsonl", rec)
            return rec
        sts = client("sts", c["ak"], c["sk"], read_to=30)
        r = sts.get_caller_identity()
        acct = str(r.get("Account") or "")
        rec.update({"ok": acct == EXPECT_ACCT, "acct_sha12": sha12(acct), "arn": str(r.get("Arn"))[:120],
                    "ak_sha12": sha12(c["ak"])})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "error": err_of(e)})
    drop("fires_aws.jsonl", rec)
    return rec


def stats(recs, plane):
    att = [r for r in recs if r.get("error") not in ("cap", "deadline")]
    n = len(att)
    n429 = sum(1 for r in att if r.get("is429"))
    n200 = sum(1 for r in att if r.get("http") == 200)
    chars = sum(int(r.get("chars") or 0) for r in att)
    errs = {}
    for r in att:
        if r.get("http") != 200 and not r.get("is429"):
            k = str(r.get("code") or r.get("error") or "?")[:60]
            errs[k] = errs.get(k, 0) + 1
    return {"plane": plane, "n": n, "n200": n200, "n429": n429,
            "rate429_pct": (round(100.0 * n429 / n, 2) if n else None),
            "chars": chars, "errors": dict(list(errs.items())[:5])}

def mantle_fire(stage, lane, rnd, sched, bearer, model):
    if not take("mantle"):
        return {"stage": stage, "plane": "mantle", "lane": lane, "rnd": rnd, "model": model,
                "error": "cap", "ts": iso()}
    if sched:
        d = sched - now()
        if d > 0:
            time.sleep(min(d, 60))
    if deadline_hit():
        rec = {"stage": stage, "plane": "mantle", "lane": lane, "rnd": rnd, "model": model,
               "http": None, "chars": 0, "error": "deadline", "is429": False, "ts": iso(),
               "acct_sha12": ACCT_SHA12}
        drop("fires_mantle.jsonl", rec)
        return rec
    t = now()
    st, hd, bd = _http(MANTLE_BASE, "POST", "/anthropic/v1/messages", bearer=bearer,
                       body={"model": model, "max_tokens": MAXTOK,
                             "messages": [{"role": "user", "content": PROMPT}]},
                       headers={"anthropic-version": "2023-06-01"}, timeout=90)
    lat = now() - t
    txt = _text_of(bd)
    d = _json(bd)
    rec = {"stage": stage, "plane": "mantle", "lane": lane, "rnd": rnd, "model": model,
           "http": st, "chars": len(txt), "sample": (txt or "")[:160], "lat": round(lat, 3),
           "reqid": reqid_of(headers=hd, d=d), "ts": iso(), "acct_sha12": ACCT_SHA12,
           "barrier_spread_ms": (round((t - sched) * 1000.0, 1) if sched else None),
           "error": ""}
    if st != 200:
        rec["error"] = (bd or b"").decode("utf-8", "replace")[:600]
        rec["code"] = err_code(d, st)
    rec["is429"] = classify("mantle", rec) == "429"
    drop("fires_mantle.jsonl", rec)
    return rec


def brief(r):
    return {k: r.get(k) for k in ("stage", "plane", "model", "http", "chars", "code", "error",
                                  "reqid", "lat", "is429", "sample", "lane", "rnd") if k in r}


def _ctl_call(ak, sk, method, body=None, timeout=40):
    """Raw SigV4 JSON call to bedrock control plane /data-retention (version-independent)."""
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials as BCCredentials
    host = "bedrock.%s.amazonaws.com" % REGION
    url = "https://%s/data-retention" % host
    data = json.dumps(body).encode() if body is not None else None
    areq = AWSRequest(method=method, url=url, data=data,
                      headers={"Content-Type": "application/json", "host": host})
    SigV4Auth(BCCredentials(ak, sk), "bedrock", REGION).add_auth(areq)
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in areq.headers.items():
        req.add_header(k, v)
    req.add_header("User-Agent", "aws-sdk-python/1.36")
    try:
        try:
            r = urllib.request.urlopen(req, timeout=timeout)
            return r.getcode(), r.read().decode("utf-8", "replace")
        except urllib.error.HTTPError as e:
            return e.code, (e.read() or b"").decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:300]


def rmode(d):
    if isinstance(d, dict):
        for k in ("mode", "Mode"):
            if d.get(k):
                return str(d[k])
    return None


def ret_get(c):
    st, raw = _ctl_call(c["ak"], c["sk"], "GET")
    d = _json(raw.encode()) if raw else None
    return {"http": st, "mode": rmode(d), "raw": ("" if st == 200 else str(raw)[:300])}


def ret_put(c, mode):
    st, raw = _ctl_call(c["ak"], c["sk"], "PUT", {"mode": mode})
    d = _json(raw.encode()) if raw else None
    return {"http": st, "mode": rmode(d), "raw": ("" if st == 200 else str(raw)[:300])}


def fire():
    global ACCT_SHA12
    os.makedirs(OUT_DIR, exist_ok=True)
    t0_env = float(os.environ.get("T0_EPOCH") or 0)
    DEADLINE["at"] = (t0_env + DEADLINE_OFF) if t0_env > 0 else (now() + DEADLINE_OFF)
    final = {"tag": TAG, "intent": INTENT, "mode": "fire", "ts": iso(),
             "t0": t0_env or None, "t0_iso": (iso(t0_env) if t0_env else ""),
             "deadline": DEADLINE["at"], "deadline_iso": iso(DEADLINE["at"]),
             "cap": CAP, "deadline_off": DEADLINE_OFF, "max_tokens": MAXTOK,
             "region": REGION, "mantle_base": MANTLE_BASE,
             "models": {"opus": MODEL_OPUS, "fable_real": MODEL_F5, "fable_old": MODEL_F52}}

    def fin(code):
        final["exit"] = code
        final["used"] = USED["n"]
        final["ts_done"] = iso()
        final["summary"] = summarise(final)
        jdump(final, os.path.join(OUT_DIR, "FINAL.json"))
        print("MANTFAN_FIRE_EXIT %d used=%d" % (code, USED["n"]))
        print(json.dumps(final.get("summary"), ensure_ascii=False)[:1500])
        return code

    pl = load_roster()
    errs = validate(pl)
    if errs:
        final["error"] = "roster_invalid:%s" % ",".join(errs)
        return fin(2)
    if t0_env > 0 and now() < t0_env - 30:
        final["early_refuse"] = True
        final["now"] = now()
        final["error"] = "fire_before_t0_refused"
        return fin(9)
    c = pl["cands"][0]
    ACCT_SHA12 = sha12(c["acct"])
    final["acct_sha12"] = ACCT_SHA12
    # S0 STS
    r0 = s0(c)
    final["s0"] = {k: r0.get(k) for k in ("ok", "acct_sha12", "arn", "error")}
    if not r0.get("ok"):
        return fin(3)
    # S1 mint
    mint = token_gen(c)
    tok = mint.pop("_token", "")
    final["s1"] = mint
    if not mint.get("ok"):
        return fin(4)
    # S1b models
    st, hd, bd = _http(MANTLE_BASE, "GET", "/v1/models", bearer=tok, timeout=40)
    d = _json(bd)
    ids = []
    if isinstance(d, dict):
        for it in d.get("data") or []:
            if isinstance(it, dict) and it.get("id"):
                ids.append(str(it["id"]))
        for it in d.get("models") or []:
            if isinstance(it, dict) and it.get("id"):
                ids.append(str(it["id"]))
    final["s1b"] = {"http": st, "ids_n": len(ids),
                    "fable_ids": [x for x in ids if "fable" in x.lower()][:6],
                    "reqid": reqid_of(headers=hd, d=d),
                    "error": ("" if st == 200 else (bd or b"").decode("utf-8", "replace")[:300])}
    if st != 200:
        return fin(5)
    # S2 opus control (same mantle chain)
    ctrl = mantle_fire("S2", 0, 0, None, tok, MODEL_OPUS)
    control_ok = (ctrl.get("http") == 200 and int(ctrl.get("chars") or 0) > 0)
    final["s2"] = brief(ctrl)
    final["control_ok"] = control_ok
    # S3 fable pre-retention: fable-5 x2 + fable-5-2 x1
    s3 = [mantle_fire("S3", 0, 0, None, tok, MODEL_F5),
          mantle_fire("S3", 1, 0, None, tok, MODEL_F5),
          mantle_fire("S3", 2, 0, None, tok, MODEL_F52)]
    final["s3"] = [brief(r) for r in s3]
    errs_all = [(r.get("error") or "").lower() for r in s3]
    account_gate = any((r.get("http") == 403 and ("not available for this account" in e or "permission_error" in e or "accessdenied" in e)) for r, e in zip(s3, errs_all))
    ret_gate = any("data retention mode" in e for e in errs_all)
    unsupported = any(("not supported" in e or "unsupported" in e) for e in errs_all) and not ret_gate
    fable_pre_ok = any((r.get("http") == 200 and int(r.get("chars") or 0) > 0) for r in s3)
    final["class_s3"] = {"account_gate": account_gate, "ret_gate": ret_gate, "unsupported": unsupported,
                         "fable_ok_pre": fable_pre_ok, "control_ok": control_ok}
    # S4 retention when S3 shows a retention-mode gate (verbatim "data retention mode ... not available")
    # or an account-level 403 gate (and opus control passes); never when a fable 200 already happened.
    s4 = None
    fable_post_ok = False
    if (account_gate or ret_gate) and control_ok and not fable_pre_ok and not deadline_hit():
        s4 = {"stage": "S4", "ts": iso()}
        state = {"tag": TAG, "intent": INTENT, "region": REGION, "put_attempted": True,
                 "put_done": False, "ts": iso()}
        jdump(state, os.path.join(OUT_DIR, "retention_state.json"))
        try:
            s4["get_before"] = ret_get(c)
            s4["put"] = ret_put(c, RET_MODE)
            state["put_done"] = True
            state["put_ts"] = iso()
            jdump(state, os.path.join(OUT_DIR, "retention_state.json"))
            s4["get_after"] = ret_get(c)
        except Exception as e:  # noqa: BLE001
            s4["error"] = err_of(e)
        s4["fable"] = [brief(mantle_fire("S4", i, 0, None, tok, MODEL_F5)) for i in range(2)]
        s4["opus"] = brief(mantle_fire("S4", 2, 0, None, tok, MODEL_OPUS))
        final["s4"] = s4
        fable_post_ok = any((x.get("http") == 200 and int(x.get("chars") or 0) > 0) for x in s4["fable"])
    final["fable_any_200"] = bool(fable_pre_ok or fable_post_ok)
    # S5 ladder (only if any fable 200)
    lad = []
    if final["fable_any_200"]:
        for rung in LADDER:
            left = CAP - USED["n"]
            n = min(rung, max(0, left))
            if n <= 0:
                lad.append({"rung": rung, "skipped": "cap", "used": USED["n"]})
                break
            t0v = now()
            sched = t0v + 0.2
            bar = threading.Barrier(n, timeout=30)
            recs = []

            def w(lane):
                try:
                    bar.wait()
                except Exception:  # noqa: BLE001
                    pass
                recs.append(mantle_fire("L%d" % rung, lane, 0, sched, tok, MODEL_F5))

            ts = [threading.Thread(target=w, args=(l,)) for l in range(n)]
            [t.start() for t in ts]
            [t.join() for t in ts]
            wall = max(now() - t0v, 0.001)
            st_r = stats(recs, "mantle")
            lad.append({"rung": rung, "lanes": n, "n": st_r["n"], "n200": st_r["n200"],
                        "n429": st_r["n429"], "rate429_pct": st_r["rate429_pct"],
                        "chars": st_r["chars"], "wall_s": round(wall, 3),
                        "chars_s": (round(st_r["chars"] / wall, 2) if st_r["n"] else None),
                        "daily_chars": (round(st_r["chars"] / wall * 86400) if st_r["n"] else None),
                        "errors": st_r["errors"],
                        "reqids": [r.get("reqid") for r in recs][:5],
                        "window_cap_s": LADDER_WINDOW})
            if deadline_hit():
                break
    final["s5_ladder"] = lad
    return fin(0)


def summarise(final):
    s3 = final.get("s3") or []
    s4 = final.get("s4") or {}
    lad = final.get("s5_ladder") or []
    out = {"control_ok": final.get("control_ok"),
           "fable_pre_http": [r.get("http") for r in s3],
           "fable_pre_chars": [r.get("chars") for r in s3],
           "fable_pre_codes": [r.get("code") or r.get("error", "")[:60] for r in s3],
           "account_gate": (final.get("class_s3") or {}).get("account_gate"),
           "unsupported": (final.get("class_s3") or {}).get("unsupported"),
           "fable_ok_any": final.get("fable_any_200"),
           "retention_put": (s4.get("put") is not None) if s4 else False,
           "retention_before": rmode(s4.get("get_before")) if s4 else None,
           "retention_after": rmode(s4.get("get_after")) if s4 else None,
           "fable_post_http": [r.get("http") for r in (s4.get("fable") or [])],
           "fable_post_chars": [r.get("chars") for r in (s4.get("fable") or [])],
           "opus_post_http": (s4.get("opus") or {}).get("http") if s4 else None,
           "ladder": [{"rung": x.get("rung"), "n200": x.get("n200"), "n429": x.get("n429"),
                       "chars_s": x.get("chars_s"), "daily_chars": x.get("daily_chars")} for x in lad]}
    return out


def restore():
    pl = load_roster()
    errs = validate(pl)
    out = {"tag": TAG, "intent": INTENT, "mode": "restore", "ts": iso(), "region": REGION}
    state = jload(os.path.join(OUT_DIR, "retention_state.json"))
    out["state"] = state
    if errs:
        out.update({"ok": False, "error": "roster_invalid:" + ",".join(errs)})
        jdump(out, os.path.join(OUT_DIR, "RESTORE.json"))
        print("MANTFAN_RESTORE_FAIL " + ",".join(errs))
        return 2
    c = pl["cands"][0]
    try:
        out["get_before"] = ret_get(c)
        if state and state.get("put_attempted"):
            out["put"] = ret_put(c, RET_RESTORE)
            out["restored"] = True
        out["get_after"] = ret_get(c)
        mode_after = (out.get("get_after") or {}).get("mode")
        out["mode_after"] = mode_after
        debt = None
        if state and state.get("put_attempted"):
            debt = (mode_after != RET_RESTORE)
            if debt:
                out["restore_retry_put"] = ret_put(c, RET_RESTORE)
                out["get_after2"] = ret_get(c)
                out["mode_after2"] = (out.get("get_after2") or {}).get("mode")
                debt = (out["mode_after2"] != RET_RESTORE)
        out["debt"] = debt
        out["ok"] = (debt is not True)
        if state:
            state["restored_at"] = iso()
            state["mode_after"] = out.get("mode_after2") or mode_after
            state["debt"] = debt
            jdump(state, os.path.join(OUT_DIR, "retention_state.json"))
    except Exception as e:  # noqa: BLE001
        out.update({"ok": False, "error": err_of(e)})
    jdump(out, os.path.join(OUT_DIR, "RESTORE.json"))
    print("MANTFAN_RESTORE " + json.dumps({k: out.get(k) for k in ("ok", "restored", "mode_after", "debt", "error")})[:400])
    return 0 if out.get("ok") else 2


def preflight():
    rep = {"tag": TAG, "intent": INTENT, "mode": "preflight", "ts": iso(), "checks": {}}
    pl = load_roster()
    errs = validate(pl)
    rep["checks"]["roster"] = {"ok": not errs, "errs": errs,
                               "n": len((pl or {}).get("cands") or []),
                               "tag": (pl or {}).get("tag"), "intent": (pl or {}).get("intent"),
                               "t0": (pl or {}).get("t0"), "cap": (pl or {}).get("cap")}
    if isinstance(pl, dict) and (pl.get("cands") or []):
        c = pl["cands"][0]
        rep["checks"]["cand0"] = {"acct": c.get("acct"), "ak_sha12": c.get("ak_sha12"),
                                  "sk_sha12": c.get("sk_sha12"), "pool_id": c.get("pool_id")}
    t0 = float(os.environ.get("T0_EPOCH") or 0)
    try:
        t0n = int(datetime.strptime(os.environ.get("SYNC_T0") or "", "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())
    except Exception:
        t0n = -1
    rep["checks"]["t0"] = {"env_epoch": t0, "sync_t0": os.environ.get("SYNC_T0"),
                           "sync_epoch": t0n, "ok": t0 > 0 and abs(t0 - t0n) <= 1,
                           "now": now(), "left_s": (t0 - now()) if t0 else None}
    rep["ok"] = all(v.get("ok", True) for v in rep["checks"].values() if isinstance(v, dict))
    jdump(rep, REPORT)
    print(json.dumps(rep, ensure_ascii=False)[:900])
    return 0 if rep["ok"] else 2


def wait_once():
    t0 = float(os.environ.get("T0_EPOCH") or 0)
    if t0 <= 0:
        print("MANTFAN_WAIT_FAIL no_t0")
        return 2
    left = t0 - now()
    if left <= -30:
        print("MANTFAN_WAIT_DONE late=%.1fs" % (-left))
        return 0
    slp = min(WAIT_SLEEP, max(1.0, left - 1.0))
    print("MANTFAN_WAIT sleep=%.0fs left=%.0fs t0=%s" % (slp, left, iso(t0)))
    time.sleep(slp)
    print("MANTFAN_WAIT_TICK now=%s left=%.0fs" % (iso(), t0 - now()))
    return 0


def classifytest():
    fx = [
        {"name": "ok", "rec": {"http": 200, "chars": 12}, "want": "ok"},
        {"name": "429", "rec": {"http": 429, "error": "ThrottlingException: too many requests"}, "want": "429"},
        {"name": "throttle200", "rec": {"http": None, "error": "ThrottlingException: rate exceeded"}, "want": "429"},
        {"name": "gate403", "rec": {"http": 403, "error": "permission_error: not available for this account"}, "want": "rbac"},
        {"name": "auth401", "rec": {"http": 401, "error": "Credential should be scoped to a valid region"}, "want": "auth"},
        {"name": "bad400", "rec": {"http": 400, "error": "ValidationException: bad model"}, "want": "bad"},
    ]
    bad = []
    for f in fx:
        got = classify("mantle", f["rec"])
        if got != f["want"]:
            bad.append({"case": f["name"], "got": got, "want": f["want"]})
    print(json.dumps({"classify_ok": not bad, "n": len(fx), "bad": bad}))
    return 0 if not bad else 2


def mintstub():
    fake = {"acct": EXPECT_ACCT, "ak": "AKIA" + "FAKEFAKEFAKEFAKE",
            "sk": "F" * 40, "ak_sha12": "", "sk_sha12": ""}
    rec = token_gen(fake)
    ok = bool(rec.get("ok")) and rec.get("token_len", 0) >= 400
    print(json.dumps({"mintstub_ok": ok, "api": rec.get("api"),
                      "token_len": rec.get("token_len"), "error": rec.get("error")}))
    return 0 if ok else 2


def stubfan():
    res = {}
    body = json.dumps({"id": "msg_x", "type": "message", "role": "assistant",
                       "content": [{"type": "text", "text": "The sea is calm and wide."}]}).encode()
    res["text_of_ok"] = len(_text_of(body)) > 0
    res["text_of_empty"] = _text_of(b'{"content":[{"type":"text","text":""}]}') == ""
    os.environ["MINTSTUB"] = "empty"
    r = token_gen({"acct": EXPECT_ACCT, "ak": "AKIA" + "F" * 16, "sk": "F" * 40})
    os.environ.pop("MINTSTUB", None)
    res["empty_token_refused"] = (r.get("ok") is False)
    res["classify_429"] = classify("mantle", {"http": 429}) == "429"
    res["classify_403"] = classify("mantle", {"http": 403}) == "rbac"
    gate = "403: permission_error: anthropic.claude-fable-5 is not available for this account".lower()
    res["gate_detect"] = ("not available for this account" in gate and "permission_error" in gate)
    uns = "400: ValidationException: This model is not supported.".lower()
    res["unsupported_detect"] = ("not supported" in uns)
    ok = all(bool(v) for v in res.values())
    print(json.dumps({"stubfan_ok": ok, "results": res}))
    return 0 if ok else 2


def retstub():
    state = {"mode": "default", "log": []}

    def fake(ak, sk, method, body=None, timeout=40):
        if method == "GET":
            return 200, json.dumps({"mode": state["mode"], "updatedAt": "x"})
        state["mode"] = (body or {}).get("mode")
        state["log"].append(state["mode"])
        return 200, json.dumps({"mode": state["mode"], "updatedAt": "x"})

    global _ctl_call
    real = _ctl_call
    _ctl_call = fake
    try:
        c = {"ak": "STUB", "sk": "STUB"}
        a = ret_get(c)
        p1 = ret_put(c, RET_MODE)
        c2 = ret_get(c)
        p2 = ret_put(c, RET_RESTORE)
        e = ret_get(c)
        chain = [a.get("mode"), c2.get("mode"), e.get("mode")]
        ok = (chain == ["default", RET_MODE, RET_RESTORE] and p1.get("http") == 200
              and p2.get("http") == 200 and e.get("mode") == RET_RESTORE)
    finally:
        _ctl_call = real
    print(json.dumps({"retstub_ok": ok, "chain": chain, "debt": e.get("mode") != RET_RESTORE}))
    return 0 if ok else 2




def summarize():
    rows = []
    fp = os.path.join(OUT_DIR, "fires_mantle.jsonl")
    if os.path.exists(fp):
        for ln in open(fp):
            try:
                rows.append(json.loads(ln))
            except Exception:  # noqa: BLE001
                pass
    fin = jload(os.path.join(OUT_DIR, "FINAL.json")) or {}
    stages = {}
    for r in rows:
        stages.setdefault(str(r.get("stage") or "?"), []).append(r)
    out = {"tag": TAG, "intent": INTENT, "ts": iso(),
           "stages": {k: stats(v, "mantle") for k, v in stages.items()},
           "final_summary": fin.get("summary"), "exit": fin.get("exit"), "n_fires": len(rows)}
    jdump(out, os.path.join(OUT_DIR, "SUM.json"))
    briefd = {k: {"n": v["n"], "n200": v["n200"], "n429": v["n429"], "chars": v["chars"]}
              for k, v in out["stages"].items()}
    print("MANTFAN_SUM " + json.dumps(briefd)[:800])
    return 0


def main():
    argv = sys.argv
    mode = (argv[1] if len(argv) > 1 else "").upper()
    if mode == "PREFLIGHT":
        return preflight()
    if mode == "WAIT":
        return wait_once()
    if mode == "FIRE":
        return fire()
    if mode == "RESTORE":
        return restore()
    if mode == "SUM":
        return summarize()
    if mode == "CLASSIFYTEST":
        return classifytest()
    if mode == "MINTSTUB":
        return mintstub()
    if mode == "STUBFAN":
        return stubfan()
    if mode == "RETSTUB":
        return retstub()
    sys.stderr.write("usage: %s PREFLIGHT|WAIT|FIRE|RESTORE|SUM|CLASSIFYTEST|MINTSTUB|STUBFAN|RETSTUB\n" % argv[0])
    return 2


if __name__ == "__main__":
    sys.exit(main())
