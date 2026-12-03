#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GOLDSTACK3-1 runner (intent 750463)
Same-account IM x OP cross-plane quota pairing on gold (acct_sha12 7784b4da8237).
Fix vs GOLDSTACK2: single-sleep WAIT chain (no 15min step timeout), fin() TypeError,
stats cls ok bug, IM=fable-5-2 under aws_review with opus fallback, retention restore.
No secrets are ever written to disk; logs carry acct_sha12 only.
"""
import base64
import hashlib
import json
import os
import sys
import threading
import time
import traceback
import urllib.request
import urllib.error

TAG = "GOLDSTACK3"
INTENT = "750463"
REGION = "us-east-1"
MODEL_IM_FABLE = "anthropic.claude-fable-5-2"
MODEL_IM_OPUS = "anthropic.claude-opus-5-5"
MODEL_OP = "anthropic.claude-fable-5-2"
EXPECT_ACCT12 = "7784b4da8237"  # sha12 of gold account

WAIT_SLEEP = 540
PHASE_SECS = 60
ROUNDS = 2
LANES = 8
GAP_SECS = 60
CAP = 400
CONTROL_MAX = 20
FIRE_BUDGET = 900
IM_MAXTOK = 200
S4_MAX = 6
PROMPT_IM = "Compute 17*23 and reply with only the final number."
PROMPT_OP = "Compute 17*23 and reply with only the final number."
OUT = "out"
LOCK = threading.Lock()
RET_MODE = {"ak": "", "sk": ""}


def now():
    return time.time()


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now() if t is None else t))


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def odir():
    if not os.path.isdir(OUT):
        os.makedirs(OUT, exist_ok=True)
    return OUT


def write_json(name, obj):
    with LOCK:
        with open(os.path.join(odir(), name), "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, default=str)
            f.write("\n")


def read_json(name, default=None):
    p = os.path.join(OUT, name)
    if not os.path.isfile(p):
        return default
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def append_jsonl(name, rec):
    with LOCK:
        with open(os.path.join(odir(), name), "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str)[:2000] + "\n")


def read_jsonl(name):
    p = os.path.join(OUT, name)
    if not os.path.isfile(p):
        return []
    recs = []
    with open(p, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                recs.append(json.loads(line))
            except Exception:
                pass
    return recs


def log(ev, **kw):
    rec = {"ev": ev, "ts": iso()}
    rec.update(kw)
    print(json.dumps(rec, ensure_ascii=False, default=str)[:2000], flush=True)


def http_of(e):
    try:
        return int(e.response["ResponseMetadata"]["HTTPStatusCode"])
    except Exception:
        return 0


def err_of(e):
    try:
        er = e.response.get("Error") or {}
        code = er.get("Code") or ""
        msg = er.get("Message") or ""
        s = (str(code) + " " + str(msg)).strip()
        return s or str(e)
    except Exception:
        return str(e)


def classify(s):
    """Pure classifier: '' -> ok. Used for admissions/volleys."""
    if not s:
        return "ok"
    x = str(s).lower()
    if "throttl" in x or "too many requests" in x or "429" in x or "toomanyrequests" in x:
        return "429"
    if "retention" in x:
        return "ret"
    if "invalidclienttokenid" in x or "signaturedoesnotmatch" in x or "unrecognizedclient" in x \
            or "invalidsignature" in x or "expiredtoken" in x:
        return "auth"
    if "accessdenied" in x or "not authorized" in x or "not allowed" in x or "explicit deny" in x \
            or "unauthorized" in x or "forbidden" in x:
        return "deny"
    return "err"


def is_retention_err(s):
    return "retention" in str(s).lower() and ("default" in str(s).lower() or "not available" in str(s).lower())


def mk(service, cand, region=None):
    import boto3
    from botocore.config import Config
    kw = dict(
        region_name=region or REGION,
        aws_access_key_id=cand["ak"],
        aws_secret_access_key=cand["sk"],
        config=Config(retries={"max_attempts": 0, "mode": "standard"}),
    )
    if cand.get("token"):
        kw["aws_session_token"] = cand["token"]
    return boto3.client(service, **kw)


def sts_who(cand):
    try:
        c = mk("sts", cand)
        r = c.get_caller_identity()
        acct = str(r.get("Account") or "")
        return {
            "ok": True,
            "http": 200,
            "acct_sha12": sha12(acct),
            "acct_match": sha12(acct) == EXPECT_ACCT12,
            "arn": str(r.get("Arn") or "")[:120],
            "user_id_sha12": sha12(r.get("UserId") or ""),
        }
    except Exception as e:
        return {"ok": False, "http": http_of(e), "error": err_of(e)[:300], "cls": classify(err_of(e))}


def im_body():
    return {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": IM_MAXTOK,
        "messages": [{"role": "user", "content": PROMPT_IM}],
    }


def im_fire(cand, stage, lane, rnd, sched, model):
    bump_call()
    rec = {"stage": stage, "plane": "im", "lane": lane, "rnd": rnd, "model": model,
           "acct_sha12": cand.get("acct_sha12", ""), "ts": iso()}
    t = 0.0
    try:
        cli = mk("bedrock-runtime", cand)
        body = json.dumps(im_body())
        if sched:
            d = sched - now()
            if d > 0:
                time.sleep(d)
            rec["barrier_spread_ms"] = int(abs(now() - sched) * 1000)
        else:
            rec["barrier_spread_ms"] = 0
        t = now()
        r = cli.invoke_model(modelId=model, body=body)
        lat = now() - t
        raw = r["body"].read()
        j = json.loads(raw.decode("utf-8", "replace"))
        txt = ""
        for blk in (j.get("content") or []):
            if isinstance(blk, dict):
                txt += blk.get("text", "") or ""
        rec.update({"http": 200, "cls": "ok", "chars": len(txt), "text_head": txt[:80],
                    "lat": round(lat, 3),
                    "reqid": (r.get("ResponseMetadata") or {}).get("RequestId") or ""})
    except Exception as e:
        rec.update({"http": http_of(e), "cls": classify(err_of(e)), "error": err_of(e)[:300],
                    "lat": round(now() - t, 3) if t else 0.0})
    return rec


def op_kwargs(model, text=PROMPT_OP):
    # PROVEN form on gold (#747455) and fleet (i748590): top-level keys exactly {input,targetModelId}
    return {"input": {"textPrompt": {"text": text}}, "targetModelId": model}


def _iter_events(obj, depth=0):
    if depth > 8:
        return
    if isinstance(obj, dict):
        if any(k.endswith("Event") for k in obj.keys()):
            yield obj
        else:
            for v in obj.values():
                for z in _iter_events(v, depth + 1):
                    yield z
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            for z in _iter_events(v, depth + 1):
                yield z


def _longest_str(obj, depth=0):
    best = ""
    if depth > 8:
        return best
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
    return best


def parse_op_events(evs):
    """events: iterable of raw items from resp['optimizedPrompt'].
    Returns concatenated optimizedPromptEvent -> optimizedPrompt -> textPrompt -> text."""
    chunks = []
    for ev in evs:
        for x in _iter_events(ev):
            if "optimizedPromptEvent" in x:
                op = (x.get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {}
                tp = (op.get("textPrompt") or {}) if isinstance(op, dict) else {}
                t = tp.get("text") if isinstance(tp, dict) else ""
                if isinstance(t, str) and t:
                    chunks.append(t)
    return "".join(chunks)


def op_fire(cand, stage, lane, rnd, sched, model):
    bump_call()
    rec = {"stage": stage, "plane": "op", "lane": lane, "rnd": rnd, "model": model,
           "acct_sha12": cand.get("acct_sha12", ""), "ts": iso()}
    t = 0.0
    try:
        cli = mk("bedrock-agent-runtime", cand)
        kw = op_kwargs(model)
        if sched:
            d = sched - now()
            if d > 0:
                time.sleep(d)
            rec["barrier_spread_ms"] = int(abs(now() - sched) * 1000)
        else:
            rec["barrier_spread_ms"] = 0
        t = now()
        r = cli.optimize_prompt(**kw)
        lat = now() - t
        evs = [x for x in (r.get("optimizedPrompt") or [])]
        txt = parse_op_events(evs)
        ev_n = 0
        for ev in evs:
            for _ in _iter_events(ev):
                ev_n += 1
        rec.update({"http": 200, "cls": "ok", "chars": len(txt), "events": ev_n,
                    "text_head": txt[:80], "lat": round(lat, 3),
                    "reqid": (r.get("ResponseMetadata") or {}).get("RequestId") or ""})
    except Exception as e:
        rec.update({"http": http_of(e), "cls": classify(err_of(e)), "error": err_of(e)[:300],
                    "lat": round(now() - t, 3) if t else 0.0})
    return rec


# ---------------- retention (ported from RETFANPROD3, raw SigV4) ----------------
def _raw_retention(method, region, body=None):
    import boto3
    from botocore.awsrequest import AWSRequest
    from botocore.auth import SigV4Auth
    sess = boto3.session.Session(aws_access_key_id=RET_MODE["ak"],
                                 aws_secret_access_key=RET_MODE["sk"],
                                 region_name=region)
    creds = sess.get_credentials().get_frozen_credentials()
    url = "https://bedrock.%s.amazonaws.com/data-retention" % region
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = AWSRequest(method=method, url=url, data=data,
                     headers={"Content-Type": "application/json"})
    SigV4Auth(creds, "bedrock", region).add_auth(req)
    try:
        r = urllib.request.urlopen(
            urllib.request.Request(url, data=data, method=method, headers=dict(req.headers)),
            timeout=30)
        raw = r.read().decode("utf-8", "replace")
        code = r.status
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", "replace")
        code = e.code
    try:
        j = json.loads(raw)
    except Exception:
        j = {"raw": raw[:300]}
    if not isinstance(j, dict):
        j = {"raw": str(j)[:300]}
    j["_http"] = code
    return j


def get_retention(cand, region=None):
    RET_MODE["ak"] = cand["ak"]
    RET_MODE["sk"] = cand["sk"]
    r = _raw_retention("GET", region or REGION)
    return {"http": r.get("_http"), "mode": ret_mode_of(r), "body": r}


def put_retention(cand, region, mode):
    RET_MODE["ak"] = cand["ak"]
    RET_MODE["sk"] = cand["sk"]
    r = _raw_retention("PUT", region, {"mode": mode})
    return {"http": r.get("_http"), "mode": ret_mode_of(r), "body": r}


def ret_mode_of(resp):
    """Pure: extract retention mode from raw response dict."""
    if not isinstance(resp, dict):
        return ""
    for k in ("mode", "dataRetentionMode", "data_retention_mode"):
        v = resp.get(k)
        if isinstance(v, str) and v:
            return v
    dr = resp.get("dataRetention") or resp.get("DataRetention")
    if isinstance(dr, dict):
        for k in ("mode", "dataRetentionMode"):
            v = dr.get(k)
            if isinstance(v, str) and v:
                return v
    return ""


def restore_mode(orig):
    """Pure: what mode to PUT to restore the pre-check state."""
    o = (orig or "").strip().lower()
    if o in ("aws_review", "inherit", "none"):
        return o
    return "inherit"


# ---------------- stats / volleys ----------------
def stats(recs, plane, wall):
    n = len(recs)
    ok = [r for r in recs if r.get("cls") == "ok" and r.get("http") == 200]
    n429 = len([r for r in recs if r.get("cls") == "429"])
    nden = len([r for r in recs if r.get("cls") == "deny"])
    nerr = len([r for r in recs if r.get("cls") not in ("ok", "429", "deny")])
    chars = sum(int(r.get("chars") or 0) for r in ok)
    lats = [float(r.get("lat") or 0) for r in recs if r.get("lat")]
    spreads = [int(r.get("barrier_spread_ms") or 0) for r in recs if r.get("barrier_spread_ms")]
    return {
        "plane": plane, "n": n, "ok": len(ok), "n429": n429, "deny": nden, "err": nerr,
        "chars": chars, "wall_s": wall,
        "chars_s": round(chars / float(wall), 3) if wall else 0.0,
        "rate429_pct": round(100.0 * n429 / n, 2) if n else 0.0,
        "ok_pct": round(100.0 * len(ok) / n, 2) if n else 0.0,
        "lat_avg": round(sum(lats) / len(lats), 3) if lats else 0.0,
        "spread_max_ms": max(spreads) if spreads else 0,
    }


def _volley(stage, n_lanes, rnd, sched, cand, fire_fn, model):
    if sched is None:
        sched = now()
    barrier = threading.Barrier(n_lanes)
    recs = []
    lock2 = threading.Lock()

    def one(lane):
        try:
            barrier.wait(timeout=30)
        except Exception:
            pass
        r = fire_fn(cand, stage, lane, rnd, sched, model)
        with lock2:
            recs.append(r)

    ths = [threading.Thread(target=one, args=(i,), daemon=True) for i in range(n_lanes)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=150)
    return recs


def _volley_cross(stage, n_lanes, rnd, sched, cand, im_model, op_model):
    if sched is None:
        sched = now()
    n = 2 * n_lanes
    barrier = threading.Barrier(n)
    recs = []
    lock2 = threading.Lock()

    def one(plane, lane):
        try:
            barrier.wait(timeout=30)
        except Exception:
            pass
        if plane == "im":
            r = im_fire(cand, stage, lane, rnd, sched, im_model)
        else:
            r = op_fire(cand, stage, lane, rnd, sched, op_model)
        with lock2:
            recs.append(r)

    ths = [threading.Thread(target=one, args=("im", i), daemon=True) for i in range(n_lanes)]
    ths += [threading.Thread(target=one, args=("op", i), daemon=True) for i in range(n_lanes)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=180)
    return recs


def phase_solo(stage, plane, cand, model, fname, fire_start):
    if now() - fire_start > FIRE_BUDGET - 90:
        return None
    t0 = now()
    recs = []
    fn = im_fire if plane == "im" else op_fire
    for rnd in range(ROUNDS):
        sched = t0 + rnd * (PHASE_SECS / float(ROUNDS))
        recs += _volley(stage, LANES, rnd, sched, cand, fn, model)
    with LOCK:
        with open(os.path.join(odir(), fname), "w", encoding="utf-8") as f:
            for r in recs:
                f.write(json.dumps(r, ensure_ascii=False, default=str)[:2000] + "\n")
    rem = t0 + PHASE_SECS - now()
    if rem > 0:
        time.sleep(rem)
    return stats(recs, plane, PHASE_SECS)


def phase_cross(stage, cand, im_model, op_model, fname, fire_start):
    if now() - fire_start > FIRE_BUDGET - 90:
        return None, None
    t0 = now()
    recs = []
    for rnd in range(ROUNDS):
        sched = t0 + rnd * (PHASE_SECS / float(ROUNDS))
        recs += _volley_cross(stage, LANES, rnd, sched, cand, im_model, op_model)
    with LOCK:
        with open(os.path.join(odir(), fname), "w", encoding="utf-8") as f:
            for r in recs:
                f.write(json.dumps(r, ensure_ascii=False, default=str)[:2000] + "\n")
    rem = t0 + PHASE_SECS - now()
    if rem > 0:
        time.sleep(rem)
    imr = [r for r in recs if r.get("plane") == "im"]
    opr = [r for r in recs if r.get("plane") == "op"]
    return stats(imr, "im", PHASE_SECS), stats(opr, "op", PHASE_SECS)


# ---------------- keys / preflight / wait ----------------
CALLS = {"n": 0}


def bump_call():
    with LOCK:
        CALLS["n"] += 1
    return CALLS["n"]


def load_keys():
    raw = os.environ.get("GOLDSTACK3_KEYS") or ""
    if not raw:
        raise RuntimeError("GOLDSTACK3_KEYS missing")
    j = json.loads(raw)
    if not isinstance(j, dict):
        raise RuntimeError("sealed payload not a dict")
    if j.get("tag") != TAG:
        raise RuntimeError("tag mismatch")
    cands = j.get("cands") or []
    if not isinstance(cands, list) or len(cands) < 1:
        raise RuntimeError("no cands")
    out = []
    for c in cands:
        if not isinstance(c, dict) or not c.get("ak") or not c.get("sk"):
            raise RuntimeError("bad cand")
        c = dict(c)
        c["acct_sha12"] = sha12(c.get("acct") or "")
        out.append(c)
    return j, out


def preflight_mode():
    t0 = int(os.environ.get("T0_EPOCH") or 0)
    res = {"tag": TAG, "intent": INTENT, "t0_epoch": t0,
           "t0_iso": iso(t0) if t0 else "", "sync_t0": os.environ.get("SYNC_T0", "")}
    ok = True
    msgs = []
    try:
        j, cands = load_keys()
    except Exception as e:
        ok = False
        msgs.append("keys: " + str(e)[:200])
        cands, j = [], {}
    res["n_cands"] = len(cands)
    if cands:
        c = cands[0]
        res["acct_sha12"] = c["acct_sha12"]
        res["acct_match"] = (c["acct_sha12"] == EXPECT_ACCT12)
        if not res["acct_match"]:
            ok = False
            msgs.append("acct mismatch")
        for f in ("ak", "sk"):
            if sha12(c[f]) != c.get(f + "_sha12", ""):
                ok = False
                msgs.append(f + " sha12 mismatch")
        if j.get("t0") and int(j["t0"]) != t0:
            ok = False
            msgs.append("t0 sealed!=env")
        if j.get("intent") and str(j["intent"]) != INTENT:
            ok = False
            msgs.append("intent mismatch")
    if t0 <= 0:
        ok = False
        msgs.append("t0 missing")
    try:
        import boto3
        res["boto3"] = getattr(boto3, "__version__", "?")
    except Exception as e:
        ok = False
        msgs.append("boto3 missing: " + str(e)[:100])
    res["ok"] = ok
    res["msgs"] = msgs
    write_json("preflight.json", res)
    log("preflight", ok=ok, n=res.get("n_cands"), acct_sha12=res.get("acct_sha12", ""), msgs=msgs[:5])
    return 0 if ok else 10


def wait_mode():
    t0 = int(os.environ.get("T0_EPOCH") or 0)
    rem = t0 - now()
    if rem <= 5:
        log("wait", rem=round(rem, 1), skip=True)
        return 0
    s = min(WAIT_SLEEP, max(0.0, rem - 3.0))
    time.sleep(s)
    log("wait", slept=round(s, 1), rem=round(t0 - now(), 1))
    return 0


def judge_five(solo_im, cross_im, solo_op, cross_op, im_ok, op_ok):
    """Five-tier judge hint: ADDITIVE / SHARED / MIXED_n / BLOCKED / PARTIAL (+GONE codes)."""
    def verdict(v, why=None, **extra):
        d = {"verdict": v}
        if why:
            d["why"] = why
        d.update(extra)
        return d

    if not im_ok and not op_ok:
        return verdict("BLOCKED", "both_gated")
    if not im_ok:
        return verdict("GOLDSTACK3_IM_GONE")
    if not op_ok:
        return verdict("GOLDSTACK3_OP_GONE")
    if not all([solo_im, cross_im, solo_op, cross_op]):
        return verdict("BLOCKED", "phase_missing")
    if any((m or {}).get("n", 0) == 0 for m in (solo_im, cross_im, solo_op, cross_op)):
        return verdict("BLOCKED", "no_phase_data")
    planned = LANES * ROUNDS
    if any((m or {}).get("n", 0) < planned * 0.5 for m in (solo_im, cross_im, solo_op, cross_op)):
        return verdict("PARTIAL", "coverage_below_50pct")
    planes = {}
    for p, (s, c) in (("im", (solo_im, cross_im)), ("op", (solo_op, cross_op))):
        d = abs((c.get("rate429_pct") or 0) - (s.get("rate429_pct") or 0))
        sc = s.get("chars_s") or 0
        r = ((c.get("chars_s") or 0) / sc) if sc > 0 else None
        planes[p] = {"delta429_pp": round(d, 2),
                     "ratio_chars": (round(r, 3) if r is not None else None)}
    okp = [p for p, v in planes.items()
           if v["delta429_pp"] <= 10 and v["ratio_chars"] is not None and v["ratio_chars"] >= 0.8]
    bad = [p for p, v in planes.items()
           if v["delta429_pp"] >= 15 or (v["ratio_chars"] is not None and v["ratio_chars"] < 0.5)]
    if len(okp) == 2:
        v = "ADDITIVE"
    elif bad:
        v = "SHARED"
    else:
        v = "MIXED_%d" % len(okp)
    return verdict(v, planes=planes)


# ---------------- fire ----------------
def do_s5(cand, ret):
    try:
        if ret.get("changed"):
            rm = restore_mode(ret.get("orig"))
            p = put_retention(cand, REGION, rm)
            rb = get_retention(cand)
            out = {"stage": "S5", "restored_to": rm,
                   "put": {"http": p["http"], "mode": p["mode"]},
                   "readback": {"http": rb["http"], "mode": rb["mode"]}}
        else:
            rb = get_retention(cand)
            out = {"stage": "S5", "restored_to": None,
                   "readback": {"http": rb["http"], "mode": rb["mode"]}}
    except Exception as e:
        out = {"stage": "S5", "error": str(e)[:200]}
    write_json("fires_s5.json", out)
    return out


def fire_mode():
    t0 = int(os.environ.get("T0_EPOCH") or 0)
    fs = now()
    if fs < t0 - 30:
        write_json("plan.json", {"tag": TAG, "status": "too_early", "now": iso(fs), "t0": iso(t0)})
        write_json("FINAL.json", {"tag": TAG, "status": "too_early", "now": iso(fs), "t0": iso(t0)})
        log("fire", too_early=True, now=iso(fs))
        return 9
    write_json("plan.json", {
        "tag": TAG, "t0": iso(t0), "fire_start": iso(fs),
        "phase_secs": PHASE_SECS, "rounds": ROUNDS, "lanes": LANES, "gap": GAP_SECS,
        "cap": CAP, "control_max": CONTROL_MAX,
        "plans": {"s2_im_solo": LANES * ROUNDS, "s2_op_solo": LANES * ROUNDS,
                  "s3_cross": 2 * LANES * ROUNDS, "s4_max": S4_MAX},
        "models": {"im_fable": MODEL_IM_FABLE, "im_opus": MODEL_IM_OPUS, "op": MODEL_OP},
    })
    j, cands = load_keys()
    cand = cands[0]
    final = {"tag": TAG, "intent": INTENT, "status": "fired", "t0": iso(t0),
             "fire_start": iso(fs), "acct_sha12": cand["acct_sha12"],
             "models": {"im_fable": MODEL_IM_FABLE, "im_opus": MODEL_IM_OPUS, "op": MODEL_OP}}
    try:
        s0 = sts_who(cand)
        s0["stage"] = "S0"
        write_json("fires_s0.json", s0)
        log("S0", ok=s0.get("ok"), acct_sha12=s0.get("acct_sha12"),
            match=s0.get("acct_match"), http=s0.get("http"))
        if not s0.get("ok") or not s0.get("acct_match"):
            final.update({"status": "blocked_sts", "s0": s0})
            write_json("FINAL.json", final)
            return 11
        s1 = []
        ret = {"orig": "", "changed": False, "get": None, "put": None}
        r_imf = im_fire(cand, "S1", 0, 0, None, MODEL_IM_FABLE)
        r_imf["step"] = "im_fable"
        s1.append(r_imf)
        im_model = None
        im_ok = (r_imf.get("cls") == "ok")
        if im_ok:
            im_model = MODEL_IM_FABLE
        elif is_retention_err(r_imf.get("error", "")):
            try:
                g = get_retention(cand)
                ret["get"] = {"http": g["http"], "mode": g["mode"]}
                ret["orig"] = g["mode"]
                p = put_retention(cand, REGION, "aws_review")
                ret["put"] = {"http": p["http"], "mode": p["mode"]}
                ret["changed"] = True
            except Exception as e:
                ret["get_error"] = str(e)[:200]
            r2 = im_fire(cand, "S1", 0, 0, None, MODEL_IM_FABLE)
            r2["step"] = "im_fable_retry"
            s1.append(r2)
            im_ok = (r2.get("cls") == "ok")
            if im_ok:
                im_model = MODEL_IM_FABLE
        if not im_ok:
            r_imo = im_fire(cand, "S1", 0, 0, None, MODEL_IM_OPUS)
            r_imo["step"] = "im_opus"
            s1.append(r_imo)
            im_ok = (r_imo.get("cls") == "ok")
            if im_ok:
                im_model = MODEL_IM_OPUS
        r_op = op_fire(cand, "S1", 0, 0, None, MODEL_OP)
        r_op["step"] = "op"
        s1.append(r_op)
        op_ok = (r_op.get("cls") == "ok")
        write_json("fires_s1.json", s1)
        log("S1", im_ok=im_ok, im_model=im_model, op_ok=op_ok,
            ret_orig=ret.get("orig"), ret_changed=ret["changed"])
        final["s1"] = {"im_ok": im_ok, "im_model": im_model, "op_ok": op_ok, "ret": ret}
        if not im_ok:
            final.update({"status": "im_gone", "code": "GOLDSTACK3_IM_GONE"})
            final["s5"] = do_s5(cand, ret)
            write_json("FINAL.json", final)
            log("fire", done=True, code=final["code"])
            return 7
        if not op_ok:
            final.update({"status": "op_gone", "code": "GOLDSTACK3_OP_GONE"})
            final["s5"] = do_s5(cand, ret)
            write_json("FINAL.json", final)
            log("fire", done=True, code=final["code"])
            return 6
        m_is = phase_solo("S2I", "im", cand, im_model, "fires_s2_im_solo.jsonl", fs)
        log("S2I", **(m_is or {"skipped": "budget"}))
        time.sleep(GAP_SECS)
        m_os = phase_solo("S2O", "op", cand, MODEL_OP, "fires_s2_op_solo.jsonl", fs)
        log("S2O", **(m_os or {"skipped": "budget"}))
        time.sleep(GAP_SECS)
        m_ix, m_ox = phase_cross("S3C", cand, im_model, MODEL_OP, "fires_s3_cross.jsonl", fs)
        log("S3C", im=m_ix, op=m_ox)
        s4 = []
        extra = j.get("cands2") or []
        if extra:
            for i, c2 in enumerate(extra[:S4_MAX]):
                c2 = dict(c2)
                c2["acct_sha12"] = sha12(c2.get("acct") or "")
                s4.append(op_fire(c2, "S4", i, 0, None, MODEL_OP))
            log("S4", n=len(s4), ok=len([r for r in s4 if r.get("cls") == "ok"]))
        else:
            s4 = [{"stage": "S4", "skipped": "no_extra_cands_in_sealed"}]
            log("S4", skipped=True)
        with open(os.path.join(odir(), "fires_s4.jsonl"), "w", encoding="utf-8") as f:
            for r in s4:
                f.write(json.dumps(r, ensure_ascii=False, default=str)[:2000] + "\n")
        final.update({
            "status": "measured", "code": "GOLDSTACK3_MEASURED",
            "phases": {"s2_im_solo": m_is, "s2_op_solo": m_os,
                       "s3_cross_im": m_ix, "s3_cross_op": m_ox},
            "s4": {"n": len([r for r in s4 if r.get("http")]),
                   "ok": len([r for r in s4 if r.get("cls") == "ok"]),
                   "skipped": bool(not extra)},
        })
        final["judge_hint"] = judge_five(m_is, m_ix, m_os, m_ox, im_ok, op_ok)
        final["s5"] = do_s5(cand, ret)
        final["fire_end"] = iso()
        final["fire_wall_s"] = round(now() - fs, 1)
        final["calls_total"] = CALLS["n"]
        write_json("FINAL.json", final)
        log("fire", done=True, code=final["code"], judge=final["judge_hint"].get("verdict"),
            calls=CALLS["n"])
        return 0
    except Exception as e:
        final.update({"status": "fire_crash", "error": str(e)[:300],
                      "traceback_head": traceback.format_exc()[:1500]})
        write_json("FINAL.json", final)
        log("fire", crash=True, err=str(e)[:200])
        return 12


# ---------------- sum ----------------
def sum_mode():
    t0 = int(os.environ.get("T0_EPOCH") or 0)
    final = read_json("FINAL.json", {}) or {}
    s2i = read_jsonl("fires_s2_im_solo.jsonl")
    s2o = read_jsonl("fires_s2_op_solo.jsonl")
    s3 = read_jsonl("fires_s3_cross.jsonl")
    m_is = stats(s2i, "im", PHASE_SECS) if s2i else None
    m_os = stats(s2o, "op", PHASE_SECS) if s2o else None
    m_ix = stats([r for r in s3 if r.get("plane") == "im"], "im", PHASE_SECS) if s3 else None
    m_ox = stats([r for r in s3 if r.get("plane") == "op"], "op", PHASE_SECS) if s3 else None
    s1 = read_json("fires_s1.json", []) or []
    im_ok = any(str(r.get("step", "")).startswith("im_") and r.get("cls") == "ok" for r in s1)
    op_ok = any(r.get("step") == "op" and r.get("cls") == "ok" for r in s1)
    code = final.get("code")
    if final.get("status") == "measured" or not code:
        jh = judge_five(m_is, m_ix, m_os, m_ox, im_ok, op_ok)
    else:
        jh = {"verdict": code}
    out = {"tag": TAG, "t0": iso(t0) if t0 else "",
           "final_status": final.get("status"),
           "phases": {"s2_im_solo": m_is, "s2_op_solo": m_os,
                      "s3_cross_im": m_ix, "s3_cross_op": m_ox},
           "s1_im_ok": im_ok, "s1_op_ok": op_ok, "judge": jh,
           "s5": final.get("s5"), "s4": final.get("s4")}
    if m_is and m_ix:
        out["im_delta429_pp"] = round(abs((m_ix.get("rate429_pct") or 0) - (m_is.get("rate429_pct") or 0)), 2)
        sc = m_is.get("chars_s") or 0
        out["im_ratio_chars"] = round((m_ix.get("chars_s") or 0) / sc, 3) if sc > 0 else None
    if m_os and m_ox:
        out["op_delta429_pp"] = round(abs((m_ox.get("rate429_pct") or 0) - (m_os.get("rate429_pct") or 0)), 2)
        sc = m_os.get("chars_s") or 0
        out["op_ratio_chars"] = round((m_ox.get("chars_s") or 0) / sc, 3) if sc > 0 else None
    write_json("JUDGE.json", out)
    log("sum", judge=jh.get("verdict"), final=final.get("status"))
    return 0


# ---------------- selftests ----------------
def keystest():
    kw = op_kwargs(MODEL_OP)
    assert set(kw.keys()) == {"input", "targetModelId"}, list(kw.keys())
    assert "inferenceConfig" not in json.dumps(kw)
    assert kw["input"]["textPrompt"]["text"] == PROMPT_OP
    body = im_body()
    assert set(body.keys()) == {"anthropic_version", "max_tokens", "messages"}, list(body.keys())
    assert classify("") == "ok"
    fake = [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AB"}}}},
            {"analyzePromptEvent": {"text": "zz"}},
            {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "CDE"}}}}]
    assert parse_op_events(fake) == "ABCDE", parse_op_events(fake)

    class FakeRT:
        def optimize_prompt(self, **kw2):
            assert set(kw2.keys()) == {"input", "targetModelId"}, list(kw2.keys())
            assert "inferenceConfig" not in json.dumps(kw2)
            return {"optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "391"}}}}],
                    "ResponseMetadata": {"RequestId": "selftest", "HTTPStatusCode": 200}}

    r = FakeRT().optimize_prompt(**op_kwargs(MODEL_OP))
    assert parse_op_events(r["optimizedPrompt"]) == "391"
    return "KEYSTEST_OK"


def events7():
    evs = [
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AB"}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "CD"}}}},
        {"analyzePromptEvent": {"text": "IGNORE"}},
        {"unknown": {"x": 1}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "EF"}}}},
        {"optimizedPromptEvent": {}},
        {"finalResponse": {"text": "IGNORE2"}},
    ]
    txt = parse_op_events(evs)
    assert txt == "ABCDEF", txt
    return "EVENTS7_OK chars=%d" % len(txt)


def stubplan():
    plan = {"s2_im_solo": LANES * ROUNDS, "s2_op_solo": LANES * ROUNDS,
            "s3_cross": 2 * LANES * ROUNDS}
    total = sum(plan.values())
    assert total == 64, total
    assert total + CONTROL_MAX + 2 * S4_MAX <= CAP, "cap headroom"
    pairs = set()
    for plane in ("im", "op"):
        for lane in range(LANES):
            pairs.add((plane, lane))
    assert len(pairs) == 16, len(pairs)
    assert LANES <= 8
    assert len(set(range(LANES))) == LANES
    return {"status": "STUBPLAN_OK", "plan": plan, "total": total,
            "cap": CAP, "control_max": CONTROL_MAX}


def barriertest():
    n = 16
    barrier = threading.Barrier(n)
    stamps = []
    lock2 = threading.Lock()

    def w():
        barrier.wait(timeout=10)
        with lock2:
            stamps.append(now())

    ths = [threading.Thread(target=w) for _ in range(n)]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    spread = max(stamps) - min(stamps)
    assert len(stamps) == n
    assert spread < 1.5, spread
    return {"status": "BARRIERTEST_OK", "n": n, "spread_ms": int(spread * 1000)}


def classifytest():
    cases = {
        "": "ok",
        "ThrottlingException Too many requests": "429",
        "AccessDeniedException not authorized to perform": "deny",
        "ValidationException Operation not allowed": "deny",
        "ValidationException data retention mode 'default' is not available for this model": "ret",
        "UnrecognizedClientException The security token included in the request is invalid": "auth",
        "SomethingWeird": "err",
    }
    for k, v in cases.items():
        got = classify(k)
        assert got == v, (k, got, v)
    return "CLASSIFYTEST_OK n=%d" % len(cases)


def retstub():
    assert ret_mode_of({"mode": "inherit"}) == "inherit"
    assert ret_mode_of({"dataRetention": {"mode": "aws_review"}}) == "aws_review"
    assert ret_mode_of({"_http": 200}) == ""
    assert ret_mode_of(None) == ""
    assert restore_mode("") == "inherit"
    assert restore_mode("aws_review") == "aws_review"
    assert restore_mode("inherit") == "inherit"
    assert is_retention_err("ValidationException data retention mode 'default' is not available for this model")
    assert not is_retention_err("ValidationException Operation not allowed")
    return "RETSTUB_OK"


def mkstat(plane, n, ok, n429, chars, wall=60):
    return {"plane": plane, "n": n, "ok": ok, "n429": n429, "deny": 0,
            "err": n - n429 - ok, "chars": chars, "wall_s": wall,
            "chars_s": round(chars / float(wall), 3),
            "rate429_pct": round(100.0 * n429 / n, 2) if n else 0.0,
            "ok_pct": round(100.0 * ok / n, 2) if n else 0.0,
            "lat_avg": 0.1, "spread_max_ms": 5}


def judgetest():
    s = judge_five(mkstat("im", 16, 16, 0, 1600), mkstat("im", 16, 16, 0, 1600),
                   mkstat("op", 16, 16, 0, 1600), mkstat("op", 16, 16, 0, 1600), True, True)
    assert s["verdict"] == "ADDITIVE", s
    s = judge_five(mkstat("im", 16, 16, 0, 1600), mkstat("im", 16, 8, 8, 800),
                   mkstat("op", 16, 16, 0, 1600), mkstat("op", 16, 16, 0, 1600), True, True)
    assert s["verdict"] == "SHARED", s
    s = judge_five(mkstat("im", 16, 16, 0, 1600), mkstat("im", 16, 16, 0, 1600),
                   mkstat("op", 16, 16, 0, 1600), mkstat("op", 16, 14, 2, 1440), True, True)
    assert s["verdict"] == "MIXED_1", s
    s = judge_five(None, None, None, None, True, True)
    assert s["verdict"] == "BLOCKED", s
    s = judge_five(mkstat("im", 4, 4, 0, 400), mkstat("im", 4, 4, 0, 400),
                   mkstat("op", 4, 4, 0, 400), mkstat("op", 4, 4, 0, 400), True, True)
    assert s["verdict"] == "PARTIAL", s
    s = judge_five(None, None, None, None, False, True)
    assert s["verdict"] == "GOLDSTACK3_IM_GONE", s
    s = judge_five(None, None, None, None, True, False)
    assert s["verdict"] == "GOLDSTACK3_OP_GONE", s
    return "JUDGETEST_OK"


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "PREFLIGHT":
        return preflight_mode()
    if mode == "WAIT":
        return wait_mode()
    if mode == "FIRE":
        return fire_mode()
    if mode == "SUM":
        return sum_mode()
    if mode == "KEYSTEST":
        print(keystest())
        return 0
    if mode == "EVENTS7":
        print(events7())
        return 0
    if mode == "STUBPLAN":
        print(json.dumps(stubplan()))
        return 0
    if mode == "BARRIERTEST":
        print(json.dumps(barriertest()))
        return 0
    if mode == "CLASSIFYTEST":
        print(classifytest())
        return 0
    if mode == "RETSTUB":
        print(retstub())
        return 0
    if mode == "JUDGETEST":
        print(judgetest())
        return 0
    sys.stderr.write("unknown mode %r\n" % mode)
    return 2


if __name__ == "__main__":
    sys.exit(main())
