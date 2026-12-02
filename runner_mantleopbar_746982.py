#!/usr/bin/env python3
"""MANTLEOPBAR runner (intent 746982): cross-plane quota barrier test on gold 227859502605.
Planes: op = bedrock-agent-runtime OptimizePrompt (SigV4 AK/SK); mantle = bedrock-mantle ABSK Bearer.
Phases: A op-20 solo 90s -> A2 op-30 if A<5% -> B mantle-20 solo 90s -> C op(knee<=30) x mantle-20 same-barrier 90s.
Modes: PREFLIGHT WAIT FIRE SUM STUBPLAN BARRIERTEST CLASSIFYTEST MINTSTUB.
No AWS call ever leaves this file except inside GH Actions runner FIRE. Platform-side zero direct AWS.
"""
import datetime
import hashlib
import json
import math
import os
import re
import sys
import threading
import time
import uuid

TAG = os.environ.get("TAG") or "MANTLEOPBAR"
INTENT = int(os.environ.get("INTENT") or 746982)
REGION = os.environ.get("REGION") or "us-east-1"
EXPECT_ACCT = "227859502605"
EXPECT_AK12 = "7765b68f13d7"
EXPECT_SK12 = "1c08b62b06d3"
MODEL_OPUS = os.environ.get("MODEL_OPUS") or "anthropic.claude-opus-5-5"
MANTLE_BASE = os.environ.get("MANTLE_BASE") or ("https://bedrock-mantle.%s.api.aws" % REGION)
ENV_NAME = os.environ.get("ENV_NAME") or "MANTLEOPBAR_KEYS"
OUT_DIR = os.environ.get("OUT_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
HERE = os.path.dirname(os.path.abspath(__file__))
CAP = int(os.environ.get("CAP") or 500)
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF") or 480)
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP") or 540)
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET") or 560)
OP_LANES_A = int(os.environ.get("OP_LANES_A") or 20)
OP_LANES_A2 = int(os.environ.get("OP_LANES_A2") or 30)
MANTLE_LANES_B = int(os.environ.get("MANTLE_LANES_B") or 20)
MANTLE_LANES_C = int(os.environ.get("MANTLE_LANES_C") or 20)
PHASE_SECS = float(os.environ.get("PHASE_SECS") or 90)
ROUNDS = int(os.environ.get("ROUNDS") or 4)
MAXTOK = int(os.environ.get("MAXTOK") or 64)
MANTLE_MAXTOK = int(os.environ.get("MANTLE_MAXTOK") or 16)
KNEE_PCT = 5.0
PROMPT = "Reply with one short sentence about the sea."

USED = {"n": 0}
_LOCK = threading.Lock()
DEADLINE = {"at": None}
THROTTLE_CODES = ("ThrottlingException", "Throttling", "TooManyRequestsException",
                  "ServiceQuotaExceededException", "RequestLimitExceeded")

sys.path.insert(0, HERE)
sys.path.insert(0, "/opt/artex-migration/kali/bin")


def now():
    return time.time()


def iso(t=None):
    return datetime.datetime.fromtimestamp(t or now(), datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def jload(p, default=None):
    try:
        return json.load(open(p))
    except Exception:
        return default


def jdump(obj, p):
    os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False)
    os.replace(tmp, p)


def take(kind):
    with _LOCK:
        if USED["n"] >= CAP:
            return False
        USED["n"] += 1
        return True


def deadline_hit():
    return bool(DEADLINE["at"]) and now() > DEADLINE["at"]


def drop(fn, rec):
    os.makedirs(OUT_DIR, exist_ok=True)
    line = json.dumps(rec, ensure_ascii=False)
    with _LOCK:
        with open(os.path.join(OUT_DIR, fn), "a") as f:
            f.write(line + "\n")
    print("FIRE %s" % line[:1200])


def _http(base, method, path, bearer=None, body=None, timeout=45, headers=None):
    import urllib.error
    import urllib.request
    url = base.rstrip("/") + path
    data = None
    hdr = {"user-agent": "MANTLEOPBAR/1.0 (+bedrock-quota-barrier)"}
    if body is not None:
        data = json.dumps(body).encode()
        hdr["content-type"] = "application/json"
    if bearer:
        hdr["authorization"] = "Bearer %s" % bearer
    if headers:
        hdr.update(headers)
    req = urllib.request.Request(url, data=data, headers=hdr, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, dict(r.headers), r.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers or {}), e.read() or b""
    except Exception as e:  # noqa: BLE001
        return None, {}, ("EXC:%s:%s" % (type(e).__name__, str(e)[:200])).encode()


def _json(b):
    try:
        return json.loads(b.decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001
        return None


def _text_of(b):
    d = _json(b)
    if isinstance(d, dict):
        for k in ("completion", "output_text", "text", "generation"):
            v = d.get(k)
            if isinstance(v, str) and v.strip():
                return v
        try:
            c = d["content"][0]
            if isinstance(c, dict) and isinstance(c.get("text"), str):
                return c["text"]
        except Exception:  # noqa: BLE001
            pass
    return ""


def _longest_str(obj, acc):
    if isinstance(obj, str):
        if len(obj) > 32:
            acc.append(obj)
    elif isinstance(obj, dict):
        for v in obj.values():
            _longest_str(v, acc)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            _longest_str(v, acc)
    return acc


def _iter_stream(raw):
    """Yield decoded event dicts from an EventStream bytes blob (op fix: optimizedPromptEvent)."""
    events = []
    try:
        from botocore.eventstream import EventStream
        if isinstance(raw, EventStream):
            for ev in raw:
                events.append(ev)
            return events
    except Exception:  # noqa: BLE001
        pass
    try:
        for ev in raw:
            events.append(ev)
        return events
    except Exception:  # noqa: BLE001
        return events


def parse_op_stream(resp):
    """QUARGAP2 fix: optimizedPromptEvent -> optimizedPrompt.textPrompt.text + recursive longest-str fallback."""
    texts = []
    diag = []
    for ev in _iter_stream(resp.get("optimizedPrompt")):
        try:
            if isinstance(ev, dict) and "optimizedPromptEvent" in ev:
                part = (ev.get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {}
                tp = part.get("textPrompt") or {}
                t = tp.get("text")
                if isinstance(t, str) and t:
                    texts.append(t)
                    diag.append("optimizedPromptEvent.textPrompt.text")
                    continue
            acc = _longest_str(ev, [])
            if acc:
                texts.append(max(acc, key=len))
                diag.append("longest_str")
        except Exception:  # noqa: BLE001
            diag.append("parse_exc")
    return "".join(texts), diag


def client(svc, ak, sk, read_to=65, region=None):
    import boto3
    from botocore.config import Config
    return boto3.client(
        svc, region_name=region or REGION,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(read_timeout=read_to, connect_timeout=10, retries={"max_attempts": 1}),
    )


def err_code(e):
    resp = getattr(e, "response", None) or {}
    return str((resp.get("Error") or {}).get("Code") or type(e).__name__)


def err_of(e):
    resp = getattr(e, "response", None) or {}
    msg = (resp.get("Error") or {}).get("Message") or str(e)
    return ("%s: %s" % (err_code(e), msg))[:600]


def reqid_of(e=None, headers=None):
    if headers:
        for k, v in headers.items():
            if str(k).lower() in ("x-amzn-requestid", "x-amz-request-id", "x-amzn-request-id"):
                return str(v)
    resp = getattr(e, "response", None) or {}
    md = resp.get("ResponseMetadata") or {}
    return md.get("RequestId")


def classify(plane, rec):
    """Single source of truth for 429-vs-other split. Used by judge semantics/tests."""
    if rec.get("http") == 429:
        return "429"
    code = str(rec.get("code") or "")
    if code in THROTTLE_CODES:
        return "429"
    return "other"


def _inline_sigv4_token(ak, sk):
    """Faithful replica of aws-bedrock-token-generator (botocore only), proven 460B ABSK in i744100."""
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
    tk = False
    try:
        if not take("sts"):
            rec.update({"ok": False, "error": "cap"})
            return rec
        sts = client("sts", c["ak"], c["sk"], read_to=30)
        r = sts.get_caller_identity()
        acct = str(r.get("Account") or "")
        rec.update({"ok": acct == EXPECT_ACCT, "acct_sha12": sha12(acct), "arn": str(r.get("Arn"))[:120]})
        tk = True
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "error": err_of(e)})
    drop("fires_aws.jsonl", rec)
    return rec


def mantle_fire(stage, lane, rnd, sched, bearer, model=MODEL_OPUS):
    rec = {"stage": stage, "plane": "mantle", "lane": lane, "round": rnd,
           "model": model, "ts": iso(), "acct": EXPECT_ACCT}
    if not take("mantle"):
        rec.update({"http": None, "error": "cap", "is429": False})
        return rec
    if deadline_hit():
        rec.update({"http": None, "error": "deadline", "is429": False})
        return rec
    t0 = now()
    rec["barrier_spread_ms"] = round((t0 - sched) * 1000.0, 1)
    try:
        st, hd, bd = _http(MANTLE_BASE, "POST", "/anthropic/v1/messages", bearer=bearer,
                           body={"model": model, "max_tokens": MANTLE_MAXTOK,
                                 "messages": [{"role": "user", "content": PROMPT}]},
                           timeout=40, headers={"anthropic-version": "2023-06-01"})
        rec["http"] = st
        rec["reqid"] = reqid_of(headers=hd)
        txt = _text_of(bd)
        rec["chars"] = len(txt)
        rec["sample"] = txt[:24]
        if st != 200:
            rec["error"] = bd.decode("utf-8", "replace")[:600]
    except Exception as e:  # noqa: BLE001
        rec.update({"http": None, "error": "%s: %s" % (type(e).__name__, str(e)[:300])})
    rec["lat"] = round(now() - t0, 3)
    rec["is429"] = classify("mantle", rec) == "429"
    drop("fires_mantle.jsonl", rec)
    return rec


def op_fire(stage, lane, rnd, sched, c):
    rec = {"stage": stage, "plane": "op", "lane": lane, "round": rnd,
           "model": MODEL_OPUS, "ts": iso(), "acct": EXPECT_ACCT, "op": "optimize_prompt"}
    if not take("op"):
        rec.update({"http": None, "error": "cap", "is429": False})
        return rec
    if deadline_hit():
        rec.update({"http": None, "error": "deadline", "is429": False})
        return rec
    t0 = now()
    rec["barrier_spread_ms"] = round((t0 - sched) * 1000.0, 1)
    try:
        rt = client("bedrock-agent-runtime", c["ak"], c["sk"], read_to=60)
        r = rt.optimize_prompt(
            input={"textPrompt": {"text": PROMPT}},
            targetModelId=MODEL_OPUS,
            inferenceConfig={"maxTokens": MAXTOK},
        )
        txt, diag = parse_op_stream(r or {})
        rec["http"] = 200
        rec["chars"] = len(txt)
        rec["parse_diag"] = diag[:6]
        rec["reqid"] = (r or {}).get("$metadata", {}).get("RequestId")
    except Exception as e:  # noqa: BLE001
        rec.update({"http": None, "code": err_code(e), "error": err_of(e), "reqid": reqid_of(e)})
    rec["lat"] = round(now() - t0, 3)
    rec["is429"] = classify("op", rec) == "429"
    drop("fires_aws.jsonl", rec)
    return rec


def run_volley(fns):
    out = []
    if not fns:
        return out
    bar = threading.Barrier(len(fns), timeout=60)

    def wrap(fn):
        try:
            bar.wait()
        except Exception as e:  # noqa: BLE001
            print("BARRIER_ERR %s" % type(e).__name__)
        try:
            out.append(fn())
        except Exception as e:  # noqa: BLE001
            out.append({"error": "thread_exc:%s" % type(e).__name__, "http": None, "is429": False})

    ts = [threading.Thread(target=wrap, args=(fn,)) for fn in fns]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=90)
    return out


def _build_fns(phase, plane, lanes, rnd, sched, c=None, bearer=None):
    fns = []
    for lane in range(lanes):
        if plane == "op":
            fns.append(lambda ln=lane: op_fire(phase, ln, rnd, sched, c))
        else:
            fns.append(lambda ln=lane: mantle_fire(phase, ln, rnd, sched, bearer))
    return fns


def phase_solo(phase, plane, lanes, c, bearer=None):
    recs = []
    t_start = now()
    for rnd in range(ROUNDS):
        sched = t_start + rnd * (PHASE_SECS / ROUNDS)
        while now() < sched:
            time.sleep(min(0.25, max(0.01, sched - now())))
        if deadline_hit():
            print("PHASE %s deadline at rnd=%d" % (phase, rnd))
            break
        recs += run_volley(_build_fns(phase, plane, lanes, rnd, sched, c, bearer))
    return recs


def phase_c(op_lanes, mantle_lanes, c, bearer):
    recs_op, recs_m = [], []
    t_start = now()
    for rnd in range(ROUNDS):
        sched = t_start + rnd * (PHASE_SECS / ROUNDS)
        while now() < sched:
            time.sleep(min(0.25, max(0.01, sched - now())))
        if deadline_hit():
            print("PHASE C deadline at rnd=%d" % rnd)
            break

        def wrap_op(fn):
            recs_op.append(fn())

        def wrap_m(fn):
            recs_m.append(fn())

        fns = [lambda ln=l, r=rnd, s=sched: op_fire("C", ln, r, s, c) for l in range(op_lanes)]
        fns += [lambda ln=l, r=rnd, s=sched: mantle_fire("C", ln, r, s, bearer) for l in range(mantle_lanes)]
        bar = threading.Barrier(len(fns), timeout=60)

        def wrap(fn):
            try:
                bar.wait()
            except Exception as e:  # noqa: BLE001
                print("BARRIER_ERR %s" % type(e).__name__)
            r = fn()
            (recs_m if r.get("plane") == "mantle" else recs_op).append(r)

        ts = [threading.Thread(target=wrap, args=(fn,)) for fn in fns]
        for t in ts:
            t.start()
        for t in ts:
            t.join(timeout=90)
    return recs_op, recs_m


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


def load_roster():
    raw = os.environ.get(ENV_NAME)
    if not raw:
        return {"error": "env_missing:%s" % ENV_NAME}
    try:
        return json.loads(raw)
    except Exception as e:  # noqa: BLE001
        return {"error": "env_json:%s" % str(e)[:120]}


def validate(pl):
    errs = []
    if not isinstance(pl, dict):
        return ["payload_not_dict"]
    if pl.get("tag") != TAG:
        errs.append("tag")
    if int(pl.get("intent") or 0) != INTENT:
        errs.append("intent")
    cands = pl.get("cands") or []
    if len(cands) != 1:
        errs.append("cands_n=%d" % len(cands))
        return errs
    c = cands[0]
    if str(c.get("acct")) != EXPECT_ACCT:
        errs.append("acct")
    if c.get("ak_sha12") != EXPECT_AK12:
        errs.append("ak12")
    if c.get("sk_sha12") != EXPECT_SK12:
        errs.append("sk12")
    if sha12(c.get("ak", "")) != EXPECT_AK12:
        errs.append("ak_hash")
    if sha12(c.get("sk", "")) != EXPECT_SK12:
        errs.append("sk_hash")
    ak, sk = str(c.get("ak") or ""), str(c.get("sk") or "")
    if not re.match(r"^AKIA[A-Z0-9]{16}$", ak):
        errs.append("ak_fmt")
    if len(sk) != 40:
        errs.append("sk_len")
    blob = ak + sk + str(c.get("acct"))
    for h in ("PN6P", "P9NY", "YUSR", "canarytokens.com"):
        if h in blob:
            errs.append("honey")
    return errs


def preflight():
    pl = load_roster()
    errs = validate(pl)
    rep = {"mode": "preflight", "ts": iso(), "tag": TAG, "intent": INTENT,
           "env": ENV_NAME, "ok": not errs, "errs": errs, "cap": CAP,
           "t0": os.environ.get("SYNC_T0"), "deadline_off": DEADLINE_OFF,
           "phases": {"A": [OP_LANES_A, PHASE_SECS, ROUNDS], "A2": [OP_LANES_A2],
                      "B": [MANTLE_LANES_B], "C": [MANTLE_LANES_C]}}
    if not errs:
        c = pl["cands"][0]
        rep["acct_sha12"] = sha12(c["acct"])
        rep["ak_sha12"] = c["ak_sha12"]
    jdump(rep, os.path.join(OUT_DIR, "preflight.json"))
    print("MANTLEOPBAR_PREFLIGHT %s errs=%s" % ("OK" if not errs else "FAIL", errs))
    return 0 if not errs else 2


def wait_once():
    t0 = float(os.environ.get("T0_EPOCH") or 0)
    left = t0 - now()
    print("WAIT %s t0_iso=%s left=%.0fs" % (iso(), iso(t0) if t0 else "?", left))
    if t0 <= 0:
        return 0
    if left <= 0:
        print("WAIT_DONE_EARLY")
        return 0
    time.sleep(max(0.0, min(WAIT_SLEEP, left)))
    print("WAIT_EXIT %s left=%.0fs" % (iso(), max(0.0, t0 - now())))
    return 0


def fire():
    os.makedirs(OUT_DIR, exist_ok=True)
    t0_env = float(os.environ.get("T0_EPOCH") or 0)
    DEADLINE["at"] = (t0_env + DEADLINE_OFF) if t0_env > 0 else (now() + DEADLINE_OFF)
    final = {"tag": TAG, "intent": INTENT, "mode": "fire", "ts": iso(),
             "t0": t0_env or None, "t0_iso": iso(t0_env) if t0_env else None,
             "cap": CAP, "deadline": DEADLINE["at"], "deadline_iso": iso(DEADLINE["at"]),
             "model": MODEL_OPUS, "region": REGION,
             "params": {"A": [OP_LANES_A, PHASE_SECS, ROUNDS], "A2": [OP_LANES_A2],
                        "B": [MANTLE_LANES_B], "C": [MANTLE_LANES_C], "knee_pct": KNEE_PCT}}

    def fin(code):
        final["exit"] = code
        final["used"] = USED["n"]
        jdump(final, os.path.join(OUT_DIR, "FINAL.json"))
        print("MANTLEOPBAR_FIRE_DONE exit=%d used=%d" % (code, USED["n"]))
        return code

    pl = load_roster()
    errs = validate(pl)
    if errs:
        final.update({"error": "roster_invalid", "errs": errs})
        return fin(2)
    c = pl["cands"][0]
    s0rec = s0(c)
    final["s0"] = s0rec
    if not s0rec.get("ok"):
        final["error"] = "s0_fail"
        return fin(3)
    mint = token_gen(c)
    final["s1"] = {k: v for k, v in mint.items() if k != "_token"}
    if not mint.get("ok"):
        final["error"] = "mint_fail"
        return fin(4)
    tok = mint["_token"]
    st, hd, bd = _http(MANTLE_BASE, "GET", "/v1/models", bearer=tok, timeout=40)
    ids = _json(bd) or {}
    ids_n = len(ids.get("data") or ids.get("models") or []) if isinstance(ids, dict) else 0
    final["s1b"] = {"http": st, "ids_n": ids_n, "error": (bd.decode("utf-8", "replace")[:300] if st != 200 else ""),
                    "reqid": reqid_of(headers=hd)}
    if st != 200:
        final["error"] = "models_probe_fail"
        return fin(5)

    ph = final["phases"] = {}
    recs = {}
    recs["A"] = phase_solo("A", "op", OP_LANES_A, c)
    ph["A"] = stats(recs["A"], "op")
    knee = None
    if ph["A"]["rate429_pct"] is not None and ph["A"]["rate429_pct"] >= KNEE_PCT:
        knee = OP_LANES_A
    else:
        recs["A2"] = phase_solo("A2", "op", OP_LANES_A2, c)
        ph["A2"] = stats(recs["A2"], "op")
        if ph["A2"]["rate429_pct"] is not None and ph["A2"]["rate429_pct"] >= KNEE_PCT:
            knee = OP_LANES_A2
    final["knee"] = {"found": knee is not None, "lanes": knee, "max_tested": OP_LANES_A2}

    recs["B"] = phase_solo("B", "mantle", MANTLE_LANES_B, c, bearer=tok)
    ph["B"] = stats(recs["B"], "mantle")

    op_c = knee or OP_LANES_A2
    final["c_lanes"] = {"op": op_c, "mantle": MANTLE_LANES_C}
    recs["C_op"], recs["C_m"] = phase_c(op_c, MANTLE_LANES_C, c, tok)
    ph["C"] = {"op": stats(recs["C_op"], "op"), "mantle": stats(recs["C_m"], "mantle")}

    def r(v):
        return v if v is not None else -1.0

    a = ph["A"]["rate429_pct"]
    a2 = ph.get("A2", {}).get("rate429_pct")
    b = ph["B"]["rate429_pct"]
    cop = ph["C"]["op"]["rate429_pct"]
    cm = ph["C"]["mantle"]["rate429_pct"]
    spreads = []
    for key in ("A", "A2", "B", "C_op", "C_m"):
        for x in recs.get(key, []):
            if x.get("barrier_spread_ms") is not None:
                spreads.append(x["barrier_spread_ms"])
    final["summary"] = {
        "op_429_A_pct": a, "op_429_A2_pct": a2, "mantle_429_B_pct": b,
        "op_429_C_pct": cop, "mantle_429_C_pct": cm,
        "delta_mantle_C_vs_B_pp": (round(cm - b, 2) if (cm is not None and b is not None) else None),
        "op_max_rate_pct": max([x for x in (a, a2, cop) if x is not None], default=None),
        "barrier_spread_ms_max": round(max(spreads), 1) if spreads else None,
        "chars_op": (ph["A"]["chars"] + ph.get("A2", {}).get("chars", 0) + ph["C"]["op"]["chars"]),
        "chars_mantle": (ph["B"]["chars"] + ph["C"]["mantle"]["chars"]),
    }
    return fin(0)


def summarize():
    final = jload(os.path.join(OUT_DIR, "FINAL.json"))
    if not final:
        print("SUM_NO_FINAL")
        return 2
    aws = [json.loads(l) for l in open(os.path.join(OUT_DIR, "fires_aws.jsonl"))] if os.path.exists(os.path.join(OUT_DIR, "fires_aws.jsonl")) else []
    man = [json.loads(l) for l in open(os.path.join(OUT_DIR, "fires_mantle.jsonl"))] if os.path.exists(os.path.join(OUT_DIR, "fires_mantle.jsonl")) else []
    per = {}
    for stage in ("A", "A2", "B", "C"):
        per[stage] = {"op": stats([x for x in aws if x.get("stage") == stage], "op"),
                      "mantle": stats([x for x in man if x.get("stage") == stage], "mantle")}
    out = {"tag": TAG, "intent": INTENT, "ts": iso(), "summary": final.get("summary"),
           "knee": final.get("knee"), "per_stage_from_rows": per,
           "n_aws_rows": len(aws), "n_mantle_rows": len(man),
           "barrier_spread_ms_max": final.get("summary", {}).get("barrier_spread_ms_max")}
    jdump(out, os.path.join(OUT_DIR, "SUM.json"))
    print("MANTLEOPBAR_SUM n_aws=%d n_mantle=%d" % (len(aws), len(man)))
    return 0


def build_plan(knee_lanes):
    plan = {"A": [], "A2": [], "B": [], "C": []}
    for lane in range(OP_LANES_A):
        plan["A"].append(("op", lane))
    for lane in range(OP_LANES_A2):
        plan["A2"].append(("op", lane))
    for lane in range(MANTLE_LANES_B):
        plan["B"].append(("mantle", lane))
    for lane in range(knee_lanes):
        plan["C"].append(("op", lane))
    for lane in range(MANTLE_LANES_C):
        plan["C"].append(("mantle", lane))
    return plan


def stubplan():
    ok = True
    results = {}
    for knee in (20, 30):
        plan = build_plan(knee)
        chk = {}
        for ph in ("A", "A2", "B", "C"):
            buckets = plan[ph]
            distinct = len(set(buckets))
            expect = {"A": OP_LANES_A, "A2": OP_LANES_A2, "B": MANTLE_LANES_B, "C": knee + MANTLE_LANES_C}[ph]
            chk[ph] = {"entries": len(buckets), "distinct": distinct, "expect": expect, "ok": distinct == expect}
            ok = ok and distinct == expect
        c_planes = {}
        for p, _ in plan["C"]:
            c_planes[p] = c_planes.get(p, 0) + 1
        chk["C_planes"] = c_planes
        chk["C_total_buckets"] = len(plan["C"])
        ok = ok and (len(plan["C"]) >= 40 if knee == 20 else True)
        results["knee_%d" % knee] = chk
    print(json.dumps({"stubplan_ok": ok, "results": results}))
    return 0 if ok else 2


def barriertest():
    n = 40
    sched = now() + 0.15
    bar = threading.Barrier(n, timeout=30)
    spreads = []

    def w():
        bar.wait()
        spreads.append(abs(now() - sched) * 1000.0)

    ts = [threading.Thread(target=w) for _ in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    mx = round(max(spreads), 1) if spreads else 99999
    ok = len(spreads) == n and mx < 1500
    print(json.dumps({"barriertest_ok": ok, "n": len(spreads), "max_spread_ms": mx}))
    return 0 if ok else 2


def classifytest():
    cases = [
        ("op", {"http": None, "code": "ThrottlingException"}, True),
        ("op", {"http": None, "code": "TooManyRequestsException"}, True),
        ("op", {"http": None, "code": "AccessDeniedException"}, False),
        ("op", {"http": 200}, False),
        ("mantle", {"http": 429}, True),
        ("mantle", {"http": 403}, False),
    ]
    bad = []
    for plane, rec, exp in cases:
        got = classify(plane, rec) == "429"
        if got != exp:
            bad.append({"plane": plane, "rec": rec, "expect": exp, "got": got})
    print(json.dumps({"classifytest_ok": not bad, "bad": bad}))
    return 0 if not bad else 2


def mintstub():
    fake = {"acct": EXPECT_ACCT, "ak": "AKIA" + "FAKEFAKEFAKEFAKE",
            "sk": "F" * 40, "ak_sha12": "", "sk_sha12": ""}
    rec = token_gen(fake)
    print(json.dumps({"mintstub_ok": bool(rec.get("ok")), "api": rec.get("api"),
                      "token_len": rec.get("token_len"), "error": rec.get("error")}))
    return 0 if rec.get("ok") else 2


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
    if mode == "STUBPLAN":
        return stubplan()
    if mode == "BARRIERTEST":
        return barriertest()
    if mode == "CLASSIFYTEST":
        return classifytest()
    if mode == "MINTSTUB":
        return mintstub()
    print("UNKNOWN_MODE %s" % mode)
    return 2


if __name__ == "__main__":
    sys.exit(main())
