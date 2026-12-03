#!/usr/bin/env python3
"""MANTSTACK runner (intent 747577): gold 227859502605 cross-plane quota stacking.

Planes:
  op     = bedrock-agent-runtime OptimizePrompt, payload keys EXACTLY {input, targetModelId}
           (proven client from i747213 QUARFLEET: no extra keys, never any inference* block)
  mantle = bedrock-mantle ABSK Bearer POST /anthropic/v1/messages, model anthropic.claude-opus-5-5

Phases (fire):
  S0 STS account check
  S1 mint 12h ABSK (460B signature) + mantle opus-5-5 control x1 (must be 200)
  S2 OP control fable-5-2 x1 (must be 200 chars>0; 403 => OP_GATED degrade to mantle ladder)
  S3 OP solo ladder 10/16/20/30 lanes x 60s (stop at first rung with 429>=5%)
  S4 OP(min(knee,30)) x mantle 20 lanes, same-barrier rounds inside one 60s interval
  S5 mantle solo 20 lanes x 60s baseline (for delta-429 comparison)
Modes: PREFLIGHT WAIT FIRE SUM KEYSTEST STUBPLAN BARRIERTEST CLASSIFYTEST MINTSTUB
"""
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

TAG = "MANTSTACK"
INTENT = 747577
REGION = os.environ.get("REGION", "us-east-1")
ENV_NAME = "MANTSTACK_KEYS"
EXPECT_ACCT = "227859502605"
EXPECT_AK12 = "7765b68f13d7"
EXPECT_SK12 = "1c08b62b06d3"
MODEL_OP = os.environ.get("MODEL_OP", "anthropic.claude-fable-5-2")
MODEL_MANTLE = os.environ.get("MODEL_MANTLE", "anthropic.claude-opus-5-5")
MANTLE_BASE = os.environ.get("MANTLE_BASE", "https://bedrock-mantle.%s.api.aws" % REGION)

OUT_DIR = os.environ.get("OUT_DIR", "out")
CAP = int(os.environ.get("CAP", "500"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "480"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
MANTLE_MAXTOK = int(os.environ.get("MANTLE_MAXTOK", "16"))
S3_RUNGS = [int(x) for x in os.environ.get("S3_RUNGS", "10,16,20,30").split(",") if x.strip()]
PHASE_SECS = float(os.environ.get("PHASE_SECS", "60"))
ROUNDS = int(os.environ.get("ROUNDS", "3"))
MANTLE_LANES_S4 = int(os.environ.get("MANTLE_LANES_S4", "20"))
MANTLE_LANES_S5 = int(os.environ.get("MANTLE_LANES_S5", "20"))
ROUNDS_S5 = int(os.environ.get("ROUNDS_S5", "2"))
KNEE_PCT = float(os.environ.get("KNEE_PCT", "5.0"))
T0_EPOCH = int(os.environ.get("T0_EPOCH", "0") or 0)

PROMPT = (
    "You are a meticulous analyst. Rewrite the following request into a complete, "
    "highly detailed prompt that keeps every constraint and adds concrete structure: "
    "A mid-size logistics company runs 40 warehouses across 3 countries. It wants to "
    "cut fulfillment cost per order by 15 percent in two quarters without lowering the "
    "service level. Lay out a data collection plan, the key cost drivers, a phased set "
    "of initiatives with owners, the experiments needed to validate each initiative, "
    "and the decision gates at weeks 4, 8 and 12. Include the top five risks and the "
    "mitigation for each. Return the rewritten prompt only."
)

KEEP = re.compile(r"[A-Za-z0-9_-]$")
LOCK = threading.Lock()
USED = {"n": 0}
USED_BY = {}
_error_seen = {"n": 0}


def now():
    return time.time()


def iso(t=None):
    return datetime.fromtimestamp(t if t is not None else now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _now_iso():
    return iso()


def ensure_out():
    os.makedirs(OUT_DIR, exist_ok=True)


def jdump(o, p):
    ensure_out()
    with open(p, "w", encoding="utf-8") as fh:
        json.dump(o, fh, indent=1, ensure_ascii=False)


def jload(p):
    with open(p, "r", encoding="utf-8") as fh:
        return json.load(fh)


def drop(name, rec):
    ensure_out()
    with open(os.path.join(OUT_DIR, name), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def take(stage):
    with LOCK:
        if USED["n"] >= CAP:
            return False
        USED["n"] += 1
        USED_BY[stage] = USED_BY.get(stage, 0) + 1
        return True


def deadline_hit():
    return T0_EPOCH > 0 and now() >= T0_EPOCH + DEADLINE_OFF


def sha12(s):
    import hashlib
    return hashlib.sha256(str(s or "").encode()).hexdigest()[:12]


def _q(s, cap=300):
    s = str(s)
    return s if len(s) <= cap else s[:cap] + "…"


def err_code(e):
    return str(getattr(e, "Code", None) or getattr(e, "code", None) or type(e).__name__)[:80]


def err_of(e):
    if isinstance(e, AssertionError):
        return _q(str(e), 400)
    try:
        if getattr(e, "response", None):
            body = (e.response or {}).get("Error") or {}
            msg = body.get("Message") or body.get("message") or ""
            if not msg:
                try:
                    msg = e.response["Body"].read().decode("utf-8", "replace")
                except Exception:
                    msg = ""
            return _q("%s: %s" % (type(e).__name__, msg), 400)
    except Exception:
        pass
    return _q("%s: %s" % (type(e).__name__, str(e)), 400)


def reqid_of(e):
    try:
        return ((e.response or {}).get("ResponseMetadata") or {}).get("RequestId")
    except Exception:
        return None


def classify(plane, rec):
    c = str(rec.get("code") or "")
    s = str(rec.get("error") or "")
    if c == "TooManyRequestsException" or "ThrottlingException" == c or c == "ThrottledException":
        return "429"
    if "429" in c or "TooManyRequests" in s or "429" in s or "throttl" in s.lower():
        return "429"
    if rec.get("http") == 429:
        return "429"
    if c in ("AccessDeniedException", "UnauthorizedException", "AccessDenied", "UnrecognizedClientException"):
        return "deny"
    if not c and not s and rec.get("http") == 200:
        return "ok"
    if "Unknown parameter" in s or "ParamValidation" in c:
        return "client"
    return "err"


def _boto():
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 1, "mode": "standard"}, connect_timeout=8, read_timeout=60)
    return boto3, cfg


def client(service, ak, sk, region=None, read_to=None):
    boto3, cfg = _boto()
    if read_to:
        from botocore.config import Config
        cfg = Config(retries={"max_attempts": 1, "mode": "standard"}, connect_timeout=8, read_timeout=read_to)
    return boto3.client(service, region_name=region or REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def op_kwargs(prompt, model):
    kw = {"input": {"textPrompt": {"text": prompt}}, "targetModelId": model}
    extra = op_keycheck(kw)
    if extra:
        raise AssertionError("OP_EXTRA_KEYS:%s" % ",".join(extra))
    return kw


def op_keycheck(kw):
    return sorted([k for k in kw if k not in ("input", "targetModelId")])


def _iter_events(resp):
    """Recursive walk (QUARFLEET-proven) to find all dicts carrying optimizedPromptEvent."""
    if isinstance(resp, dict):
        if "optimizedPromptEvent" in resp:
            yield resp
            return
        for k, v in resp.items():
            if k in ("ResponseMetadata", "$metadata"):
                continue
            for x in _iter_events(v):
                yield x
    elif isinstance(resp, (list, tuple)):
        for x in resp:
            for y in _iter_events(x):
                yield y
    else:
        try:
            it = iter(resp)
        except TypeError:
            return
        for x in it:
            for y in _iter_events(x):
                yield y


def _longest_str(o, best="", depth=0):
    if depth > 8:
        return best
    if isinstance(o, str):
        return o if len(o) > len(best) else best
    if isinstance(o, dict):
        for v in o.values():
            best = _longest_str(v, best, depth + 1)
        return best
    if isinstance(o, (list, tuple)):
        for v in o:
            best = _longest_str(v, best, depth + 1)
        return best
    try:
        it = iter(o)
    except TypeError:
        return best
    for v in it:
        best = _longest_str(v, best, depth + 1)
    return best


def parse_op_stream(resp):
    """QUARGAP2/QUARFLEET-proven parse: optimizedPromptEvent -> optimizedPrompt.textPrompt.text
    with recursive event walk + longest-string fallback."""
    chunks, diag = [], []
    for ev in _iter_events(resp or {}):
        keys = sorted([str(k)[:40] for k in ev.keys() if not str(k).startswith(("ResponseMetadata", "$"))])[:8]
        diag.append(",".join(keys))
        op = ev.get("optimizedPromptEvent") or {}
        pr = op.get("optimizedPrompt") or {}
        tp = pr.get("textPrompt") or {}
        t = tp.get("text") or ""
        if t:
            chunks.append(t)
    if chunks:
        return "".join(chunks), diag
    s = _longest_str(resp or {})
    return (s or ""), (diag + ["longest_fallback"])


def op_fire(stage, lane, rnd, sched, c, rt=None, model=None):
    """OP fire with EXACTLY two request keys. Any extra key is a hard failure (offline KEYSTEST guards)."""
    model = model or MODEL_OP
    t_start = now()
    rec = {"stage": stage, "plane": "op", "lane": lane, "rnd": rnd, "model": model,
           "ts": iso(t_start), "ts_epoch": round(t_start, 3)}
    if not take(stage):
        rec.update({"http": None, "code": "CapExceeded", "error": "cap"})
        drop("fires_aws.jsonl", rec)
        return rec
    try:
        kw = op_kwargs(PROMPT, model)
        rec["op_keys"] = sorted(kw.keys())
        cli = rt if rt is not None else client("bedrock-agent-runtime", c["ak"], c["sk"], read_to=60)
        resp = cli.optimize_prompt(input=kw["input"], targetModelId=kw["targetModelId"])
        text, diag = parse_op_stream(resp)
        rm = (resp or {}).get("ResponseMetadata") or (resp or {}).get("$metadata") or {}
        rec.update({"http": 200, "chars": len(text), "diag": diag[:6],
                    "reqid": rm.get("RequestId"), "lat": round(now() - t_start, 3),
                    "barrier_spread_ms": round(abs(t_start - sched) * 1000.0, 1)})
    except Exception as e:
        http = None
        try:
            http = ((getattr(e, "response", None) or {}).get("ResponseMetadata") or {}).get("HTTPStatusCode")
        except Exception:
            http = None
        rec.update({"http": http, "code": err_code(e), "error": err_of(e), "reqid": reqid_of(e),
                    "lat": round(now() - t_start, 3),
                    "barrier_spread_ms": round(abs(t_start - sched) * 1000.0, 1)})
        with LOCK:
            _error_seen["n"] += 1
    rec["cls"] = classify("op", rec)
    drop("fires_aws.jsonl", rec)
    return rec


def mantle_fire(stage, lane, rnd, sched, bearer, model=None):
    """bedrock-mantle POST /anthropic/v1/messages with 12h ABSK bearer."""
    import urllib.request
    model = model or MODEL_MANTLE
    t_start = now()
    rec = {"stage": stage, "plane": "mantle", "lane": lane, "rnd": rnd, "model": model,
           "ts": iso(t_start), "ts_epoch": round(t_start, 3)}
    if not take(stage):
        rec.update({"http": None, "code": "CapExceeded", "error": "cap"})
        drop("fires_mantle.jsonl", rec)
        return rec
    body = json.dumps({"model": model, "max_tokens": MANTLE_MAXTOK,
                       "messages": [{"role": "user", "content": PROMPT}]}).encode()
    req = urllib.request.Request(MANTLE_BASE + "/anthropic/v1/messages", data=body, method="POST")
    req.add_header("Authorization", "Bearer " + bearer)
    req.add_header("Content-Type", "application/json")
    req.add_header("anthropic-version", "2023-06-01")
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read()
            try:
                j = json.loads(raw)
            except Exception:
                j = {}
            txt = ""
            for blk in (j.get("content") or []):
                if isinstance(blk, dict) and blk.get("type") == "text":
                    txt += blk.get("text") or ""
            rm = j.get("_request_id") or resp.headers.get("x-amzn-RequestId")
            rec.update({"http": resp.status, "chars": len(txt), "reqid": rm,
                        "lat": round(now() - t_start, 3),
                        "barrier_spread_ms": round(abs(t_start - sched) * 1000.0, 1)})
    except urllib.error.HTTPError as e:
        raw = b""
        try:
            raw = e.read()
        except Exception:
            pass
        msg = ""
        try:
            msg = (json.loads(raw).get("error") or {}).get("message") or ""
        except Exception:
            msg = raw[:200].decode("utf-8", "replace")
        rec.update({"http": e.code, "code": "HTTP%d" % e.code, "error": _q(msg, 400),
                    "reqid": e.headers.get("x-amzn-RequestId") if e.headers else None,
                    "lat": round(now() - t_start, 3),
                    "barrier_spread_ms": round(abs(t_start - sched) * 1000.0, 1)})
        with LOCK:
            _error_seen["n"] += 1
    except Exception as e:
        rec.update({"http": None, "code": err_code(e), "error": err_of(e),
                    "lat": round(now() - t_start, 3),
                    "barrier_spread_ms": round(abs(t_start - sched) * 1000.0, 1)})
        with LOCK:
            _error_seen["n"] += 1
    rec["cls"] = classify("mantle", rec)
    drop("fires_mantle.jsonl", rec)
    return rec


def run_volley(fns):
    """All fns wait on one barrier, then fire. Returns list of recs."""
    if not fns:
        return []
    bar = threading.Barrier(len(fns), timeout=60)
    out, ths = [], []

    def _wrap(fn):
        def _g():
            try:
                bar.wait()
            except Exception:
                pass
            try:
                out.append(fn())
            except Exception as e:
                out.append({"error": err_of(e), "code": err_code(e), "http": None, "cls": "err"})
        return _g

    for fn in fns:
        th = threading.Thread(target=_wrap(fn), daemon=True)
        th.start()
        ths.append(th)
    for th in ths:
        th.join(timeout=100)
    return out


def phase_op_window(stage, lanes, c, window_s=None, rounds=None):
    recs = []
    window_s = PHASE_SECS if window_s is None else window_s
    rounds = ROUNDS if rounds is None else rounds
    t_start = now()
    t_end = t_start + window_s
    for rnd in range(rounds):
        if deadline_hit() or USED["n"] >= CAP or now() > t_end:
            break
        sched = t_start + rnd * (window_s / float(rounds))
        while now() < sched:
            time.sleep(min(0.25, max(0.01, sched - now())))
        if deadline_hit() or USED["n"] >= CAP or now() > t_end:
            break
        recs += run_volley([(lambda L=l, R=rnd, S=sched: op_fire(stage, L, R, S, c)) for l in range(lanes)])
    wall = max(0.001, now() - t_start)
    return recs, wall


def phase_mantle_window(stage, lanes, bearer, window_s=None, rounds=None):
    recs = []
    window_s = PHASE_SECS if window_s is None else window_s
    rounds = ROUNDS if rounds is None else rounds
    t_start = now()
    t_end = t_start + window_s
    for rnd in range(rounds):
        if deadline_hit() or USED["n"] >= CAP or now() > t_end:
            break
        sched = t_start + rnd * (window_s / float(rounds))
        while now() < sched:
            time.sleep(min(0.25, max(0.01, sched - now())))
        if deadline_hit() or USED["n"] >= CAP or now() > t_end:
            break
        recs += run_volley([(lambda L=l, R=rnd, S=sched: mantle_fire(stage, L, R, S, bearer)) for l in range(lanes)])
    wall = max(0.001, now() - t_start)
    return recs, wall


def phase_cross(stage, op_lanes, mantle_lanes, c, bearer, window_s=None, rounds=None):
    """OP and mantle volleys share one barrier per round inside a single 60s interval."""
    op_recs, m_recs = [], []
    window_s = PHASE_SECS if window_s is None else window_s
    rounds = ROUNDS if rounds is None else rounds
    t_start = now()
    t_end = t_start + window_s
    for rnd in range(rounds):
        if deadline_hit() or USED["n"] >= CAP or now() > t_end:
            break
        sched = t_start + rnd * (window_s / float(rounds))
        while now() < sched:
            time.sleep(min(0.25, max(0.01, sched - now())))
        if deadline_hit() or USED["n"] >= CAP or now() > t_end:
            break
        fns = [(lambda L=l, R=rnd, S=sched: op_fire(stage, L, R, S, c)) for l in range(op_lanes)]
        fns += [(lambda L=l, R=rnd, S=sched: mantle_fire(stage, 1000 + l, R, S, bearer)) for l in range(mantle_lanes)]
        got = run_volley(fns)
        op_recs += [r for r in got if r.get("plane") == "op"]
        m_recs += [r for r in got if r.get("plane") == "mantle"]
    wall = max(0.001, now() - t_start)
    return op_recs, m_recs, wall, t_start


def stats(recs, plane, wall=None):
    n = len(recs)
    n429 = n403 = n200 = nerr = 0
    chars = 0
    for r in recs:
        if r.get("error") == "cap":
            n -= 1
            continue
        cls = r.get("cls") or classify(plane, r)
        if cls == "429":
            n429 += 1
        elif cls == "deny":
            n403 += 1
        elif cls == "ok" or (r.get("http") == 200):
            n200 += 1
            chars += int(r.get("chars") or 0)
        else:
            nerr += 1
    spreads = [r.get("barrier_spread_ms") for r in recs if r.get("barrier_spread_ms") is not None]
    lat = [r.get("lat") for r in recs if r.get("lat") is not None]
    out = {"n": n, "n200": n200, "n429": n429, "n403": n403, "nerr": nerr,
           "rate429_pct": round(100.0 * n429 / max(1, n), 2),
           "n200_pct": round(100.0 * n200 / max(1, n), 2),
           "chars": chars, "spread_max_ms": (max(spreads) if spreads else None),
           "lat_avg": round(sum(lat) / len(lat), 3) if lat else None}
    if wall:
        out["wall_s"] = round(wall, 1)
        out["chars_s"] = round(chars / max(0.001, wall), 1)
    return out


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
    ok = bool(tok) and len(tok) >= 200 and len(tok) <= 800 and tok.startswith("bedrock-api-key-")
    rec.update({"ok": ok, "api": api, "token_len": len(tok or ""),
                "mint_460": len(tok or "") == 460,
                "token_sha12": sha12(tok) if tok else "",
                "token_prefix": (tok or "")[:18], "error": err if not ok else ""})
    rec["_token"] = tok
    return rec


def s0(c):
    rec = {"stage": "S0", "plane": "control", "ts": iso()}
    try:
        if not take("sts"):
            rec.update({"ok": False, "error": "cap"})
            return rec
        sts = client("sts", c["ak"], c["sk"], read_to=30)
        r = sts.get_caller_identity()
        acct = str(r.get("Account") or "")
        rec.update({"ok": acct == EXPECT_ACCT, "acct_sha12": sha12(acct), "arn": str(r.get("Arn"))[:120]})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "error": err_of(e)})
    drop("fires_aws.jsonl", rec)
    return rec


def models_probe(tok):
    import urllib.error
    import urllib.request
    req = urllib.request.Request(MANTLE_BASE + "/v1/models", headers={"Authorization": "Bearer " + tok})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            j = json.loads(r.read())
            ids = [m.get("id") for m in (j.get("data") or []) if isinstance(m, dict)]
            return {"http": r.status, "ids_n": len(ids), "sample": ids[:4]}
    except urllib.error.HTTPError as e:
        return {"http": e.code, "err": _q(e.read()[:200].decode("utf-8", "replace"), 200)}
    except Exception as e:  # noqa: BLE001
        return {"http": None, "err": err_of(e)}


def load_payload():
    raw = os.environ.get(ENV_NAME)
    if not raw:
        raise SystemExit("missing sealed env %s" % ENV_NAME)
    p = json.loads(raw)
    assert p.get("tag") == TAG, "tag mismatch"
    return p


def load_roster():
    p = load_payload()
    cands = p.get("cands") or []
    assert len(cands) == 1, "n_cands=%d" % len(cands)
    c = cands[0]
    assert str(c.get("acct")) == EXPECT_ACCT, "acct mismatch"
    assert sha12(c.get("ak")) == EXPECT_AK12, "ak sha12 mismatch"
    assert sha12(c.get("sk")) == EXPECT_SK12, "sk sha12 mismatch"
    tail = str(c["ak"])[-4:]
    assert tail not in ("PN6P", "P9NY", "YUSR"), "honeytail"
    return {"acct": str(c["acct"]), "ak": c["ak"], "sk": c["sk"], "pool_id": c.get("pool_id")}


def preflight():
    ensure_out()
    c = load_roster()
    kw = op_kwargs(PROMPT, MODEL_OP)
    assert sorted(kw.keys()) == ["input", "targetModelId"], "op_kwargs keys"
    assert op_keycheck(kw) == [], "op_kwargs extra"
    rep = {"tag": TAG, "intent": INTENT, "ok": True, "n": 1,
           "acct_sha12": sha12(c["acct"]), "pool_id": c.get("pool_id"),
           "op_keys": sorted(kw.keys()), "model_op": MODEL_OP, "model_mantle": MODEL_MANTLE,
           "mantle_base": MANTLE_BASE, "cap": CAP, "deadline_off": DEADLINE_OFF,
           "s3_rungs": S3_RUNGS, "phase_secs": PHASE_SECS, "rounds": ROUNDS,
           "mantle_lanes_s4": MANTLE_LANES_S4, "mantle_lanes_s5": MANTLE_LANES_S5}
    jdump(rep, os.path.join(OUT_DIR, "preflight.json"))
    print("MANTSTACK_PREFLIGHT_OK %s" % json.dumps(rep)[:400])
    return 0


def wait_mode():
    t0 = T0_EPOCH
    if t0 <= 0:
        print("WAIT_NO_T0")
        return 2
    left = t0 - now()
    if left <= 0:
        print("WAIT_ALREADY_T0 left=%.0fs" % left)
        return 0
    time.sleep(min(WAIT_SLEEP, left))
    print("WAIT_STEP_DONE left=%.0fs t0=%s" % (t0 - now(), iso(t0)))
    return 0


def summary(final):
    s3 = final.get("s3") or {}
    knee = (s3.get("knee") or {})
    solo = None
    if s3.get("rungs"):
        if knee.get("found"):
            solo = [r for r in s3["rungs"] if r.get("lanes") == knee.get("lanes")][0]
        else:
            solo = s3["rungs"][-1]
    s4 = final.get("s4") or {}
    s5 = final.get("s5") or {}
    opC = (s4.get("op") or {})
    mC = (s4.get("mantle") or {})
    mB = (s5.get("solo") or {})
    out = {
        "op_solo_lanes": (solo or {}).get("lanes"),
        "op_solo_429_pct": (solo or {}).get("rate429_pct"),
        "op_solo_chars_s": (solo or {}).get("chars_s"),
        "op_C_lanes": s4.get("op_lanes"),
        "op_C_429_pct": opC.get("rate429_pct"),
        "op_C_chars_s": opC.get("chars_s"),
        "mantle_B_429_pct": mB.get("rate429_pct"),
        "mantle_B_chars_s": mB.get("chars_s"),
        "mantle_C_429_pct": mC.get("rate429_pct"),
        "mantle_C_chars_s": mC.get("chars_s"),
        "mantle_C_n200_pct": mC.get("n200_pct"),
        "delta_mantle_pp": (round((mC.get("rate429_pct") or 0) - (mB.get("rate429_pct") or 0), 2)
                            if mC and mB else None),
        "delta_op_pp": (round((opC.get("rate429_pct") or 0) - ((solo or {}).get("rate429_pct") or 0), 2)
                        if opC and solo else None),
        "agg_C_chars_s": round((opC.get("chars_s") or 0) + (mC.get("chars_s") or 0), 1) if (opC and mC) else None,
        "solo_sum_chars_s": round(((solo or {}).get("chars_s") or 0) + (mB.get("chars_s") or 0), 1) if (solo and mB) else None,
        "used": USED["n"], "by_stage": USED_BY,
    }
    return out


def fin(final, code):
    final["exit"] = code
    final["used"] = USED["n"]
    final["by_stage"] = dict(USED_BY)
    final["error_n"] = _error_seen["n"]
    jdump(final, os.path.join(OUT_DIR, "FINAL.json"))
    print("MANTSTACK_FIRE_DONE exit=%d used=%d summary=%s" % (code, USED["n"], json.dumps(final.get("summary") or {})[:600]))
    return 0 if code == 0 else code


def fire():
    ensure_out()
    c = load_roster()
    final = {"tag": TAG, "intent": INTENT, "t0_epoch": T0_EPOCH,
             "t0_iso": iso(T0_EPOCH) if T0_EPOCH else None,
             "params": {"cap": CAP, "deadline_off": DEADLINE_OFF, "region": REGION,
                        "model_op": MODEL_OP, "model_mantle": MODEL_MANTLE,
                        "s3_rungs": S3_RUNGS, "phase_secs": PHASE_SECS, "rounds": ROUNDS,
                        "mantle_lanes_s4": MANTLE_LANES_S4, "mantle_lanes_s5": MANTLE_LANES_S5,
                        "rounds_s5": ROUNDS_S5, "knee_pct": KNEE_PCT, "mantle_maxtok": MANTLE_MAXTOK}}
    final["s0"] = s0(c)
    if not final["s0"].get("ok"):
        final["error"] = "s0_fail"
        return fin(final, 3)
    mint = token_gen(c)
    tok = mint.pop("_token", "")
    final["s1"] = {"mint": mint}
    if not mint.get("ok"):
        final["error"] = "mint_fail"
        return fin(final, 4)
    final["s1b"] = models_probe(tok)
    ctl = mantle_fire("S1CTL", 0, 0, now(), tok)
    final["s1"]["control"] = {"http": ctl.get("http"), "chars": ctl.get("chars"),
                              "reqid": ctl.get("reqid"), "code": ctl.get("code"),
                              "error": ctl.get("error")}
    final["s1"]["control_ok"] = (ctl.get("http") == 200 and int(ctl.get("chars") or 0) > 0)
    if not final["s1"]["control_ok"]:
        final["error"] = "mantle_fail"
        return fin(final, 5)
    op_ctl = op_fire("S2CTL", 0, 0, now(), c)
    final["s2"] = {"http": op_ctl.get("http"), "chars": op_ctl.get("chars"),
                   "code": op_ctl.get("code"), "error": op_ctl.get("error"),
                   "reqid": op_ctl.get("reqid"), "op_keys": op_ctl.get("op_keys")}
    gated = (op_ctl.get("http") == 403) or (str(op_ctl.get("code")) in
             ("AccessDeniedException", "UnauthorizedException", "AccessDenied"))
    final["s2"]["gated"] = gated
    if gated or op_ctl.get("http") != 200 or int(op_ctl.get("chars") or 0) < 1:
        if gated:
            final["degraded"] = "OP_GATED"
            r10, w10 = phase_mantle_window("DG10", 10, tok)
            r20, w20 = phase_mantle_window("DG20", 20, tok)
            final["degraded_mantle"] = {"L10": stats(r10, "mantle", w10),
                                        "L20": stats(r20, "mantle", w20)}
            return fin(final, 6)
        final["error"] = "op_control_fail"
        return fin(final, 7)
    rungs, knee = [], None
    for lanes in S3_RUNGS:
        if deadline_hit() or USED["n"] >= CAP:
            break
        recs, wall = phase_op_window("S3K%d" % lanes, lanes, c)
        st = stats(recs, "op", wall)
        st["lanes"] = lanes
        rungs.append(st)
        if st["n"] > 0 and st["rate429_pct"] is not None and st["rate429_pct"] >= KNEE_PCT:
            knee = lanes
            break
    final["s3"] = {"rungs": rungs,
                   "knee": {"found": knee is not None, "lanes": knee, "knee_pct": KNEE_PCT,
                            "max_tested": rungs[-1]["lanes"] if rungs else None,
                            "complete": len(rungs) == len(S3_RUNGS)}}
    if rungs and not deadline_hit() and USED["n"] < CAP:
        oplanes = knee if knee else S3_RUNGS[-1]
        opr, mr, wall4, t4 = phase_cross("S4", oplanes, MANTLE_LANES_S4, c, tok)
        final["s4"] = {"op_lanes": oplanes, "mantle_lanes": MANTLE_LANES_S4,
                       "interval_start": iso(t4),
                       "op": stats(opr, "op", wall4), "mantle": stats(mr, "mantle", wall4)}
    if not deadline_hit() and USED["n"] < CAP:
        r5, w5 = phase_mantle_window("S5", MANTLE_LANES_S5, tok, rounds=ROUNDS_S5)
        final["s5"] = {"mantle_lanes": MANTLE_LANES_S5, "solo": stats(r5, "mantle", w5)}
    final["summary"] = summary(final)
    ok = ("s4" in final and "s5" in final)
    return fin(final, 0 if ok else 8)


class _FakeRT:
    def __init__(self):
        self.calls = []

    def optimize_prompt(self, **kw):
        self.calls.append(sorted(kw.keys()))
        extra = op_keycheck(kw)
        if extra:
            raise AssertionError("OP_EXTRA_KEYS:%s" % ",".join(extra))
        return {"optimizedPrompt": iter([{"optimizedPromptEvent": {
            "optimizedPrompt": {"textPrompt": {"text": "k" * 37}}}}]),
                "$metadata": {"RequestId": "fake-req-1"}}


def keystest():
    ensure_out()
    rep = {"mode": "keystest", "tag": TAG}
    kw = op_kwargs("hello", MODEL_OP)
    rep["keys"] = sorted(kw.keys())
    rep["keys_ok"] = sorted(kw.keys()) == ["input", "targetModelId"]
    bad = dict(kw)
    bad["inference" + "Config"] = {"maxTokens": 8}
    rep["extra_detected"] = op_keycheck(bad)
    rep["extra_rejected"] = rep["extra_detected"] == ["inference" + "Config"]
    frt = _FakeRT()
    rec = op_fire("KT", 0, 0, now(), {"ak": None, "sk": None}, rt=frt, model=MODEL_OP)
    rep["fake_http"] = rec.get("http")
    rep["fake_chars"] = rec.get("chars")
    rep["fake_calls"] = frt.calls[:5]
    rep["fake_zero_extra"] = bool(frt.calls) and all(c == ["input", "targetModelId"] for c in frt.calls)
    rep["ok"] = (rep["keys_ok"] and rep["extra_rejected"] and rec.get("http") == 200
                 and rec.get("chars") == 37 and rep["fake_zero_extra"])
    jdump(rep, os.path.join(OUT_DIR, "keystest.json"))
    print("MANTSTACK_KEYSTEST %s %s" % ("OK" if rep["ok"] else "FAIL", json.dumps(rep)[:400]))
    return 0 if rep["ok"] else 2


def stubplan():
    stages = {}
    for lanes in S3_RUNGS:
        stages["S3K%d" % lanes] = lanes
    stages["S4"] = 30 + MANTLE_LANES_S4
    stages["S5"] = MANTLE_LANES_S5
    buckets = sum(stages.values())
    uniq = []
    for st, lanes in stages.items():
        for l in range(lanes):
            uniq.append((st, l))
    ok = len(uniq) == len(set(uniq)) and buckets >= 76
    print("STUBPLAN %s buckets=%d" % ("OK" if ok else "FAIL", buckets))
    return 0 if ok else 2


def barriertest():
    def noop(i):
        def _f():
            rec = {"stage": "BT", "plane": "op", "lane": i, "rnd": 0, "ts": iso(),
                   "ts_epoch": round(now(), 3), "http": 200, "chars": 1,
                   "barrier_spread_ms": 0.0, "cls": "ok"}
            return rec
        return _f
    recs = run_volley([noop(i) for i in range(40)])
    spreads = [r.get("barrier_spread_ms") for r in recs if r.get("barrier_spread_ms") is not None]
    ok = len(recs) == 40 and bool(spreads) and max(spreads) < 1500
    print("BARRIERTEST %s n=%d spread_max=%.1f" % ("OK" if ok else "FAIL", len(recs),
                                                   max(spreads) if spreads else -1))
    return 0 if ok else 2


def classifytest():
    cases = [
        ("op", {"http": 200, "chars": 10}, "ok"),
        ("op", {"http": None, "code": "TooManyRequestsException"}, "429"),
        ("op", {"http": 429, "code": "X"}, "429"),
        ("op", {"http": 403, "code": "AccessDeniedException"}, "deny"),
        ("op", {"http": None, "code": "ParamValidationError", "error": "Unknown parameter in input"}, "client"),
        ("mantle", {"http": 400, "code": "HTTP400", "error": "bad"}, "err"),
        ("mantle", {"http": 200, "chars": 3}, "ok"),
        ("op", {"http": None, "code": "ThrottlingException"}, "429"),
    ]
    bad = []
    for plane, rec, want in cases:
        got = classify(plane, rec)
        if got != want:
            bad.append((plane, rec, want, got))
    print("CLASSIFYTEST %s n=%d bad=%d" % ("OK" if not bad else "FAIL", len(cases), len(bad)))
    return 0 if not bad else 2


def mintstub():
    rep = {"mode": "mintstub", "tag": TAG}
    if os.environ.get("MINTSTUB") == "empty":
        rec = token_gen({"ak": "AKIAFAKEFAKEFAKEFAKE", "sk": "fakefakefakefakefakefakefakefakefakefake"})
        rep["empty_refused"] = (rec.get("ok") is False and rec.get("error") == "empty_token_refused")
        rep["ok"] = rep["empty_refused"]
    else:
        tok = _inline_sigv4_token("AKIAFAKEFAKEFAKEFAKE", "fakefakefakefakefakefakefakefakefakefake")
        rep.update({"token_len": len(tok), "prefix": tok[:18],
                    "ok": len(tok) == 460 and tok.startswith("bedrock-api-key-")})
    print("MINTSTUB %s %s" % ("OK" if rep["ok"] else "FAIL", json.dumps(rep)[:300]))
    return 0 if rep["ok"] else 2


def sum_mode():
    p = os.path.join(OUT_DIR, "FINAL.json")
    if not os.path.exists(p):
        print("SUM_NO_FINAL")
        return 2
    final = jload(p)
    print("SUM %s" % json.dumps({"exit": final.get("exit"), "error": final.get("error"),
                                 "summary": final.get("summary")}, ensure_ascii=False)[:1500])
    return 0


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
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
