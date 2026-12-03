#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""FLEET-1 (intent 754499) — production fleet scheduler runner.

N accounts x 8 regions x {fable-5-2, opus-5-5}, round-robin, per-account
in-flight <= 10, 429 -> 60s account cooldown + switch, cross-region lane
stagger >= 1s.  Phases: preflight / wait / fire (S0 STS -> S1 baseline ->
S2 fleet sustained >=180s -> S3 solo re-sample) / sum.

All AWS calls happen on the GitHub Actions runner.  Platform side never
calls AWS directly.
"""
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
SECRET_ENV = "FLEET_KEYS"
OUT_DIR = os.environ.get("OUT_DIR") or os.path.join(HERE, "out_fleet")
INTENT = 754499
ARM = "FLEET-1"

REGIONS8 = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
            "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
MODELS = ["anthropic.claude-fable-5-2", "anthropic.claude-opus-5-5"]
PROMPT = "17*23=? Reply with just the number."

LANES = 10          # per-account in-flight cap AND lane count
S1_LANES = 8        # baseline: 4 lanes per model, us-east-1
S1_DUR = float(os.environ.get("S1_DUR_S") or 45.0)   # >=45s baseline window
S2_DUR = float(os.environ.get("S2_DUR_S") or 180.0)  # fleet sustained window
S3_DUR = float(os.environ.get("S3_DUR_S") or 60.0)   # solo re-sample window
COOL_S = float(os.environ.get("COOL_S") or 60.0)     # 429 account cooldown
STAGGER_S = float(os.environ.get("STAGGER_S") or 1.0)  # cross-region lane start stagger
CAP = int(os.environ.get("CAP") or 1200)
WALL_S = int(os.environ.get("WALL_S") or 900)
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S") or 1200)
READ_TO = 60
LATE_TOL = 900      # if fire starts >LATE_TOL after T0 -> BLOCKED (avoid late-fire ambiguity)
EARLY_TOL = 2.0

_prog_lock = threading.Lock()
STAGE_CAP = {"S1": 120, "S2": max(0, CAP - 160), "S3": 40}
_prog = {"cap": CAP, "fire_no": 0, "fire_start": None, "cap_hit": False,
         "ok": 0, "n429": 0, "netfail": 0, "chars": 0, "zero_char_200": 0, "events_zero": 0,
         "stage_count": {}}
PARSE_DIAG = {}


def now():
    return time.time()


def iso(ep=None):
    return datetime.fromtimestamp(ep if ep is not None else time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    import hashlib
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def num0(v):
    try:
        return int(v or 0)
    except Exception:
        return 0


def emit(name, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, name), "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_rows(name):
    p = os.path.join(OUT_DIR, name)
    out = []
    if not os.path.exists(p):
        return out
    with open(p, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                continue
    return out


def err4(e):
    code = "UNKNOWN"
    msg = str(e)
    reqid = ""
    try:
        r = e.response
        code = r.get("Error", {}).get("Code", code)
        msg = r.get("Error", {}).get("Message", msg)
        reqid = r.get("ResponseMetadata", {}).get("RequestId", "") or ""
    except Exception:
        pass
    http = 0
    try:
        http = int(getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
    except Exception:
        http = 0
    if not http:
        m = re.search(r"HTTP (\d{3})", str(msg))
        if m:
            http = int(m.group(1))
    return (http, code, str(msg)[:300], reqid)


def is_netfail(code, msg, http):
    s = "%s %s" % (code, msg)
    if http == 0:
        return True
    for tok in ("Max retries", "Connection", "ConnectTimeout", "ReadTimeout", "EndpointConnection",
                "ConnectionError", "TLS", "SSL", "timed out", "TIMEOUT", "EC2Metadata",
                "NoCredentials", "SignatureDoesNotMatch", "InvalidClientTokenId"):
        if tok.lower() in s.lower():
            return True
    return False


def take_fire(stage):
    with _prog_lock:
        if _prog["cap"] is not None and _prog["fire_no"] >= _prog["cap"]:
            _prog["cap_hit"] = True
            return False
        if _prog["fire_start"] is not None and (now() - _prog["fire_start"]) >= FIRE_HARD_S:
            _prog["cap_hit"] = True
            return False
        lim = STAGE_CAP.get(stage)
        sc = _prog["stage_count"].get(stage, 0)
        if lim is not None and sc >= lim:
            return False
        _prog["stage_count"][stage] = sc + 1
        _prog["fire_no"] += 1
        return True


def acc_stats(ok=False, r429=False, net=False, chars=0, events=None):
    with _prog_lock:
        if ok:
            _prog["ok"] += 1
            _prog["chars"] += num0(chars)
            if num0(chars) == 0:
                _prog["zero_char_200"] += 1
            if events is not None and num0(events) == 0:
                _prog["events_zero"] += 1
        if r429:
            _prog["n429"] += 1
        if net:
            _prog["netfail"] += 1


def client_ar(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-agent-runtime", region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk,
                        config=Config(connect_timeout=8, read_timeout=READ_TO,
                                      retries={"max_attempts": 0}, max_pool_connections=512))


def client_sts(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client("sts", region_name=region, aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=Config(connect_timeout=6, read_timeout=12, retries={"max_attempts": 0}))


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        return [], None, {}
    try:
        obj = json.loads(raw)
    except Exception:
        return [], None, {}
    creds = []
    for c in obj.get("creds", []):
        creds.append({"acct": str(c["acct"]), "ak": c["ak"], "sk": c["sk"],
                      "acct_sha12": c.get("acct_sha12") or sha12(str(c["acct"])),
                      "tag": c.get("tag", "clean")})
    meta = {k: obj.get(k) for k in ("intent", "arm", "t0", "t0_ts", "cap", "wall", "fire_hard",
                                    "regions", "models", "n", "lanes")}
    return creds, obj.get("t0"), meta


# ---------------- parsing layer (i750311 _iter_stream; DO NOT replace with walk) ----------------
def _iter_stream(stream):
    """Yield event dicts from a botocore EventStream; tolerate dict/list shapes."""
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(o):
    best = ""
    if isinstance(o, str):
        return o
    if isinstance(o, bytes):
        try:
            return o.decode("utf-8", "replace")
        except Exception:
            return ""
    if isinstance(o, dict):
        for v in o.values():
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    elif isinstance(o, (list, tuple)):
        for v in o:
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    return best


def parse_op_stream(resp):
    """Fixed OptimizePrompt EventStream parser (chars axis GOOD).
    Event: optimizedPromptEvent -> optimizedPrompt.textPrompt.text; fallback = longest string.
    Legacy walk (dict/list only, ignores EventStream) => chars=0 (CLIENT_DEFECT)."""
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}
    parts = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__)
                continue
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
                    if diag["via"] != "model_chain":
                        diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    PARSE_DIAG.clear()
    PARSE_DIAG.update(diag)
    return "".join(parts)


def op_call(cli, model, prompt=PROMPT):
    t0 = now()
    resp = cli.optimize_prompt(input={"textPrompt": {"text": prompt}}, targetModelId=model)
    text = parse_op_stream(resp)
    events = int(PARSE_DIAG.get("n_events") or 0)
    reqid = ""
    try:
        reqid = str((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
    except Exception:
        reqid = ""
    lat = now() - t0
    return text, events, reqid, lat


# ---------------- fleet scheduler ----------------
class FleetScheduler:
    """Per-account in-flight cap + 429 cooldown + global cap + lane stagger."""

    def __init__(self, cap=CAP, max_inflight=LANES, cool_s=COOL_S, clock=None):
        self.cap = cap
        self.max_inflight = max_inflight
        self.cool_s = cool_s
        self.clock = clock or time.time
        self.lock = threading.Lock()
        self.inflight = {}
        self.cool_until = {}
        self.count = 0
        self.cool_events = []

    def can_start(self, acct):
        with self.lock:
            if self.count >= self.cap:
                return False
            if self.inflight.get(acct, 0) >= self.max_inflight:
                return False
            if self.clock() < self.cool_until.get(acct, 0.0):
                return False
            self.inflight[acct] = self.inflight.get(acct, 0) + 1
            self.count += 1
            return True

    def done(self, acct, status):
        with self.lock:
            self.inflight[acct] = max(0, self.inflight.get(acct, 0) - 1)
            if int(status or 0) == 429:
                self.cool_until[acct] = self.clock() + self.cool_s
                self.cool_events.append((acct, self.clock()))

    def full(self):
        with self.lock:
            return self.count >= self.cap


def lane_offsets(n, stagger=STAGGER_S):
    return [round(k * stagger, 3) for k in range(n)]


def bucket_for(lane, rnd, n_buckets):
    return (lane + rnd * 3) % n_buckets


def drive_lanes(stage, creds, lanes, buckets, deadline, stagger, fire_one, sch):
    """Spawn `lanes` threads per account; each rotates buckets round-robin.
    fire_one(acct_obj, region, model, lane, stage, bucket_i) -> status int."""
    threads = []

    def lane(acct_obj, k):
        time.sleep(k * stagger)
        cli_cache = {}
        rnd = 0
        while now() < deadline:
            if sch.full():
                return
            a = acct_obj["acct_sha12"]
            if not sch.can_start(a):
                time.sleep(0.05)
                continue
            res = {"status": 0}
            try:
                i = bucket_for(k, rnd, len(buckets))
                region, model = buckets[i]
                r = fire_one(acct_obj, region, model, k, stage, i)
                if isinstance(r, dict):
                    res = r
            finally:
                sch.done(a, res.get("status", 0))
            rnd += 1
            if res.get("status") in (-3,):
                return

    for c in creds:
        for k in range(lanes):
            t = threading.Thread(target=lane, args=(c, k), daemon=True)
            t.start()
            threads.append(t)
    for t in threads:
        t.join()
    return sch


# ---------------- fire primitives ----------------
def sts_one(c):
    rec = {"stage": "S0", "acct_sha12": c["acct_sha12"], "tag": c.get("tag", ""), "ep": now(), "ts": iso()}
    last = None
    for rg in ("us-east-1", "us-west-2"):
        try:
            cli = client_sts(rg, c["ak"], c["sk"])
            r = cli.get_caller_identity()
            acct = str(r.get("Account", ""))
            rec.update({"status": 200, "region": rg, "account_match": (acct == c["acct"]),
                        "account_sha12": sha12(acct), "err": ""})
            return rec
        except Exception as e:
            http, code, msg, reqid = err4(e)
            last = {"status": http or 0, "region": rg, "code": code, "err": msg[:240], "reqid": reqid[-16:]}
    rec.update(last or {"status": 0, "err": "unknown"})
    return rec


def fire_op(c, region, model, lane, stage, bucket_i, cli_cache=None):
    """One OptimizePrompt fire with full instrumentation.  Returns dict(status,...)."""
    rec = {"stage": stage, "acct_sha12": c["acct_sha12"], "tag": c.get("tag", ""),
           "region": region, "model": model, "lane": lane, "bucket": bucket_i,
           "ep": now(), "ts": iso(), "inflight": None}
    try:
        cli = (cli_cache or {}).get(region)
        if cli is None:
            cli = client_ar(region, c["ak"], c["sk"])
            if cli_cache is not None:
                cli_cache[region] = cli
    except Exception as e:
        http, code, msg, reqid = err4(e)
        rec.update({"status": 0, "code": code, "err": msg[:240], "netfail": True, "lat": 0})
        emit("fires_%s.jsonl" % stage.lower(), rec)
        acc_stats(net=True)
        return rec
    try:
        if not take_fire(stage):
            rec.update({"status": -3, "err": "budget_cap"})
            emit("fires_%s.jsonl" % stage.lower(), rec)
            return rec
        text, events, reqid, lat = op_call(cli, model)
        rec.update({"status": 200, "chars": len(text or ""), "events": events,
                    "reqid": reqid[-16:], "lat": round(lat, 3), "err": "",
                    "text_sha12": sha12(text or ""), "sample": (text or "")[:40]})
        emit("fires_%s.jsonl" % stage.lower(), rec)
        acc_stats(ok=True, chars=len(text or ""), events=events)
        return rec
    except Exception as e:
        http, code, msg, reqid = err4(e)
        net = is_netfail(code, msg, http)
        rec.update({"status": http or 0, "code": code, "err": msg[:240],
                    "reqid": reqid[-16:], "netfail": net, "lat": round(now() - rec["ep"], 3),
                    "cooldown_s": (COOL_S if (http or 0) == 429 else 0)})
        emit("fires_%s.jsonl" % stage.lower(), rec)
        acc_stats(r429=((http or 0) == 429), net=net)
        return rec


def fire_bucket(c, region, model, lane, stage, bucket_i, _cache={}):
    key = (c["acct_sha12"], region)
    cli = _cache.get(key)
    if cli is None:
        cli = client_ar(region, c["ak"], c["sk"])
        _cache[key] = cli
    return fire_op(c, region, model, lane, stage, bucket_i, cli_cache={region: cli})


# ---------------- judge ----------------
def _pct(a, b):
    return round(100.0 * a / b, 2) if b else 0.0


def judge_from_rows(rows, sts_rows=None, meta=None):
    """Aggregate fires into FLEET verdict tiers (shared with COLLECT arm)."""
    meta = meta or {}
    sts_rows = sts_rows or []
    g = {s: [r for r in rows if r.get("stage") == s] for s in ("S0", "S1", "S2", "S3")}

    def wall(stage, default):
        rs = [r.get("ep") for r in g[stage] if isinstance(r.get("ep"), (int, float))]
        if len(rs) >= 2:
            return max(1.0, max(rs) - min(rs))
        return float(default)

    def stats(stage, default_wall, width=None):
        rs = [r for r in g[stage] if r.get("status") in (200, 429) or (r.get("status") or 0) > 0]
        n = len(rs)
        ok = sum(1 for r in rs if r.get("status") == 200)
        n429 = sum(1 for r in rs if r.get("status") == 429)
        chars = sum(num0(r.get("chars")) for r in rs if r.get("status") == 200)
        zero = sum(1 for r in rs if r.get("status") == 200 and num0(r.get("chars")) == 0)
        w = width or wall(stage, default_wall)
        return {"n": n, "ok": ok, "n429": n429, "chars": chars, "wall_s": round(w, 1),
                "chars_s": round(chars / w, 1) if w else 0.0,
                "ok_s": round(ok / w, 2) if w else 0.0, "pct429": _pct(n429, n), "zero_char_200": zero}

    s1 = stats("S1", S1_DUR)
    s2 = stats("S2", S2_DUR)
    s3 = stats("S3", S3_DUR)
    per_acct = {}
    for r in g["S2"]:
        if r.get("status") == -3:
            continue
        a = r.get("acct_sha12")
        d = per_acct.setdefault(a, {"tag": r.get("tag", ""), "n": 0, "ok": 0, "n429": 0, "chars": 0,
                                    "regions": set(), "models": set()})
        d["n"] += 1
        if r.get("status") == 200:
            d["ok"] += 1
            d["chars"] += num0(r.get("chars"))
        elif r.get("status") == 429:
            d["n429"] += 1
        d["regions"].add(r.get("region"))
        d["models"].add(r.get("model"))
    s2w = max(1.0, s2["wall_s"])
    matrix = []
    for a, d in per_acct.items():
        matrix.append({"acct_sha12": a, "tag": d["tag"], "n": d["n"], "ok": d["ok"], "n429": d["n429"],
                       "pct429": _pct(d["n429"], d["n"]), "chars": d["chars"],
                       "chars_s": round(d["chars"] / s2w, 1),
                       "regions": len(d["regions"]), "models": len(d["models"])})
    matrix.sort(key=lambda x: -x["chars_s"])
    amp = round((s2["chars_s"] / s1["chars_s"]), 2) if s1["chars_s"] else 0.0
    degraded = sum(1 for m in matrix if m["ok"] == 0 and m["n"] > 0)
    sts_ok = sum(1 for r in sts_rows if r.get("status") == 200)
    sts_n = len(sts_rows)
    n_all = len([r for r in rows if r.get("stage") in ("S1", "S2")])
    if (sts_n and sts_ok < (sts_n + 1) // 2) or n_all == 0:
        verdict = "BLOCKED"
    elif len(g["S2"]) < 50 or s1["ok"] < 8 or s2["wall_s"] < 60:
        verdict = "PARTIAL"
    elif s2["pct429"] >= 15:
        verdict = "FLEET_KNEE_%d" % int(round(s2["pct429"]))
    elif degraded > 0:
        verdict = "MIXED_%d" % degraded
    elif amp >= 5.0 and s2["pct429"] <= 10:
        verdict = "FLEET_AMP_%.1fx" % amp
    elif amp >= 3.0:
        verdict = "FLEET_SUSTAINED"
    elif amp < 1.5:
        verdict = "FLEET_SHARED"
    else:
        verdict = "FLEET_SUSTAINED"
    return {"verdict": verdict, "amp": amp, "s1": s1, "s2": s2, "s3": s3, "matrix": matrix,
            "degraded": degraded, "sts_ok": sts_ok, "sts_n": sts_n,
            "cap_hit": bool(_prog.get("cap_hit")), "fire_no": _prog.get("fire_no"),
            "meta": meta}


# ---------------- phases ----------------
def phase_preflight():
    creds, t0, meta = load_creds()
    rep = {"stage": "PREFLIGHT", "ts": iso(), "ep": now(), "n_creds": len(creds),
           "t0": t0, "t0_ts": iso(t0) if t0 else None, "meta": meta}
    problems = []
    if not creds:
        problems.append("no creds in %s" % SECRET_ENV)
    if not t0:
        problems.append("no t0")
    if meta.get("regions") and list(meta["regions"]) != REGIONS8:
        problems.append("regions mismatch %s" % meta.get("regions"))
    if meta.get("models") and list(meta["models"]) != MODELS:
        problems.append("models mismatch")
    for c in creds:
        if c["acct_sha12"] != sha12(c["acct"]):
            problems.append("sha12 mismatch %s" % c["acct_sha12"])
        if not re.fullmatch(r"AKIA[A-Z0-9]{16}", c["ak"]):
            problems.append("ak fmt %s" % c["acct_sha12"])
        if not re.fullmatch(r"[A-Za-z0-9/+=]{40}", c["sk"]):
            problems.append("sk fmt %s" % c["acct_sha12"])
    rep["problems"] = problems
    rep["ok"] = not problems
    emit("fires_preflight.jsonl", rep)
    print(json.dumps(rep, ensure_ascii=False))
    return 0 if not problems else 2


def phase_wait():
    _, t0, _ = load_creds()
    if not t0:
        print("WAIT_NO_T0")
        return 2
    left = t0 - now()
    print("WAIT left=%.1fs t0=%s now=%s" % (left, iso(t0), iso()))
    if left <= 0:
        print("WAIT_ALREADY")
        return 0
    time.sleep(min(left, 535.0))
    print("WAIT_DONE now=%s left=%.1fs" % (iso(), t0 - now()))
    return 0


def phase_fire():
    creds, t0, meta = load_creds()
    os.makedirs(OUT_DIR, exist_ok=True)
    wall_deadline = now() + WALL_S
    if not creds or not t0:
        emit("fires_final.jsonl", {"stage": "FINAL", "verdict": "BLOCKED", "reason": "no creds/t0", "ts": iso()})
        return 2
    # gate to T0
    while now() < t0 - EARLY_TOL and now() < wall_deadline:
        time.sleep(min(5.0, max(0.05, t0 - now())))
    if now() < t0 - EARLY_TOL:
        emit("fires_final.jsonl", {"stage": "FINAL", "verdict": "BLOCKED", "reason": "wait_exhausted",
                                   "now": iso(), "t0": iso(t0), "ts": iso()})
        return 3
    if now() > t0 + LATE_TOL:
        emit("fires_final.jsonl", {"stage": "FINAL", "verdict": "BLOCKED", "reason": "late_start",
                                   "now": iso(), "t0": iso(t0), "ts": iso()})
        return 3
    _prog["fire_start"] = now()
    # S0 STS
    s0 = []
    def run_s0(c):
        s0.append(sts_one(c))
    ts = [threading.Thread(target=run_s0, args=(c,)) for c in creds]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    for r in sorted(s0, key=lambda x: x["acct_sha12"]):
        emit("fires_s0.jsonl", r)
    # S1 baseline: first clean account x us-east-1 x 2 models x 4 lanes, >=45s
    base = next((c for c in creds if c.get("tag") == "clean"), creds[0])
    s1_buckets = [(rg, m) for m in MODELS for rg in ("us-east-1",) for _ in range(4)]
    s1_start = now()
    sch1 = FleetScheduler(cap=STAGE_CAP["S1"] + 5, max_inflight=S1_LANES, cool_s=COOL_S)
    drive_lanes("S1", [base], S1_LANES, s1_buckets, s1_start + S1_DUR, STAGGER_S, fire_bucket, sch1)
    s1_wall = now() - s1_start
    # S2 fleet: N accounts x 10 lanes x 16 buckets, sustained >=180s
    s2_buckets = [(rg, m) for rg in REGIONS8 for m in MODELS]
    s2_start = now()
    sch2 = FleetScheduler(cap=STAGE_CAP["S2"] + 10, max_inflight=LANES, cool_s=COOL_S)
    drive_lanes("S2", creds, LANES, s2_buckets, s2_start + S2_DUR, STAGGER_S, fire_bucket, sch2)
    s2_wall = now() - s2_start
    # S3 solo re-sample: account with most S2 chars, 4 lanes x 2 models x us-east-1, 60s
    rows = read_rows("fires_s2.jsonl")
    by = {}
    for r in rows:
        if r.get("status") == 200:
            by[r.get("acct_sha12")] = by.get(r.get("acct_sha12"), 0) + num0(r.get("chars"))
    best = max(by, key=by.get) if by else creds[0]["acct_sha12"]
    solo = next((c for c in creds if c["acct_sha12"] == best), creds[0])
    s3_buckets = [(rg, m) for m in MODELS for rg in ("us-east-1",) for _ in range(2)]
    s3_start = now()
    sch3 = FleetScheduler(cap=STAGE_CAP["S3"] + 5, max_inflight=8, cool_s=COOL_S)
    drive_lanes("S3", [solo], 4, s3_buckets, s3_start + S3_DUR, STAGGER_S, fire_bucket, sch3)
    out = {"stage": "FINAL", "ts": iso(), "intent": INTENT, "t0": t0, "t0_ts": iso(t0),
           "s1_wall": round(s1_wall, 1), "s2_wall": round(s2_wall, 1),
           "s3_acct": best, "fire_no": _prog["fire_no"], "cap_hit": _prog["cap_hit"],
           "n_creds": len(creds), "regions": REGIONS8, "models": MODELS}
    emit("fires_final.jsonl", out)
    print(json.dumps(out, ensure_ascii=False))
    return 0


def phase_sum():
    cre = read_rows("fires_preflight.jsonl")
    s0 = read_rows("fires_s0.jsonl")
    s1 = read_rows("fires_s1.jsonl")
    s2 = read_rows("fires_s2.jsonl")
    s3 = read_rows("fires_s3.jsonl")
    rows = s1 + s2 + s3
    meta = {"regions": REGIONS8, "models": MODELS, "lanes": LANES,
            "s1_dur": S1_DUR, "s2_dur": S2_DUR, "s3_dur": S3_DUR}
    res = judge_from_rows(rows, sts_rows=s0, meta=meta)
    res.update({"stage": "SUM", "ts": iso(), "intent": INTENT,
                "rows": {"s0": len(s0), "s1": len(s1), "s2": len(s2), "s3": len(s3),
                         "preflight": len(cre)}})
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "RESULTS.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=1, ensure_ascii=False)
    emit("fires_sum.jsonl", {"stage": "SUM", "verdict": res["verdict"], "amp": res["amp"],
                             "s1": res["s1"], "s2": res["s2"], "s3": res["s3"], "ts": iso()})
    print(json.dumps({"verdict": res["verdict"], "amp": res["amp"], "s1": res["s1"],
                      "s2": res["s2"], "rows": res["rows"]}, ensure_ascii=False))
    return 0


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "").strip()
    os.makedirs(OUT_DIR, exist_ok=True)
    if phase == "preflight":
        return phase_preflight()
    if phase == "wait":
        return phase_wait()
    if phase == "fire":
        return phase_fire()
    if phase == "sum":
        return phase_sum()
    print("usage: runner_fleet_754499.py {preflight|wait|fire|sum}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
