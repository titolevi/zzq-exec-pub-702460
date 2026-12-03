#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""FLEET-2 (intent 755031) — production fleet ladder runner.

N accounts x 8 regions x {fable-5-2, opus-5-5} with per-account lane LADDER
4/6/8 (each tier >=75s, covers the 60s 429 cooldown), account-level start
stagger >=3s (desynchronises per-account cooldowns), lane/cross-region stagger
>=1s, and 429 -> ONLY that account cools 60s (other accounts keep running).
Phases: preflight / wait / fire (S0 STS -> S1 baseline 1acct x 2models x
4lanes >=90s -> S2 ladder tiers 4/6/8 >=75s each -> S3 fastest-tier solo
re-sample >=90s) / sum.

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
SECRET_ENV = "FLEET2_KEYS"
OUT_DIR = os.environ.get("OUT_DIR") or os.path.join(HERE, "out_fleet2")
INTENT = 755031
ARM = "FLEET-2"

REGIONS8 = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
            "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
MODELS = ["anthropic.claude-fable-5-2", "anthropic.claude-opus-5-5"]
PROMPT = "17*23=? Reply with just the number."

LADDER = [4, 6, 8]     # per-account lane ladder (FLEET-2): 4/6/8 lanes, each tier >=75s
S1_LANES = 8           # baseline: 1 acct x 2 models x 4 lanes (us-east-1)
S1_DUR = float(os.environ.get("S1_DUR_S") or 90.0)    # >60s cooldown window
TIER_DUR = float(os.environ.get("TIER_DUR_S") or 75.0)  # >=75s per ladder tier (covers 60s cooldown)
S3_DUR = float(os.environ.get("S3_DUR_S") or 90.0)    # solo re-sample >60s cooldown
COOL_S = float(os.environ.get("COOL_S") or 60.0)      # 429 -> only that account cools 60s
LANE_STAGGER = float(os.environ.get("LANE_STAGGER") or 1.0)  # cross-region/lane stagger >=1s
ACCT_STAGGER = float(os.environ.get("ACCT_STAGGER") or 3.0)  # account-level stagger >=3s
CAP = int(os.environ.get("CAP") or 1600)
WALL_S = int(os.environ.get("WALL_S") or 900)
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S") or 1200)
READ_TO = 60
LATE_TOL = 900      # if fire starts >LATE_TOL after T0 -> BLOCKED (avoid late-fire ambiguity)
EARLY_TOL = 2.0

_prog_lock = threading.Lock()
STAGE_CAP = {"S1": 160, "S2": max(0, CAP - 280), "S3": 120}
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
                                    "regions", "models", "n", "lanes", "ladder",
                                    "s1_dur", "tier_dur", "s3_dur", "acct_stagger", "lane_stagger")}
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

    def __init__(self, cap=CAP, max_inflight=8, cool_s=COOL_S, clock=None):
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


def lane_offsets(n, stagger=LANE_STAGGER):
    """Intra-account lane (>=(cross-region)) start staggers: k*stagger seconds."""
    return [round(k * stagger, 3) for k in range(n)]


def account_offsets(n, stagger=ACCT_STAGGER):
    """Account-level start staggers: account j starts at j*stagger (>=3s)."""
    return [round(j * stagger, 3) for j in range(n)]


def bucket_for(lane, rnd, n_buckets):
    return (lane + rnd * 3) % n_buckets


def drive_lanes(stage, creds, lanes, buckets, deadline, lane_stagger, fire_one, sch,
                acct_stagger=ACCT_STAGGER, tier=None):
    """Spawn `lanes` threads per account; account j starts at j*acct_stagger (>=3s),
    lane k at +k*lane_stagger (>=1s, cross-region).  Each lane rotates buckets.
    fire_one(acct_obj, region, model, lane, stage, bucket_i, tier) -> dict."""
    threads = []

    def lane(acct_obj, k, acct_idx):
        time.sleep(acct_idx * acct_stagger + k * lane_stagger)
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
                r = fire_one(acct_obj, region, model, k, stage, i, tier)
                if isinstance(r, dict):
                    res = r
            finally:
                sch.done(a, res.get("status", 0))
            rnd += 1
            if res.get("status") in (-3,):
                return

    for acct_idx, c in enumerate(creds):
        for k in range(lanes):
            t = threading.Thread(target=lane, args=(c, k, acct_idx), daemon=True)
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


def fire_op(c, region, model, lane, stage, bucket_i, tier=None, cli_cache=None):
    """One OptimizePrompt fire with full instrumentation.  Returns dict(status,...)."""
    rec = {"stage": stage, "tier": tier, "acct_sha12": c["acct_sha12"], "tag": c.get("tag", ""),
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


def fire_bucket(c, region, model, lane, stage, bucket_i, tier=None, _cache={}):
    key = (c["acct_sha12"], region)
    cli = _cache.get(key)
    if cli is None:
        cli = client_ar(region, c["ak"], c["sk"])
        _cache[key] = cli
    return fire_op(c, region, model, lane, stage, bucket_i, tier=tier, cli_cache={region: cli})


# ---------------- judge ----------------
def _pct(a, b):
    return round(100.0 * a / b, 2) if b else 0.0


def judge_from_rows(rows, sts_rows=None, meta=None):
    """Aggregate fires into FLEET-2 ladder verdict tiers (shared with COLLECT arm).
    Ladder: per-account 4/6/8 lanes, each tier >=75s; S1 1acct x 2models x 4lanes >=90s;
    S3 fastest-tier solo re-sample >=90s.  Verdicts: FLEET2_AMP_<N>x / FLEET2_KNEE_<tier>
    / FLEET2_SUSTAINED / FLEET2_MIXED_n / BLOCKED / PARTIAL."""
    meta = meta or {}
    sts_rows = sts_rows or []
    ladder = list(meta.get("ladder") or LADDER)

    def rows_of(stage, tier=None):
        out = []
        for r in rows:
            if r.get("stage") != stage:
                continue
            if tier is not None and int(r.get("tier") or 0) != int(tier):
                continue
            out.append(r)
        return out

    def wall_of(rs, default):
        eps = [r.get("ep") for r in rs if isinstance(r.get("ep"), (int, float))]
        if len(eps) >= 2:
            return max(1.0, max(eps) - min(eps))
        return float(default)

    def stats(rs, default_wall):
        usable = [r for r in rs if (r.get("status") or 0) > 0]
        n = len(usable)
        ok = sum(1 for r in usable if r.get("status") == 200)
        n429 = sum(1 for r in usable if r.get("status") == 429)
        chars = sum(num0(r.get("chars")) for r in usable if r.get("status") == 200)
        zero = sum(1 for r in usable if r.get("status") == 200 and num0(r.get("chars")) == 0)
        w = wall_of(usable, default_wall)
        denom = ok + n429
        return {"n": n, "ok": ok, "n429": n429, "chars": chars, "wall_s": round(w, 1),
                "chars_s": round(chars / w, 1) if w else 0.0,
                "ok_s": round(ok / w, 2) if w else 0.0,
                "pct429": _pct(n429, denom), "pct429_all": _pct(n429, n),
                "zero_char_200": zero}

    s1 = stats(rows_of("S1"), S1_DUR)
    s3 = stats(rows_of("S3"), S3_DUR)
    s1_rate = s1["chars_s"]
    tiers = []
    for t in ladder:
        rs = rows_of("S2", t)
        st = stats(rs, TIER_DUR)
        st["tier"] = int(t)
        st["amp"] = round(st["chars_s"] / s1_rate, 2) if s1_rate else 0.0
        per = {}
        for r in rs:
            if (r.get("status") or 0) <= 0:
                continue
            a = r.get("acct_sha12")
            d = per.setdefault(a, {"tag": r.get("tag", ""), "n": 0, "ok": 0, "n429": 0, "chars": 0})
            d["n"] += 1
            if r.get("status") == 200:
                d["ok"] += 1
                d["chars"] += num0(r.get("chars"))
            elif r.get("status") == 429:
                d["n429"] += 1
        accts = []
        for a, d in per.items():
            accts.append({"acct_sha12": a, "tag": d["tag"], "n": d["n"], "ok": d["ok"],
                          "n429": d["n429"], "chars": d["chars"],
                          "pct429": _pct(d["n429"], d["ok"] + d["n429"]),
                          "chars_s": round(d["chars"] / max(1.0, st["wall_s"]), 1)})
        accts.sort(key=lambda x: -x["chars"])
        st["accounts"] = accts
        st["degraded"] = sum(1 for a in accts if a["ok"] == 0 and a["n"] > 0)
        mat = {}
        for r in rs:
            if (r.get("status") or 0) <= 0:
                continue
            key = (r.get("model"), r.get("region"))
            d = mat.setdefault(key, {"n": 0, "ok": 0, "n429": 0, "chars": 0})
            d["n"] += 1
            if r.get("status") == 200:
                d["ok"] += 1
                d["chars"] += num0(r.get("chars"))
            elif r.get("status") == 429:
                d["n429"] += 1
        sub = []
        for k, v in sorted(mat.items()):
            sub.append({"model": k[0], "region": k[1], "n": v["n"], "ok": v["ok"],
                        "n429": v["n429"], "chars": v["chars"],
                        "pct429": _pct(v["n429"], v["ok"] + v["n429"]),
                        "chars_s": round(v["chars"] / max(1.0, st["wall_s"]), 1)})
        st["submatrix"] = sub
        st["hotspots"] = [{"model": x["model"], "region": x["region"], "pct429": x["pct429"],
                           "n": x["n"]} for x in sub if x["pct429"] >= 15 and x["n"] >= 5]
        tiers.append(st)
    per_acct = []
    tier_by_tier = {t["tier"]: t for t in tiers}
    for acct in sorted({a["acct_sha12"] for t in tiers for a in t["accounts"]}):
        row = {"acct_sha12": acct, "tag": "", "tiers": {}}
        for t in tiers:
            hit = next((a for a in t["accounts"] if a["acct_sha12"] == acct), None)
            if hit:
                row["tag"] = row["tag"] or hit["tag"]
                row["tiers"][str(t["tier"])] = {"n": hit["n"], "ok": hit["ok"],
                                                "n429": hit["n429"], "chars": hit["chars"],
                                                "pct429": hit["pct429"]}
        per_acct.append(row)
    tot_s2 = sum(t["n"] for t in tiers)
    sts_ok = sum(1 for r in sts_rows if r.get("status") == 200)
    sts_n = len(sts_rows)
    knee = next((t for t in tiers if t["n"] >= 20 and t["pct429"] >= 15), None)
    sustained = [t for t in tiers if t["n"] >= 20 and t["pct429"] <= 10]
    best = max(sustained, key=lambda t: t["tier"]) if sustained else None
    degraded_total = sum(t["degraded"] for t in tiers)
    missing = [t["tier"] for t in tiers if t["n"] < 20]
    if (sts_n and sts_ok < (sts_n + 1) // 2) or tot_s2 == 0:
        verdict = "BLOCKED"
    elif missing or s1["ok"] < 4 or s1["wall_s"] < 60:
        verdict = "PARTIAL"
    elif knee is not None:
        verdict = "FLEET2_KNEE_%d" % knee["tier"]
    elif degraded_total > 0:
        verdict = "FLEET2_MIXED_%d" % degraded_total
    elif best is not None:
        verdict = ("FLEET2_AMP_%.1fx" % best["amp"]) if best["amp"] >= 5.0 else "FLEET2_SUSTAINED"
    else:
        over10 = next((t for t in tiers if t["pct429"] > 10), None)
        verdict = ("FLEET2_KNEE_%d" % over10["tier"]) if over10 is not None else "FLEET2_SUSTAINED"
    return {"verdict": verdict, "amp": (best["amp"] if best else (tiers[-1]["amp"] if tiers else 0.0)),
            "max_sustainable_tier": (best["tier"] if best else None),
            "s1": s1, "s3": s3, "tiers": tiers, "matrix": per_acct,
            "amp_by_tier": {t["tier"]: t["amp"] for t in tiers},
            "degraded": degraded_total, "sts_ok": sts_ok, "sts_n": sts_n,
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
    if meta.get("ladder") and [int(x) for x in meta["ladder"]] != LADDER:
        problems.append("ladder mismatch %s" % meta.get("ladder"))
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
    # S1 baseline: 1 clean acct x us-east-1 x 2 models x 4 lanes each, >=90s (>60s cooldown)
    base = next((c for c in creds if c.get("tag") == "clean"), creds[0])
    s1_buckets = [(rg, m) for m in MODELS for rg in ("us-east-1",) for _ in range(4)]
    s1_start = now()
    sch1 = FleetScheduler(cap=STAGE_CAP["S1"] + 5, max_inflight=S1_LANES, cool_s=COOL_S)
    drive_lanes("S1", [base], S1_LANES, s1_buckets, min(s1_start + S1_DUR, wall_deadline),
                LANE_STAGGER, fire_bucket, sch1, acct_stagger=0.0, tier=None)
    s1_wall = now() - s1_start
    # S2 ladder: tiers 4/6/8 lanes per account, each >=75s; fresh scheduler per tier =
    # per-account cooldown reset between tiers; account stagger >=3s, lane/region >=1s.
    s2_buckets = [(rg, m) for rg in REGIONS8 for m in MODELS]
    tier_walls = {}
    for t in LADDER:
        t_start = now()
        sch = FleetScheduler(cap=CAP, max_inflight=t, cool_s=COOL_S)
        drive_lanes("S2", creds, t, s2_buckets, min(t_start + TIER_DUR, wall_deadline),
                    LANE_STAGGER, fire_bucket, sch, acct_stagger=ACCT_STAGGER, tier=t)
        tier_walls[str(t)] = round(now() - t_start, 1)
    # S3 solo re-sample: account with most S2 chars, 8 lanes x 2 models x us-east-1, >=90s
    rows = read_rows("fires_s2.jsonl")
    by = {}
    for r in rows:
        if r.get("status") == 200:
            by[r.get("acct_sha12")] = by.get(r.get("acct_sha12"), 0) + num0(r.get("chars"))
    best = max(by, key=by.get) if by else creds[0]["acct_sha12"]
    solo = next((c for c in creds if c["acct_sha12"] == best), creds[0])
    s3_buckets = [(rg, m) for m in MODELS for rg in ("us-east-1",) for _ in range(4)]
    s3_start = now()
    sch3 = FleetScheduler(cap=STAGE_CAP["S3"] + 5, max_inflight=8, cool_s=COOL_S)
    drive_lanes("S3", [solo], 8, s3_buckets, min(s3_start + S3_DUR, wall_deadline),
                LANE_STAGGER, fire_bucket, sch3, acct_stagger=0.0, tier=None)
    s3_wall = now() - s3_start
    out = {"stage": "FINAL", "ts": iso(), "intent": INTENT, "t0": t0, "t0_ts": iso(t0),
           "s1_wall": round(s1_wall, 1), "tier_walls": tier_walls, "s3_wall": round(s3_wall, 1),
           "ladder": LADDER, "s3_acct": best, "fire_no": _prog["fire_no"], "cap_hit": _prog["cap_hit"],
           "n_creds": len(creds), "regions": REGIONS8, "models": MODELS,
           "acct_stagger": ACCT_STAGGER, "lane_stagger": LANE_STAGGER, "cool_s": COOL_S}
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
    meta = {"regions": REGIONS8, "models": MODELS, "ladder": LADDER,
            "s1_dur": S1_DUR, "tier_dur": TIER_DUR, "s3_dur": S3_DUR,
            "cool_s": COOL_S, "acct_stagger": ACCT_STAGGER, "lane_stagger": LANE_STAGGER}
    res = judge_from_rows(rows, sts_rows=s0, meta=meta)
    res.update({"stage": "SUM", "ts": iso(), "intent": INTENT,
                "rows": {"s0": len(s0), "s1": len(s1), "s2": len(s2), "s3": len(s3),
                         "preflight": len(cre)}})
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "RESULTS.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=1, ensure_ascii=False)
    emit("fires_sum.jsonl", {"stage": "SUM", "verdict": res["verdict"], "amp": res["amp"],
                             "s1": res["s1"], "s3": res["s3"],
                             "tiers": [{"tier": t["tier"], "n": t["n"], "ok": t["ok"],
                                        "n429": t["n429"], "pct429": t["pct429"],
                                        "chars_s": t["chars_s"], "amp": t["amp"]} for t in res["tiers"]],
                             "ts": iso()})
    print(json.dumps({"verdict": res["verdict"], "amp": res["amp"], "s1": res["s1"],
                      "tiers": res["amp_by_tier"], "rows": res["rows"]}, ensure_ascii=False))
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
    print("usage: runner_fleet2_755031.py {preflight|wait|fire|sum}")
    return 1


if __name__ == "__main__":
    sys.exit(main())
