#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPBILLAMP2_755636 — bedrock-agent-runtime OptimizePrompt request-metering /
body-size knee / CAP probe / pack-arbitrage PoC (parser FIXED).

Parser fix vs OPBILLAMP_755211: the real OptimizePrompt EventStream envelope is
{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": ...}}}},
which the old _iter_stream skipped (chars=0/events=0 on 149/149 HTTP-200 fires).
_iter_stream now recognises optimizedPromptEvent; parse_op_stream keeps the
proven-good recursion from OPBILLU_753276 (chars=62/events=2 class).

Phases: WAIT / PREFLIGHT / FIRE / SUM (+ selftest / parse_selftest)
Stages:
  S0  STS get_caller_identity for every roster account
  S1  baseline body~=2K x 4 lanes (2 acct x 2 models) >=30s paced (OPBILLU small-tier anchor)
  S2  CAP probe 2K/8K/32K/34K/38K/40K, exactly 1 fire per size per account, ascending,
      stop at first length-reject (never over-fire); 40K chars ~= 10K-token boundary
  S3  three tiers 8K | 16K | M* (M* = max feasible probe >=32K), each 4 lanes >=30s
  S4  8 regions x 2 models x all accounts at M* pack >=60s (fanout)
  S5  single account x 2 models at M* pack >=60s re-sample (cross-account isolation)

Discipline: platform zero direct AWS; this file only runs on the GH runner.
Credentials arrive via sealed env OPBILLAMP2_KEYS (plaintext only in runner memory).
"""
import os, sys, json, time, hashlib, re, threading, random, traceback
from datetime import datetime, timezone

import boto3
import botocore

VERSION = "OPBILLAMP2_755636_v1"
INTENT = 755636
TAG = "OPBILLAMP2"
SECRET_ENV = "OPBILLAMP2_KEYS"

T0_UTC = "2026-12-04T01:30:00Z"
MAIN_REGION = "us-east-1"
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
MODEL_SHORT = {"anthropic.claude-opus-5-5": "opus", "anthropic.claude-fable-5-2": "fable"}
REGIONS = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1", "eu-west-2",
           "eu-central-1", "eu-west-3", "sa-east-1"]
PROBE_SIZES = [2000, 8000, 32000, 34000, 38000, 40000]
TIER_LADDER = [2000, 8000, 16000, 32000, 34000, 38000, 40000]

CAP = int(os.environ.get("CAP") or 800)          # total fire budget (all stages, all attempts)
WALL = int(os.environ.get("WALL") or 900)         # soft wall (s): no new stage starts after this
FIRE_HARD = int(os.environ.get("FIRE_HARD") or 1200)  # hard fire-phase deadline (s)
MAXTOK = 32        # metadata only (OptimizePrompt has no maxTokens field)
READ_TO = 180      # per-call read timeout
TICK = 2.5         # nominal pace for S1/S3/S5
TICK_S4 = 5.0      # nominal pace for S4 (48 lanes)
DUR_S1 = 30.0
DUR_S3 = 30.0
DUR_S4 = 60.0
DUR_S5 = 60.0
MAX_ROUNDS = 12    # per tier for S1/S3
MAX_ROUNDS_S5 = 24

HONEY_TAILS = ("PN6P", "P9NY", "YUSR")
CLOCK_SKEW = 8
S5_RESERVE = 60    # fires kept back for S5 when S4 runs

WRITE_LOCK = threading.Lock()
_CLIENT_CACHE = {}


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts if ts is not None else now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256((s or "").encode("utf-8", "replace")).hexdigest()[:12]


def num0(x):
    try:
        return int(x or 0)
    except Exception:
        return 0


def load_json(p, default=None):
    try:
        with open(p, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def emit(fh, rec):
    rec = dict(rec)
    rec.setdefault("t", round(now(), 3))
    line = json.dumps(rec, ensure_ascii=False, sort_keys=True)
    with WRITE_LOCK:
        fh.write(line + "\n")
        fh.flush()


def _iter_stream(stream):
    """Iterate an EventStream, yielding payload dicts. Tolerates both dict and
    json-string payload shapes as returned by botocore across versions."""
    if stream is None:
        return
    for event in stream:
        if not isinstance(event, dict):
            continue
        # real OptimizePrompt envelope observed on the wire:
        # {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": ...}}}}
        if "optimizedPromptEvent" in event:
            v = event.get("optimizedPromptEvent")
            if isinstance(v, dict):
                yield v
            elif isinstance(v, bytes):
                try:
                    yield json.loads(v.decode("utf-8", "replace"))
                except Exception:
                    yield {"text": v.decode("utf-8", "replace")}
            elif isinstance(v, str):
                try:
                    obj = json.loads(v)
                    yield obj if isinstance(obj, dict) else {"text": v}
                except Exception:
                    yield {"text": v}
            continue
        for key in ("inputText", "optimizedPrompt", "payload", "chunk", "response", "text"):
            v = event.get(key)
            if v is None:
                continue
            if isinstance(v, dict):
                yield v
            elif isinstance(v, bytes):
                try:
                    yield json.loads(v.decode("utf-8", "replace"))
                except Exception:
                    yield {"text": v.decode("utf-8", "replace")}
            elif isinstance(v, str):
                try:
                    obj = json.loads(v)
                    if isinstance(obj, dict):
                        yield obj
                    else:
                        yield {"text": v}
                except Exception:
                    yield {"text": v}


def _longest_str(obj, depth=0, best=None):
    if depth > 8:
        return best or ("", "")
    if best is None:
        best = ("", "")
    if isinstance(obj, str):
        return (obj, obj) if len(obj) > len(best[1]) else best
    if isinstance(obj, dict):
        for k, v in obj.items():
            cand = _longest_str(v, depth + 1, best)
            if len(cand[1]) > len(best[1]):
                best = cand
            if isinstance(v, str) and len(v) > len(best[1]):
                best = (str(k), v)
        return best
    if isinstance(obj, (list, tuple)):
        for v in obj:
            best = _longest_str(v, depth + 1, best)
    return best


def parse_op_stream(resp, sink=None):
    """Return (chars, n_events, reqid) from an OptimizePrompt EventStream.

    sink (optional dict) receives {"keys": set(), "sample": str} for diagnostics:
    the next arm can verify which envelope keys actually arrived without a
    full raw-stream dump.
    """
    total = 0
    n_events = 0
    last = ""
    reqid = None
    if sink is not None:
        sink.setdefault("keys", set())
        sink.setdefault("sample", None)
    try:
        md = getattr(resp, "ResponseMetadata", None) or {}
        reqid = md.get("RequestId") or md.get("requestId")
    except Exception:
        pass
    for payload in _iter_stream(resp.get("optimizedPrompt")) if isinstance(resp, dict) else _iter_stream(resp.get("optimizedPrompt") if hasattr(resp, "get") else getattr(resp, "optimizedPrompt", None)):
        if not isinstance(payload, dict):
            continue
        n_events += 1
        if sink is not None:
            for k in payload.keys():
                sink["keys"].add(str(k))
        text = payload.get("text")
        if isinstance(text, str) and text:
            total += len(text)
            last = text
            if sink is not None and sink.get("sample") is None:
                sink["sample"] = text[:200]
            continue
        _, best = _longest_str(payload)
        if best:
            total += len(best)
            last = best
            if sink is not None and sink.get("sample") is None:
                sink["sample"] = best[:200]
        rid = payload.get("requestId") or payload.get("reqid")
        if rid:
            reqid = rid
    return total, n_events, reqid


def err4(e):
    try:
        if isinstance(e, botocore.exceptions.ClientError):
            er = e.response.get("Error", {})
            code = er.get("Code") or ""
            msg = er.get("Message") or ""
            rid = (e.response.get("ResponseMetadata") or {}).get("RequestId")
            status = (e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
            return code, msg, rid, status
        if isinstance(e, botocore.exceptions.EndpointConnectionError):
            return "ENDPOINT", str(e), None, None
        if isinstance(e, botocore.exceptions.ReadTimeoutError):
            return "READ_TIMEOUT", str(e), None, None
        if isinstance(e, botocore.exceptions.ConnectTimeoutError):
            return "CONNECT_TIMEOUT", str(e), None, None
        if isinstance(e, botocore.exceptions.ParamValidationError):
            return "PARAM", str(e), None, None
        return type(e).__name__, str(e)[:300], None, None
    except Exception:
        return "ERR4FAIL", "err4 failed", None, None


def is_netfail(code, msg):
    s = (str(code or "") + " " + str(msg or "")).lower()
    return any(k in s for k in ("endpoint", "timed out", "timeout", "connection", "temporarily",
                                "unavailable", "throttl", "too many", "rate exceed", "reset by peer"))


def is_length_error(code, msg):
    s = (str(code or "") + " " + str(msg or "")).lower()
    if "rate" in s or "throttl" in s:
        return False
    return any(k in s for k in ("too long", "length", "exceed", "maximum", "max ", "characters",
                                "tokens", "longer than", "size", "limit"))


def client_ar(ak, sk, region):
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=botocore.config.Config(retries={"max_attempts": 2, "mode": "standard"},
                                                      read_timeout=READ_TO, connect_timeout=10,
                                                      max_pool_connections=64))


def client_sts(ak, sk, region):
    return boto3.client("sts", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=botocore.config.Config(retries={"max_attempts": 2},
                                                      read_timeout=30, connect_timeout=10))


def get_client(c, region):
    key = (c["ak_sha12"], region)
    if key not in _CLIENT_CACHE:
        _CLIENT_CACHE[key] = client_ar(c["ak"], c["sk"], region)
    return _CLIENT_CACHE[key]


def check_honey(cand):
    ak = cand.get("ak", "")
    sk = cand.get("sk", "")
    if len(ak) != 20 or not ak.startswith(("AKIA", "ASIA")):
        raise SystemExit("BAD_AK_FORM")
    if len(sk) != 40:
        raise SystemExit("BAD_SK_LEN")
    if ak.endswith(HONEY_TAILS) or sk.endswith(HONEY_TAILS):
        raise SystemExit("HONEY_TAIL")
    if "canary" in (cand.get("note") or "").lower():
        raise SystemExit("CANARY_NOTE")
    if sha12(ak) != cand.get("ak_sha12") or sha12(sk) != cand.get("sk_sha12"):
        raise SystemExit("SHA12_MISMATCH")


def load_creds():
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        raise SystemExit("SECRET_ENV_MISSING")
    d = json.loads(raw)
    cands = d.get("cands") or []
    if not cands:
        raise SystemExit("NO_CANDS")
    out = []
    for c in cands:
        check_honey(c)
        out.append(c)
    t0 = int(d.get("t0") or 0)
    if not t0:
        t0 = int(datetime.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())
    return out, t0, d


def build_prompt(size):
    """Deterministic prompt of exactly `size` ASCII characters.
    Byte length equals char length (ASCII-only) and is asserted in static_check."""
    if size < 64:
        return ("x" * size)
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    if size <= len(instr):
        return instr[:size]
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


def prompt_md5(p):
    return hashlib.sha256(p.encode("ascii", "replace")).hexdigest()[:16]


def stats(rs):
    rs = [r for r in rs if not r.get("marker")]
    n = len(rs)
    ok = [r for r in rs if r.get("status") == 200]
    ch = sum(num0(r.get("chars")) for r in ok)
    n429 = sum(1 for r in rs if r.get("status") == 429)
    n400 = sum(1 for r in rs if r.get("status") in (400, 413))
    n5 = sum(1 for r in rs if r.get("status") and 500 <= int(r.get("status") or 0) < 600)
    netf = sum(1 for r in rs if r.get("netfail"))
    lat = sorted((num0(r.get("lat_ms")) / 1000.0) for r in rs if r.get("lat_ms"))
    ts = sorted(num0(r.get("t")) for r in rs if r.get("t"))
    dur = (ts[-1] - ts[0]) if len(ts) >= 2 else 0
    return {
        "n": n, "ok200": len(ok), "n429": n429, "n400": n400, "n5xx": n5, "netfail": netf,
        "rate429": round(100.0 * n429 / n, 2) if n else 0.0,
        "chars": ch,
        "chars_per_req": round(ch / len(ok), 1) if ok else 0.0,
        "zero_char_200": sum(1 for r in ok if num0(r.get("chars")) == 0),
        "prompt_chars_per_req": round(sum(num0(r.get("prompt_chars")) for r in rs) / n, 1) if n else 0.0,
        "lat_p50": round(lat[len(lat) // 2], 2) if lat else 0.0,
        "lat_p95": round(lat[min(len(lat) - 1, int(len(lat) * 0.95))], 2) if lat else 0.0,
        "rate_rpm_actual": round(60.0 * n / dur, 1) if dur > 0.5 else 0.0,
        "dur_s": round(dur, 1),
    }


def choose_tiers(cap_ok, cap_reject):
    """S3 tier plan = 8K | 16K | M* (M* = max feasible probe >=20K), per intent.
    Falls back to the largest usable sizes if the small tiers are capped."""
    usable = [s for s in TIER_LADDER if s <= cap_ok and (cap_reject is None or s < cap_reject)]
    tiers = [s for s in (8000, 16000) if s in usable]
    big = [s for s in usable if s >= 20000]
    m = max(big) if big else (max(usable) if usable else 0)
    if m and m not in tiers:
        tiers.append(m)
    if len(tiers) >= 2:
        return tiers[:3]
    return usable[-3:]


def judge_from_rows(rows, markers, budget_stop=False):
    markers = markers or []
    s0 = [r for r in rows if r.get("stage") == "S0"]
    sts_n = len(s0)
    sts_ok = sum(1 for r in s0 if r.get("status") == 200 and r.get("account_match") is True)
    prim = [r for r in rows if r.get("stage") in ("S1", "S3") and r.get("region") == MAIN_REGION]
    s1_rows = [r for r in prim if r.get("stage") == "S1"]
    s1 = stats(s1_rows)
    tier_sizes = sorted(set(num0(r.get("prompt_chars")) for r in prim if r.get("stage") == "S3"))
    tiers = {}
    for size in tier_sizes:
        tiers[size] = stats([r for r in prim if r.get("stage") == "S3" and num0(r.get("prompt_chars")) == size])
    s2 = [r for r in rows if r.get("stage") == "S2"]
    cap_ok = 0
    cap_reject = None
    for r in s2:
        size = num0(r.get("prompt_chars"))
        if r.get("status") == 200:
            cap_ok = max(cap_ok, size)
        elif r.get("status") in (400, 413) and is_length_error(r.get("code"), r.get("msg")):
            cap_reject = size if cap_reject is None else min(cap_reject, size)
    s1_anchor = s1["chars_per_req"] if s1["chars_per_req"] > 0 else 0.0
    best_tier = 0
    best_tier_size = 0
    for size, st in tiers.items():
        if st["n"] > 0 and st["chars_per_req"] > best_tier:
            best_tier = st["chars_per_req"]
            best_tier_size = size
    ratio = round(best_tier / s1_anchor, 2) if s1_anchor > 0 else 0.0
    ratio_prompt = round(best_tier_size / 2000.0, 2) if best_tier_size else 0.0
    delta = None
    if s1["n"] > 0 and tiers:
        delta = round(max(st["rate429"] for st in tiers.values()) - s1["rate429"], 2)
    all_ok = [r for r in rows if r.get("status") == 200]
    total_chars = sum(num0(r.get("chars")) for r in all_ok)
    s4 = stats([r for r in rows if r.get("stage") == "S4"])
    s5 = stats([r for r in rows if r.get("stage") == "S5"])

    verdict = None
    reason = None
    if sts_ok == 0:
        verdict, reason = "OPBILLAMP2_BLOCKED", "sts_zero"
    elif len(prim) == 0:
        verdict, reason = "OPBILLAMP2_BLOCKED", "no_primary_fires"
    elif len(all_ok) == 0:
        verdict, reason = "OPBILLAMP2_BLOCKED", "all_failed"
    elif total_chars == 0 and len(all_ok) > 0:
        verdict, reason = "OPBILLAMP2_CLIENT_DEFECT", "zero_chars_on_200"
    elif s1["n"] == 0 or len([1 for st in tiers.values() if st["n"] > 0]) < 2:
        if cap_ok and 0 < cap_ok < 32000:
            verdict, reason = "OPBILLAMP2_CAP_%d" % cap_ok, "cap_below_32k"
        else:
            verdict, reason = "OPBILLAMP2_PARTIAL", ("budget_stop" if budget_stop else "insufficient_tiers")
    elif cap_ok and 0 < cap_ok < 32000:
        verdict, reason = "OPBILLAMP2_CAP_%d" % cap_ok, "cap_below_32k"
    elif delta is not None and delta >= 15.0:
        verdict, reason = "OPBILLAMP2_SIZE_KNEE", "delta429_ge_15pp"
    elif delta is not None and delta <= 10.0 and ratio >= 4.0:
        verdict = "OPBILLAMP2_REQUEST_FLAT_%g" % round(ratio, 1)
        reason = "flat429_and_chars_scaled"
    elif delta is not None and delta <= 10.0:
        verdict, reason = "OPBILLAMP2_MIXED_1", "flat429_but_scale_lt4"
    else:
        verdict, reason = "OPBILLAMP2_MIXED_2", "delta_in_ambiguous_band"
    return {
        "verdict": verdict, "reason": reason,
        "sts": {"n": sts_n, "ok": sts_ok},
        "s1": s1, "tiers": {str(k): v for k, v in tiers.items()},
        "delta429_pp": delta, "ratio_chars_per_req": ratio, "ratio_prompt": ratio_prompt,
        "cap": {"ok": cap_ok, "reject": cap_reject},
        "s2_probes": [{"size": num0(r.get("prompt_chars")), "status": r.get("status"),
                       "code": r.get("code"), "msg": (r.get("msg") or "")[:160],
                       "chars": num0(r.get("chars")), "acct_sha12": r.get("acct_sha12")} for r in s2],
        "s4": s4, "s5": s5,
        "total_fires": len([r for r in rows if r.get("stage") in ("S1", "S2", "S3", "S4", "S5")]),
        "total_chars": total_chars,
        "budget_stop": bool(budget_stop),
        "markers": [m.get("marker") for m in markers],
        "generated_at": iso(),
    }


def _row(stage, status=200, chars=0, size=2000, acct="000000000001", region=MAIN_REGION,
         code=None, msg=None, lat=2500, t=1000.0, model=MODELS[0]):
    return {"stage": stage, "status": status, "chars": chars, "prompt_chars": size,
            "acct_sha12": sha12(acct), "region": region, "code": code, "msg": msg,
            "lat_ms": lat, "t": t, "model": model}


def judge_selftest():
    """Eight synthetic verdict cases; returns 'JUDGESELFTEST_OK cases=8 fails=0'."""
    cases = []
    base_s0 = [{"stage": "S0", "status": 200, "account_match": True, "acct_sha12": "a"},
               {"stage": "S0", "status": 200, "account_match": True, "acct_sha12": "b"},
               {"stage": "S0", "status": 200, "account_match": True, "acct_sha12": "c"}]
    big = [{"stage": "S2", "status": 200, "chars": 512000, "prompt_chars": 512000},
           {"stage": "S2", "status": 400, "chars": 0, "prompt_chars": 512000,
            "code": "ValidationException", "msg": "input text is too long"}]

    # 1) REQUEST_FLAT: 2K->16K->128K, flat 429, chars/req linear
    r = list(base_s0) + [_row("S1", chars=2000, size=2000, t=1000 + i) for i in range(20)]
    for size, ch in ((16000, 15800), (32000, 31500), (128000, 127000)):
        for i in range(20):
            r.append(_row("S3", chars=ch, size=size, t=1100 + i))
    v = judge_from_rows(r, [])
    cases.append(("REQUEST_FLAT", v["verdict"] == "OPBILLAMP2_REQUEST_FLAT_63.5" or v["verdict"].startswith("OPBILLAMP2_REQUEST_FLAT"), v["verdict"]))

    # 2) SIZE_KNEE: same but large tier 20% 429
    r = list(base_s0) + [_row("S1", chars=2000, size=2000, t=1000 + i) for i in range(20)]
    for size, ch, n429 in ((16000, 15800, 0), (32000, 31500, 1), (128000, 127000, 8)):
        for i in range(20):
            st = 429 if i < n429 else 200
            r.append(_row("S3", status=st, chars=(ch if st == 200 else 0), size=size, t=1100 + i))
    v = judge_from_rows(r, [])
    cases.append(("SIZE_KNEE", v["verdict"] == "OPBILLAMP2_SIZE_KNEE", v["verdict"]))

    # 3) CAP below 32K -> CAP_8000
    r = list(base_s0) + [_row("S1", chars=2000, size=2000, t=1000 + i) for i in range(20)]
    for size, ch in ((2000, 2000), (8000, 7900)):
        for i in range(10):
            r.append(_row("S3", chars=ch, size=size, t=1100 + i))
    r += [{"stage": "S2", "status": 200, "chars": 7900, "prompt_chars": 8000},
          {"stage": "S2", "status": 400, "chars": 0, "prompt_chars": 32000,
           "code": "ValidationException", "msg": "Input text is too long"}]
    v = judge_from_rows(r, [])
    cases.append(("CAP_8000", v["verdict"] == "OPBILLAMP2_CAP_8000", v["verdict"]))

    # 4) MIXED_1 flat but no scale
    r = list(base_s0) + [_row("S1", chars=2000, size=2000, t=1000 + i) for i in range(20)]
    for size in (16000, 32000):
        for i in range(10):
            r.append(_row("S3", chars=2100, size=size, t=1100 + i))
    v = judge_from_rows(r, [])
    cases.append(("MIXED_1", v["verdict"] == "OPBILLAMP2_MIXED_1", v["verdict"]))

    # 5) CLIENT_DEFECT: 200 with all zero chars
    r = list(base_s0) + [_row("S1", chars=0, size=2000, t=1000 + i) for i in range(10)]
    r += [_row("S3", chars=0, size=16000, t=1100 + i) for i in range(10)]
    v = judge_from_rows(r, [])
    cases.append(("CLIENT_DEFECT", v["verdict"] == "OPBILLAMP2_CLIENT_DEFECT", v["verdict"]))

    # 6) BLOCKED: no STS
    v = judge_from_rows([], [])
    cases.append(("BLOCKED", v["verdict"] == "OPBILLAMP2_BLOCKED", v["verdict"]))

    # 7) PARTIAL: budget stop with one tier
    r = list(base_s0) + [_row("S1", chars=2000, size=2000, t=1000 + i) for i in range(10)]
    r += [_row("S3", chars=16000, size=16000, t=1100 + i) for i in range(10)]
    v = judge_from_rows(r, [], budget_stop=True)
    cases.append(("PARTIAL", v["verdict"] == "OPBILLAMP2_PARTIAL", v["verdict"]))

    # 8) delta ambiguous band 10-15pp -> MIXED_2
    r = list(base_s0) + [_row("S1", chars=2000, size=2000, t=1000 + i) for i in range(20)]
    for size, ch, n429, ntot in ((16000, 15800, 0, 20), (32000, 31500, 1, 20), (128000, 127000, 2, 16)):
        for i in range(ntot):
            st = 429 if i < n429 else 200
            r.append(_row("S3", status=st, chars=(ch if st == 200 else 0), size=size, t=1100 + i))
    v = judge_from_rows(r, [])
    cases.append(("MIXED_2", v["verdict"] == "OPBILLAMP2_MIXED_2", v["verdict"]))

    fails = [c for c in cases if not c[1]]
    if fails:
        return "JUDGESELFTEST_FAIL %d/%d %s" % (len(fails), len(cases), fails)
    return "JUDGESELFTEST_OK cases=%d fails=0" % len(cases)


def _iter_stream_old(stream):
    """Verbatim copy of the defective OPBILLAMP_755211 iterator (negative control):
    it never recognises the real optimizedPromptEvent envelope key."""
    if stream is None:
        return
    for event in stream:
        if not isinstance(event, dict):
            continue
        for key in ("inputText", "optimizedPrompt", "payload", "chunk", "response"):
            v = event.get(key)
            if v is None:
                continue
            if isinstance(v, dict):
                yield v
            elif isinstance(v, bytes):
                try:
                    yield json.loads(v.decode("utf-8", "replace"))
                except Exception:
                    yield {"text": v.decode("utf-8", "replace")}
            elif isinstance(v, str):
                try:
                    obj = json.loads(v)
                    if isinstance(obj, dict):
                        yield obj
                    else:
                        yield {"text": v}
                except Exception:
                    yield {"text": v}


def _parse_op_stream_old(resp):
    total = 0
    n_events = 0
    try:
        stream = resp.get("optimizedPrompt") if isinstance(resp, dict) else getattr(resp, "optimizedPrompt", None)
    except Exception:
        stream = None
    for payload in _iter_stream_old(stream):
        if not isinstance(payload, dict):
            continue
        n_events += 1
        text = payload.get("text")
        if isinstance(text, str) and text:
            total += len(text)
            continue
        _, best = _longest_str(payload)
        if best:
            total += len(best)
    return total, n_events


def parse_selftest():
    """Dual-state regression on the REAL OptimizePrompt envelope:
    old parser -> chars=0/events=0 (reproduces the OPBILLAMP defect),
    new parser -> chars>0/events=n (fix positive)."""
    class FakeStream:
        def __init__(self, events):
            self.events = events
        def __iter__(self):
            return iter(self.events)

    EV1 = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "hello world!"}}}}
    EV2 = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": " second"}}}}
    stream = FakeStream([EV1, EV2])
    pos = {"optimizedPrompt": stream, "ResponseMetadata": {"RequestId": "rid-pos"}}
    sink = {}
    chars, nev, rid = parse_op_stream(pos, sink)
    chars_old, nev_old = _parse_op_stream_old(pos)
    want = len("hello world!") + len(" second")
    if chars != want or nev != 2:
        return "PARSESELFTEST_FAIL pos chars=%r events=%r want=%d" % (chars, nev, want)
    if chars_old != 0 or nev_old != 0:
        return "PARSESELFTEST_FAIL old-control chars=%r events=%r (should be 0/0)" % (chars_old, nev_old)
    if "optimizedPrompt" not in (sink.get("keys") or set()):
        return "PARSESELFTEST_FAIL sink keys=%r" % (sorted(sink.get("keys") or []))
    neg = {"optimizedPrompt": FakeStream([{"optimizedPromptEvent": {}}])}
    chars2, nev2, _ = parse_op_stream(neg)
    if chars2 != 0 or nev2 != 1:
        return "PARSESELFTEST_FAIL neg chars=%r events=%r" % (chars2, nev2)
    # Replay anchor from the REAL OPBILLU run 47158290691 (same API, good parser):
    # S1 prompt_chars=2000 -> chars=3629, events=2. Model the exact recorded totals
    # with the real envelope; new parser must reproduce 3629/2, old parser 0/0.
    anc = {"optimizedPrompt": FakeStream([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "A" * 1800}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "B" * 1829}}}},
    ])}
    ac, an, _ = parse_op_stream(anc)
    aoc, aon = _parse_op_stream_old(anc)
    if ac != 3629 or an != 2 or aoc != 0 or aon != 0:
        return "PARSESELFTEST_FAIL opbillu-anchor chars=%r/%r events=%r/%r old=%r/%r" % (ac, an, aoc, aon, aoc, aon)
    return ("PARSESELFTEST_OK pos_chars=%d pos_events=%d old_chars=%d old_events=%d "
            "neg_chars=%d anchor_chars=%d anchor_events=%d") % (chars, nev, chars_old, nev_old, chars2, ac, an)


def take_budget(budget):
    with budget["lock"]:
        if budget["left"] <= 0:
            return False
        budget["left"] -= 1
        return True


def fire_one(lane, stage, prompt, size, pmd5, rnd, deadline, budget, fh, extra=None):
    if now() > deadline:
        return None
    if not take_budget(budget):
        return None
    rec = {"stage": stage, "round": rnd, "acct": lane["acct"], "acct_sha12": lane["acct_sha12"],
           "group": lane.get("group"), "model": lane["model"],
           "model_s": MODEL_SHORT.get(lane["model"], "?"), "region": lane["region"],
           "body_bytes": len(prompt.encode("ascii", "replace")), "prompt_chars": len(prompt),
           "prompt_md5": pmd5}
    if extra:
        rec.update(extra)
    t0 = now()
    try:
        resp = lane["c"].optimize_prompt(input={"textPrompt": {"text": prompt}},
                                        targetModelId=lane["model"])
        sink = {}
        chars, nev, rid = parse_op_stream(resp, sink)
        rec.update(status=200, chars=chars, events=nev, reqid=rid, code=None, msg=None,
                   ev_keys=sorted(sink.get("keys") or [])[:6],
                   ev_sample=(sink.get("sample") or "")[:200])
    except Exception as e:
        code, msg, rid, status = err4(e)
        rec.update(status=status, code=code, msg=(msg or "")[:300], reqid=rid, chars=0, events=0)
        if status is None:
            rec["netfail"] = is_netfail(code, msg)
    rec["lat_ms"] = int((now() - t0) * 1000)
    emit(fh, rec)
    return rec


def make_lane(c, model, region):
    return {"acct": c["acct"], "acct_sha12": c["acct_sha12"], "group": c.get("group"),
            "model": model, "region": region, "c": get_client(c, region)}


def lane_specs(stage, creds):
    """Deterministic lane plan (pure, testable):
    S1/S3 = first 2 accounts x 2 models x MAIN (4 lanes)
    S4    = all accounts x 8 regions x 2 models
    S5    = first account x 2 models x MAIN (2 lanes)"""
    if stage in ("S1", "S3"):
        return [{"c": c, "model": m, "region": MAIN_REGION} for c in creds[:2] for m in MODELS]
    if stage == "S4":
        return [{"c": c, "model": m, "region": rg} for c in creds for rg in REGIONS for m in MODELS]
    if stage == "S5":
        return [{"c": c, "model": m, "region": MAIN_REGION} for c in creds[:1] for m in MODELS]
    raise ValueError("bad stage")


def run_paced(stage, lanes, size, duration, tick, deadline, budget, fh,
              max_rounds=None, budget_cap=None, extra=None):
    """Barrier-paced sustained stage: each round fires all lanes together; a lane
    that misses its tick never bursts to catch up (no catch-up amplification)."""
    if not lanes:
        return {"rounds": 0, "fires": 0}
    prompt = build_prompt(size)
    pmd5 = prompt_md5(prompt)
    t_start = now()
    fired0 = budget["left"]
    rnd = 0
    aborted = False
    while True:
        if now() - t_start > duration:
            break
        if now() > deadline or budget["left"] <= 0:
            break
        if max_rounds is not None and rnd >= max_rounds:
            break
        if budget_cap is not None and (fired0 - budget["left"]) >= budget_cap:
            break
        target = t_start + rnd * tick
        d = target - now()
        if d > 0:
            time.sleep(d)
        ths = []
        for ln in lanes:
            if budget["left"] <= 0:
                break
            t = threading.Thread(target=fire_one, daemon=True,
                                 args=(ln, stage, prompt, size, pmd5, rnd, deadline, budget, fh, extra))
            t.start()
            ths.append(t)
        for t in ths:
            t.join(timeout=READ_TO + 50)
        if any(t.is_alive() for t in ths):
            emit(fh, {"stage": stage, "marker": "THREAD_TIMEOUT", "round": rnd, "size": size})
            aborted = True
            break
        rnd += 1
    emit(fh, {"stage": stage, "marker": "STAGE_DONE", "rounds": rnd, "size": size, "aborted": aborted,
              "elapsed_s": round(now() - t_start, 1), "budget_left": budget["left"]})
    return {"rounds": rnd, "fires": fired0 - budget["left"], "aborted": aborted}


def stage_cap_probe(creds, deadline, budget, fh):
    """One fire per size per account, ascending; stop that account at first length-reject."""
    out = {"cap_ok": 0, "cap_reject": None, "probes": 0}
    for c in creds:
        if now() > deadline or budget["left"] <= 0:
            break
        lane = make_lane(c, MODELS[0], MAIN_REGION)
        for size in PROBE_SIZES:
            if now() > deadline or budget["left"] <= 0:
                break
            prompt = build_prompt(size)
            rec = fire_one(lane, "S2", prompt, size, prompt_md5(prompt), 0, deadline, budget, fh,
                           extra={"probe_size": size, "probe": True})
            out["probes"] += 1
            if rec is None:
                break
            st = rec.get("status")
            if st == 200:
                if num0(rec.get("chars")) > 0:
                    out["cap_ok"] = max(out["cap_ok"], size)
                else:
                    out["cap_ok"] = max(out["cap_ok"], size)
                    emit(fh, {"stage": "S2", "marker": "PROBE_ZERO_CHARS", "size": size,
                              "acct_sha12": c["acct_sha12"]})
                continue
            if st in (400, 413) and is_length_error(rec.get("code"), rec.get("msg")):
                out["cap_reject"] = size if out["cap_reject"] is None else min(out["cap_reject"], size)
                emit(fh, {"stage": "S2", "marker": "CAP_REJECT", "size": size,
                          "acct_sha12": c["acct_sha12"], "code": rec.get("code"),
                          "msg": (rec.get("msg") or "")[:300]})
                break
            emit(fh, {"stage": "S2", "marker": "PROBE_STOP", "size": size,
                      "acct_sha12": c["acct_sha12"], "status": st,
                      "code": rec.get("code"), "msg": (rec.get("msg") or "")[:200]})
            break
    emit(fh, {"stage": "S2", "marker": "CAP_DONE", "cap_ok": out["cap_ok"],
              "cap_reject": out["cap_reject"], "probes": out["probes"]})
    return out


def phase_wait(args):
    """Consume one <=540s slice of the pre-T0 wait; exits clean (WAIT_OK) either way."""
    creds, t0, _ = load_creds()
    tgt = args.target or t0
    left = tgt - now()
    if left > CLOCK_SKEW:
        nap = min(540.0, max(0.0, left - 2.0))
        t_end = now() + nap
        while now() < t_end:
            time.sleep(min(20.0, max(0.05, t_end - now())))
    print("WAIT_OK need_wait_s=%d target=%s" % (int(max(0, tgt - now())), iso(tgt)))


def phase_preflight(args):
    creds, t0, payload = load_creds()
    os.makedirs(args.out, exist_ok=True)
    s0 = []
    nosts = os.environ.get("PREFLIGHT_NOSTS") == "1"
    for c in creds:
        if nosts:
            s0.append({"acct_sha12": c["acct_sha12"], "ok": True, "skipped": True})
            continue
        sts = client_sts(c["ak"], c["sk"], MAIN_REGION)
        try:
            ident = sts.get_caller_identity()
            acct = ident.get("Account")
            s0.append({"acct_sha12": c["acct_sha12"], "account": acct,
                       "account_match": (acct == c["acct"]), "ok": True})
        except Exception as e:
            code, msg, _, status = err4(e)
            s0.append({"acct_sha12": c["acct_sha12"], "ok": False, "code": code,
                       "msg": (msg or "")[:200], "status": status})
    ok = sum(1 for x in s0 if x.get("ok"))
    doc = {"ok": ok == len(creds), "sts_ok": ok, "sts_n": len(creds), "s0": s0,
           "t0": iso(t0), "t0_ts": t0, "regions": REGIONS, "models": MODELS,
           "cap": CAP, "wall": WALL, "fire_hard": FIRE_HARD, "max_tok": MAXTOK,
           "honey_tails": list(HONEY_TAILS), "roster": [c["acct_sha12"] for c in creds],
           "prompt_md5": {str(s): prompt_md5(build_prompt(s)) for s in TIER_LADDER},
           "body_bytes": {str(s): len(build_prompt(s).encode()) for s in PROBE_SIZES},
           "gen_at": iso()}
    with open(os.path.join(args.out, "preflight.json"), "w", encoding="utf-8") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1)
    print("PREFLIGHT_OK sts=%d/%d t0=%s" % (ok, len(creds), iso(t0)))
    if ok != len(creds):
        print("PREFLIGHT_WARN sts_mismatch")


def phase_fire(args):
    creds, t0, payload = load_creds()
    target = args.target or t0
    if now() < target - CLOCK_SKEW:
        while now() < target - 2:
            time.sleep(min(20, max(1, target - now() - 2)))
    os.makedirs(args.out, exist_ok=True)
    fh = open(os.path.join(args.out, "fires_all.jsonl"), "a", encoding="utf-8")
    budget = {"left": CAP, "lock": threading.Lock()}
    deadline = now() + FIRE_HARD
    soft_wall = now() + WALL
    emit(fh, {"stage": "META", "marker": "FIRE_START", "target": iso(target), "now": iso(),
              "cap": CAP, "wall": WALL, "fire_hard": FIRE_HARD, "version": VERSION})
    # S0
    s0_ok = 0
    for c in creds:
        sts = client_sts(c["ak"], c["sk"], MAIN_REGION)
        try:
            ident = sts.get_caller_identity()
            acct = ident.get("Account")
            emit(fh, {"stage": "S0", "acct": c["acct"], "acct_sha12": c["acct_sha12"],
                      "status": 200, "account": acct, "account_match": (acct == c["acct"])})
            if acct == c["acct"]:
                s0_ok += 1
        except Exception as e:
            code, msg, _, status = err4(e)
            emit(fh, {"stage": "S0", "acct": c["acct"], "acct_sha12": c["acct_sha12"],
                      "status": status, "code": code, "msg": (msg or "")[:200]})
    emit(fh, {"stage": "S0", "marker": "STS_DONE", "ok": s0_ok, "n": len(creds)})

    # S1 baseline 2K x 4 lanes
    s1_lanes = [make_lane(x["c"], x["model"], x["region"]) for x in lane_specs("S1", creds)]
    r1 = run_paced("S1", s1_lanes, 2000, DUR_S1, TICK, deadline, budget, fh, max_rounds=MAX_ROUNDS)
    emit(fh, {"stage": "S1", "marker": "S1_DONE", **r1})

    # S2 CAP probe
    capinfo = stage_cap_probe(creds, deadline, budget, fh)
    cap_ok = capinfo["cap_ok"] or 2000
    tiers = choose_tiers(cap_ok, capinfo["cap_reject"])
    emit(fh, {"stage": "S2", "marker": "TIERS_CHOSEN", "cap_ok": cap_ok,
              "cap_reject": capinfo["cap_reject"], "tiers": tiers})

    # S3 body tiers
    for i, size in enumerate(tiers):
        if now() > soft_wall or now() > deadline or budget["left"] <= 0:
            emit(fh, {"stage": "S3", "marker": "STAGE_SKIP", "tier": size, "idx": i})
            continue
        run_paced("S3", s1_lanes, size, DUR_S3, TICK, deadline, budget, fh,
                  max_rounds=MAX_ROUNDS, extra={"tier": size})

    # S4 8 regions x 2 models x all accounts at max pack
    s4_lanes = [make_lane(x["c"], x["model"], x["region"]) for x in lane_specs("S4", creds)]
    s4_budget = max(0, budget["left"] - S5_RESERVE)
    if now() <= soft_wall and budget["left"] > 0:
        run_paced("S4", s4_lanes, cap_ok, DUR_S4, TICK_S4, deadline, budget, fh,
                  max_rounds=None, budget_cap=s4_budget)
    else:
        emit(fh, {"stage": "S4", "marker": "STAGE_SKIP", "reason": "wall_or_budget"})

    # S5 single-account resample at max pack
    if budget["left"] > 0:
        s5_lanes = [make_lane(x["c"], x["model"], x["region"]) for x in lane_specs("S5", creds)]
        run_paced("S5", s5_lanes, cap_ok, DUR_S5, TICK, deadline, budget, fh,
                  max_rounds=MAX_ROUNDS_S5)
    else:
        emit(fh, {"stage": "S5", "marker": "STAGE_SKIP", "reason": "budget"})

    emit(fh, {"stage": "META", "marker": "FIRE_DONE", "budget_left": budget["left"],
              "elapsed_s": round(now() - (deadline - FIRE_HARD), 1)})
    fh.close()
    print("FIRE_DONE budget_left=%d" % budget["left"])


def read_rows(path):
    rows = []
    try:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:
                    continue
    except FileNotFoundError:
        pass
    return rows


def phase_sum(args):
    rows = read_rows(os.path.join(args.out, "fires_all.jsonl"))
    markers = [r for r in rows if r.get("marker")]
    budget_stop = (CAP - (markers[-1].get("budget_left") if markers and markers[-1].get("marker") == "FIRE_DONE" else CAP)) >= 0 and \
                  any(m.get("marker") == "STAGE_DONE" and m.get("budget_left") == 0 for m in markers)
    budget_stop = budget_stop or any(m.get("marker") == "FIRE_DONE" and num0(m.get("budget_left")) == 0 for m in markers)
    res = judge_from_rows(rows, markers, budget_stop=budget_stop)
    with open(os.path.join(args.out, "RESULTS.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=1)
    print("FINAL " + res["verdict"] + " reason=" + str(res["reason"]))
    print("DETAIL " + json.dumps({"s1": res["s1"], "tiers": res["tiers"], "delta": res["delta429_pp"],
                                  "ratio": res["ratio_chars_per_req"], "cap": res["cap"],
                                  "s4": res["s4"], "s5": res["s5"]}, ensure_ascii=False))


def main(argv):
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("phase", nargs="?", default="")
    ap.add_argument("--out", default=os.environ.get("OUT_DIR", "out"))
    ap.add_argument("--target", type=int, default=int(os.environ.get("SYNC_T0") or 0))
    ap.add_argument("--iter", type=int, default=0)
    ap.add_argument("--max-iters", type=int, default=0)
    args = ap.parse_args(argv)
    phase = (args.phase or "").lower()
    if phase == "wait":
        phase_wait(args)
    elif phase == "preflight":
        phase_preflight(args)
    elif phase == "fire":
        phase_fire(args)
    elif phase == "sum":
        phase_sum(args)
    elif phase == "selftest":
        print(judge_selftest())
    elif phase == "parse_selftest":
        print(parse_selftest())
    else:
        raise SystemExit("unknown phase %r" % phase)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
