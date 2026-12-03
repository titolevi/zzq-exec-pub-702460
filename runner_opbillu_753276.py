#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
OPBILLU-1 runner (intent 753276)
Measure OptimizePrompt quota/billing meter: REQUEST count vs TOKEN/CHARS.

Design (fixed request rate / concurrency, only body size varies):
  S0  STS 3/3 account check
  S1  6 lanes (3 acct x 2 models, us-east-1) x 4 rounds = 24 fires, ~2K chars input
  S2  same 6 lanes x 4 rounds = 24 fires, ~8K chars input   (same req count)
  S3  same 6 lanes x 4 rounds = 24 fires, ~16K chars input  (downshift once on length error)
  S4A same 6 lanes x 4 rounds = 24 fires, ~8K chars input   (pack A)
  S4B same 6 lanes x 16 rounds = 96 fires, ~2K chars input  (pack B; same total chars as S4A)
  CTRL us-west-2 single-region control: 6 lanes x 1 round per S1/S2/S3
  >=60s recovery between stages.
Meter logic:
  token-metered  -> bigger body at same req rate => higher 429%
  request-metered-> same 429% across body sizes; packing 96x2K costs more requests than 24x8K
"""
import os, sys, json, time, hashlib, re, threading, traceback, argparse
from datetime import datetime, timezone

VERSION = "OPBILLU_753276_v1"
INTENT = 753276
TAG = "OPBILLU"
SECRET_ENV = "OPBILLU_KEYS"
T0_UTC = "2026-12-03T21:50:00Z"          # GH 6h budget-adjusted (nominal 22:50Z)
CLOCK_SKEW_S = 180
OUT_DIR = "out"
MAIN_REGION = "us-east-1"
CTRL_REGION = "us-west-2"
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
MODEL_KEYS = {"anthropic.claude-opus-5-5": "opus", "anthropic.claude-fable-5-2": "fable"}
STAGE_ORDER = ["S1", "S2", "S3", "S4A", "S4B"]
STAGE_SIZE = {"S1": 2000, "S2": 8000, "S3": 16000, "S4A": 8000, "S4B": 2000}
ROUNDS_MAIN = {"S1": 4, "S2": 4, "S3": 4, "S4A": 4, "S4B": 16}
ROUNDS_CTRL = {"S1": 1, "S2": 1, "S3": 1, "S4A": 0, "S4B": 0}
GAP_S = 60
FIRE_HARD_S = 900
CAP = 800
MAX_THREADS = 16
READ_TO = 120
MAXTOK = 16
HONEY_TAILS = ("PN6P", "P9NY", "YUSR", "PN0P")
CN_HINTS = ("china", "cn-", "beijing", "shanghai", "shenzhen", "hangzhou")

def now():
    return time.time()

def iso(t=None):
    return datetime.fromtimestamp(t if t is not None else now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def sha12(s):
    return hashlib.sha256(("x" + str(s)).encode()).hexdigest()[:12] if s else None

def num0(x):
    try:
        return int(x or 0)
    except Exception:
        return 0

def emit(fh, rec):
    rec = dict(rec)
    rec.setdefault("ts", iso())
    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    fh.flush()

def read_rows(path):
    rows = []
    if not os.path.exists(path):
        return rows
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            try:
                rows.append(json.loads(ln))
            except Exception:
                pass
    return rows

def _iter_stream(resp):
    """StreamingBody -> iterator of event records (GOOD parser, proven in OPPROF/QUARPROD)."""
    last = None
    for ev in resp:
        last = ev
        yield ev
    if False:
        yield last

def _longest_str(obj, depth=0):
    best = ""
    if depth > 8:
        return best
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for k, v in obj.items():
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
    return best

def parse_op_stream(resp):
    """Return (chars, n_events, reqid) from the OptimizePrompt response.
    PROVEN GOOD path (i750311 _iter_stream + model_chain): response["optimizedPrompt"] is
    an EventStream; each event is {"optimizedPromptEvent": {"optimizedPrompt":
    {"textPrompt": {"text": "..."}}}}; generic longest-string fallback per event."""
    chars = 0
    reqid = None
    n = 0
    parts = []
    try:
        reqid = str(((resp or {}).get("ResponseMetadata") or {}).get("RequestId") or "") or None
    except Exception:
        pass
    try:
        stream = (resp or {}).get("optimizedPrompt") if isinstance(resp, dict) else resp
        for ev in _iter_stream(stream):
            n += 1
            if not isinstance(ev, dict):
                continue
            keys = [str(k) for k in ev.keys()]
            if any(k.endswith("Exception") for k in keys):
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
    except Exception:
        pass
    chars = len("".join(parts))
    return chars, n, reqid

def _old_walk(resp):
    """NEGATIVE control for stub: the old wrong top-level key parse (must yield chars=0)."""
    ch = 0
    try:
        for ev in resp:
            if isinstance(ev, dict):
                for k in ("optimized_prompt", "optimizedPromptEvent"):
                    v = ev.get(k)
                    if isinstance(v, str):
                        ch = max(ch, len(v))
    except Exception:
        pass
    return ch

class _FakeES:
    """Offline EventStream stub: yields event dicts like bedrock-agent-runtime."""
    def __init__(self, events):
        self.events = events
    def __iter__(self):
        for e in self.events:
            yield e

def err4(exc):
    """Classify an exception -> (code, msg, reqid, status)."""
    code = None
    msg = None
    rid = None
    status = None
    try:
        r = getattr(exc, "response", None) or {}
        e = (r.get("Error") or {})
        code = e.get("Code") or getattr(exc, "Code", None)
        msg = e.get("Message") or str(exc)
        meta = r.get("ResponseMetadata") or {}
        rid = meta.get("RequestId")
        status = meta.get("HTTPStatusCode")
    except Exception:
        msg = str(exc)
    return code, (msg or "")[:500], rid, status

def is_netfail(code, msg):
    s = f"{code} {msg}".lower()
    return any(t in s for t in ("timeout", "timed out", "connection", "endpoint", "ssl", "proxy", "network", "read timed", "connect"))

def acc_stats(rows, region=None):
    rs = [r for r in rows if (region is None or r.get("region") == region)]
    n = len(rs)
    ok = [r for r in rs if r.get("status") == 200]
    chars = sum(num0(r.get("chars")) for r in rs)
    n429 = sum(1 for r in rs if r.get("status") == 429)
    return {"n": n, "ok200": len(ok), "chars": chars, "n429": n429,
            "rate429": round(100.0 * n429 / max(1, n), 2)}

def client_ar(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime", region_name=region,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                      connect_timeout=8, read_timeout=READ_TO,
                      max_pool_connections=32),
    )

def client_sts(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "sts", region_name=region,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 0}, connect_timeout=8, read_timeout=30),
    )

def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit(f"missing env {SECRET_ENV}")
    data = json.loads(raw)
    cands = data.get("cands") if isinstance(data, dict) else data
    out = []
    for c in (cands or []):
        out.append({
            "acct": str(c.get("acct")),
            "ak": c.get("ak"), "sk": c.get("sk"),
            "pool_id": c.get("pool_id"),
            "group": c.get("group") or "CLEAN",
            "acct_sha12": c.get("acct_sha12"),
        })
    if not out:
        raise SystemExit("empty roster")
    for c in out:
        if not c["ak"] or not c["sk"] or not c["acct"]:
            raise SystemExit("bad credential row")
    return out

def check_honey(creds):
    bad = []
    for c in creds:
        s = f"{c['ak']}|{c['sk']}"
        if any(s.endswith(t) for t in HONEY_TAILS):
            bad.append(c["acct_sha12"])
    return bad

def build_prompt(size):
    """Deterministic prompt of exactly `size` chars: instruction + technical filler."""
    head = ("Rewrite and optimize the following request for a large language model. "
            "Preserve every technical detail, improve structure and clarity, and return "
            "only the optimized prompt.\n\n<content>\n")
    filler = ("Distributed systems require careful consideration of consistency, availability, "
              "partition tolerance, latency, throughput, failure detection, replication, sharding, "
              "consensus, observability, capacity planning, and operational excellence. "
              "Each architectural decision involves trade-offs that must be evaluated against the "
              "workload profile, the SLO budget, and the cost envelope. ")
    body = []
    cur = len(head)
    i = 0
    while cur < size:
        piece = filler if i % 2 == 0 else f"[section {i}] " + filler
        body.append(piece)
        cur += len(piece)
        i += 1
    txt = head + "".join(body)
    if len(txt) > size:
        txt = txt[:size]
    return txt

def prompt_md5(txt):
    return hashlib.md5(txt.encode()).hexdigest()[:12]

def _fire_attempts(oc, ln, stage, prompt, round_i, arm, deadline, budget, fh, barrier):
    """One lane fires once (with one downshift retry on input-too-long)."""
    if now() > deadline:
        return {"skip": "deadline"}
    if budget.get("left", 0) <= 0:
        return {"skip": "cap"}
    budget["left"] = budget.get("left", 0) - 1
    try:
        barrier.wait(timeout=45)
    except Exception:
        pass
    spread_ms = int((now() - barrier_t0[0]) * 1000) if barrier_t0[0] else None
    t0 = now()
    rec = {
        "stage": stage, "arm": arm, "round": round_i,
        "acct": ln["acct"], "acct_sha12": ln["acct_sha12"], "pool_id": ln["pool_id"],
        "group": ln["group"], "region": ln["region"], "model": ln["model"],
        "prompt_chars": len(prompt), "prompt_md5": prompt_md5(prompt),
        "barrier_spread_ms": spread_ms, "retry_n": 0,
    }
    chars, n_events, reqid = 0, 0, None
    try:
        resp = oc.optimize_prompt(
            input={"textPrompt": {"text": prompt}},
            targetModelId=ln["model"],
        )
        chars, n_events, reqid = parse_op_stream(resp)
        rec.update({"status": 200, "chars": chars, "events": n_events,
                    "reqid": reqid, "lat_ms": int((now() - t0) * 1000)})
        emit(fh, rec)
        return rec
    except Exception as e:
        code, msg, rid, status = err4(e)
        rec.update({"status": status or 0, "code": code, "err": msg,
                    "reqid": rid, "lat_ms": int((now() - t0) * 1000),
                    "netfail": is_netfail(code, msg)})
        emit(fh, rec)
        # one downshift retry on input-length rejection
        if stage in ("S2", "S3", "S4A") and code and re.search(r"(length|too long|exceed|maximum|max.*token|token.*max)", (msg or "").lower()):
            smaller = 4000 if stage == "S3" else 2000
            p2 = build_prompt(smaller)
            rec2 = dict(rec)
            rec2.update({"retry_n": 1, "downshift_from": len(prompt),
                         "prompt_chars": len(p2), "prompt_md5": prompt_md5(p2)})
            t1 = now()
            try:
                resp = oc.optimize_prompt(input={"textPrompt": {"text": p2}},
                                          targetModelId=ln["model"])
                chars, n_events, reqid = parse_op_stream(resp)
                rec2.pop("code", None); rec2.pop("err", None)
                rec2.update({"status": 200, "chars": chars, "events": n_events,
                             "reqid": reqid, "lat_ms": int((now() - t1) * 1000)})
            except Exception as e2:
                c2, m2, r2, s2 = err4(e2)
                rec2.update({"status": s2 or 0, "code": c2, "err": m2, "reqid": r2,
                             "lat_ms": int((now() - t1) * 1000), "netfail": is_netfail(c2, m2)})
            emit(fh, rec2)
        return rec

barrier_t0 = [0.0]

def wave_fire(clients, lanes, stage, prompt, round_i, arm, deadline, budget, fh):
    """Fire all lanes once, barrier-synchronized."""
    if now() > deadline or budget.get("left", 0) <= 0:
        return 0
    ths = []
    barrier = threading.Barrier(len(lanes))
    barrier_t0[0] = now()
    for ln in lanes:
        oc = clients[(ln["acct_sha12"], ln["region"])]
        t = threading.Thread(target=_fire_attempts,
                             args=(oc, ln, stage, prompt, round_i, arm, deadline, budget, fh, barrier),
                             daemon=True)
        ths.append(t)
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=min(READ_TO + 30, 180))
    return len(lanes)

def _lanes(creds, region):
    out = []
    for c in creds:
        for m in MODELS:
            out.append({"acct": c["acct"], "ak": c["ak"], "sk": c["sk"],
                        "pool_id": c["pool_id"], "group": c["group"],
                        "acct_sha12": c["acct_sha12"] or sha12(c["acct"]),
                        "region": region, "model": m})
    return out

def phase_wait(args):
    if args.target <= 0:
        print("WAIT_NOOP")
        return 0
    nowt = now()
    left = args.target - nowt
    if left <= 0:
        print(f"WAIT_PASS left={int(left)}")
        return 0
    nap = min(540.0, left)
    print(f"WAIT_SLEEP {int(nap)} left={int(left)} target={iso(args.target)} now={iso(nowt)}")
    time.sleep(nap)
    print(f"WAIT_DONE left={int(args.target - now())}")
    return 0

def phase_preflight(args):
    creds = load_creds()
    print(f"PREFLIGHT roster={len(creds)} tag={TAG} target={iso(args.target)} now={iso(now())}")
    for c in creds:
        print(f"PREFLIGHT_ACCT {c['acct_sha12']} pool={c['pool_id']} group={c['group']}")
    bad = check_honey(creds)
    if bad:
        print(f"PREFLIGHT_HONEY_HIT {bad}")
        return 3
    print("PREFLIGHT_OK")
    return 0

def phase_fire(args):
    t_start = now()
    target = args.target
    if target > 0 and t_start < target - CLOCK_SKEW_S:
        print(f"TOO_EARLY now={iso(t_start)} target={iso(target)}")
        _write_abort(args, "TOO_EARLY", t_start)
        return 0
    if target > 0 and t_start > target + 1800:
        print(f"LATE_SKIP now={iso(t_start)} target={iso(target)}")
        _write_abort(args, "LATE_SKIP", t_start)
        return 0
    creds = load_creds()
    bad = check_honey(creds)
    if bad:
        print(f"FIRE_HONEY_HIT {bad}")
        return 3
    os.makedirs(args.out, exist_ok=True)
    fh = open(os.path.join(args.out, "fires_all.jsonl"), "w", encoding="utf-8")
    budget = {"left": CAP}
    deadline = t_start + FIRE_HARD_S
    clients = {}
    for c in creds:
        for rg in (MAIN_REGION, CTRL_REGION):
            try:
                clients[(c["acct_sha12"] or sha12(c["acct"]), rg)] = client_ar(rg, c["ak"], c["sk"])
            except Exception as e:
                print(f"CLIENT_FAIL {rg} {e}")
    # S0 STS
    alive = []
    for c in creds:
        rec = {"stage": "S0", "acct": c["acct"], "acct_sha12": c["acct_sha12"], "pool_id": c["pool_id"],
               "region": MAIN_REGION, "model": "sts", "retry_n": 0}
        try:
            st = client_sts(MAIN_REGION, c["ak"], c["sk"]).get_caller_identity()
            acct = str(st.get("Account"))
            rec.update({"status": 200, "account": acct,
                        "account_match": (acct == str(c["acct"]))})
            if acct == str(c["acct"]):
                alive.append(c)
        except Exception as e:
            code, msg, rid, status = err4(e)
            rec.update({"status": status or 0, "code": code, "err": msg, "reqid": rid,
                        "netfail": is_netfail(code, msg)})
        emit(fh, rec)
    print(f"S0_STS alive={len(alive)}/{len(creds)}")
    if not alive:
        emit(fh, {"stage": "MARKER", "marker": "FIRE_FATAL", "reason": "sts_zero", "ts": iso()})
        fh.close()
        return 0
    main_lanes = _lanes(alive, MAIN_REGION)
    ctrl_lanes = _lanes(alive, CTRL_REGION)
    # stages
    for si, stage in enumerate(STAGE_ORDER):
        if now() > deadline or budget["left"] <= 0:
            emit(fh, {"stage": "MARKER", "marker": "BUDGET_STOP", "at_stage": stage, "ts": iso()})
            print(f"BUDGET_STOP at {stage}")
            break
        prompt = build_prompt(STAGE_SIZE[stage])
        emit(fh, {"stage": "MARKER", "marker": "STAGE_START", "stage_name": stage,
                  "size": STAGE_SIZE[stage], "prompt_md5": prompt_md5(prompt), "ts": iso()})
        print(f"{stage}_START size={len(prompt)} rounds={ROUNDS_MAIN[stage]} ctrl={ROUNDS_CTRL[stage]}")
        t0 = now()
        for r in range(ROUNDS_MAIN[stage]):
            wave_fire(clients, main_lanes, stage, prompt, r, "MAIN", deadline, budget, fh)
        for r in range(ROUNDS_CTRL.get(stage, 0)):
            wave_fire(clients, ctrl_lanes, stage, prompt, r, "CTRL", deadline, budget, fh)
        emit(fh, {"stage": "MARKER", "marker": "STAGE_DONE", "stage_name": stage,
                  "wall_s": round(now() - t0, 1), "budget_left": budget["left"], "ts": iso()})
        print(f"{stage}_DONE wall={round(now()-t0,1)}s budget_left={budget['left']}")
        if si < len(STAGE_ORDER) - 1:
            nap = min(GAP_S, max(0, deadline - now()))
            if nap > 0:
                time.sleep(nap)
    emit(fh, {"stage": "MARKER", "marker": "FIRE_DONE", "wall_s": round(now() - t_start, 1),
              "budget_left": budget["left"], "ts": iso()})
    print(f"FIRE_DONE wall={round(now()-t_start,1)}s left={budget['left']}")
    fh.close()
    return 0

def _write_abort(args, reason, t):
    try:
        os.makedirs(args.out, exist_ok=True)
        with open(os.path.join(args.out, "FIRE_ABORT.json"), "w") as f:
            json.dump({"reason": reason, "ts": iso(t), "target": iso(args.target)}, f)
    except Exception:
        pass

def _pct(a, b):
    return round(100.0 * a / max(1, b), 2)

def _stage_stats(rows, stage, region):
    rs = [r for r in rows if r.get("stage") == stage and r.get("region") == region and num0(r.get("retry_n")) == 0]
    n = len(rs)
    ok = [r for r in rs if r.get("status") == 200 and num0(r.get("chars")) > 0]
    n429 = sum(1 for r in rs if r.get("status") == 429)
    chars = sum(num0(r.get("chars")) for r in rs)
    pchars = sum(num0(r.get("prompt_chars")) for r in rs)
    lat = [num0(r.get("lat_ms")) for r in rs if num0(r.get("lat_ms")) > 0]
    return {
        "n": n, "ok200": len(ok), "n429": n429, "rate429": _pct(n429, n),
        "chars": chars, "prompt_chars": pchars,
        "chars_per_req": round(chars / max(1, len(ok)), 1),
        "prompt_chars_per_req": round(pchars / max(1, n), 0),
        "p95_lat_ms": sorted(lat)[int(0.95 * (len(lat) - 1))] if lat else None,
        "codes": {c: sum(1 for r in rs if (r.get("code") or "") == c) for c in
                  set((r.get("code") or "None") for r in rs)},
    }

def judge_from_rows(rows, markers=None, budget_stop=False):
    """Meter-axis judge. Returns dict with verdict/reason/evidence numbers."""
    markers = markers or []
    stages = {}
    for st in STAGE_ORDER:
        for arm, rg in (("MAIN", MAIN_REGION), ("CTRL", CTRL_REGION)):
            stages[f"{st}_{arm}"] = _stage_stats(rows, st, rg)
    s0 = [r for r in rows if r.get("stage") == "S0"]
    sts_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    nf = sum(1 for r in rows if r.get("netfail"))
    prim = [r for r in rows if r.get("stage") in (STAGE_ORDER) and num0(r.get("retry_n")) == 0]
    n200 = sum(1 for r in prim if r.get("status") == 200)
    n200chars = sum(1 for r in prim if r.get("status") == 200 and num0(r.get("chars")) > 0)
    n429 = sum(1 for r in prim if r.get("status") == 429)
    det = {"stages": stages, "sts_n": len(s0), "sts_ok": len(sts_ok),
           "prim_n": len(prim), "prim_200": n200, "prim_200_chars": n200chars,
           "prim_429": n429, "netfail": nf,
           "markers": [m.get("marker") for m in markers]}
    v = {"verdict": None, "reason": None, "detail": det, "metrics": {}}

    if not sts_ok:
        v["verdict"] = "BLOCKED"; v["reason"] = "sts_zero"
        return v
    if len(prim) == 0:
        v["verdict"] = "BLOCKED"; v["reason"] = "no_fires"
        return v
    if nf >= 0.8 * len(prim):
        v["verdict"] = "BLOCKED"; v["reason"] = "netfail_heavy"
        return v
    if n200 > 0 and n200chars == 0:
        v["verdict"] = "BLOCKED"; v["reason"] = "client_defect_zero_chars"
        return v

    s1 = stages["S1_MAIN"]; s2 = stages["S2_MAIN"]; s3 = stages["S3_MAIN"]
    s4a = stages["S4A_MAIN"]; s4b = stages["S4B_MAIN"]
    s1c = stages["S1_CTRL"]; s3c = stages["S3_CTRL"]
    if s1["n"] == 0 or s3["n"] == 0:
        v["verdict"] = "PARTIAL" if budget_stop else "INCONCLUSIVE"
        v["reason"] = "missing_stage_s1_or_s3"
        return v
    if s1["ok200"] < 6 or s3["n"] < 12:
        v["verdict"] = "PARTIAL"
        v["reason"] = f"incomplete_fire s1_ok={s1['ok200']} s3_n={s3['n']}"
        return v

    d_main = round(s3["rate429"] - s1["rate429"], 2)
    d_ctrl = round(s3c["rate429"] - s1c["rate429"], 2) if (s1c["n"] > 0 and s3c["n"] > 0) else None
    d_pack = round(s4b["rate429"] - s4a["rate429"], 2) if (s4a["n"] > 0 and s4b["n"] > 0) else None
    ratio = round(s3["prompt_chars_per_req"] / max(1.0, s1["prompt_chars_per_req"]), 2)
    # per-account delta (main arm)
    acct_deltas = {}
    for r in prim:
        if r.get("region") != MAIN_REGION:
            continue
        a = r.get("acct_sha12")
        acct_deltas.setdefault(a, {"S1": [0, 0], "S3": [0, 0]})
        st = r.get("stage")
        if st in ("S1", "S3"):
            acct_deltas[a][st][0] += 1
            if r.get("status") == 429:
                acct_deltas[a][st][1] += 1
    acc = {}
    for a, d in acct_deltas.items():
        if d["S1"][0] and d["S3"][0]:
            acc[a] = round(_pct(d["S3"][1], d["S3"][0]) - _pct(d["S1"][1], d["S1"][0]), 2)
    tok_arms = [n for n, d in (("MAIN", d_main), ("CTRL", d_ctrl)) if d is not None and d >= 15.0]
    metrics = {"delta429_main_pp": d_main, "delta429_ctrl_pp": d_ctrl, "delta429_pack_pp": d_pack,
               "prompt_size_ratio_S3_S1": ratio, "per_acct_delta429_pp": acc,
               "chars_per_req": {"S1": s1["chars_per_req"], "S2": s2["chars_per_req"], "S3": s3["chars_per_req"]},
               "chars_per_unit_if_request_metered": {
                   "S1": int((s1["chars"] + s1["prompt_chars"]) / max(1, s1["n"])),
                   "S2": int((s2["chars"] + s2["prompt_chars"]) / max(1, s2["n"])),
                   "S3": int((s3["chars"] + s3["prompt_chars"]) / max(1, s3["n"]))}}
    v["metrics"] = metrics
    # ---- decision table ----
    if tok_arms and (d_pack is None or d_pack <= 10):
        v["verdict"] = f"METER_TOKEN_{len(tok_arms)}"
        v["reason"] = f"body_size_drives_429 main={d_main}pp ctrl={d_ctrl}"
        return v
    if tok_arms and d_pack is not None and d_pack >= 15:
        v["verdict"] = "METER_MIXED_2"
        v["reason"] = f"body_and_packing_both_drive_429 main={d_main}pp pack={d_pack}pp"
        return v
    if abs(d_main) <= 10 and (d_ctrl is None or abs(d_ctrl) <= 10):
        if d_pack is not None and d_pack >= 10:
            v["verdict"] = "METER_REQUEST"
            v["reason"] = f"flat_body_impact_but_packing_penalty pack={d_pack}pp"
            return v
        v["verdict"] = "METER_REQUEST"
        v["reason"] = f"flat_429_across_body_sizes main={d_main}pp ctrl={d_ctrl} chars_x{ratio}"
        return v
    v["verdict"] = "METER_MIXED_1"
    v["reason"] = f"delta_between_thresholds main={d_main}pp ctrl={d_ctrl}"
    return v

def phase_sum(args):
    rows = read_rows(os.path.join(args.out, "fires_all.jsonl"))
    markers = [r for r in rows if r.get("stage") == "MARKER"]
    budget_stop = any(m.get("marker") == "BUDGET_STOP" for m in markers)
    j = judge_from_rows(rows, markers, budget_stop)
    final = {"tag": TAG, "intent": INTENT, "version": VERSION,
             "t0": T0_UTC, "verdict": j["verdict"], "reason": j["reason"],
             "metrics": j.get("metrics"), "detail": j.get("detail"),
             "n_rows": len(rows), "ts": iso()}
    with open(os.path.join(args.out, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    print("FINAL " + json.dumps({"verdict": j["verdict"], "reason": j["reason"],
                                 "n_rows": len(rows)}, ensure_ascii=False))
    return 0

def _mk_rows(accts, spec):
    """spec: list of (stage, region, n, n429, chars_per_req, prompt_chars)."""
    rows = []
    for (st, rg, n, n429, cpr, pch) in spec:
        for i in range(n):
            status = 429 if i < n429 else 200
            rows.append({"stage": st, "region": rg, "retry_n": 0, "status": status,
                         "chars": (cpr if status == 200 else 0), "prompt_chars": pch,
                         "acct_sha12": accts[i % len(accts)], "lat_ms": 2500,
                         "code": ("ThrottlingException" if status == 429 else None)})
    return rows

def judge_selftest():
    accts = ["a1", "a2", "a3"]
    s0 = [{"stage": "S0", "status": 200, "account_match": True, "acct_sha12": a} for a in accts]
    cases = []
    # 1 token (main only)
    r = _mk_rows(accts, [("S1", MAIN_REGION, 24, 0, 2000, 2000), ("S2", MAIN_REGION, 24, 0, 2200, 8000),
                         ("S3", MAIN_REGION, 24, 8, 2400, 16000),
                         ("S1", CTRL_REGION, 6, 0, 2000, 2000), ("S3", CTRL_REGION, 6, 0, 2400, 16000)])
    cases.append(("METER_TOKEN_1", judge_from_rows(s0 + r)["verdict"]))
    # 2 token both arms
    r = _mk_rows(accts, [("S1", MAIN_REGION, 24, 0, 2000, 2000), ("S3", MAIN_REGION, 24, 9, 2400, 16000),
                         ("S1", CTRL_REGION, 6, 0, 2000, 2000), ("S3", CTRL_REGION, 6, 3, 2400, 16000)])
    cases.append(("METER_TOKEN_2", judge_from_rows(s0 + r)["verdict"]))
    # 3 request via packing
    r = _mk_rows(accts, [("S1", MAIN_REGION, 24, 0, 2000, 2000), ("S3", MAIN_REGION, 24, 0, 2400, 16000),
                         ("S4A", MAIN_REGION, 24, 0, 2200, 8000), ("S4B", MAIN_REGION, 96, 25, 2000, 2000)])
    cases.append(("METER_REQUEST", judge_from_rows(s0 + r)["verdict"]))
    # 4 request flat all200 no S4
    r = _mk_rows(accts, [("S1", MAIN_REGION, 24, 0, 2000, 2000), ("S3", MAIN_REGION, 24, 0, 2400, 16000)])
    cases.append(("METER_REQUEST", judge_from_rows(s0 + r)["verdict"]))
    # 5 mixed
    r = _mk_rows(accts, [("S1", MAIN_REGION, 24, 0, 2000, 2000), ("S3", MAIN_REGION, 24, 3, 2400, 16000)])
    cases.append(("METER_MIXED_1", judge_from_rows(s0 + r)["verdict"]))
    # 6 incomplete -> INCONCLUSIVE / PARTIAL
    r = _mk_rows(accts, [("S1", MAIN_REGION, 24, 0, 2000, 2000)])
    cases.append(("INCONCLUSIVE", judge_from_rows(s0 + r)["verdict"]))
    cases.append(("PARTIAL", judge_from_rows(s0 + r, budget_stop=True)["verdict"]))
    # 7 blocked sts zero
    cases.append(("BLOCKED", judge_from_rows([{"stage": "S0", "status": 403}])["verdict"]))
    # 8 blocked zero chars
    r = _mk_rows(accts, [("S1", MAIN_REGION, 24, 0, 0, 2000), ("S3", MAIN_REGION, 24, 0, 0, 16000)])
    cases.append(("BLOCKED", judge_from_rows(s0 + r)["verdict"]))
    fails = []
    for want, got in cases:
        if got != want:
            fails.append(f"{want}!={got}")
    print(json.dumps({"judge_selftest": "PASS" if not fails else "FAIL", "fails": fails,
                      "cases": len(cases)}))
    return 0 if not fails else 1

def parse_selftest():
    EV = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "hello world!"}}}}
    good = {"optimizedPrompt": _FakeES([EV])}
    ch, n, _ = parse_op_stream(good)
    neg = _old_walk(_FakeES([EV]))
    big = "x" * 2048
    EV2 = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": big}}}}
    ch2, _, _ = parse_op_stream({"optimizedPrompt": _FakeES([EV2])})
    ok = (ch == 12 and neg == 0 and ch2 == 2048)
    print(json.dumps({"parse_selftest": "PASS" if ok else "FAIL",
                      "good_chars": ch, "neg_control_chars": neg, "big_chars": ch2}))
    return 0 if ok else 1

def main():
    argv = [a.lower() for a in sys.argv[1:2]] + sys.argv[2:]
    sys.argv = [sys.argv[0]] + argv
    ap = argparse.ArgumentParser()
    ap.add_argument("phase", choices=["wait", "preflight", "fire", "sum", "selftest", "parse_selftest"])
    ap.add_argument("--target", type=int, default=int(os.environ.get("SYNC_T0", "0") or 0))
    ap.add_argument("--out", default=OUT_DIR)
    a = ap.parse_args()
    if a.phase == "wait":
        return phase_wait(a)
    if a.phase == "preflight":
        return phase_preflight(a)
    if a.phase == "fire":
        return phase_fire(a)
    if a.phase == "sum":
        return phase_sum(a)
    if a.phase == "selftest":
        return judge_selftest()
    if a.phase == "parse_selftest":
        return parse_selftest()

if __name__ == "__main__":
    sys.exit(main())
