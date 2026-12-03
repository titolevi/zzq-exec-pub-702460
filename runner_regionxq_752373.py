#!/usr/bin/env python3
# REGIONXQ-1 runner: quarantine 7 roster x {eu-west-3,sa-east-1} new-region multiplier
# STATIC+DEPLOY arm. FIRE runs ONLY on GitHub Actions runner (platform-side zero AWS).
# chars axis: good EventStream parser (_iter_stream/_longest_str, i750311 lineage).
import os, sys, json, time, random, math, threading, hashlib
from datetime import datetime, timezone
from collections import Counter

INTENT = 752373
TAG = "REGIONXQ"
SECRET_ENV = "REGIONXQ_KEYS"
T0_UTC = "2026-12-03T18:40:00Z"
T0_EPOCH = 1796323200
SYNC_T0 = int(os.environ.get("SYNC_T0", str(T0_EPOCH)))
GATE_HARD_S = 120

NEW_REGIONS = ["eu-west-3", "sa-east-1"]
CTRL_REGION = "us-west-1"     # allowlist-consistency control (expected 403 not-on-Allowlist)
BASE_REGION = "us-east-1"     # same-window 429 control bucket
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODELS = [MODEL_OPUS, MODEL_FABLE]
REGIONS = NEW_REGIONS

CAP = int(os.environ.get("CAP", "200"))
WALL_S = int(os.environ.get("WALL_S", "240"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "700"))
MAX_THREADS = int(os.environ.get("MAX_THREADS", "16"))
S2_MAX_S = int(os.environ.get("S2_MAX_S", "165"))
S2_LANE_THREADS = int(os.environ.get("S2_LANE_THREADS", "3"))
S2_CTRL_THREADS = int(os.environ.get("S2_CTRL_THREADS", "1"))
S2_CTRL_SECS = int(os.environ.get("S2_CTRL_SECS", "60"))
S2_CTRL_EVERY = float(os.environ.get("S2_CTRL_EVERY", "6.0"))
READ_TO = int(os.environ.get("READ_TO", "60"))
S1_BARRIER_TO = int(os.environ.get("S1_BARRIER_TO", "120"))
JOIN_MARGIN = int(os.environ.get("JOIN_MARGIN", "90"))
BASELINE_CHARS_S = 2833.0  # single-bucket reference (fact#747159), diagnostic only
OUT_DIR = os.environ.get("OUT_DIR", "out_regionxq")

S1_PROMPT = ("You are a meticulous database engineer. Explain in six detailed paragraphs how a B-tree index "
             "handles insert splits, page merges, and range scans, and how WAL replay interacts with checkpointing. "
             "Use plain prose, no lists, no markdown.")
S1_PROMPT2 = ("Write a detailed six-paragraph technical explanation of how TCP congestion control works, covering "
              "slow start, congestion avoidance, fast retransmit and fast recovery, and how modern kernels choose "
              "initial congestion windows. Use plain prose, no lists, no markdown.")
SHORT_PROMPT = "What is 17*23? Reply with just the number."

_emit_lock = threading.Lock()
_lock = threading.Lock()
_fire = {"n": 0, "t0": None, "cap": CAP, "wall": WALL_S, "hard": FIRE_HARD_S}
_stats = {"ok": 0, "chars": 0, "r429": 0}

def now():
    return time.time()

def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]

def emit(path, row):
    with _emit_lock:
        os.makedirs(OUT_DIR, exist_ok=True)
        with open(os.path.join(OUT_DIR, path), "a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
            f.flush()

def read_jsonl(path):
    p = os.path.join(OUT_DIR, path)
    rows = []
    if not os.path.exists(p):
        return rows
    with open(p) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows

def wjson(name, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, name), "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)

def acc_stats(ok=False, chars=0, r429=False):
    with _lock:
        if ok:
            _stats["ok"] += 1
            _stats["chars"] += int(chars)
        if r429:
            _stats["r429"] += 1

def stats():
    with _lock:
        d = dict(_stats)
    d["fires"] = _fire["n"]
    return d

def progress():
    with _lock:
        return {"fires": _fire["n"], "ok": _stats["ok"], "chars": _stats["chars"], "r429": _stats["r429"]}

def take_fire(exempt=False):
    with _lock:
        if _fire["t0"] is None:
            _fire["t0"] = now()
        if not exempt:
            if _fire["n"] >= _fire["cap"]:
                return False, "cap"
            el = now() - _fire["t0"]
            if el > _fire["wall"]:
                return False, "wall"
            if el > _fire["hard"]:
                return False, "hard"
            _fire["n"] += 1
        return True, ""

def err4(e):
    try:
        resp = getattr(e, "response", {}) or {}
        err = resp.get("Error") or {}
        code = str(err.get("Code") or "")
        msg = str(err.get("Message") or "")
        http = (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0
        reqid = str((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
        if not code:
            code = type(e).__name__
        if not msg:
            msg = str(e)
        return int(http or 0), code, msg, reqid
    except Exception:
        return 0, type(e).__name__, str(e), ""

PARSE_DIAG = {}

def _iter_stream(stream):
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

def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    return best

def parse_op_stream(resp):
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

def op_call(cli, model, prompt):
    t0 = time.time()
    resp = cli.optimize_prompt(input={"textPrompt": {"text": prompt}}, targetModelId=model)
    lat = time.time() - t0
    text = parse_op_stream(resp)
    reqid = ""
    try:
        reqid = str((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
    except Exception:
        pass
    return text, PARSE_DIAG.get("n_events", 0), reqid, lat

def client_ar(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=Config(connect_timeout=10, read_timeout=READ_TO,
                                      retries={"max_attempts": 1}))

def sts_check(c):
    import boto3
    from botocore.config import Config
    try:
        st = boto3.client("sts", region_name=BASE_REGION,
                          aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                          config=Config(connect_timeout=10, read_timeout=20,
                                        retries={"max_attempts": 1})).get_caller_identity()
        return True, st.get("Account", ""), st.get("Arn", "")
    except Exception as e:
        http, code, msg, _ = err4(e)
        return False, code, msg

def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing env " + SECRET_ENV)
    data = json.loads(raw)
    rows = data["creds"] if isinstance(data, dict) else data
    assert isinstance(rows, list) and len(rows) == 7, "roster size %r (expected 7)" % (len(rows) if isinstance(rows, list) else None)
    for c in rows:
        assert c.get("ak") and c.get("sk"), "cred missing ak/sk"
        tail = c["ak"][-4:]
        assert tail not in ("PN6P", "P9NY", "YUSR"), "honeypot tail rejected"
    return rows

# ---------------------------------------------------------------- firing core
def _fire_attempts(c, region, model, prompt, stage, base):
    """Returns list of rows; retry_n=0 primary, retry_n=1 only for one 429 retry."""
    recs = []
    rec = dict(base)
    for attempt in (0, 1):
        rec["retry_n"] = attempt
        rec["ep"] = now()
        rec["ts"] = iso()
        allowed, why = take_fire(exempt=(stage == "S3"))
        if not allowed:
            rec.update({"status": -3, "err": "cap_" + why})
            recs.append(rec)
            return recs
        try:
            cli = client_ar(region, c["ak"], c["sk"])
            text, events, reqid, lat = op_call(cli, model, prompt)
            rec.update({"status": 200, "chars": len(text), "events": events,
                        "parse_via": PARSE_DIAG.get("via", ""),
                        "parse_errs": (PARSE_DIAG.get("errs") or [])[:2],
                        "reqid": reqid[-16:], "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(text))
            recs.append(rec)
            return recs
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http or 0, "code": code, "err": msg[:300], "reqid": reqid[-16:]})
            if (http == 429 or code in ("ThrottlingException", "TooManyRequestsException")) and attempt == 0:
                acc_stats(r429=True)
                recs.append(rec)
                time.sleep(random.uniform(0.2, 0.4))
                rec = dict(base)
                continue
            recs.append(rec)
            return recs
    return recs

def wave_fire(wave, stage, prompt_pick, barrier_to):
    """wave = list of dicts {c, region, model}. One barrier; <=MAX_THREADS threads."""
    if not wave:
        return []
    n = len(wave)
    bar = threading.Barrier(n)
    rows = [None] * n
    t0ref = [now()]

    def run(i, cell):
        c = cell["c"]
        base = {"stage": stage, "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                "group": c.get("group", ""), "ctrl": bool(c.get("control")),
                "region": cell["region"], "model": cell["model"]}
        try:
            bar.wait(timeout=barrier_to)
        except Exception:
            base.update({"status": -1, "err": "barrier_timeout", "retry_n": 0,
                         "ep": now(), "ts": iso()})
            rows[i] = [base]
            return
        base["barrier_rel_ms"] = int((now() - t0ref[0]) * 1000)
        rows[i] = _fire_attempts(c, cell["region"], cell["model"], prompt_pick(i), stage, base)

    ths = [threading.Thread(target=run, args=(i, cell), daemon=True) for i, cell in enumerate(wave)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=barrier_to + JOIN_MARGIN)
    flat = []
    for r in rows:
        if r is None:
            flat.append({"stage": stage, "status": -2, "err": "thread_timeout", "retry_n": 0,
                         "ep": now(), "ts": iso()})
        else:
            flat.extend(r)
    rel = [r.get("barrier_rel_ms") for r in flat if r.get("barrier_rel_ms") is not None]
    spread = (max(rel) - min(rel)) if rel else -1
    for r in flat:
        r["barrier_spread_ms"] = spread
        emit("fires_%s.jsonl" % stage.lower(), r)
    return flat

def balanced_chunks(lst, max_n):
    if not lst:
        return []
    n_waves = max(1, math.ceil(len(lst) / float(max_n)))
    size = max(1, math.ceil(len(lst) / float(n_waves)))
    return [lst[k:k + size] for k in range(0, len(lst), size)]

def phase_preflight():
    rows = load_creds()
    out = []
    for c in rows:
        ok, acct, arn = sts_check(c)
        row = {"stage": "PREFLIGHT", "acct": c.get("acct", ""), "acct_sha12": c.get("acct_sha12") or sha12(c.get("acct", "")),
               "fleet": c.get("fleet", ""), "group": c.get("group", ""), "ctrl": bool(c.get("control")),
               "sts_ok": bool(ok and acct and acct == str(c.get("acct"))), "acct_seen": acct if ok else "",
               "err": "" if ok else str(acct)[:120] + ":" + str(arn)[:160]}
        out.append(row)
        emit("fires_preflight.jsonl", row)
    alive = sum(1 for r in out if r["sts_ok"])
    groups = Counter((r["group"], r["ctrl"]) for r in out)
    emit("fires_preflight.jsonl", {"stage": "PREFLIGHT_DONE", "ts": iso(), "n": len(out), "alive": alive,
                                   "groups": {"%s|ctrl=%s" % k: v for k, v in groups.items()}})
    wjson("roster.json", {"n": len(out), "alive": alive,
                          "rows": [{"acct": r["acct"], "acct_sha12": r["acct_sha12"], "fleet": r["fleet"],
                                    "group": r["group"], "ctrl": r["ctrl"], "sts_ok": r["sts_ok"]} for r in out]})
    print("PREFLIGHT n=%d alive=%d groups=%s" % (len(out), alive, dict(groups)))
    if alive < 6:
        raise SystemExit("PREFLIGHT_INSUFFICIENT alive=%d" % alive)

def phase_s0(alive_rows, creds):
    """STS per-account account-match census (rows already include sts_ok)."""
    out = [r for r in alive_rows if r["sts_ok"]]
    emit("fires_s0.jsonl", {"stage": "S0_DONE", "ts": iso(), "alive": len(out),
                            "distinct_acct": len({r["acct_sha12"] for r in out})})
    return out

def phase_s1(alive):
    global _fire_start
    _fire_start = now()
    fired = 0
    for model in MODELS:
        cells = [{"c": c, "region": r, "model": model} for c in alive for r in NEW_REGIONS]
        for wave in balanced_chunks(cells, MAX_THREADS):
            if (now() - _fire_start) > WALL_S:
                emit("fires_s1.jsonl", {"stage": "S1_ABORT", "ts": iso(), "why": "wall",
                                        "model_left": model, "fires": progress()["fires"]})
                return
            fired += len(wave_fire(wave, "S1", lambda i: S1_PROMPT if i % 2 == 0 else S1_PROMPT2, S1_BARRIER_TO))
    emit("fires_s1.jsonl", {"stage": "S1_DONE", "ts": iso(), "fires": progress()["fires"],
                            "elapsed": round(now() - _fire_start, 1), **stats()})

def phase_s1b(alive):
    """Allowlist-consistency control: 7 x us-west-1 x fable (expected 403 not-on-Allowlist)."""
    cells = [{"c": c, "region": CTRL_REGION, "model": MODEL_FABLE} for c in alive]
    rows = wave_fire(cells, "S1B", lambda i: S1_PROMPT, S1_BARRIER_TO)
    emit("fires_s1b.jsonl", {"stage": "S1B_DONE", "ts": iso(), "fires": len([r for r in rows if r.get("retry_n") == 0])})
    return rows

def phase_s2(alive):
    """Sustained closed-loop in new regions: 4 lanes (2 regions x 2 models) x S2_LANE_THREADS
    workers cycling the 6 Q accounts; plus 1 us-east-1 control bucket for 60s (common-cause exclusion)."""
    global _s2_start
    _s2_start = now()
    q = sorted([c for c in alive if c.get("group") == "Q" and not c.get("control")],
               key=lambda c: c["acct_sha12"])
    if not q:
        q = list(alive)
    ctrl = next((c for c in alive if c.get("control")), None) or q[0]
    lanes = [(rg, m) for rg in NEW_REGIONS for m in MODELS]
    stop_evt = threading.Event()
    counters = {li: [0] for li in range(len(lanes))}
    lock = threading.Lock()

    def worker(li):
        rg, m = lanes[li]
        while not stop_evt.is_set():
            if (now() - _s2_start) >= S2_MAX_S:
                break
            with lock:
                idx = counters[li][0]
                counters[li][0] += 1
            c = q[idx % len(q)]
            base = {"stage": "S2", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                    "group": c.get("group", ""), "ctrl": bool(c.get("control")),
                    "region": rg, "model": m, "lane": "%s|%s" % (rg, m),
                    "thread": threading.current_thread().name}
            prompt = S1_PROMPT if idx % 3 == 0 else SHORT_PROMPT
            for r in _fire_attempts(c, rg, m, prompt, "S2", base):
                emit("fires_s2.jsonl", r)

    def ctrl_worker(ti):
        t_c0 = now()
        i = ti
        while (now() - t_c0) < S2_CTRL_SECS and not stop_evt.is_set():
            base = {"stage": "S2_CTRL", "acct_sha12": ctrl["acct_sha12"], "fleet": ctrl.get("fleet", ""),
                    "group": ctrl.get("group", ""), "ctrl": bool(ctrl.get("control")),
                    "region": BASE_REGION, "model": MODEL_FABLE, "lane": "ctrl",
                    "thread": threading.current_thread().name}
            for r in _fire_attempts(ctrl, BASE_REGION, MODEL_FABLE, SHORT_PROMPT, "S2_CTRL", base):
                emit("fires_s2_ctrl.jsonl", r)
            i += 1
            time.sleep(S2_CTRL_EVERY + random.uniform(0, 0.4))

    ths = []
    for li in range(len(lanes)):
        for k in range(S2_LANE_THREADS):
            t = threading.Thread(target=worker, args=(li,), name="s2-lane%d-t%d" % (li, k), daemon=True)
            ths.append(t); t.start()
    cths = []
    for ti in range(S2_CTRL_THREADS):
        t = threading.Thread(target=ctrl_worker, args=(ti,), name="s2-ctrl-t%d" % ti, daemon=True)
        cths.append(t); t.start()
    for t in cths:
        t.join(timeout=S2_CTRL_SECS + 180)
    stop_evt.set()
    for t in ths:
        t.join(timeout=S1_BARRIER_TO + JOIN_MARGIN)
    emit("fires_s2.jsonl", {"stage": "S2_DONE", "ts": iso(), "s2_elapsed": round(now() - _s2_start, 1),
                            **_stats_flat()})

def _stats_flat():
    p = progress()
    return {"fires": p["fires"], "ok": p["ok"], "chars": p["chars"], "r429": p["r429"]}

def phase_s3(alive, s1rows):
    """Reprobe non-definitive S1 outcomes (429/netfail), exempt from CAP."""
    bad = [r for r in s1rows if r.get("stage") == "S1" and r.get("retry_n") == 0
           and r.get("status") not in (200, 400, 403, -3)]
    cells = []
    seen = set()
    for r in bad:
        key = (r.get("acct_sha12"), r.get("region"), r.get("model"))
        if key in seen:
            continue
        seen.add(key)
        c = next((x for x in alive if x["acct_sha12"] == r.get("acct_sha12")), None)
        if c:
            cells.append({"c": c, "region": r["region"], "model": r["model"]})
    if not cells:
        emit("fires_s3.jsonl", {"stage": "S3_SKIP", "ts": iso(), "why": "no_non_definitive", "n": 0})
        return []
    rows = []
    for wave in balanced_chunks(cells, MAX_THREADS):
        rows += wave_fire(wave, "S3", lambda i: S1_PROMPT, S1_BARRIER_TO)
    emit("fires_s3.jsonl", {"stage": "S3_DONE", "ts": iso(), "n": len(rows)})
    return rows

def phase_fire():
    global _fire_start
    left = SYNC_T0 - now()
    if left > 120:
        print("FIRE_TOO_EARLY left=%.0fs" % left)
        emit("fires_s0.jsonl", {"stage": "FIRE_TOO_EARLY", "ts": iso(), "left": round(left)})
        return 12
    _fire_start = now()
    rows = read_jsonl("fires_preflight.jsonl")
    alive_rows = [r for r in rows if r.get("stage") == "PREFLIGHT"]
    creds = load_creds()
    by_sha = {c.get("acct_sha12") or sha12(c.get("acct", "")): c for c in creds}
    alive = [by_sha[r["acct_sha12"]] for r in alive_rows if r.get("sts_ok") and r["acct_sha12"] in by_sha]
    if len(alive) < 6:
        emit("FINAL.json", {"stage": "FIRE_ABORT", "ts": iso(), "why": "alive_lt_6", "alive": len(alive)})
        return 1
    phase_s0(alive_rows, creds)
    phase_s1(alive)
    s1rows = read_jsonl("fires_s1.jsonl")
    phase_s1b(alive)
    phase_s2(alive)
    phase_s3(alive, s1rows)
    res = phase_sum()
    return 0 if res.get("verdict") not in ("REGIONXQ_BLOCKED",) else 2

# ---------------------------------------------------------------- judge
def _cls(r):
    st = r.get("status")
    code = str(r.get("code") or "")
    err = str(r.get("err") or "")
    el = err.lower()
    cl = code.lower()
    if st == 200:
        return "ok" if int(r.get("chars") or 0) > 0 else "zero_char_200"
    if st == 429:
        return "throttle"
    if st == 403:
        if "allowlist" in el or "not on" in el:
            return "allowlist"
        if "unrecognizedclient" in cl or "security token" in el or ("invalid" in el and "token" in el):
            return "auth"
        return "denied"
    if st == 400:
        return "bad_request"
    if st in (0, -1, -2, -3, None):
        return "netfail"
    return "other"

def _region_status(cnt, n):
    if n == 0:
        return "absent"
    if cnt["allowlist"] >= 0.8 * n:
        return "allowlist"
    if cnt["auth"] >= 0.8 * n:
        return "auth"
    if cnt["ok"] > 0 and cnt["allowlist"] == 0 and cnt["auth"] == 0:
        return "open"
    if cnt["ok"] > 0:
        return "mixed_with_ok"
    if cnt["netfail"] >= 0.6 * n:
        return "netfail"
    return "blocked_other"

def judge_from_rows(rows):
    """REGIONXQ judge. Tiers: EXTEND_2 / 403_2 / NO_SERVE / MIXED_n / BLOCKED / PARTIAL."""
    s0 = [r for r in rows if r.get("stage") == "PREFLIGHT" and r.get("sts_ok")]
    q_ids = {r["acct_sha12"] for r in s0 if r.get("group") == "Q" and not r.get("ctrl")}
    ctrl_ids = {r["acct_sha12"] for r in s0 if r.get("ctrl")}
    s1p = [r for r in rows if r.get("stage") == "S1" and r.get("retry_n") == 0 and r.get("model")]
    s1b = [r for r in rows if r.get("stage") == "S1B" and r.get("retry_n") == 0 and r.get("model")]
    s2p = [r for r in rows if r.get("stage") == "S2" and r.get("retry_n") == 0 and r.get("model")]
    s2c = [r for r in rows if r.get("stage") == "S2_CTRL" and r.get("retry_n") == 0 and r.get("model")]
    s3 = [r for r in rows if r.get("stage") == "S3" and r.get("model")]
    s2_done = [r for r in rows if r.get("stage") == "S2_DONE"]
    s2_wall = float(s2_done[0].get("s2_elapsed") or 0) if s2_done else 0.0

    q_s1 = [r for r in s1p if r.get("acct_sha12") in q_ids]
    ctrl_s1 = [r for r in s1p if r.get("acct_sha12") not in q_ids]
    warnings = []

    per_region = {}
    for rg in NEW_REGIONS:
        sub = [r for r in q_s1 if r.get("region") == rg]
        cnt = Counter(_cls(r) for r in sub)
        per_region[rg] = {"rows": len(sub), "ok200": cnt["ok"], "zero_char_200": cnt["zero_char_200"],
                          "allowlist403": cnt["allowlist"], "auth403": cnt["auth"],
                          "throttle429": cnt["throttle"], "bad400": cnt["bad_request"],
                          "netfail": cnt["netfail"], "other": cnt["other"],
                          "status": _region_status(cnt, len(sub))}
    per_model = {}
    for m in MODELS:
        sub = [r for r in q_s1 if r.get("model") == m]
        cnt = Counter(_cls(r) for r in sub)
        per_model[m] = {"rows": len(sub), "ok200": cnt["ok"], "zero_char_200": cnt["zero_char_200"],
                        "allowlist403": cnt["allowlist"], "auth403": cnt["auth"],
                        "throttle429": cnt["throttle"], "netfail": cnt["netfail"]}

    combos_ok = sorted({(r.get("region"), r.get("model")) for r in q_s1 if _cls(r) == "ok"})
    n_ok_combos = len(combos_ok)

    s1_cnt = Counter(_cls(r) for r in q_s1)
    s1_zero = s1_cnt["zero_char_200"]
    if s1_zero and s1_cnt["ok"] == 0 and s1_cnt["zero_char_200"] > 0:
        warnings.append("CLIENT_DEFECT_SUSPECT: all 200 rows have chars=0")
    spreads = {}
    for m in MODELS:
        vals = [r.get("barrier_spread_ms") for r in s1p if r.get("model") == m and r.get("barrier_spread_ms") is not None]
        spreads[m] = {"min": min(vals), "max": max(vals)} if vals else None

    s1b_cnt = Counter(_cls(r) for r in s1b if r.get("acct_sha12") in q_ids)
    s1b_ctrl_cnt = Counter(_cls(r) for r in s1b if r.get("acct_sha12") not in q_ids)

    s2_cnt = Counter(_cls(r) for r in s2p)
    s2_rows = len(s2p)
    s2_chars = sum(int(r.get("chars") or 0) for r in s2p if r.get("status") == 200)
    s2_ok_rate = (s2_cnt["ok"] / float(s2_rows)) if s2_rows else None
    s2_429_rate = (s2_cnt["throttle"] / float(s2_rows)) if s2_rows else None
    s2_chars_s = round(s2_chars / s2_wall, 2) if s2_wall > 0 else 0.0
    c2 = Counter(_cls(r) for r in s2c)
    ctrl_rows = len(s2c)
    ctrl_ok_rate = (c2["ok"] / float(ctrl_rows)) if ctrl_rows else None
    ctrl_429_rate = (c2["throttle"] / float(ctrl_rows)) if ctrl_rows else None
    ratio = None
    delta429 = None
    if s2_ok_rate is not None and ctrl_ok_rate and ctrl_ok_rate > 0:
        ratio = round(s2_ok_rate / ctrl_ok_rate, 3)
    if s2_429_rate is not None and ctrl_429_rate is not None:
        delta429 = round((s2_429_rate - ctrl_429_rate) * 100.0, 2)
    sustain_ok = bool(s2_rows >= 12 and ctrl_rows >= 3 and ratio is not None
                      and ratio >= 0.8 and delta429 is not None and delta429 <= 10.0)

    verdict = None
    if len(s0) == 0:
        verdict = "REGIONXQ_BLOCKED"
    elif not q_s1 or s1_cnt["netfail"] >= 0.6 * len(q_s1):
        verdict = "REGIONXQ_PARTIAL"
    elif all(per_region[rg]["status"] == "allowlist" for rg in NEW_REGIONS):
        verdict = "REGIONXQ_403_2"
    elif all(per_region[rg]["status"] == "auth" for rg in NEW_REGIONS):
        verdict = "REGIONXQ_NO_SERVE"
    elif all(per_region[rg]["status"] == "open" for rg in NEW_REGIONS):
        if s2_rows == 0 or ctrl_rows == 0:
            verdict = "REGIONXQ_PARTIAL"
        elif ctrl_429_rate is not None and ctrl_429_rate >= 0.30:
            verdict = "REGIONXQ_PARTIAL"
            warnings.append("COMMON_CAUSE_SUSPECT: us-east-1 control 429 rate %.2f" % ctrl_429_rate)
        elif sustain_ok:
            verdict = "REGIONXQ_EXTEND_2"
        else:
            verdict = "REGIONXQ_MIXED_%d" % max(n_ok_combos, 1)
    elif n_ok_combos > 0:
        verdict = "REGIONXQ_MIXED_%d" % n_ok_combos
    else:
        verdict = "REGIONXQ_PARTIAL"

    return {
        "stage": "JUDGE", "tag": TAG, "intent": INTENT, "ts": iso(), "verdict": verdict,
        "target_t0": T0_UTC,
        "s0": {"alive": len(s0), "q_accounts": sorted(q_ids), "ctrl_accounts": sorted(ctrl_ids)},
        "s1": {"rows_primary": len(q_s1), "ctrl_rows": len(ctrl_s1),
               "ok200": s1_cnt["ok"], "zero_char_200": s1_zero,
               "allowlist403": s1_cnt["allowlist"], "auth403": s1_cnt["auth"],
               "throttle429": s1_cnt["throttle"], "bad400": s1_cnt["bad_request"],
               "netfail": s1_cnt["netfail"], "other": s1_cnt["other"],
               "per_region": per_region, "per_model": per_model,
               "combos_ok": ["%s|%s" % x for x in combos_ok],
               "barrier_spread_ms": spreads},
        "s1b_us_west_1": {"q_rows": sum(s1b_cnt.values()), "q_allowlist403": s1b_cnt["allowlist"],
                          "q_ok200": s1b_cnt["ok"], "q_other": {k: v for k, v in s1b_cnt.items() if k not in ("allowlist", "ok")},
                          "ctrl_rows": sum(s1b_ctrl_cnt.values())},
        "s2": {"rows_primary": s2_rows, "ok200": s2_cnt["ok"],
               "zero_char_200": s2_cnt["zero_char_200"],
               "throttle429": s2_cnt["throttle"], "ok_rate": s2_ok_rate, "rate429": s2_429_rate,
               "chars": s2_chars, "chars_s": s2_chars_s, "wall_s": s2_wall},
        "s2_ctrl_us_east_1": {"rows": ctrl_rows, "ok200": c2["ok"], "throttle429": c2["throttle"],
                              "ok_rate": ctrl_ok_rate, "rate429": ctrl_429_rate},
        "sustained": {"ratio_vs_ctrl": ratio, "delta429_pp": delta429, "sustain_ok": sustain_ok},
        "s3": {"rows": len(s3)},
        "warnings": warnings,
        "params": {"regions": NEW_REGIONS, "ctrl_region": CTRL_REGION, "base_region": BASE_REGION,
                   "models": MODELS, "cap": CAP, "wall_s": WALL_S, "s2_max_s": S2_MAX_S,
                   "fire_hard_s": FIRE_HARD_S, "max_threads": MAX_THREADS, "parse": "iter_stream_good"},
    }

def judge_selftest():
    A = "a" * 12
    B = "b" * 12

    def s0(accts=(A, B)):
        return [{"stage": "PREFLIGHT", "acct_sha12": x, "sts_ok": True, "group": "Q", "ctrl": False} for x in accts]

    def s1(status, chars=0, code="", err="", region=None):
        out = []
        for rg in NEW_REGIONS:
            if region and rg != region:
                continue
            for m in MODELS:
                for a in (A, B):
                    out.append({"stage": "S1", "acct_sha12": a, "region": rg, "model": m,
                                "status": status, "chars": chars, "code": code, "err": err, "retry_n": 0})
        return out

    ext = s0() + s1(200, 80)
    for i in range(12):
        ext.append({"stage": "S2", "acct_sha12": A, "region": NEW_REGIONS[i % 2], "model": MODELS[i % 2],
                    "status": 200, "chars": 60 + i, "retry_n": 0})
    for i in range(5):
        ext.append({"stage": "S2_CTRL", "acct_sha12": A, "region": BASE_REGION, "model": MODEL_FABLE,
                    "status": 200, "chars": 20, "retry_n": 0})
    mixed = s0() + s1(200, 50, "", "", region="eu-west-3") + \
        s1(403, 0, "AccessDeniedException", "OptimizePrompt Access Denied, AccountID: 1 not on Allowlist", region="sa-east-1")
    cases = [
        ("BLOCKED", [], "REGIONXQ_BLOCKED"),
        ("PARTIAL", s0() + s1(0, 0, "", "connect timeout"), "REGIONXQ_PARTIAL"),
        ("403_2", s0() + s1(403, 0, "AccessDeniedException", "OptimizePrompt Access Denied, AccountID: 1 not on Allowlist"), "REGIONXQ_403_2"),
        ("NO_SERVE", s0() + s1(403, 0, "UnrecognizedClientException", "The security token included in the request is invalid."), "REGIONXQ_NO_SERVE"),
        ("MIXED_2", mixed, "REGIONXQ_MIXED_2"),
        ("EXTEND_2", ext, "REGIONXQ_EXTEND_2"),
    ]
    ok = 0
    detail = []
    for name, rows, want in cases:
        got = judge_from_rows(rows)["verdict"]
        detail.append({"case": name, "want": want, "got": got, "pass": got == want})
        ok += 1 if got == want else 0
    print("JUDGETEST %d/%d" % (ok, len(cases)))
    for d in detail:
        print(" ", d)
    return ok == len(cases)

def phase_sum():
    rows = []
    for f in ("fires_preflight.jsonl", "fires_s1.jsonl", "fires_s1b.jsonl",
              "fires_s2.jsonl", "fires_s2_ctrl.jsonl", "fires_s3.jsonl"):
        rows += read_jsonl(f)
    j = judge_from_rows(rows)
    j["fire_stats"] = stats()
    wjson("FINAL.json", j)
    emit("fires_sum.jsonl", {"stage": "FINAL", "ts": iso(), "verdict": j["verdict"],
                             "s1_ok": j["s1"]["ok200"], "s1_allow": j["s1"]["allowlist403"],
                             "s2_ok": j["s2"]["ok200"], "s2_429": j["s2"]["throttle429"],
                             "ctrl": j["s2_ctrl_us_east_1"], "sustained": j["sustained"]})
    print("VERDICT", j["verdict"])
    return j

def phase_wait():
    left = SYNC_T0 - now()
    if left <= 0:
        print("WAIT already reached (left=%.0fs)" % left)
        return 0
    d = min(left, 535.0)
    print("WAIT sleep %.0fs of left %.0fs" % (d, left))
    time.sleep(d)
    return 0

def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "QUICK").upper()
    if mode in ("QUICK", "JUDGETEST"):
        return 0 if judge_selftest() else 1
    if mode == "PREFLIGHT":
        phase_preflight()
        return 0
    if mode == "FIRE":
        return phase_fire()
    if mode == "SUM":
        phase_sum()
        return 0
    if mode == "WAIT":
        return phase_wait()
    print("unknown mode", mode)
    return 1

if __name__ == "__main__":
    sys.exit(main())
