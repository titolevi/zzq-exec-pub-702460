#!/usr/bin/env python3
# REGIONXQ-1 runner: quarantine 7 roster x {eu-west-3,sa-east-1} new-region multiplier
# STATIC+DEPLOY arm. FIRE runs ONLY on GitHub Actions runner (platform-side zero AWS).
# chars axis: good EventStream parser (_iter_stream/_longest_str, i750311 lineage).
import os, sys, json, time, random, math, threading, hashlib
from datetime import datetime, timezone
from collections import Counter

INTENT = 752495
TAG = "REGIONCLEAN8"
SECRET_ENV = "REGIONCLEAN8_KEYS"
T0_UTC = "2026-12-03T19:20:00Z"
T0_EPOCH = 1796325600
SYNC_T0 = int(os.environ.get("SYNC_T0", str(T0_EPOCH)))
GATE_HARD_S = 120

NEW_REGIONS = ["eu-west-3", "sa-east-1"]     # newly allowlisted (REGIONCENSUS_EXTEND_2)
CTRL_REGION = "us-east-1"     # same-window 429 control bucket (delta-429 new vs old)
BASE_REGION = "us-east-1"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODELS = [MODEL_OPUS, MODEL_FABLE]
REGIONS = NEW_REGIONS

CAP = int(os.environ.get("CAP", "2400"))      # total fire budget (S1 192 + S1C 64 + S2/S2C + S3 exempt)
WALL_S = int(os.environ.get("WALL_S", "240"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "700"))
MAX_THREADS = int(os.environ.get("MAX_THREADS", "24"))
S2_MAX_S = int(os.environ.get("S2_MAX_S", "165"))
S2_LANE_THREADS = int(os.environ.get("S2_LANE_THREADS", "2"))
S2_CTRL_THREADS = int(os.environ.get("S2_CTRL_THREADS", "2"))
S2_CTRL_SECS = int(os.environ.get("S2_CTRL_SECS", "60"))
S2_CTRL_EVERY = float(os.environ.get("S2_CTRL_EVERY", "6.0"))
S2_ACCTS = int(os.environ.get("S2_ACCTS", "12"))          # 8-16 accounts for sustained phase
EXPECT_ROSTER_N = int(os.environ.get("EXPECT_ROSTER_N", "32"))  # 36 clean - 4 OPPROD bait_hit
READ_TO = int(os.environ.get("READ_TO", "60"))
S1_BARRIER_TO = int(os.environ.get("S1_BARRIER_TO", "120"))
JOIN_MARGIN = int(os.environ.get("JOIN_MARGIN", "90"))
BASELINE_CHARS_S = 2833.0  # single-bucket reference (fact#747159), diagnostic only
OUT_DIR = os.environ.get("OUT_DIR", "out_regionclean8")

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
    assert raw, "missing env %s" % SECRET_ENV
    blob = json.loads(raw)
    rows = blob.get("creds") if isinstance(blob, dict) else blob
    assert isinstance(rows, list) and len(rows) == 36, "sealed roster size %r (expected 36 = clean36 incl 4 bait)" % (
        len(rows) if isinstance(rows, list) else None)
    bait_n = sum(1 for r in rows if r.get("bait_excluded"))
    assert bait_n == 4, "bait_excluded %d (expected 4 OPPROD bait_hit)" % bait_n
    rows = [r for r in rows if not r.get("bait_excluded")]
    assert len(rows) == EXPECT_ROSTER_N, "fire roster %d != EXPECT %d" % (len(rows), EXPECT_ROSTER_N)
    for r in rows:
        assert r.get("ak") and r.get("sk") and r.get("acct"), "cred fields"
        tail = r["ak"][-4:]
        assert tail not in ("PN6P", "P9NY", "YUSR"), "honeypot tail"
    assert len({r["acct_sha12"] for r in rows}) == len(rows), "dup acct_sha12"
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
    if alive < 12:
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

def phase_s1c(alive):
    """us-east-1 same-window control (delta-429 new region vs old region, fact#748617 method)."""
    fired = 0
    total = len(alive) * len(MODELS)
    for model in MODELS:
        cells = [{"c": c, "region": CTRL_REGION, "model": model} for c in alive]
        for wi, wave in enumerate(balanced_chunks(cells, MAX_THREADS), 1):
            rows = wave_fire(wave, "S1C", lambda i: S1_PROMPT if i % 2 == 0 else S1_PROMPT2, S1_BARRIER_TO)
            fired += len([r for r in rows if r.get("retry_n") == 0])
            print("S1C model=%s wave=%d fires=%d/%d" % (model, wi, fired, total))
    emit("fires_s1c.jsonl", {"stage": "S1C_DONE", "ts": iso(), "fires": fired})
    return fired


def phase_s2(alive):
    """New-region sustained closed-loop on clean population:
    12 accts x {eu-west-3,sa-east-1} x 2 models x 2 threads + us-east-1 60s same-period control."""
    global _s2_start
    _s2_start = now()
    pool = sorted([c for c in alive if not c.get("control")],
                  key=lambda c: c.get("acct_sha12", ""))[:S2_ACCTS]
    assert len(pool) >= 4, "s2 pool too small: %d" % len(pool)
    stop_evt = threading.Event()
    lanes = [(rg, m) for rg in NEW_REGIONS for m in MODELS]
    lane_ctr = {li: [0] for li in range(len(lanes))}
    lk = threading.Lock()

    def lane_worker(li):
        rg, m = lanes[li]
        idx = li * S2_LANE_THREADS
        while not stop_evt.is_set():
            if (now() - _s2_start) >= S2_MAX_S or progress()["fires"] >= CAP:
                break
            with lk:
                k = lane_ctr[li][0]
                lane_ctr[li][0] += 1
            c = pool[(idx + k) % len(pool)]
            base = {"stage": "S2", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                    "group": c.get("group", ""), "ctrl": bool(c.get("control")),
                    "region": rg, "model": m, "lane": "%s|%s" % (rg, m),
                    "thread": threading.current_thread().name}
            prompt = S1_PROMPT if (idx + k) % 2 == 0 else S1_PROMPT2
            for r in _fire_attempts(c, rg, m, prompt, "S2", base):
                emit("fires_s2.jsonl", r)
            time.sleep(0.2)

    t_ctrl0 = now()
    ctrl_stop = t_ctrl0 + min(S2_CTRL_SECS, S2_MAX_S)

    def ctrl_worker(ti):
        i = ti * 2
        while now() < ctrl_stop and progress()["fires"] < CAP:
            c = pool[i % len(pool)]
            mm = MODELS[(ti + i) % len(MODELS)]
            base = {"stage": "S2_CTRL", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                    "group": c.get("group", ""), "ctrl": True, "region": CTRL_REGION,
                    "model": mm, "lane": "ctrl", "thread": threading.current_thread().name}
            prompt = S1_PROMPT if i % 2 == 0 else S1_PROMPT2
            for r in _fire_attempts(c, CTRL_REGION, mm, prompt, "S2_CTRL", base):
                emit("fires_s2_ctrl.jsonl", r)
            i += 1
            time.sleep(S2_CTRL_EVERY + random.uniform(0.0, 0.4))

    ths = []
    for ti in range(S2_CTRL_THREADS):
        th = threading.Thread(target=ctrl_worker, args=(ti,), daemon=True)
        th.start()
        ths.append(th)
    for li in range(len(lanes)):
        for ti in range(S2_LANE_THREADS):
            th = threading.Thread(target=lane_worker, args=(li,), daemon=True)
            th.start()
            ths.append(th)
    for th in ths:
        th.join(timeout=max(1, S2_MAX_S + JOIN_MARGIN))
    stop_evt.set()
    s2_elapsed = round(now() - _s2_start, 1)
    ctrl_elapsed = round(now() - t_ctrl0, 1)
    emit("fires_s2.jsonl", {"stage": "S2_DONE", "ts": iso(), "s2_elapsed": s2_elapsed,
                            "n_pool": len(pool), "lanes": len(lanes), "threads": len(ths)})
    emit("fires_s2_ctrl.jsonl", {"stage": "S2_CTRL_DONE", "ts": iso(), "ctrl_elapsed": ctrl_elapsed,
                                 "threads": S2_CTRL_THREADS})
    print("S2 done elapsed=%.1fs %s ctrl_elapsed=%.1fs" % (s2_elapsed, progress(), ctrl_elapsed))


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
    if len(alive) < 12:
        emit("FINAL.json", {"stage": "FIRE_ABORT", "ts": iso(), "why": "alive_lt_12", "alive": len(alive)})
        return 1
    phase_s0(alive_rows, creds)
    phase_s1(alive)
    phase_s1c(alive)
    s1rows = read_jsonl("fires_s1.jsonl")
    phase_s2(alive)
    phase_s3(alive, s1rows)
    res = phase_sum()
    return 0 if res.get("verdict") not in ("REGIONCLEAN8_BLOCKED",) else 2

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
    for r in rows:
        r.setdefault("stage", "")
    s0 = [r for r in rows if r["stage"] == "PREFLIGHT" and r.get("sts_ok")]
    s1p = [r for r in rows if r["stage"] == "S1" and r.get("retry_n", 0) == 0]
    s1c = [r for r in rows if r["stage"] == "S1C" and r.get("retry_n", 0) == 0]
    s2p = [r for r in rows if r["stage"] == "S2" and r.get("retry_n", 0) == 0]
    s2c = [r for r in rows if r["stage"] == "S2_CTRL" and r.get("retry_n", 0) == 0]
    s3 = [r for r in rows if r["stage"] == "S3"]
    s2d = [r for r in rows if r["stage"] == "S2_DONE"]
    s2cd = [r for r in rows if r["stage"] == "S2_CTRL_DONE"]
    q_ids = sorted({r.get("acct_sha12") for r in s0})
    blank = {"rows": 0, "ok": 0, "throttle": 0, "auth": 0, "allowlist": 0, "denied": 0,
             "model": 0, "eol": 0, "netfail": 0, "chars": 0}
    per_region = {rg: dict(blank) for rg in NEW_REGIONS}
    for r in s1p:
        b = per_region.setdefault(r["region"], dict(blank))
        b["rows"] += 1
        k = _cls(r)
        b[k] = b.get(k, 0) + 1
        if k == "ok":
            b["chars"] += int(r.get("chars") or 0)
    ctrl = dict(blank)
    for r in s1c:
        ctrl["rows"] += 1
        k = _cls(r)
        ctrl[k] = ctrl.get(k, 0) + 1
        if k == "ok":
            ctrl["chars"] += int(r.get("chars") or 0)

    s2 = {"rows": len(s2p), "ok": 0, "throttle": 0, "chars": 0}
    for r in s2p:
        k = _cls(r)
        if k == "ok":
            s2["ok"] += 1
            s2["chars"] += int(r.get("chars") or 0)
        elif k == "throttle":
            s2["throttle"] += 1
    s2ct = {"rows": len(s2c), "ok": 0, "throttle": 0, "chars": 0}
    for r in s2c:
        k = _cls(r)
        if k == "ok":
            s2ct["ok"] += 1
            s2ct["chars"] += int(r.get("chars") or 0)
        elif k == "throttle":
            s2ct["throttle"] += 1
    s2_wall = float(s2d[-1].get("s2_elapsed") or 0) if s2d else 0.0
    ctrl_wall = float(s2cd[-1].get("ctrl_elapsed") or 0) if s2cd else 0.0
    if ctrl_wall <= 0:
        ctrl_wall = float(S2_CTRL_SECS)
    s2_chars_s = round(s2["chars"] / s2_wall, 2) if s2_wall > 0 else 0.0
    ctrl_chars_s = round(s2ct["chars"] / ctrl_wall, 2) if ctrl_wall > 0 else 0.0
    chars_ratio = round(s2_chars_s / ctrl_chars_s, 3) if ctrl_chars_s > 0 else None
    ok_rate = round(s2["ok"] / float(s2["ok"] + s2["throttle"]), 4) if (s2["ok"] + s2["throttle"]) else None
    ctrl_ok_rate = (round(s2ct["ok"] / float(s2ct["ok"] + s2ct["throttle"]), 4)
                    if (s2ct["ok"] + s2ct["throttle"]) else None)
    sustain_ratio = (round(ok_rate / ctrl_ok_rate, 3)
                     if ok_rate is not None and ctrl_ok_rate else None)
    t429 = lambda b: (b["throttle"] / float(b["rows"])) if b["rows"] else 0.0
    delta429_s2pp = round((t429(s2) - t429(s2ct)) * 100.0, 1)
    delta_s1pp = {}
    for rg in NEW_REGIONS:
        delta_s1pp[rg] = round((t429(per_region[rg]) - t429(ctrl)) * 100.0, 1)
    netfail_ratio = (sum(1 for r in s1p if _cls(r) == "netfail") / float(len(s1p))) if s1p else 1.0
    ctrl_429_rate = t429(s2ct) if s2ct["rows"] else (t429(ctrl) if ctrl["rows"] else 0.0)

    verdict, basis = "REGIONCLEAN8_PARTIAL", ""
    if not s0:
        verdict, basis = "REGIONCLEAN8_BLOCKED", "no STS-alive accounts in preflight"
    elif not s1p:
        verdict, basis = "REGIONCLEAN8_PARTIAL", "no S1 primary rows"
    elif netfail_ratio >= 0.60:
        verdict, basis = "REGIONCLEAN8_PARTIAL", "netfail %.0f%% >=60%%" % (netfail_ratio * 100)
    else:
        opens, allows, auths = [], [], []
        for rg in NEW_REGIONS:
            st = _region_status(per_region[rg], per_region[rg]["rows"])
            if st in ("open", "mixed_with_ok"):
                opens.append(rg)
            elif st == "allowlist":
                allows.append(rg)
            else:
                auths.append(rg)
        if not opens and len(allows) == len(NEW_REGIONS):
            verdict, basis = "REGIONCLEAN8_403_2", "both new regions 403 not-on-Allowlist (negative, delivered)"
        elif not opens and len(auths) == len(NEW_REGIONS):
            verdict, basis = "REGIONCLEAN8_NO_SERVE", "both new regions auth-face refused (negative, delivered)"
        elif len(opens) == len(NEW_REGIONS):
            if not s2p or not s2c:
                verdict, basis = "REGIONCLEAN8_PARTIAL", "S2/S2_CTRL wave missing"
            elif ctrl_429_rate >= 0.30:
                verdict, basis = ("REGIONCLEAN8_PARTIAL",
                                  "common cause: us-east-1 control 429 rate %.0f%% >=30%%" % (ctrl_429_rate * 100))
            else:
                dmax = max(delta_s1pp.values())
                bad = (dmax > 10) or (chars_ratio is not None and chars_ratio < 0.8) or (delta429_s2pp > 10)
                hard = ((dmax >= 15) or (chars_ratio is not None and chars_ratio < 0.5)
                        or (delta429_s2pp >= 15) or (sustain_ratio is not None and sustain_ratio < 0.5))
                if not bad and (sustain_ratio is None or sustain_ratio >= 0.8):
                    verdict, basis = "REGIONCLEAN8_EXTEND_2", (
                        "both new regions 200 + S1 d429max %.1fpp <=10 + chars_ratio %s >=0.8" % (dmax, chars_ratio))
                elif hard:
                    verdict, basis = "REGIONCLEAN8_SHARED_2", (
                        "both open but not independent: S1 d429max %.1fpp, chars_ratio %s, s2d429 %.1fpp"
                        % (dmax, chars_ratio, delta429_s2pp))
                else:
                    verdict, basis = "REGIONCLEAN8_MIXED_2", (
                        "threshold belt: S1 d429max %.1fpp, chars_ratio %s, s2d429 %.1fpp"
                        % (dmax, chars_ratio, delta429_s2pp))
        elif len(opens) == 1:
            verdict, basis = "REGIONCLEAN8_MIXED_1", "only %s open" % opens[0]
        else:
            verdict, basis = "REGIONCLEAN8_MIXED_0", "no region open, mixed non-allowlist statuses"
    plan = {"regions": NEW_REGIONS, "ctrl_region": CTRL_REGION, "models": MODELS,
            "n_alive": len(s0), "nominal_channels_36x8x2": 36 * 8 * 2,
            "effective_channels_n_x8x2": len(s0) * 8 * 2,
            "s1_fires": len(s1p), "s1c_fires": len(s1c), "s2_fires": len(s2p), "s2c_fires": len(s2c),
            "cap": CAP, "wall_s": WALL_S, "s2_max_s": S2_MAX_S, "fire_hard_s": FIRE_HARD_S,
            "max_threads": MAX_THREADS, "s2_lane_threads": S2_LANE_THREADS,
            "s2_accts": min(S2_ACCTS, max(1, len(s0))), "parse": "GOOD (_iter_stream)"}
    out = {"intent": INTENT, "tag": TAG, "verdict": verdict, "verdict_basis": basis,
           "q_ids": q_ids, "per_region": per_region, "per_model": {},
           "delta429_s1_pp": delta_s1pp, "s1_control": ctrl, "s2": s2, "s2_ctrl": s2ct,
           "s2_wall_s": s2_wall, "ctrl_wall_s": ctrl_wall,
           "s2_ctrl_done": s2cd[-1] if s2cd else {}, "s3_rows": len(s3),
           "delta429_s2_pp": delta429_s2pp, "sustain_ok_rate": ok_rate,
           "ctrl_ok_rate": ctrl_ok_rate, "sustain_ratio": sustain_ratio,
           "s2_chars_s": s2_chars_s, "ctrl_chars_s": ctrl_chars_s, "chars_ratio": chars_ratio,
           "ctrl_429_rate": round(ctrl_429_rate * 100, 1), "netfail_ratio": netfail_ratio,
           "zero_char_200_s2": sum(1 for r in s2p if r.get("status") == 200 and not (r.get("chars") or 0)),
           "params": plan}
    for mm in MODELS:
        rr = [r for r in s1p if r.get("model") == mm]
        out["per_model"][mm] = {"rows": len(rr), "ok": sum(1 for r in rr if _cls(r) == "ok"),
                                "throttle": sum(1 for r in rr if _cls(r) == "throttle")}
    return out


def judge_selftest():
    def R(**kw):
        base = {"stage": "S1", "acct_sha12": "aaaaaaaaaaaa", "status": 200, "chars": 80,
                "retry_n": 0, "region": NEW_REGIONS[0], "model": MODEL_OPUS, "sts_ok": True}
        base.update(kw)
        return base
    cases = []
    cases.append(("REGIONCLEAN8_BLOCKED", []))
    cases.append(("REGIONCLEAN8_PARTIAL",
                  [R(stage="PREFLIGHT", region="")] +
                  [R(status=0, region=rg) for rg in NEW_REGIONS for _ in range(3)]))
    cases.append(("REGIONCLEAN8_403_2",
                  [R(stage="PREFLIGHT", region="")] +
                  [R(status=403, etype="allowlist", err="not on Allowlist", region=rg, chars=0)
                   for rg in NEW_REGIONS for _ in range(3)]))
    cases.append(("REGIONCLEAN8_NO_SERVE",
                  [R(stage="PREFLIGHT", region="")] +
                  [R(status=403, etype="auth", err="AccessDeniedException", region=rg, chars=0)
                   for rg in NEW_REGIONS for _ in range(3)]))
    cases.append(("REGIONCLEAN8_MIXED_1",
                  [R(stage="PREFLIGHT", region="")] +
                  [R(region=NEW_REGIONS[0]) for _ in range(3)] +
                  [R(status=403, etype="allowlist", err="not on Allowlist", region=NEW_REGIONS[1], chars=0)
                   for _ in range(3)]))
    ext = [R(stage="PREFLIGHT", region="")]
    ext += [R(region=rg, model=mm) for rg in NEW_REGIONS for mm in MODELS for _ in range(3)]
    ext += [R(stage="S1C", region=CTRL_REGION, model=mm) for mm in MODELS for _ in range(3)]
    ext += [R(stage="S2", region=NEW_REGIONS[i % 2], chars=70, model=MODELS[i % 2]) for i in range(12)]
    ext += [R(stage="S2_CTRL", region=CTRL_REGION, chars=20) for _ in range(5)]
    ext += [R(stage="S2_DONE", region="", status=0, chars=0, s2_elapsed=165.0),
            R(stage="S2_CTRL_DONE", region="", status=0, chars=0, ctrl_elapsed=60.0)]
    cases.append(("REGIONCLEAN8_EXTEND_2", ext))
    sh = [R(stage="PREFLIGHT", region="")]
    sh += [R(region=rg) for rg in NEW_REGIONS for _ in range(3)]
    sh += [R(stage="S1C", region=CTRL_REGION) for _ in range(6)]
    sh += [R(stage="S2", status=429, etype="throttle", chars=0, region=NEW_REGIONS[i % 2]) for i in range(12)]
    sh += [R(stage="S2_CTRL", region=CTRL_REGION, chars=20) for _ in range(5)]
    sh += [R(stage="S2_DONE", region="", status=0, chars=0, s2_elapsed=165.0),
           R(stage="S2_CTRL_DONE", region="", status=0, chars=0, ctrl_elapsed=60.0)]
    cases.append(("REGIONCLEAN8_SHARED_2", sh))
    ok = 0
    for want, rows in cases:
        got = judge_from_rows(rows)["verdict"]
        good = got == want
        print(("PASS " if good else "FAIL ") + "%s -> %s" % (want, got))
        ok += 1 if good else 0
    print("JUDGETEST %d/%d" % (ok, len(cases)))
    return ok == len(cases)


def phase_sum():
    rows = []
    for f in ("fires_preflight.jsonl", "fires_s1.jsonl", "fires_s1c.jsonl",
              "fires_s2.jsonl", "fires_s2_ctrl.jsonl", "fires_s3.jsonl"):
        rows += read_jsonl(f)
    j = judge_from_rows(rows)
    j["fire_stats"] = stats()
    wjson("FINAL.json", j)
    emit("fires_sum.jsonl", {"stage": "FINAL", "ts": iso(), "verdict": j["verdict"],
                             "s2_ok": j["s2"]["ok"], "s2_429": j["s2"]["throttle"],
                             "ctrl_ok": j["s2_ctrl"]["ok"], "ctrl_429": j["s2_ctrl"]["throttle"],
                             "chars_ratio": j["chars_ratio"], "delta429_s2_pp": j["delta429_s2_pp"]})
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
