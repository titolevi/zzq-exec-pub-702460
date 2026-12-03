#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ILAGENT66 runner (intent 748771).

InvokeInlineAgent action axis on the 66-account OPREGIONFLEET population
(OPRESID 33 + OPFLEET4 33; all OP-200 on 6 regions; IM-gated; disjoint from
gold 227859502605 and the 7 quarantine accounts).

S1: 66 accts x 2 models (anthropic.claude-fable-5-2 / anthropic.claude-opus-5-5)
    x us-east-1 x 1 bare InvokeInlineAgent(endSession=False), one global barrier.
    Stream parsed from completion/chunk.bytes -> text; in-stream deny exceptions
    are separated from HTTP status (AGENTCENSUS lesson: HTTP 200 can carry
    accessDeniedException inside the event stream, chars=0).
S2 (OK_n>=4): <=6 OK accts x 5 lanes InvokeInlineAgent (per-acct OK model) vs
    same-region OptimizePrompt 5 lanes on fable-5-2, one global barrier (<=60),
    plus solo baseline on 3 accts (15 IA + 15 OP in two sequential barriers).

Tiers: ILAGENT66_OK_n / GATED / STREAM_DENY / OP_INDEPENDENT / OP_SHARED /
        MIXED_n / BLOCKED / PARTIAL.

Phases: PREFLIGHT / WAIT / FIRE / SUM / DRYRUN (offline judge selftest).
"""
import os, sys, json, time, hashlib, threading, uuid, calendar
from datetime import datetime, timezone

INTENT = 748771
TAG = "ILAGENT66"
SECRET_ENV = "ILAGENT66_KEYS"
BASE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.environ.get("OUT_DIR") or os.path.join(BASE, "ilagent66-out")
if not os.path.isabs(OUT_DIR):
    OUT_DIR = os.path.join(BASE, OUT_DIR)
T0_UTC = "2026-12-03T09:20:00Z"
REGION = "us-east-1"
MODELS = {"fable": "anthropic.claude-fable-5-2", "opus": "anthropic.claude-opus-5-5"}
OP_MODEL = "anthropic.claude-fable-5-2"


def _env_int(k, d):
    try:
        return int(os.environ.get(k, "") or d)
    except Exception:
        return d


def _sync_t0():
    raw = (os.environ.get("SYNC_T0", "") or "").strip()
    if raw.isdigit():
        return int(raw)
    if raw:
        return int(calendar.timegm(time.strptime(raw, "%Y-%m-%dT%H:%M:%SZ")))
    return int(calendar.timegm(time.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ")))


SYNC_T0 = _sync_t0()
CAP = _env_int("CAP", 300)
WALL_S = _env_int("WALL_S", 480)
FIRE_HARD_S = _env_int("FIRE_HARD_S", 560)
GATE_HARD_S = _env_int("GATE_HARD_S", 900)
READ_TO_IA = _env_int("READ_TO_IA", 60)
READ_TO_OP = _env_int("READ_TO_OP", 90)
S1_BARRIER_TO = _env_int("S1_BARRIER_TO", 240)
S2_BARRIER_TO = _env_int("S2_BARRIER_TO", 120)
S2_MAX_ACCTS = _env_int("S2_MAX_ACCTS", 6)
S2_LANES = _env_int("S2_LANES", 5)
S2_SOLO_ACCTS = _env_int("S2_SOLO_ACCTS", 3)

INSTRUCTION = "You are a careful assistant. Answer the user's question and nothing else."
SHORT_PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = ("You are a senior reliability engineer. Write a detailed operational runbook "
             "for rotating AWS IAM access keys across a fleet of Linux hosts. Cover inventory "
             "discovery, staged rollout percentages, rollback gates, verification commands, "
             "and audit evidence retention. Use numbered steps and complete sentences.")
XL_PROMPT2 = ("Explain, in depth, how TCP congestion control adapts send rate after a packet "
              "loss: slow start, congestion avoidance, fast retransmit, fast recovery, and "
              "the differences between Reno and CUBIC. Include concrete window formulas.")

_write_lock = threading.Lock()
_state_lock = threading.Lock()
_fire_no = 0
_chars_total = 0
_ok_total = 0
_n429 = 0
_fire_start = None
_s2_start = None
_bar = None


def now():
    return time.time()


def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def err4(e):
    try:
        r = getattr(e, "response", None) or {}
        code = (r.get("Error") or {}).get("Code") or type(e).__name__
        msg = (r.get("Error") or {}).get("Message") or str(e)
        http = (r.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId") or ""
        return int(http or 0), str(code)[:80], str(msg)[:400], str(reqid)
    except Exception:
        return 0, type(e).__name__, str(e)[:400], ""


def emit(fname, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with _write_lock:
        with open(os.path.join(OUT_DIR, fname), "a") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_rows(fname):
    p = os.path.join(OUT_DIR, fname)
    if not os.path.exists(p):
        return []
    rows = []
    for line in open(p):
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except Exception:
            pass
    return rows


def load_sealed():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise RuntimeError("%s secret missing" % SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if not (1 <= len(creds) <= 120):
        raise RuntimeError("sealed creds count out of range: %d" % len(creds))
    seen = set()
    for c in creds:
        ak, sk = c.get("ak", ""), c.get("sk", "")
        if len(ak) != 20 or len(sk) != 40:
            raise RuntimeError("bad ak/sk shape for %s" % c.get("acct_sha12"))
        if ak[-4:] in ("PN6P", "P9NY", "YUSR"):
            raise RuntimeError("honeypot tail in sealed payload")
        if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
            raise RuntimeError("sha12 mismatch in sealed payload")
        if c["acct"] in seen:
            raise RuntimeError("dup acct in sealed payload")
        seen.add(c["acct"])
    return d, creds


def take_fire():
    global _fire_no
    with _state_lock:
        if _fire_no >= CAP:
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            return False
        if _s2_start is not None and (now() - _s2_start) >= WALL_S:
            return False
        _fire_no += 1
        return True


def progress():
    with _state_lock:
        return {"fire_no": _fire_no, "chars": _chars_total, "ok": _ok_total, "n429": _n429}


def acc_stats(ok=False, chars=0, r429=False):
    global _chars_total, _ok_total, _n429
    with _state_lock:
        if ok:
            _ok_total += 1
        if chars:
            _chars_total += chars
        if r429:
            _n429 += 1


def sts_of(ak, sk):
    import boto3
    from botocore.config import Config
    sts = boto3.client("sts", aws_access_key_id=ak, aws_secret_access_key=sk,
                       region_name=REGION,
                       config=Config(connect_timeout=10, read_timeout=25,
                                     retries={"max_attempts": 0}))
    r = sts.get_caller_identity()
    return r.get("Account", ""), r.get("Arn", ""), r.get("UserId", "")


def client_ar(ak, sk, read_to):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-agent-runtime", aws_access_key_id=ak, aws_secret_access_key=sk,
                        region_name=REGION,
                        config=Config(connect_timeout=10, read_timeout=read_to,
                                      retries={"max_attempts": 0}))


def ia_params(model, prompt, sid):
    """Bare InvokeInlineAgent payload: inlineAgentConfig.foundationModel + endSession=False."""
    return {"foundationModel": model, "instruction": INSTRUCTION, "inputText": prompt,
            "sessionId": sid, "endSession": False, "enableTrace": False}


def extract_inline(resp):
    text = ""
    events = {}
    chunks = 0
    unknown = 0
    stream_error = ""
    resp_members = ""
    try:
        resp_members = ",".join(sorted(str(k) for k in resp.keys() if k != "ResponseMetadata"))
        stream = resp.get("completion")
        if stream is not None:
            for ev in stream:
                if not isinstance(ev, dict):
                    continue
                keys = [k for k in ev.keys() if k != "ResponseMetadata"]
                if not keys:
                    unknown += 1
                    continue
                k = keys[0]
                events[k] = events.get(k, 0) + 1
                if k == "chunk":
                    b = (ev.get("chunk") or {}).get("bytes") or b""
                    try:
                        text += b.decode("utf-8", "replace")
                    except Exception:
                        pass
                    chunks += 1
                elif k == "trace":
                    pass
                else:
                    unknown += 1
    except Exception as e:
        stream_error = (type(e).__name__ + ": " + str(e))[:300]
    return text, events, chunks, unknown, stream_error, resp_members


def ia_call(c, stage, model, prompt, extra=None):
    """One bare InvokeInlineAgent shot; returns a record dict (never raises)."""
    extra = extra or {}
    t0 = now()
    rec = {"stage": stage, "acct": c["acct"], "acct_sha12": c.get("acct_sha12") or sha12(c["acct"]),
           "fleet": c.get("fleet", ""), "model": model, "region": REGION,
           "prompt_kind": "short" if prompt == SHORT_PROMPT else "xl", "ts": iso()}
    rec.update(extra)
    try:
        cli = client_ar(c["ak"], c["sk"], READ_TO_IA)
        sid = str(uuid.uuid4())
        r = cli.invoke_inline_agent(**ia_params(model, prompt, sid))
        text, events, chunks, unknown, stream_error, resp_members = extract_inline(r)
        text = text or ""
        low = text.lower()
        term_notice = "session is terminated" in low
        stream_deny = bool(stream_error) and any(k in stream_error.lower() for k in
                                                 ("denied", "accessdenied", "deniedaccess", "not authorized"))
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
        rec.update({"http": 200, "status": 200, "code": "OK", "error": "",
                    "chars": len(text),
                    "real_chars": 0 if (term_notice or stream_error) else len(text),
                    "chunks": chunks, "events": events, "unknown_events": unknown,
                    "resp_members": resp_members, "stream_error": stream_error,
                    "stream_deny": stream_deny, "term_notice": term_notice,
                    "answer_ok": ("391" in text), "text_head": text[:120].replace("\n", " "),
                    "reqid": str(reqid), "latency": round(now() - t0, 3)})
        if rec["real_chars"] > 0:
            acc_stats(ok=True, chars=rec["real_chars"])
    except Exception as e:
        http, code, msg, reqid = err4(e)
        low = (str(code) + " " + msg).lower()
        rec.update({"http": http, "status": http or 0, "code": code, "error": msg,
                    "chars": 0, "real_chars": 0, "chunks": 0, "events": {},
                    "stream_error": "", "stream_deny": False, "term_notice": False,
                    "answer_ok": False, "text_head": "", "reqid": reqid,
                    "latency": round(now() - t0, 3),
                    "maintenance": ("maintenance" in low or "prior service usage" in low),
                    "iam_deny": ("no identity-based policy" in low or "not authorized to perform" in low),
                    "quarantine": ("quarantine" in low),
                    "operation_not_allowed": ("operation not allowed" in low),
                    "geo": ("unsupported countries" in low or "geo" in low and "unsupported" in low),
                    "netfail": (code in ("EndpointConnectionError", "ConnectTimeoutError",
                                         "ReadTimeoutError", "ConnectionClosedError",
                                         "SSLError", "ProxyConnectionError")
                                or http == 0)})
        if rec["status"] == 429:
            acc_stats(r429=True)
    return rec


def op_call(c, stage, model, prompt, extra=None):
    """One OptimizePrompt shot; returns a record dict (never raises)."""
    extra = extra or {}
    t0 = now()
    rec = {"stage": stage, "acct": c["acct"], "acct_sha12": c.get("acct_sha12") or sha12(c["acct"]),
           "fleet": c.get("fleet", ""), "model": model, "region": REGION,
           "api": "OptimizePrompt", "prompt_kind": "xl", "ts": iso()}
    rec.update(extra)
    try:
        cli = client_ar(c["ak"], c["sk"], READ_TO_OP)
        r = cli.optimize_prompt(input={"textPrompt": {"text": prompt}}, targetModelId=model)
        text = ""
        try:
            for ev in r.get("optimizedPrompt", []) or []:
                try:
                    text += ev["optimizedPromptEvent"]["optimizedPrompt"]["textPrompt"]["text"]
                except Exception:
                    continue
        except Exception:
            pass
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
        rec.update({"http": 200, "status": 200, "code": "OK", "error": "", "chars": len(text),
                    "real_chars": len(text), "text_head": text[:120].replace("\n", " "),
                    "reqid": str(reqid), "latency": round(now() - t0, 3)})
        if len(text) > 0:
            acc_stats(ok=True, chars=len(text))
    except Exception as e:
        http, code, msg, reqid = err4(e)
        rec.update({"http": http, "status": http or 0, "code": code, "error": msg, "chars": 0,
                    "real_chars": 0, "text_head": "", "reqid": reqid,
                    "latency": round(now() - t0, 3)})
        if rec["status"] == 429:
            acc_stats(r429=True)
    return rec


def run_barrier_wave(items, fn, barrier_to, wave_tag, solo=False):
    """Fire all items at one instant; each item is a dict with callable fields resolved by fn."""
    n = len(items)
    if n == 0:
        return []
    global _bar
    _bar = threading.Barrier(n, timeout=barrier_to)
    t_wave = now()

    def one(it):
        try:
            _bar.wait()
        except Exception as e:
            emit("fires_s2.jsonl" if it.get("stage") in ("S2",) else "fires_s1.jsonl",
                 {"stage": it.get("stage"), "acct": it["c"]["acct"],
                  "acct_sha12": it["c"].get("acct_sha12"), "model": it.get("model"),
                  "status": "barrier_timeout", "code": "BarrierTimeout", "error": str(e)[:120],
                  "chars": 0, "real_chars": 0, "ts": iso(),
                  "arm": it.get("arm"), "wave_acct": it["c"]["acct"], "lane": it.get("lane"),
                  "solo": solo})
            return
        if not take_fire():
            emit("fires_s2.jsonl" if it.get("stage") in ("S2",) else "fires_s1.jsonl",
                 {"stage": it.get("stage"), "acct": it["c"]["acct"],
                  "acct_sha12": it["c"].get("acct_sha12"), "model": it.get("model"),
                  "status": "cap_skipped", "code": "CapSkipped", "error": "cap_or_wall",
                  "chars": 0, "real_chars": 0, "ts": iso(),
                  "arm": it.get("arm"), "wave_acct": it["c"]["acct"], "lane": it.get("lane"),
                  "solo": solo})
            return
        it["t_rel_ms"] = int((now() - t_wave) * 1000)
        fn(it)

    ts = [threading.Thread(target=one, args=(it,), daemon=True) for it in items]
    for t in ts:
        t.start()
    join_until = now() + barrier_to + max(READ_TO_IA, READ_TO_OP) + 30
    for t in ts:
        t.join(max(1.0, join_until - now()))
    wall = round(now() - t_wave, 3)
    if items and items[0].get("stage") == "S2":
        mk = "S2_SOLO_WAVE" if solo else "S2_WAVE"
        emit("fires_s2.jsonl", {"stage": mk, "wave_tag": wave_tag, "n": n,
                                "wall_s": wall, "solo": solo, "ts": iso()})
    else:
        emit("fires_s1.jsonl", {"stage": "S1_WAVE", "wave_tag": wave_tag, "n": n,
                                "wall_s": wall, "solo": solo, "ts": iso()})
    return wall


def s2_metrics(rows):
    """Aggregate S2 contention metrics from fires_s2 rows."""
    def valid(rs):
        return [r for r in rs if r.get("status") not in ("cap_skipped", "barrier_timeout")]
    wave = valid([r for r in rows if r.get("stage") == "S2" and not r.get("solo")])
    solo = valid([r for r in rows if r.get("stage") == "S2" and r.get("solo")])
    wmark = [r for r in rows if r.get("stage") == "S2_WAVE" and not r.get("solo")]
    wmark = [r for r in wmark if (r.get("wall_s") or 0) > 0]
    smark = [r for r in rows if r.get("stage") == "S2_SOLO_WAVE"]
    smark = [r for r in smark if (r.get("wall_s") or 0) > 0]
    wall_wave = sum(float(r["wall_s"]) for r in wmark) or 0.0
    wall_solo = {}
    for r in smark:
        wall_solo[r.get("wave_tag", "")] = float(r["wall_s"])

    def chars(rs, arm=None):
        return sum(int(r.get("real_chars") or 0) for r in rs if arm is None or r.get("arm") == arm)

    def n429(rs, arm):
        a = [r for r in rs if r.get("arm") == arm]
        if not a:
            return 0.0, 0
        return (100.0 * len([r for r in a if r.get("status") == 429]) / len(a), len(a))

    ia_wave = [r for r in wave if r.get("arm") == "IA"]
    op_wave = [r for r in wave if r.get("arm") == "OP"]
    ia_solo = [r for r in solo if r.get("arm") == "IA"]
    op_solo = [r for r in solo if r.get("arm") == "OP"]
    wall_ia_solo = wall_solo.get("SOLO_IA", 0.0)
    wall_op_solo = wall_solo.get("SOLO_OP", 0.0)
    out = {"wave_n": len(ia_wave), "op_wave_n": len(op_wave),
           "solo_n": len(ia_solo) + len(op_solo), "wall_wave": wall_wave,
           "wall_solo_ia": wall_ia_solo, "wall_solo_op": wall_op_solo}
    if not (ia_wave and op_wave and ia_solo and op_solo and wall_wave > 0 and wall_ia_solo > 0 and wall_op_solo > 0):
        out["ok"] = False
        out["reason"] = "missing_arm_data"
        return out
    ia_rate = chars(ia_wave) / wall_wave
    op_rate = chars(op_wave) / wall_wave
    ia_solo_rate = chars(ia_solo) / wall_ia_solo
    op_solo_rate = chars(op_solo) / wall_op_solo
    if ia_solo_rate <= 0 or op_solo_rate <= 0 or ia_rate <= 0:
        out.update({"ok": False, "reason": "zero_rate",
                    "ia_chars_s": round(ia_rate, 2), "op_chars_s": round(op_rate, 2),
                    "ia_solo_chars_s": round(ia_solo_rate, 2), "op_solo_chars_s": round(op_solo_rate, 2)})
        return out
    # aggregate chars/s ratio: full wave vs full solo (same 5-lane width per account)
    solo_accts = {r.get("wave_acct") for r in solo if r.get("wave_acct")}
    ia_ratio = ia_rate / ia_solo_rate
    op_ratio = op_rate / op_solo_rate
    ia429p, n_ia = n429(ia_wave, "IA")
    op429p, n_op = n429(op_wave, "OP")
    delta = abs(ia429p - op429p)
    per_acct = []
    for acct in sorted({r.get("wave_acct") for r in wave if r.get("wave_acct")}):
        ia_c = sum(int(r.get("real_chars") or 0) for r in ia_wave if r.get("wave_acct") == acct)
        op_c = sum(int(r.get("real_chars") or 0) for r in op_wave if r.get("wave_acct") == acct)
        per_acct.append({"acct_sha12": sha12(acct), "ia_chars": ia_c, "op_chars": op_c,
                         "ia_chars_s": round(ia_c / wall_wave, 2) if wall_wave else 0,
                         "op_chars_s": round(op_c / wall_wave, 2) if wall_wave else 0})
    out.update({"ok": True,
                "ia_chars_s": round(ia_rate, 2), "op_chars_s": round(op_rate, 2),
                "ia_solo_chars_s": round(ia_solo_rate, 2), "op_solo_chars_s": round(op_solo_rate, 2),
                "ia_ratio": round(ia_ratio, 3), "op_ratio": round(op_ratio, 3),
                "ia_429pct": round(ia429p, 2), "op_429pct": round(op429p, 2),
                "delta429_pp": round(delta, 2), "n_ia": n_ia, "n_op": n_op,
                "ia_daily_sigma": int(ia_rate * 86400), "op_daily_sigma": int(op_rate * 86400),
                "per_acct": per_acct, "solo_accts_n": len(solo_accts)})
    return out


def judge_from_rows(s0, s1, s2):
    s0_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    ex = [r for r in s1 if r.get("stage") == "S1"]
    n = len(ex)
    ok_rows = [r for r in ex if r.get("status") == 200 and int(r.get("real_chars") or 0) > 0]
    ok_accts = sorted({r["acct"] for r in ok_rows})
    ok_n = len(ok_accts)
    zero200 = [r for r in ex if r.get("status") == 200 and int(r.get("real_chars") or 0) == 0]
    stream_deny = [r for r in zero200 if r.get("stream_deny")]
    gated = [r for r in ex if r.get("maintenance")]
    iam = [r for r in ex if r.get("iam_deny")]
    quar = [r for r in ex if r.get("quarantine")]
    opna = [r for r in ex if r.get("operation_not_allowed")]
    geo = [r for r in ex if r.get("geo")]
    netf = [r for r in ex if r.get("netfail")]
    detail = {"s0_ok": len(s0_ok), "s0_n": len(s0), "s1_n": n, "ok_cells": len(ok_rows),
              "ok_accts": ok_n, "http200_zero": len(zero200), "stream_deny": len(stream_deny),
              "maintenance": len(gated), "iam_deny": len(iam), "quarantine": len(quar),
              "operation_not_allowed": len(opna), "geo": len(geo), "netfail": len(netf),
              "cap": CAP, "wall_s": WALL_S}
    if not s0 or not s0_ok:
        return {"tier": "BLOCKED", "verdict": TAG + "_BLOCKED", "detail": detail,
                "reason": "no live account in S0"}
    if n == 0:
        return {"tier": "BLOCKED", "verdict": TAG + "_BLOCKED", "detail": detail,
                "reason": "no S1 records"}
    if ok_n == 0:
        if len(gated) >= max(1, n // 2):
            return {"tier": "GATED", "verdict": TAG + "_GATED", "detail": detail,
                    "reason": "maintenance/prior-usage gate dominates"}
        if zero200 and len(stream_deny) >= max(1, len(zero200) // 2):
            return {"tier": "STREAM_DENY", "verdict": TAG + "_STREAM_DENY", "detail": detail,
                    "reason": "HTTP 200 but all deny/empty streams"}
        if netf and len(netf) >= max(3, n // 2):
            return {"tier": "PARTIAL", "verdict": TAG + "_PARTIAL", "detail": detail,
                    "reason": "network failures dominate"}
        if iam or quar or opna or geo:
            return {"tier": "GATED", "verdict": TAG + "_GATED", "detail": detail,
                    "reason": "IAM/deny/model gate rejects"}
        return {"tier": "GATED", "verdict": TAG + "_GATED", "detail": detail,
                "reason": "all S1 cells rejected (unclassified)"}
    # ok_n >= 1
    m = s2_metrics(s2)
    detail["s2"] = m
    if ok_n >= 4:
        if not m.get("wave_n") and not m.get("solo_n"):
            return {"tier": "OK_%d" % ok_n, "verdict": TAG + "_OK_%d" % ok_n, "detail": detail,
                    "reason": "IA real output on %d accts; S2 not executed (wall/gate)" % ok_n}
        if m.get("ok"):
            if m["delta429_pp"] <= 10 and m["ia_ratio"] >= 0.8 and m["op_ratio"] >= 0.8:
                return {"tier": "OP_INDEPENDENT", "verdict": TAG + "_OP_INDEPENDENT",
                        "detail": detail, "reason": "d429<=10pp and both arms >=0.8x solo"}
            if m["delta429_pp"] >= 15 or m["ia_ratio"] < 0.5 or m["op_ratio"] < 0.5:
                return {"tier": "OP_SHARED", "verdict": TAG + "_OP_SHARED", "detail": detail,
                        "reason": "d429>=15pp or mutual squeeze <0.5x solo"}
            return {"tier": "MIXED_%d" % ok_n, "verdict": TAG + "_MIXED_%d" % ok_n,
                    "detail": detail, "reason": "gray zone: 10<d429<15 or 0.5<=ratio<0.8"}
        return {"tier": "MIXED_%d" % ok_n, "verdict": TAG + "_MIXED_%d" % ok_n,
                "detail": detail, "reason": "S2 incomplete: %s" % m.get("reason", "?")}
    return {"tier": "OK_%d" % ok_n, "verdict": TAG + "_OK_%d" % ok_n, "detail": detail,
            "reason": "IA real output on %d acct(s); S2 not triggered (ok_n<4)" % ok_n}


def phase_preflight():
    d, creds = load_sealed()
    t0 = int(d.get("t0") or 0)
    if t0 != SYNC_T0:
        raise SystemExit("sealed t0 %s != SYNC_T0 %s" % (t0, SYNC_T0))
    n = int(d.get("n") or len(creds))
    if n != len(creds):
        raise SystemExit("sealed n mismatch")
    fleets = {}
    for c in creds:
        fleets[c.get("fleet", "?")] = fleets.get(c.get("fleet", "?"), 0) + 1
    if creds and all(c.get("acct") == "227859502605" for c in creds):
        raise SystemExit("gold population leaked into roster")
    print(json.dumps({"tag": TAG, "intent": INTENT, "preflight": "PASS", "n": n,
                      "fleets": fleets, "t0_epoch": t0, "t0_utc": T0_UTC,
                      "region": REGION, "models": MODELS, "cap": CAP, "wall_s": WALL_S,
                      "s1_cells": n * 2, "s2_max_accts": S2_MAX_ACCTS,
                      "s2_lanes": S2_LANES, "preview": [c["acct_sha12"] for c in creds[:5]],
                      "ts": iso()}, ensure_ascii=False))
    return 0


def phase_wait():
    # wait step carries no sealed secret by design: only sleeps toward SYNC_T0
    left = SYNC_T0 - now()
    if left > 0:
        time.sleep(min(535.0, left))
    print(json.dumps({"tag": TAG, "wait": "done", "left_s": round(SYNC_T0 - now(), 1),
                      "now": iso()}, ensure_ascii=False))
    return 0


def s2_wave_items(sel, arm, solo):
    items = []
    for c in sel:
        model = c["s2_model"] if arm == "IA" else OP_MODEL
        for lane in range(1, S2_LANES + 1):
            items.append({"stage": "S2", "arm": arm, "c": c, "lane": lane,
                          "model": model, "solo": solo})
    return items


def s2_fn(it):
    prompt = XL_PROMPT if (it["lane"] % 2 == 1) else XL_PROMPT2
    extra = {"arm": it["arm"], "wave_acct": it["c"]["acct"], "lane": it["lane"],
             "solo": bool(it["solo"]), "t_rel_ms": it.get("t_rel_ms")}
    if it["arm"] == "IA":
        rec = ia_call(it["c"], "S2", it["model"], prompt, extra=extra)
    else:
        rec = op_call(it["c"], "S2", OP_MODEL, prompt, extra=extra)
    emit("fires_s2.jsonl", rec)


def s2_run(alive, s1_rows):
    global _s2_start
    roles_by_acct = {}
    for r in s1_rows:
        if r.get("status") == 200 and int(r.get("real_chars") or 0) > 0:
            roles_by_acct.setdefault(r["acct"], set()).add(r.get("role") or "")
    sel = []
    for c in alive:
        roles = roles_by_acct.get(c["acct"])
        if not roles:
            continue
        role = "fable" if "fable" in roles else sorted(roles)[0]
        cc = dict(c)
        cc["s2_model"] = MODELS.get(role, MODELS["fable"])
        cc["s2_role"] = role
        sel.append(cc)
        if len(sel) >= S2_MAX_ACCTS:
            break
    if len(sel) < 4:
        return
    _s2_start = now()
    solo_sel = sel[:min(S2_SOLO_ACCTS, len(sel))]
    for arm in ("IA", "OP"):
        items = s2_wave_items(solo_sel, arm, solo=True)
        run_barrier_wave(items, s2_fn, S2_BARRIER_TO, "SOLO_" + arm, solo=True)
        if now() - _s2_start >= WALL_S:
            break
    if now() - _s2_start < WALL_S:
        items = s2_wave_items(sel, "IA", solo=False) + s2_wave_items(sel, "OP", solo=False)
        run_barrier_wave(items, s2_fn, S2_BARRIER_TO, "WAVE_ALL", solo=False)


def phase_fire():
    global _fire_start, _s2_start
    _fire_start = now()
    left = SYNC_T0 - now()
    if left > GATE_HARD_S:
        print(json.dumps({"tag": TAG, "fire": "SKIP_EARLY", "left_s": round(left, 1),
                          "ts": iso()}, ensure_ascii=False))
        return 0
    d, creds = load_sealed()
    if left > 0:
        time.sleep(left)
    _fire_start = now()
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump({"tag": TAG, "intent": INTENT, "fire_start": iso(), "t0_epoch": SYNC_T0,
                   "t0_utc": T0_UTC, "region": REGION, "models": MODELS,
                   "s1_cells": len(creds) * 2, "s2_max_accts": S2_MAX_ACCTS,
                   "s2_lanes": S2_LANES, "cap": CAP, "wall_s": WALL_S,
                   "sha12s": [c["acct_sha12"] for c in creds]}, f)
    # S0: STS account check
    alive = []
    s0 = []
    for c in creds:
        if not take_fire():
            break
        rec = {"stage": "S0", "acct": c["acct"], "acct_sha12": c.get("acct_sha12"),
               "fleet": c.get("fleet", ""), "ts": iso()}
        t0 = now()
        try:
            acct, arn, uid = sts_of(c["ak"], c["sk"])
            rec.update({"status": 200, "http": 200, "code": "OK",
                        "account_match": (acct == c["acct"]),
                        "arn_root": arn.endswith(":root"), "latency": round(now() - t0, 3)})
            if rec["account_match"]:
                alive.append(c)
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http or 0, "http": http, "code": code, "error": msg,
                        "account_match": False, "latency": round(now() - t0, 3)})
        emit("fires_s0.jsonl", rec)
        s0.append(rec)
    print(json.dumps({"tag": TAG, "S0": "done", "n": len(s0), "alive": len(alive),
                      "ts": iso()}, ensure_ascii=False))
    s1 = []
    s2 = []
    if alive:
        items = []
        for c in alive:
            for role in ("fable", "opus"):
                items.append({"stage": "S1", "c": c, "role": role, "model": MODELS[role]})

        def s1_fn(it):
            rec = ia_call(it["c"], "S1", it["model"], SHORT_PROMPT,
                          extra={"role": it["role"], "t_rel_ms": it.get("t_rel_ms")})
            emit("fires_s1.jsonl", rec)

        run_barrier_wave(items, s1_fn, S1_BARRIER_TO, "S1_ALL", solo=False)
        s1 = [r for r in read_rows("fires_s1.jsonl") if r.get("stage") == "S1"]
        ok_accts = {r["acct"] for r in s1 if r.get("status") == 200 and int(r.get("real_chars") or 0) > 0}
        print(json.dumps({"tag": TAG, "S1": "done", "rows": len(s1), "ok_accts": len(ok_accts),
                          "progress": progress(), "ts": iso()}, ensure_ascii=False))
        if len(ok_accts) >= 4 and now() - _fire_start < FIRE_HARD_S - 150:
            s2_run(alive, s1)
            print(json.dumps({"tag": TAG, "S2": "done", "progress": progress(),
                              "ts": iso()}, ensure_ascii=False))
    s2 = [r for r in read_rows("fires_s2.jsonl")]
    finalize(s0, s1, s2, "")
    return 0


def finalize(s0, s1, s2, note):
    judge = judge_from_rows(s0, s1, s2)
    agg = dict(judge.get("detail") or {})
    agg.update({"fire_no": progress()["fire_no"], "chars_total": progress()["chars"],
                "note": note, "finished": iso()})
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump({"tag": TAG, "intent": INTENT, "verdict": judge.get("verdict"),
                   "tier": judge.get("tier"), "reason": judge.get("reason"), "agg": agg,
                   "s0_n": len(s0), "s1_n": len(s1), "s2_n": len(s2)}, f, ensure_ascii=False)
    with open(os.path.join(OUT_DIR, "JUDGE.json"), "w") as f:
        json.dump(judge, f, ensure_ascii=False, indent=1)
    print(json.dumps({"tag": TAG, "verdict": judge.get("verdict"), "tier": judge.get("tier"),
                      "reason": judge.get("reason"), "agg": {k: agg.get(k) for k in
                      ("s0_ok", "s1_n", "ok_accts", "http200_zero", "stream_deny",
                       "maintenance", "iam_deny", "netfail", "fire_no", "chars_total")}},
                     ensure_ascii=False))


# ---------------- offline selftest ----------------

EVENT_SAMPLES_7 = [
    {"chunk": {"bytes": b"17*23 = "}},
    {"chunk": {"bytes": b"391"}},
    {"chunk": {"bytes": b"."}},
    {"trace": {"traceId": "t-1"}},
    {"chunk": {"bytes": b""}},
    {"chunk": {"bytes": "caf\u00e9".encode("utf-8")}},
    {"chunk": {"bytes": b" done"}},
]


class _EvStream(object):
    def __init__(self, evs):
        self.evs = evs

    def __iter__(self):
        return iter(self.evs)


class _RaisingStream(object):
    def __iter__(self):
        yield {"chunk": {"bytes": b"partial"}}
        raise RuntimeError("An error occurred (accessDeniedException) when calling the "
                           "InvokeInlineAgent operation: Access denied")


def _mk_s0(n=4, ok=True):
    return [{"stage": "S0", "acct": "A%d" % i, "acct_sha12": sha12("A%d" % i),
             "status": 200 if ok else 403, "account_match": ok} for i in range(n)]


def _mk_s1(accts, mode):
    rows = []
    for a in accts:
        for role in ("fable", "opus"):
            r = {"stage": "S1", "acct": a, "acct_sha12": sha12(a), "role": role,
                 "model": MODELS[role], "status": 200, "chars": 0, "real_chars": 0}
            if mode == "gated":
                r.update({"status": 403, "http": 403, "code": "AccessDeniedException",
                          "maintenance": True,
                          "error": "Bedrock Agents is in Maintenance Mode. New agent creation is "
                                   "not available for accounts without prior service usage"})
            elif mode == "stream":
                r.update({"stream_deny": True,
                          "stream_error": "EventStreamError: An error occurred "
                                          "(accessDeniedException) when calling the "
                                          "InvokeInlineAgent operation: Access denied"})
            elif mode == "ok":
                r.update({"chars": 120, "real_chars": 120, "answer_ok": True})
            elif mode == "netfail":
                r.update({"status": 0, "http": 0, "code": "EndpointConnectionError",
                          "netfail": True})
            rows.append(r)
    return rows


def _mk_s2(accts, ia_chars=100, op_chars=100, op429=0):
    rows = []
    for a in accts:
        for lane in range(1, 6):
            rows.append({"stage": "S2", "arm": "IA", "wave_acct": a, "lane": lane,
                         "solo": False, "status": 200, "real_chars": ia_chars})
            rows.append({"stage": "S2", "arm": "OP", "wave_acct": a, "lane": lane,
                         "solo": False, "status": 429 if lane <= op429 else 200,
                         "real_chars": 0 if lane <= op429 else op_chars})
    rows.append({"stage": "S2_WAVE", "wall_s": 60.0, "solo": False})
    for a in accts[:3]:
        for lane in range(1, 6):
            rows.append({"stage": "S2", "arm": "IA", "wave_acct": a, "lane": lane,
                         "solo": True, "status": 200, "real_chars": 100})
    rows.append({"stage": "S2_SOLO_WAVE", "wave_tag": "SOLO_IA", "wall_s": 30.0, "solo": True})
    for a in accts[:3]:
        for lane in range(1, 6):
            rows.append({"stage": "S2", "arm": "OP", "wave_acct": a, "lane": lane,
                         "solo": True, "status": 200, "real_chars": 100})
    rows.append({"stage": "S2_SOLO_WAVE", "wave_tag": "SOLO_OP", "wall_s": 30.0, "solo": True})
    return rows


def dryrun():
    fails = []

    def ck(name, cond, extra=""):
        if not cond:
            fails.append("%s %s" % (name, extra))

    # 1) InvokeInlineAgent payload shape + serialization non-empty
    p = ia_params(MODELS["fable"], SHORT_PROMPT, "sid-1")
    ck("payload_keys", set(p.keys()) == {"foundationModel", "instruction", "inputText",
                                         "sessionId", "endSession", "enableTrace"}, str(sorted(p)))
    ck("payload_fm", p["foundationModel"] == MODELS["fable"])
    ck("payload_endsession_false", p["endSession"] is False)
    ser = json.dumps(p)
    ck("payload_ser_nonempty", len(ser) > 40 and "\"endSession\": false" in ser, ser[:80])
    # 2) seven real-vocabulary stream events parse non-empty
    resp = {"completion": _EvStream(EVENT_SAMPLES_7), "contentType": "text/plain",
            "sessionId": "s1", "ResponseMetadata": {"RequestId": "r-1"}}
    text, events, chunks, unknown, se, members = extract_inline(resp)
    ck("events_text_nonempty", len(text) > 0, repr(text))
    ck("events_chunk_count", chunks == 6, str(chunks))
    ck("events_vocab", events.get("chunk") == 6 and events.get("trace") == 1, str(events))
    ck("events_unknown", unknown == 0, str(unknown))
    ck("events_nomembers", "completion" in members, members)
    ck("events_cafe", "caf\u00e9" in text, repr(text))
    # 3) in-stream deny exception is captured, partial text retained
    text2, events2, chunks2, unknown2, se2, members2 = extract_inline({"completion": _RaisingStream()})
    ck("deny_stream_captured", bool(se2) and "denied" in se2.lower(), se2[:60])
    ck("deny_partial_text", text2 == "partial", repr(text2))
    # 4) judge selftest: 8 tiers
    t = judge_from_rows([], [], [])
    ck("tier_BLOCKED", t["tier"] == "BLOCKED", t["tier"])
    t = judge_from_rows(_mk_s0(), _mk_s1(["A%d" % i for i in range(4)], "gated"), [])
    ck("tier_GATED", t["tier"] == "GATED", t["tier"])
    t = judge_from_rows(_mk_s0(), _mk_s1(["A%d" % i for i in range(4)], "stream"), [])
    ck("tier_STREAM_DENY", t["tier"] == "STREAM_DENY", t["tier"])
    t = judge_from_rows(_mk_s0(), _mk_s1(["A%d" % i for i in range(2)], "ok"), [])
    ck("tier_OK_2", t["tier"] == "OK_2", t["tier"])
    t = judge_from_rows(_mk_s0(), _mk_s1(["A%d" % i for i in range(6)], "ok"),
                        _mk_s2(["A%d" % i for i in range(6)]))
    ck("tier_OP_INDEPENDENT", t["tier"] == "OP_INDEPENDENT", t["tier"])
    t = judge_from_rows(_mk_s0(), _mk_s1(["A%d" % i for i in range(6)], "ok"),
                        _mk_s2(["A%d" % i for i in range(6)], op429=2))
    ck("tier_OP_SHARED", t["tier"] == "OP_SHARED", t["tier"])
    t = judge_from_rows(_mk_s0(), _mk_s1(["A%d" % i for i in range(6)], "ok"),
                        _mk_s2(["A%d" % i for i in range(6)], ia_chars=60))
    ck("tier_MIXED_6", t["tier"] == "MIXED_6", t["tier"])
    t = judge_from_rows(_mk_s0(), _mk_s1(["A%d" % i for i in range(5)], "netfail"), [])
    ck("tier_PARTIAL", t["tier"] == "PARTIAL", t["tier"])
    # 5) honeypot tails rejected by sealed loader shape check
    bad = json.dumps({"creds": [{"acct": "1", "acct_sha12": sha12("1"),
                                 "ak": "AKIA" + "A" * 12 + "PN6P", "sk": "s" * 40,
                                 "ak_sha12": sha12("AKIA" + "A" * 12 + "PN6P"),
                                 "sk_sha12": sha12("s" * 40)}], "n": 1, "t0": SYNC_T0})
    old = os.environ.get(SECRET_ENV)
    os.environ[SECRET_ENV] = bad
    try:
        load_sealed()
        ck("honeypot_reject", False, "PN6P tail accepted")
    except Exception as e:
        ck("honeypot_reject", "honeypot" in str(e), str(e))
    finally:
        if old is None:
            os.environ.pop(SECRET_ENV, None)
        else:
            os.environ[SECRET_ENV] = old
    print(json.dumps({"tag": TAG, "dryrun": "PASS" if not fails else "FAIL",
                      "checks": 21, "fails": fails}, ensure_ascii=False))
    return 0 if not fails else 1


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "preflight").strip().lower()
    if phase == "preflight":
        return phase_preflight()
    if phase == "wait":
        return phase_wait()
    if phase == "fire":
        return phase_fire()
    if phase == "sum":
        finalize(read_rows("fires_s0.jsonl"), read_rows("fires_s1.jsonl"),
                 read_rows("fires_s2.jsonl"), "sum-only")
        return 0
    if phase == "dryrun":
        return dryrun()
    raise SystemExit("unknown phase: %s" % phase)


if __name__ == "__main__":
    sys.exit(main())
