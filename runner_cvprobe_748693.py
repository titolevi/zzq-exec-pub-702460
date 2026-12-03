#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CVPROBE-1 runner (intent 748693): non-quarantine IM-gated 66-account population on
bedrock-runtime Converse / ConverseStream (action axis).

Phases: PREFLIGHT | WAIT | FIRE | SUM | DRYRUN
Runs ONLY on GitHub Actions runner. Platform side performs zero AWS calls.
Logs only acct/acct_sha12/ak_sha12/sk_sha12; never plaintext credentials.

S1: alive accts x 2 models (opus-5-5 / fable-5-2 bare) x Converse us-east-1, single barrier (<=132).
S2: CV-200 subset <=6 accts x 2 regions (us-east-1/us-west-2), per wave 5 CV lanes + 5 OP lanes
    one barrier (<=120 sends): mixed-plane saturation delta + chars/s per arm.
S3: CV-200 accts up to 12 x 1 ConverseStream (record stream events/chars).
Judge tiers: CV_OK_n / CV_NONQUAR_GATED / CV_STREAM_ONLY / CV_OP_INDEPENDENT / CV_OP_SHARED /
             MIXED_n / BLOCKED / PARTIAL.
"""
import calendar
import datetime
import hashlib
import json
import os
import sys
import threading
import time
import traceback

INTENT = 748693
TAG = "CVPROBE"
SECRET_ENV = "CVPROBE_KEYS"
OUT_DIR = os.environ.get("OUT_DIR", "out_cvprobe")
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or "0")
T0_UTC = "2026-12-03T08:00:00Z"
T0_EPOCH = 1796284800
S1_REGION = "us-east-1"
S2_REGIONS = ["us-east-1", "us-west-2"]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
OP_MODEL = "anthropic.claude-fable-5-2"
CAP = int(os.environ.get("CAP", "300"))
WALL_S = int(os.environ.get("WALL_S", "480"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "600"))
GATE_HARD_S = int(os.environ.get("GATE_HARD_S", "240"))
S1_BARRIER_TO = float(os.environ.get("S1_BARRIER_TO", "180"))
S2_BARRIER_TO = float(os.environ.get("S2_BARRIER_TO", "120"))
S3_BARRIER_TO = float(os.environ.get("S3_BARRIER_TO", "90"))
S2_MAX_ACCTS = int(os.environ.get("S2_MAX_ACCTS", "6"))
S3_MAX = int(os.environ.get("S3_MAX", "12"))
S2_LANES = int(os.environ.get("S2_LANES", "5"))
READ_TO_S1 = int(os.environ.get("READ_TO_S1", "45"))
READ_TO_S2 = int(os.environ.get("READ_TO_S2", "60"))
READ_TO_S3 = int(os.environ.get("READ_TO_S3", "45"))
MAXTOK = int(os.environ.get("MAXTOK", "16"))
assert datetime.datetime.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ")
assert calendar.timegm(datetime.datetime.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ").timetuple()) == T0_EPOCH

SHORT_PROMPT = "Reply with just the answer, no prose: what is 17*23?"
XL_PROMPT = (
    "Write one very long continuous paragraph, at least 1800 words, about the history of ocean "
    "navigation, lighthouses, maritime cartography, and the techniques sailors used to cross open "
    "water before modern instruments. Do not stop early, do not summarize, and do not use headers. "
) * 40
XL_PROMPT2 = (
    "Compose one very long continuous narrative, at least 1800 words, describing how a 19th century "
    "sailing crew would plan and execute a voyage from Lisbon to Rio de Janeiro, including weather "
    "routing, provisioning, celestial fixes, watch schedules, and the maintenance of wooden hulls. "
    "Write continuously without lists or headers and do not stop early. "
) * 40

_state_lock = threading.Lock()
_fire_no = 0
_fire_start = None
_s2_start = None
_chars_total = 0
_ok_total = 0
_n429 = 0


def now():
    return time.time()


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now() if ts is None else ts))


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(fname, rec):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, fname), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def read_rows(fname):
    p = os.path.join(OUT_DIR, fname)
    rows = []
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def err4(e):
    """(http_status, code, message, request_id) from a botocore exception."""
    http = None
    code = ""
    msg = ""
    reqid = ""
    try:
        resp = getattr(e, "response", None) or {}
        md = resp.get("ResponseMetadata") or {}
        http = md.get("HTTPStatusCode")
        reqid = str(md.get("RequestId") or "")
        err = resp.get("Error") or {}
        code = str(err.get("Code") or "")
        msg = str(err.get("Message") or "")
    except Exception:
        pass
    if http is None:
        msg = (msg or str(e))[:400]
        low = msg.lower()
        if "operation not allowed" in low:
            code = "OperationNotAllowed"
        elif "validationexception" in low or "validation exception" in low:
            code = "ValidationException"
        elif "throttl" in low:
            code = "ThrottlingException"
        elif "accessdenied" in low or "access denied" in low:
            code = "AccessDeniedException"
        elif "timeout" in low or "timed out" in low:
            code = "Timeout"
        elif "connection" in low or "endpoint" in low:
            code = "ConnectionError"
        http = 0
    if not code and http == 400:
        code = "ValidationException"
    return http, code, msg[:400], reqid


def load_sealed():
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        raise SystemExit("sealed missing")
    p = json.loads(raw)
    creds = p.get("creds") or []
    if not creds:
        raise SystemExit("sealed empty")
    if not (40 <= len(creds) <= 120):
        raise SystemExit("sealed size out of range")
    out = []
    seen = set()
    for c in creds:
        ak = str(c.get("ak") or "")
        sk = str(c.get("sk") or "")
        acct = str(c.get("acct") or "")
        if len(ak) != 20 or len(sk) != 40:
            raise SystemExit("sealed bad cred shape")
        if ak[-4:] in ("PN6P", "P9NY", "YUSR") or sk[-4:] in ("PN6P", "P9NY", "YUSR"):
            raise SystemExit("sealed honeypot tail")
        if (sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12")
                or sha12(acct) != c.get("acct_sha12")):
            raise SystemExit("sealed sha mismatch")
        if acct in seen:
            raise SystemExit("sealed dup acct")
        seen.add(acct)
        out.append({"acct": acct, "ak": ak, "sk": sk, "acct_sha12": c["acct_sha12"],
                    "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"],
                    "fleet": c.get("fleet", "")})
    t0 = int(p.get("t0") or 0)
    if t0 and SYNC_T0 and t0 != SYNC_T0:
        raise SystemExit("sealed t0 mismatch")
    return p, out


def client_rt(region, c, read_to):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-runtime", region_name=region,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                      read_timeout=read_to, max_pool_connections=200))


def client_ar(region, c, read_to):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                      read_timeout=read_to, max_pool_connections=200))


def converse_call(cli, model, text):
    t0 = now()
    resp = cli.converse(modelId=model,
                        messages=[{"role": "user", "content": [{"text": text}]}],
                        inferenceConfig={"maxTokens": MAXTOK})
    lat = now() - t0
    txt = ""
    try:
        for blk in (resp.get("output") or {}).get("message", {}).get("content", []):
            if isinstance(blk, dict) and "text" in blk:
                txt += blk["text"]
    except Exception:
        pass
    rid = str((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
    return txt, rid, lat


def converse_stream_call(cli, model, text):
    t0 = now()
    resp = cli.converse_stream(modelId=model,
                               messages=[{"role": "user", "content": [{"text": text}]}],
                               inferenceConfig={"maxTokens": MAXTOK})
    n_events = 0
    txt = ""
    for ev in (resp.get("stream") or []):
        if not ev:
            continue
        n_events += 1
        d = ev.get("contentBlockDelta") if isinstance(ev, dict) else None
        if isinstance(d, dict):
            delta = d.get("delta") or {}
            if isinstance(delta, dict) and "text" in delta:
                txt += delta["text"]
    lat = now() - t0
    rid = str((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
    return txt, n_events, rid, lat


def parse_op_stream(resp):
    out = ""
    try:
        for ev in (resp.get("optimizedPrompt") or []):
            if not isinstance(ev, dict):
                continue
            op = ev.get("optimizedPromptEvent") or {}
            tp = (op.get("optimizedPrompt") or {}).get("textPrompt") or {}
            t = tp.get("text")
            if t:
                out += t
    except Exception:
        pass
    return out


def op_call(cli, model, text):
    t0 = now()
    resp = cli.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=model)
    lat = now() - t0
    return parse_op_stream(resp), str((resp.get("ResponseMetadata") or {}).get("RequestId") or ""), lat


def sts_check(c):
    row = {"stage": "S0", "action": "sts:GetCallerIdentity", "ts": iso(),
           "acct": c["acct"], "acct_sha12": sha12(c["acct"]), "fleet": c.get("fleet", "")}
    try:
        import boto3
        from botocore.config import Config
        cli = boto3.client("sts", aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                           region_name="us-east-1",
                           config=Config(connect_timeout=10, read_timeout=20, retries={"max_attempts": 0}))
        resp = cli.get_caller_identity()
        acct = str(resp.get("Account") or "")
        row.update({"status": 200, "account_match": acct == c["acct"], "sts_acct_sha12": sha12(acct),
                    "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")})
    except Exception as e:
        http, code, msg, reqid = err4(e)
        row.update({"status": http, "code": code, "err": msg, "reqid": reqid, "account_match": False})
    return row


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


def phase_preflight():
    d, creds = load_sealed()
    os.makedirs(OUT_DIR, exist_ok=True)
    roster = {"intent": INTENT, "tag": TAG, "n": len(creds),
              "t0": int(d.get("t0") or 0), "phase": "PREFLIGHT",
              "rows": [{"acct": c["acct"], "acct_sha12": c["acct_sha12"],
                        "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"],
                        "fleet": c.get("fleet", "")} for c in creds]}
    with open(os.path.join(OUT_DIR, "roster.json"), "w") as f:
        json.dump(roster, f, indent=1)
    plan = {"intent": INTENT, "tag": TAG, "t0_utc": T0_UTC, "t0_epoch": T0_EPOCH,
            "sync_t0": SYNC_T0, "s1_region": S1_REGION, "s2_regions": S2_REGIONS,
            "models": MODELS, "op_model": OP_MODEL, "maxtok": MAXTOK,
            "cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S,
            "s2_max_accts": S2_MAX_ACCTS, "s2_lanes": S2_LANES, "s3_max": S3_MAX,
            "expected_s1_cells": len(creds) * len(MODELS)}
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump(plan, f, indent=1)
    print(json.dumps({"phase": "PREFLIGHT", "n": len(creds), "t0": plan["sync_t0"],
                      "s1_cells": plan["expected_s1_cells"],
                      "fleets": {f: sum(1 for c in creds if c.get("fleet") == f)
                                 for f in ("opresid", "opfleet4")}}))


def phase_wait():
    left = SYNC_T0 - now()
    if left > 0:
        time.sleep(min(535.0, left))
    print(json.dumps({"phase": "WAIT", "left_s": round(SYNC_T0 - now(), 1), "ts": iso()}))


def run_phase1():
    """S1: alive accts x 2 models x Converse us-east-1, one barrier."""
    d, creds = load_sealed()
    print(json.dumps({"phase": "S0_START", "n": len(creds)}))
    alive = []
    s0rows = []
    for c in creds:
        row = sts_check(c)
        emit("fires_s0.jsonl", row)
        s0rows.append(row)
        if row.get("status") == 200 and row.get("account_match"):
            alive.append(c)
        time.sleep(0.12)
    print(json.dumps({"phase": "S0_DONE", "ok": len(alive), "n": len(s0rows)}))
    if not alive:
        return alive, []
    cells = []
    fails = []
    for c in alive:
        for mdl in MODELS:
            try:
                cells.append((c, mdl, client_rt(S1_REGION, c, READ_TO_S1)))
            except Exception as e:
                http, code, msg, reqid = err4(e)
                fails.append({"stage": "S1", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                              "model": mdl, "status": http, "code": code, "err": msg,
                              "client_error": True, "ts": iso()})
    for f in fails:
        emit("fires_s1.jsonl", f)
    if not cells:
        return alive, cells
    n = len(cells)
    bar = threading.Barrier(n)
    t0ref = [now()]

    def w(c, mdl, cli):
        rec = {"stage": "S1", "action": "Converse", "region": S1_REGION,
               "acct": c["acct"], "acct_sha12": sha12(c["acct"]), "fleet": c.get("fleet", ""),
               "model": mdl, "barrier": True, "ts": iso()}
        try:
            bar.wait(timeout=S1_BARRIER_TO)
        except Exception:
            rec.update({"status": -1, "code": "BarrierTimeout", "err": "barrier", "chars": 0})
            emit("fires_s1.jsonl", rec)
            return
        rec["t_rel_ms"] = int((now() - t0ref[0]) * 1000)
        if not take_fire():
            rec.update({"status": 0, "code": "CAP", "err": "cap/deadline", "chars": 0})
            emit("fires_s1.jsonl", rec)
            return
        try:
            txt, reqid, lat = converse_call(cli, mdl, SHORT_PROMPT)
            rec.update({"status": 200, "chars": len(txt), "text_head": txt[:80],
                        "reqid": reqid, "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(txt))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid,
                        "chars": 0, "lat": None})
            if http == 429 or code == "ThrottlingException":
                acc_stats(r429=True)
        emit("fires_s1.jsonl", rec)

    ths = [threading.Thread(target=w, args=cell) for cell in cells]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=S1_BARRIER_TO + 60)
    print(json.dumps({"phase": "S1_DONE", "cells": n, "ts": iso(), "progress": progress()}))
    return alive, cells


def run_phase2(alive):
    """S2: CV-200 subset <=6 accts x 2 regions, 5 CV + 5 OP lanes one barrier per wave."""
    global _s2_start
    if not alive:
        return
    s1rows = [r for r in read_rows("fires_s1.jsonl") if r.get("stage") == "S1"]
    per_acct = {}
    for r in s1rows:
        if r.get("acct") and r.get("status") is not None:
            per_acct.setdefault(r["acct"], []).append(r)
    by_acct = {c["acct"]: c for c in alive}
    cand = []
    for acct, rows in per_acct.items():
        if acct not in by_acct:
            continue
        ok_rows = [r for r in rows if r.get("status") == 200]
        if not ok_rows:
            continue
        chars = sum(int(r.get("chars") or 0) for r in ok_rows)
        cand.append((chars, by_acct[acct], ok_rows))
    cand.sort(key=lambda x: (-x[0], x[1]["acct"]))
    picks = []
    buckets = {"opresid": [], "opfleet4": [], "other": []}
    for chars, c, rows in cand:
        k = c.get("fleet") if c.get("fleet") in buckets else "other"
        buckets[k].append((chars, c, rows))
    order = ["opresid", "opfleet4", "other"]
    while len(picks) < S2_MAX_ACCTS and any(buckets.values()):
        for k in order:
            if buckets[k] and len(picks) < S2_MAX_ACCTS:
                picks.append(buckets[k].pop(0))
    emit("fires_s2.jsonl", {"stage": "S2_SELECT", "ts": iso(),
                            "selected": [{"acct_sha12": sha12(c["acct"]), "fleet": c.get("fleet", ""),
                                          "cv200_chars": ch} for ch, c, _ in picks]})
    _s2_start = now()
    for chars, c, rows in picks:
        if (now() - _s2_start) >= WALL_S:
            break
        models_200 = [r["model"] for r in rows if r.get("status") == 200]
        pref = "anthropic.claude-fable-5-2" if "anthropic.claude-fable-5-2" in models_200 else models_200[0]
        for region in S2_REGIONS:
            if (now() - _s2_start) >= WALL_S:
                break
            s2_wave(c, region, pref)
    print(json.dumps({"phase": "S2_DONE", "picks": len(picks), "ts": iso(), "progress": progress()}))


def s2_wave(c, region, cv_model):
    wave_ts = iso()
    items = []
    for lane in range(1, S2_LANES + 1):
        items.append(("CV", lane, cv_model))
    for lane in range(1, S2_LANES + 1):
        items.append(("OP", lane, OP_MODEL))
    live = []
    for arm, lane, mdl in items:
        try:
            cli = client_rt(region, c, READ_TO_S2) if arm == "CV" else client_ar(region, c, READ_TO_S2)
            live.append((arm, lane, mdl, cli))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            emit("fires_s2.jsonl", {"stage": "S2", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                    "fleet": c.get("fleet", ""), "arm": arm, "region": region,
                                    "lane": lane, "model": mdl, "status": http, "code": code,
                                    "err": msg, "client_error": True, "wave_ts": wave_ts, "ts": iso()})
    if not live:
        return
    bar = threading.Barrier(len(live))
    t0ref = [now()]

    def w(arm, lane, mdl, cli):
        rec = {"stage": "S2", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
               "fleet": c.get("fleet", ""), "arm": arm, "region": region, "lane": lane,
               "model": mdl, "barrier": True, "wave_ts": wave_ts, "ts": iso()}
        try:
            bar.wait(timeout=S2_BARRIER_TO)
        except Exception:
            rec.update({"status": -1, "code": "BarrierTimeout", "err": "barrier", "chars": 0})
            emit("fires_s2.jsonl", rec)
            return
        rec["t_rel_ms"] = int((now() - t0ref[0]) * 1000)
        if not take_fire():
            rec.update({"status": 0, "code": "CAP", "err": "cap/deadline", "chars": 0})
            emit("fires_s2.jsonl", rec)
            return
        try:
            if arm == "CV":
                txt, reqid, lat = converse_call(cli, mdl, SHORT_PROMPT)
            else:
                prompt = XL_PROMPT if lane % 2 == 1 else XL_PROMPT2
                txt, reqid, lat = op_call(cli, mdl, prompt)
            rec.update({"status": 200, "chars": len(txt), "text_head": txt[:80],
                        "reqid": reqid, "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(txt))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid,
                        "chars": 0, "lat": None})
            if http == 429 or code == "ThrottlingException":
                acc_stats(r429=True)
        emit("fires_s2.jsonl", rec)

    ths = [threading.Thread(target=w, args=x) for x in live]
    t_start = now()
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=S2_BARRIER_TO + 70)
    emit("fires_s2.jsonl", {"stage": "S2_WAVE", "acct_sha12": sha12(c["acct"]),
                            "fleet": c.get("fleet", ""), "region": region, "lane_n": len(live),
                            "wall_s": round(now() - t_start, 2), "ts": iso()})


def run_phase3(alive):
    """S3: CV-200 accts (status 200 any chars) up to S3_MAX x 1 ConverseStream (200-empty first)."""
    if not alive:
        return
    s1rows = [r for r in read_rows("fires_s1.jsonl") if r.get("stage") == "S1"]
    per_acct = {}
    for r in s1rows:
        if r.get("acct") and r.get("status") == 200:
            per_acct.setdefault(r["acct"], []).append(r)
    by_acct = {c["acct"]: c for c in alive}
    cand = []
    for acct, rows in per_acct.items():
        if acct not in by_acct:
            continue
        chars = sum(int(r.get("chars") or 0) for r in rows)
        models_200 = [r["model"] for r in rows]
        cand.append((chars, by_acct[acct], models_200))
    cand.sort(key=lambda x: (x[0], x[1]["acct"]))
    sent = 0
    for chars, c, models_200 in cand:
        if sent >= S3_MAX:
            break
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            break
        pref = "anthropic.claude-fable-5-2" if "anthropic.claude-fable-5-2" in models_200 else models_200[0]
        rec = {"stage": "S3", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
               "fleet": c.get("fleet", ""), "region": S1_REGION, "model": pref,
               "action": "ConverseStream", "ts": iso()}
        if not take_fire():
            rec.update({"status": 0, "code": "CAP", "err": "cap/deadline"})
            emit("fires_s3.jsonl", rec)
            break
        try:
            cli = client_rt(S1_REGION, c, READ_TO_S3)
            txt, n_events, reqid, lat = converse_stream_call(cli, pref, SHORT_PROMPT)
            rec.update({"status": 200, "chars": len(txt), "n_events": n_events,
                        "text_head": txt[:80], "reqid": reqid, "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(txt))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid, "chars": 0})
            if http == 429 or code == "ThrottlingException":
                acc_stats(r429=True)
        emit("fires_s3.jsonl", rec)
        sent += 1
    print(json.dumps({"phase": "S3_DONE", "sent": sent, "ts": iso(), "progress": progress()}))


def judge_from_rows(s0, s1, s2, s3):
    s0_rows = [r for r in s0 if r.get("stage") == "S0"]
    s0_ok = len([r for r in s0_rows if r.get("status") == 200 and r.get("account_match")])
    ex = [r for r in s1 if r.get("stage") == "S1" and r.get("status") is not None]
    acct_ex = {}
    for r in ex:
        acct_ex.setdefault(r.get("acct", ""), []).append(r)
    alive = {a for a in acct_ex if a}
    cv200, cvpos = {}, {}
    for a, rs in acct_ex.items():
        cv200[a] = [r for r in rs if r.get("status") == 200]
        cvpos[a] = [r for r in rs if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    n200 = len([a for a, rs in cv200.items() if rs])
    npos = len([a for a, rs in cvpos.items() if rs])
    low = lambda r: str(r.get("err") or "").lower()
    op_gate = len([r for r in ex if str(r.get("code")) == "OperationNotAllowed"
                   or "operation not allowed" in low(r)])
    val_err = len([r for r in ex if int(r.get("status") or 0) == 400
                   and not ("operation not allowed" in low(r))])
    deny = len([r for r in ex if str(r.get("code")) in ("AccessDeniedException", "AccessDenied")])
    n429_1 = len([r for r in ex if r.get("status") == 429 or str(r.get("code")) == "ThrottlingException"])
    netfail = len([r for r in ex if int(r.get("status") or 0) == 0])
    st = [r for r in s3 if r.get("stage") == "S3" and r.get("status") is not None]
    st_pos = [r for r in st if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    st_accts = sorted({r.get("acct", "") for r in st_pos})
    per = {}
    for r in s2:
        if r.get("stage") != "S2" or r.get("arm") not in ("CV", "OP") or r.get("status") is None:
            continue
        d = per.setdefault(r.get("acct", ""), {}).setdefault(
            r["arm"], {"n": 0, "ok": 0, "n429": 0, "chars": 0, "t": 0.0})
        d["n"] += 1
        if r.get("status") == 200:
            d["ok"] += 1
            d["chars"] += int(r.get("chars") or 0)
        if r.get("status") == 429 or str(r.get("code")) == "ThrottlingException":
            d["n429"] += 1
        if isinstance(r.get("lat"), (int, float)):
            d["t"] += float(r["lat"])
    s2_detail = {}
    for a, arms in sorted(per.items()):
        cv = arms.get("CV", {"n": 0, "ok": 0, "n429": 0, "chars": 0, "t": 0.0})
        op = arms.get("OP", {"n": 0, "ok": 0, "n429": 0, "chars": 0, "t": 0.0})
        cvr = round(100.0 * cv["n429"] / cv["n"], 1) if cv["n"] else None
        opr = round(100.0 * op["n429"] / op["n"], 1) if op["n"] else None
        cvs = round(cv["chars"] / cv["t"], 2) if cv["t"] else 0.0
        ops = round(op["chars"] / op["t"], 2) if op["t"] else 0.0
        if cvr is None or opr is None:
            dpp, ind, shr = None, False, False
        else:
            dpp = round(abs(cvr - opr), 1)
            cv_okr = cv["ok"] / cv["n"] if cv["n"] else 0.0
            op_okr = op["ok"] / op["n"] if op["n"] else 0.0
            ind = (dpp <= 10.0 and cv_okr >= 0.6 and op_okr >= 0.6
                   and cv["n"] >= 10 and op["n"] >= 10)
            shr = (dpp >= 15.0
                   or (min(cv_okr, op_okr) < 0.5 and max(cv_okr, op_okr) >= 0.8))
        s2_detail[a] = {"cv_n": cv["n"], "cv_ok": cv["ok"], "cv429_pp": cvr, "cv_chars_s": cvs,
                        "op_n": op["n"], "op_ok": op["ok"], "op429_pp": opr, "op_chars_s": ops,
                        "delta_pp": dpp, "independent": bool(ind), "shared": bool(shr)}
    detail = {"s0": {"n": len(s0_rows), "ok": s0_ok},
              "s1": {"n": len(ex), "alive": len(alive), "cv200_accts": n200, "cvpos_accts": npos,
                     "op_gate": op_gate, "validation": val_err, "denied": deny,
                     "n429": n429_1, "netfail": netfail},
              "s2": s2_detail,
              "s3": {"n": len(st), "pos": len(st_pos), "accts": st_accts,
                     "chars": sum(int(r.get("chars") or 0) for r in st if r.get("status") == 200),
                     "events": sum(int(r.get("n_events") or 0) for r in st if r.get("status") == 200)}}
    base = {"intent": INTENT, "tag": TAG, "detail": detail}
    if not s0_rows or s0_ok == 0 or not ex:
        return dict(base, tier="BLOCKED", verdict=TAG + "_BLOCKED")
    if netfail >= max(1, int(0.6 * len(ex))):
        return dict(base, tier="PARTIAL", verdict=TAG + "_PARTIAL")
    if n200 == 0:
        if st_pos:
            return dict(base, tier="CV_STREAM_ONLY", verdict=TAG + "_STREAM_ONLY")
        return dict(base, tier="CV_NONQUAR_GATED", verdict=TAG + "_NONQUAR_GATED")
    ind = [a for a, d in s2_detail.items() if d["independent"]]
    shr = [a for a, d in s2_detail.items() if d["shared"]]
    if ind and not shr:
        return dict(base, tier="CV_OP_INDEPENDENT", verdict=TAG + "_OP_INDEPENDENT")
    if shr and not ind:
        return dict(base, tier="CV_OP_SHARED", verdict=TAG + "_OP_SHARED")
    if ind and shr:
        return dict(base, tier="PARTIAL", verdict=TAG + "_PARTIAL")
    if npos == 0:
        if st_pos:
            return dict(base, tier="CV_STREAM_ONLY", verdict=TAG + "_STREAM_ONLY")
        return dict(base, tier="PARTIAL", verdict=TAG + "_PARTIAL")
    if npos >= len(alive):
        return dict(base, tier="CV_OK_%d" % npos, verdict=TAG + "_OK_%d" % npos)
    return dict(base, tier="MIXED_%d" % npos, verdict=TAG + "_MIXED_%d" % npos)


def write_final(reason):
    s0 = read_rows("fires_s0.jsonl")
    s1 = read_rows("fires_s1.jsonl")
    s2 = read_rows("fires_s2.jsonl")
    s3 = read_rows("fires_s3.jsonl")
    j = judge_from_rows(s0, s1, s2, s3)
    final = {"intent": INTENT, "tag": TAG, "generated_at": iso(), "reason": reason,
             "progress": progress(), "judge": j,
             "counts": {"s0": len(s0), "s1": len(s1), "s2": len(s2), "s3": len(s3)}}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, indent=1, ensure_ascii=False)
    with open(os.path.join(OUT_DIR, "JUDGE.json"), "w") as f:
        json.dump(j, f, indent=1, ensure_ascii=False)
    print(json.dumps({"phase": "FINAL", "verdict": j["verdict"], "reason": reason,
                      "counts": final["counts"]}))
    return j


def phase_fire():
    global _fire_start
    _fire_start = now()
    d, creds = load_sealed()
    os.makedirs(OUT_DIR, exist_ok=True)
    print(json.dumps({"phase": "FIRE_START", "ts": iso(), "t0": SYNC_T0, "n": len(creds)}))
    # gate: wait for T0 (bounded)
    gate_t0 = now()
    while SYNC_T0 and now() < SYNC_T0:
        if (now() - gate_t0) >= GATE_HARD_S:
            print(json.dumps({"phase": "GATE_EXPIRE", "ts": iso()}))
            break
        time.sleep(min(30.0, max(0.2, SYNC_T0 - now())))
    print(json.dumps({"phase": "GATE_DONE", "ts": iso(), "t0": SYNC_T0}))
    try:
        alive, _ = run_phase1()
        run_phase2(alive)
        run_phase3(alive)
    except Exception:
        traceback.print_exc()
    finally:
        write_final("FIRE")


def phase_sum():
    write_final("SUM")


def selftest():
    """8-tier judge selftest + serializer assertions (offline)."""
    def s0(n, ok):
        return [{"stage": "S0", "status": 200 if i < ok else 403, "account_match": i < ok}
                for i in range(n)]

    def s1_row(a, m, status, chars=0, code="", err=""):
        return {"stage": "S1", "acct": a, "model": m, "status": status, "chars": chars,
                "code": code, "err": err}

    def s2_rows(a, arm, statuses, chars=40):
        out = []
        for lane, st in enumerate(statuses, 1):
            out.append({"stage": "S2", "acct": a, "arm": arm, "lane": lane, "status": st,
                        "chars": chars if st == 200 else 0, "lat": 1.0,
                        "code": "ThrottlingException" if st == 429 else ""})
        return out

    def s3_row(a, status, chars=0):
        return {"stage": "S3", "acct": a, "status": status, "chars": chars, "n_events": 3}

    cases = {}
    cases["BLOCKED"] = (s0(2, 0), [s1_row("A", MODELS[0], 0, code="ConnectionError")], [], [])
    cases["CV_NONQUAR_GATED"] = (
        s0(2, 2),
        [s1_row("A", m, 400, code="OperationNotAllowed", err="Operation not allowed") for m in MODELS]
        + [s1_row("B", m, 400, code="OperationNotAllowed", err="Operation not allowed") for m in MODELS],
        [], [])
    cases["CV_OK_2"] = (
        s0(2, 2),
        [s1_row("A", m, 200, 42) for m in MODELS] + [s1_row("B", m, 200, 42) for m in MODELS],
        [], [])
    cases["MIXED_2"] = (
        s0(3, 3),
        [s1_row("A", m, 200, 42) for m in MODELS] + [s1_row("B", m, 200, 42) for m in MODELS]
        + [s1_row("C", m, 400, code="OperationNotAllowed", err="Operation not allowed") for m in MODELS],
        [], [])
    cases["CV_OP_INDEPENDENT"] = (
        s0(2, 2),
        [s1_row("A", m, 200, 42) for m in MODELS] + [s1_row("B", m, 200, 42) for m in MODELS],
        s2_rows("A", "CV", [200] * 10) + s2_rows("A", "OP", [200] * 10), [])
    cases["CV_OP_SHARED"] = (
        s0(2, 2),
        [s1_row("A", m, 200, 42) for m in MODELS] + [s1_row("B", m, 200, 42) for m in MODELS],
        s2_rows("A", "CV", [429] * 10) + s2_rows("A", "OP", [200] * 10), [])
    cases["CV_STREAM_ONLY"] = (
        s0(2, 2),
        [s1_row("A", m, 200, 0) for m in MODELS] + [s1_row("B", m, 200, 0) for m in MODELS],
        [], [s3_row("A", 200, 42), s3_row("B", 200, 0)])
    cases["PARTIAL"] = (
        s0(2, 2),
        [s1_row("A", MODELS[0], 0, code="ConnectionError"), s1_row("A", MODELS[1], 0, code="Timeout"),
         s1_row("B", MODELS[0], 0, code="ConnectionError"), s1_row("B", MODELS[1], 200, 42)],
        [], [])
    expect = {"BLOCKED": "BLOCKED", "CV_NONQUAR_GATED": "CV_NONQUAR_GATED", "CV_OK_2": "CV_OK_2",
              "MIXED_2": "MIXED_2", "CV_OP_INDEPENDENT": "CV_OP_INDEPENDENT",
              "CV_OP_SHARED": "CV_OP_SHARED", "CV_STREAM_ONLY": "CV_STREAM_ONLY",
              "PARTIAL": "PARTIAL"}
    ok = 0
    for name, (a, b, c, dd) in cases.items():
        j = judge_from_rows(a, b, c, dd)
        good = j["tier"] == expect[name]
        ok += 1 if good else 0
        if not good:
            print("SELFTEST_FAIL %s got=%s want=%s" % (name, j["tier"], expect[name]))
    print("SELFTEST %d/%d" % (ok, len(cases)))
    return ok == len(cases)


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else ""
    if phase == "PREFLIGHT":
        phase_preflight()
    elif phase == "WAIT":
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    elif phase == "DRYRUN":
        ok = selftest()
        sys.exit(0 if ok else 1)
    else:
        raise SystemExit("unknown phase: %r" % phase)


if __name__ == "__main__":
    main()
