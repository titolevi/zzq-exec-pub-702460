#!/usr/bin/env python3
"""OPXREGION runner — intent 741416 (region-axis cross-check for the OptimizePrompt free
plane: same key 227859502605 across us-east-1 / us-west-2 / eu-central-1, same-instant
threading.Barrier; DEPLOY arm).

Runs ONLY inside GitHub Actions runner. Zero platform-side AWS.
Stages:
  S0 STS (<=1) — Account MUST be 227859502605 (else gate-fail, zero further calls)
  S1 three-region acceptance probes: us-east-1 / us-west-2 / eu-central-1, 1 OP shot each
     (bare anthropic.claude-opus-5-5; 400 invalid model identifier recorded verbatim)
  S2 T-A 10 lane same-instant OptimizePrompt(opus-5-5) us-east-1
  S3 T-B 10 lane same-instant OptimizePrompt(opus-5-5) us-west-2
  S4 T-C 10 east + 10 west same-instant single threading.Barrier(20) -> per-region 200/429
  S5 only if S4 20/20 200 with real output and cap-left >= 40:
     10 east + 10 west + 10 eu same-instant threading.Barrier(30) -> x3 check
  S6 conditional 2: OptimizePrompt fable-5-2 at us-east-1 and us-west-2 (1 each)
Every AWS call counted against CAP (hard 90). No retries. Logs never contain AK/SK;
only acct_sha12 / stage / region / model verbatim / status / verbatim error / chars.
"""
import hashlib
import json
import os
import threading
import time

TAG = "OPXREGION"
INTENT = 741416
EAST, WEST, EU = "us-east-1", "us-west-2", "eu-central-1"
REGIONS = (EAST, WEST, EU)
ACCT = "227859502605"
CAP = int(os.environ.get("CAP", "90"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = 60
TIER_SPACING = int(os.environ.get("TIER_SPACING", "40"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "480"))
OUT = os.environ.get("OUT_DIR", "out")
BARE = {"opus": "anthropic.claude-opus-5-5", "fable": "anthropic.claude-fable-5-2"}
OP_TEXT = "What is 17*23? Reply with just the number."
OP_TEXT_SHA12 = hashlib.sha256(OP_TEXT.encode()).hexdigest()[:12]
CALLS = [0]
LOCK = threading.Lock()
PLAN = {}


def _sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def loc_guard():
    assert len(OP_TEXT) == 42, len(OP_TEXT)
    assert OP_TEXT_SHA12 == _sha12(OP_TEXT)
    assert CAP == 90, CAP
    assert EAST == "us-east-1" and WEST == "us-west-2" and EU == "eu-central-1"


def outdir():
    os.makedirs(OUT, exist_ok=True)


def iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def log(*a):
    print(*a, flush=True)


def _write(name, rec):
    outdir()
    p = os.path.join(OUT, name)
    with LOCK:
        with open(p, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return p


def read_roster():
    raw = os.environ.get("OPXREGION_KEYS")
    if not raw:
        lp = os.environ.get("OPXREGION_ROSTER_LOCAL")
        if lp and os.path.exists(lp):
            raw = open(lp).read()
    if not raw:
        return []
    d = json.loads(raw)
    return d.get("cands") or []


def _t0():
    v = os.environ.get("SYNC_T0")
    if v:
        try:
            return int(v)
        except Exception:
            pass
    return int(time.time())


def _account_ok(c):
    ak = c.get("ak") or ""
    sk = c.get("sk") or ""
    return (ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40
            and bool(c.get("ak_sha12")) and bool(c.get("sk_sha12")))


def _client(c, svc, region):
    import boto3
    from botocore.config import Config
    cfg = Config(region_name=region, retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=8, read_timeout=120)
    return boto3.client(svc, aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"], config=cfg)


def _cap_try():
    with LOCK:
        if CALLS[0] >= CAP:
            return False
        CALLS[0] += 1
        return True


def _cap_left():
    with LOCK:
        return CAP - CALLS[0]


def _err_of(e):
    code = getattr(e, "response", {}).get("Error", {}) if hasattr(e, "response") else {}
    msg = "ERR %s: %s" % (e.__class__.__name__, str(e)[:220])
    return (code.get("Code") or "?"), msg, getattr(e, "response", {}).get(
        "ResponseMetadata", {}).get("RequestId")


def _http_of(e, ok=None):
    st = getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
    return st if st is not None else ok


def _base(stage, region, event="fire"):
    return {"intent": INTENT, "tag": TAG, "stage": stage, "event": event,
            "ts": iso(), "region": region}


def sts_check(c):
    rec = _base("S0", EAST)
    if not _cap_try():
        rec.update({"http": None, "err": "CAP_EXHAUSTED"})
        _write("fires_sts.jsonl", rec)
        return rec
    t = time.time()
    try:
        cl = _client(c, "sts", EAST)
        r = cl.get_caller_identity()
        rec.update({"http": 200, "acct": r.get("Account"),
                    "arn_tail": (r.get("Arn") or "")[-40:],
                    "lat": round(time.time() - t, 2)})
    except Exception as e:
        code, msg, rid = _err_of(e)
        rec.update({"http": _http_of(e), "err_code": code, "err": msg,
                    "reqid": rid, "lat": round(time.time() - t, 2)})
    _write("fires_sts.jsonl", rec)
    return rec


def _op_parse_stream(stream):
    """Parse OptimizePrompt event stream -> (chars, head, status, err_code, err)."""
    chars, head, code, err = 0, "", None, None
    try:
        it = iter(stream)
    except TypeError:
        return chars, head, 500, "STREAM_NOT_ITERABLE", None
    for ev in it:
        if not isinstance(ev, dict):
            err = "EVENT_NON_DICT %s" % str(ev)[:120]
            code = "UNKNOWN"
            continue
        if "optimizedPromptEvent" in ev:
            inner = ev["optimizedPromptEvent"] or {}
            op = inner.get("optimizedPrompt") or {}
            tp = op.get("textPrompt") or {}
            txt = tp.get("text") or ""
            chars = len(txt)
            head = txt[:80]
        elif "optimizedPrompt" in ev:
            op = ev["optimizedPrompt"] or {}
            tp = op.get("textPrompt") or {}
            txt = tp.get("text") or ""
            chars = len(txt)
            head = txt[:80]
        else:
            k = list(ev.keys())[0] if ev else "UNKNOWN"
            code = k
            err = "%s: %s" % (k, str(ev.get(k))[:200])
    if chars > 0:
        return chars, head, 200, None, None
    low = (str(code) or "").lower()
    if "throttl" in low:
        return 0, "", 429, code, err
    if "accessdenied" in low:
        return 0, "", 403, code, err
    if "validation" in low:
        return 0, "", 400, code, err
    return 0, "", 500, code, err


def fire_op(c, target_model, stage, lane, bar, region, text=None):
    """One OptimizePrompt shot in `region`; waits on the given barrier first."""
    if bar is not None:
        try:
            bar.wait(timeout=90)
        except Exception:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": stage,
                                      "lane": lane, "arm": "op", "api": "optimize_prompt",
                                      "model": target_model, "region": region,
                                      "status": "BARRIER_TIMEOUT", "ts": iso()})
            return
    rec = {"intent": INTENT, "tag": TAG, "stage": stage, "lane": lane, "arm": "op",
           "action": "optimize_prompt", "model": target_model, "region": region,
           "t_epoch": round(time.time(), 3), "ts": iso()}
    if not _cap_try():
        _write("fires_cap.jsonl", dict(rec, status="CAP_SKIP"))
        return
    t = time.time()
    try:
        cl = _client(c, "bedrock-agent-runtime", region)
        r = cl.optimize_prompt(input={"textPrompt": {"text": text or OP_TEXT}},
                               targetModelId=target_model)
        stream = r.get("optimizedPrompt")
        chars, head, status, code, err = _op_parse_stream(stream)
        rec.update({"status": status, "chars": chars, "head": head,
                    "reqid": (r.get("ResponseMetadata", {}) or {}).get("RequestId"),
                    "lat": round(time.time() - t, 2)})
        if code:
            rec.update({"err_code": code, "err": err})
    except Exception as e:
        code, msg, rid = _err_of(e)
        rec.update({"status": _http_of(e), "err_code": code, "err": msg,
                    "reqid": rid, "lat": round(time.time() - t, 2)})
    _write("fires_op.jsonl", rec)


def _barrier(n):
    return threading.Barrier(n, timeout=90)


def _run_threads(fns):
    ths = [threading.Thread(target=fn) for fn in fns]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=180)


def _rows(name):
    p = os.path.join(OUT, name)
    if not os.path.exists(p):
        return []
    out = []
    for line in open(p):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def phase_preflight():
    loc_guard()
    outdir()
    accts = read_roster()
    good = [x for x in accts if _account_ok(x)]
    assert good, "no usable roster"
    acct = good[0]["acct"]
    plan = {"intent": INTENT, "tag": TAG,
            "t0": _t0(), "t0_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(_t0())),
            "freeze_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(_t0() + DEADLINE_OFF)),
            "cap": CAP, "regions": list(REGIONS),
            "op_text_chars": len(OP_TEXT), "op_text_sha12": OP_TEXT_SHA12,
            "target_models": ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"],
            "acct": acct, "n_accounts": len(good),
            "stages": ["S0_sts(acct gate)", "S1 3-region acceptance probes",
                       "T-A 10 lane OP opus-5-5 us-east-1",
                       "T-B 10 lane OP opus-5-5 us-west-2",
                       "T-C 10 east + 10 west threading.Barrier(20)",
                       "S5 conditional 10+10+10 barrier(30) three regions",
                       "S6 conditional OP fable-5-2 east x1 + west x1"],
            "planned_aws": {"sts": 1, "s1": 3, "TA": 10, "TB": 10, "TC": 20,
                            "S5": 30, "S6": 2, "total_max": 76, "slack": 14}}
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    json.dump({"acct": acct, "ak_sha12": good[0]["ak_sha12"],
               "sk_sha12": good[0]["sk_sha12"], "group": good[0].get("group")},
              open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    log("PLAN", json.dumps({k: plan[k] for k in ("acct", "cap", "t0_iso", "freeze_iso",
                                                "op_text_chars", "op_text_sha12",
                                                "n_accounts")}))
    log("ROSTER ok=%d" % len(good))


def phase_wait():
    outdir()
    t0 = _t0()
    end = min(t0 - MARGIN, time.time() + 540)
    log("WAIT_START", iso(), "end", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(end)))
    while True:
        now = time.time()
        if now >= end:
            break
        time.sleep(min(end - now, 25))
    log("WAIT_DONE", iso(), "remaining_s", round(t0 - time.time(), 1))


def _s4_all200():
    rows = [r for r in _rows("fires_op.jsonl") if r.get("stage") == "T-C"
            and r.get("status") not in ("CAP_SKIP", "BARRIER_TIMEOUT")]
    e = [r for r in rows if r.get("region") == EAST]
    w = [r for r in rows if r.get("region") == WEST]
    eo = sum(1 for r in e if r.get("status") == 200 and (r.get("chars") or 0) > 0)
    wo = sum(1 for r in w if r.get("status") == 200 and (r.get("chars") or 0) > 0)
    return len(e) >= 10 and len(w) >= 10 and eo >= 10 and wo >= 10


def phase_fire():
    loc_guard()
    outdir()
    step_start = time.time()
    t0 = _t0()
    accts = read_roster()
    c = accts[0] if accts else None
    if not c or not _account_ok(c):
        _write("skip.json", {"intent": INTENT, "tag": TAG, "stage": "FIRE",
                             "reason": "NO_ROSTER_LOCAL", "ts": iso()})
        json.dump({"status": "NO_ROSTER_LOCAL", "ts": iso()},
                  open(os.path.join(OUT, "fire_done.json"), "w"))
        return
    if time.time() < t0:
        time.sleep(min(t0 - time.time(), 120))
    if time.time() > t0 + DEADLINE_OFF:
        _write("skip.json", {"intent": INTENT, "tag": TAG, "stage": "FIRE",
                             "reason": "FREEZE_MISS", "now": iso(),
                             "freeze": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                     time.gmtime(t0 + DEADLINE_OFF))})
        json.dump({"status": "FREEZE_MISS", "ts": iso()},
                  open(os.path.join(OUT, "fire_done.json"), "w"))
        return
    deadline = step_start + FIRE_BUDGET
    try:
        st = sts_check(c)
        if st.get("http") != 200 or str(st.get("acct")) != ACCT:
            _write("skip.json", {"intent": INTENT, "tag": TAG, "stage": "S0_GATE",
                                 "reason": "ACCT_GATE_FAIL", "acct": st.get("acct"),
                                 "http": st.get("http"), "err": st.get("err"), "ts": iso()})
            json.dump({"status": "ACCT_GATE_FAIL", "ts": iso(),
                       "acct_seen": st.get("acct")},
                      open(os.path.join(OUT, "fire_done.json"), "w"), indent=1)
            log("GATE_FAIL acct", st.get("acct"), "http", st.get("http"))
            return
        # ---- S1: three-region acceptance probes (1 OP shot each)
        for reg in REGIONS:
            if _cap_left() < 60 or time.time() > deadline - 60:
                _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "S1",
                                          "event": "skip", "region": reg,
                                          "reason": "DEADLINE_OR_CAP", "ts": iso()})
                continue
            fire_op(c, BARE["opus"], "S1", 0, None, reg)
        # ---- S2 T-A: 10 lane east same-instant
        if time.time() < deadline - 40 and _cap_left() >= 60:
            bar = _barrier(10)
            _run_threads([lambda i=i: fire_op(c, BARE["opus"], "T-A", i, bar, EAST)
                          for i in range(10)])
        else:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "T-A",
                                      "event": "skip", "reason": "DEADLINE_OR_CAP", "ts": iso()})
        time.sleep(TIER_SPACING)
        # ---- S3 T-B: 10 lane west same-instant
        if time.time() < deadline - 30 and _cap_left() >= 50:
            bar = _barrier(10)
            _run_threads([lambda i=i: fire_op(c, BARE["opus"], "T-B", i, bar, WEST)
                          for i in range(10)])
        else:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "T-B",
                                      "event": "skip", "reason": "DEADLINE_OR_CAP", "ts": iso()})
        time.sleep(TIER_SPACING)
        # ---- S4 T-C: 10 east + 10 west same-instant single barrier(20)
        if time.time() < deadline - 25 and _cap_left() >= 40:
            bar = _barrier(20)
            fns = [lambda i=i: fire_op(c, BARE["opus"], "T-C", i, bar, EAST)
                   for i in range(10)]
            fns += [lambda i=i: fire_op(c, BARE["opus"], "T-C", i, bar, WEST)
                    for i in range(10)]
            _run_threads(fns)
        else:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "T-C",
                                      "event": "skip", "reason": "DEADLINE_OR_CAP", "ts": iso()})
        # ---- S5 conditional: three-region 10+10+10 same-instant barrier(30)
        if _s4_all200() and _cap_left() >= 40 and time.time() < deadline - 20:
            bar = _barrier(30)
            fns = []
            for reg in (EAST, WEST, EU):
                fns += [lambda i=i, reg=reg: fire_op(c, BARE["opus"], "S5", i, bar, reg)
                        for i in range(10)]
            _run_threads(fns)
        else:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "S5",
                                      "event": "skip", "reason": "S4_NOT_ALL200_OR_CAP",
                                      "ts": iso()})
        # ---- S6 conditional: fable-5-2 east x1 + west x1
        if _cap_left() >= 2 and time.time() < deadline - 10:
            fire_op(c, BARE["fable"], "S6", 0, None, EAST)
            fire_op(c, BARE["fable"], "S6", 1, None, WEST)
        else:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "S6",
                                      "event": "skip", "reason": "DEADLINE_OR_CAP", "ts": iso()})
    except Exception as e:
        _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "FIRE",
                                  "event": "exception", "ts": iso(),
                                  "err": "%s: %s" % (e.__class__.__name__, str(e)[:220])})
    finally:
        json.dump({"status": "DONE", "ts": iso(), "aws_calls": CALLS[0], "cap": CAP},
                  open(os.path.join(OUT, "fire_done.json"), "w"), indent=1)
        log("FIRE_DONE calls=%d cap=%d" % (CALLS[0], CAP))


def _arm_stat(rows):
    rows = [r for r in rows if r.get("status") not in ("CAP_SKIP", "BARRIER_TIMEOUT")
            and r.get("event") not in ("skip", "exception")]
    if not rows:
        return {"n": 0, "ok": 0, "r429": 0, "r400": 0, "r403": 0, "other": 0,
                "rate429": None, "chars_sum": 0, "chars_per_s": None,
                "barrier_spread_ms": None}
    ok = sum(1 for r in rows if r.get("status") == 200 and (r.get("chars") or 0) > 0)
    r429 = sum(1 for r in rows if r.get("status") == 429)
    r400 = sum(1 for r in rows if r.get("status") == 400)
    r403 = sum(1 for r in rows if r.get("status") == 403)
    other = len(rows) - ok - r429 - r400 - r403
    chars = sum((r.get("chars") or 0) for r in rows)
    ts = [r.get("t_epoch") for r in rows if r.get("t_epoch")]
    el = None
    spread = None
    if ts:
        el = max(ts) - min(ts) + max((r.get("lat") or 0) for r in rows)
        spread = round((max(ts) - min(ts)) * 1000, 1)
    return {"n": len(rows), "ok": ok, "r429": r429, "r400": r400, "r403": r403,
            "other": other,
            "rate429": round(r429 / len(rows), 3) if rows else None,
            "chars_sum": chars,
            "chars_per_s": round(chars / el, 1) if el and el > 0 else None,
            "barrier_spread_ms": spread}


def phase_sum():
    outdir()
    sts = _rows("fires_sts.jsonl")
    op = [r for r in _rows("fires_op.jsonl") if r.get("event") not in ("skip", "exception")]
    skips = [r for r in _rows("fires_op.jsonl") if r.get("event") == "skip"]
    capskip = _rows("fires_cap.jsonl")

    def st(stage, region=None):
        rows = [r for r in op if r.get("stage") == stage]
        if region:
            rows = [r for r in rows if r.get("region") == region]
        return _arm_stat(rows)

    s1 = {reg: st("S1", reg) for reg in REGIONS}
    ta = st("T-A", EAST)
    tb = st("T-B", WEST)
    tce = st("T-C", EAST)
    tcw = st("T-C", WEST)
    s5 = {reg: st("S5", reg) for reg in REGIONS}
    s6 = {reg: st("S6", reg) for reg in (EAST, WEST)}

    gated = []
    for r in op:
        blob = (str(r.get("err_code")) + " " + str(r.get("err"))).lower()
        if r.get("status") == 403 or "accessdenied" in blob or "quarantine" in blob:
            gated.append({"stage": r.get("stage"), "region": r.get("region"),
                          "model": r.get("model"), "status": r.get("status"),
                          "err_code": r.get("err_code"), "err": str(r.get("err"))[:200]})

    notes = []
    delta_tc = None
    s5_ran = any(r.get("stage") == "S5" and r.get("status") not in
                 ("CAP_SKIP", "BARRIER_TIMEOUT") and r.get("event") not in ("skip",)
                 for r in op)
    s5_all200 = s5_ran and all(s5[reg]["n"] >= 10 and s5[reg]["ok"] >= 10
                               and s5[reg]["r429"] == 0 for reg in REGIONS)
    if s5_ran:
        notes.append("S5 ran: per-region stats %s" %
                     {k: (v["ok"], v["n"]) for k, v in s5.items()})
        if s5_all200:
            notes.append("S5 30/30 200 real output across three regions = x3 multiplier")
    verdict = "OPXREGION_PARTIAL"
    if not sts and not op:
        verdict = "OPXREGION_BLOCKED"
        notes.append("no records")
    elif gated:
        verdict = "OPXREGION_GATED"
        notes.append("OP denied: %s" % gated[0]["err"])
    elif tce["n"] >= 10 and tcw["n"] >= 10:
        delta_tc = round((tcw["rate429"] or 0) - (tce["rate429"] or 0), 3)
        notes.append("delta_429_TC(west-east)=%s pp" % round(delta_tc * 100, 1))
        east_real = tce["ok"] >= 10
        west_real = tcw["ok"] >= 10
        if abs(delta_tc) > 0.15:
            # region axis shares one bucket: one region's 429 rate spikes vs the other
            verdict = "OPXREGION_SHARED"
        elif east_real and west_real and abs(delta_tc) <= 0.10:
            verdict = "OPXREGION_INDEPENDENT"
        elif (east_real and tcw["ok"] == 0 and tcw["r429"] == 0
              and (tcw["r400"] + tcw["r403"] + tcw["other"]) > 0) or \
             (west_real and tce["ok"] == 0 and tce["r429"] == 0
              and (tce["r400"] + tce["r403"] + tce["other"]) > 0):
            verdict = "OPXREGION_SINGLE"
            notes.append("only one region produced output in T-C (other side 4xx)")
        else:
            notes.append("T-C real-output condition unmet: east ok=%d/%d r429=%d, "
                         "west ok=%d/%d r429=%d" %
                         (tce["ok"], tce["n"], tce["r429"],
                          tcw["ok"], tcw["n"], tcw["r429"]))
    else:
        notes.append("incomplete: T-C east n=%d west n=%d (T-A n=%d T-B n=%d)" %
                     (tce["n"], tcw["n"], ta["n"], tb["n"]))

    final = {"intent": INTENT, "tag": TAG, "verdict": verdict, "judged_at": iso(),
             "aws_calls": CALLS[0], "cap": CAP,
             "account": (sts[0].get("acct") if sts else None),
             "sts": sts,
             "s1_probes": s1,
             "arms": {"T-A_east": ta, "T-B_west": tb, "T-C_east": tce, "T-C_west": tcw,
                      "S5_east": s5[EAST], "S5_west": s5[WEST], "S5_eu": s5[EU],
                      "S6_east_fable": s6[EAST], "S6_west_fable": s6[WEST]},
             "delta_429": {"tc_west_minus_east": delta_tc},
             "s5_ran": s5_ran, "s5_all200": s5_all200,
             "gated": gated, "cap_skips": len(capskip), "stages_skipped": skips,
             "notes": notes,
             "meaning": ("INDEPENDENT=OptimizePrompt free plane has independent per-region "
                         "TPM/RPM buckets and stacks across us-east-1/us-west-2 (region-axis "
                         "multiplier for OP); SHARED=OP region axis shares one bucket (closed); "
                         "SINGLE=only one region serves OP; GATED=OP denied verbatim; "
                         "BLOCKED=0 records/traceback")}
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    json.dump({"sts": len(sts), "op_fire": len(op), "skips": len(skips),
               "cap": len(capskip), "aws_calls": CALLS[0]},
              open(os.path.join(OUT, "markers.json"), "w"), indent=1)
    log("FINAL", json.dumps({"verdict": verdict, "calls": CALLS[0],
                             "T-A_east": ta, "T-B_west": tb,
                             "T-C_east": tce, "T-C_west": tcw,
                             "S5_ran": s5_ran, "S5_all200": s5_all200,
                             "notes": notes}, default=str))


def main():
    cmd = (len(os.environ.get("OPXREGION_CMD", "")) and os.environ["OPXREGION_CMD"]) or \
          (os.sys.argv[1] if len(os.sys.argv) > 1 else "PREFLIGHT")
    cmd = cmd.upper()
    loc_guard()
    if cmd == "PREFLIGHT":
        phase_preflight()
    elif cmd == "WAIT":
        phase_wait()
    elif cmd == "FIRE":
        phase_fire()
    elif cmd == "SUM":
        phase_sum()
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
