#!/usr/bin/env python3
"""OPIM runner — intent 739111 (action-axis cross-check: bedrock-runtime InvokeModel vs
bedrock-agent-runtime OptimizePrompt TPM/RPM bucket independence, DEPLOY arm).

Runs ONLY inside GitHub Actions runner (us-east-1). Zero platform-side AWS.
Stages:
  S0 STS (<=1)
  S1 ListInferenceProfiles (<=2 pages) -> anthropic.claude-opus-5-5 us. system profile ARN;
     if absent -> verbatim record + degrade to bare modelId (preset OPIM_NOPROFILE)
  S2 T-A 10 lane same-instant InvokeModel(opus-5-5 via us. profile ARN, max_tokens=64, 17*23)
  S3 T-B 10 lane same-instant OptimizePrompt(targetModelId='anthropic.claude-opus-5-5',
     input.textPrompt.text=17*23 short question; parse optimizedPromptEvent ->
     optimizedPrompt -> textPrompt -> text, chars)
  S4 T-C 10 IM + 10 OP same-instant threading.Barrier(20) -> per-arm 200/429 rate
  S5 (budget) 1x OP fable-5-2 dual-model check

Every AWS call counted against CAP (hard 60). No retries on invoke. Logs never contain
AK/SK; only acct_sha12 / modelId verbatim / truncated error text.
"""
import hashlib
import json
import os
import threading
import time

TAG = "OPIM"
INTENT = 739111
REGION = "us-east-1"
IM_MAXTOK = 64
CAP = int(os.environ.get("CAP", "60"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = 120
TIER_SPACING = int(os.environ.get("TIER_SPACING", "60"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "480"))
OUT = os.environ.get("OUT_DIR", "out")
BARE = {"opus": "anthropic.claude-opus-5-5", "fable": "anthropic.claude-fable-5-2"}
IM_PROMPT = "What is 17*23? Reply with just the number."
OP_TEXT = "What is 17*23? Reply with just the number."
IM_PROMPT_SHA12 = hashlib.sha256(IM_PROMPT.encode()).hexdigest()[:12]
CALLS = [0]
LOCK = threading.Lock()
BUDGET_TICKETS = {}
PLAN = {}


def _sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def loc_guard():
    assert len(IM_PROMPT) == 42, len(IM_PROMPT)
    assert IM_PROMPT_SHA12 == _sha12(IM_PROMPT)
    assert len(OP_TEXT) == 42, len(OP_TEXT)
    assert IM_MAXTOK == 64 and CAP == 60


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
    raw = os.environ.get("OPIM_KEYS")
    if not raw:
        lp = os.environ.get("OPIM_ROSTER_LOCAL")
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
            and c.get("ak_sha12") and c.get("sk_sha12"))


def _client(c, svc, region):
    import boto3
    from botocore.config import Config
    cfg = Config(region_name=region, retries={"max_attempts": 1, "mode": "standard"},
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


def _base(stage, event="fire"):
    return {"intent": INTENT, "tag": TAG, "stage": stage, "event": event,
            "ts": iso(), "region": REGION}


def sts_check(c):
    rec = _base("S0")
    if not _cap_try():
        rec.update({"http": None, "err": "CAP_EXHAUSTED"})
        _write("fires_sts.jsonl", rec)
        return rec
    t = time.time()
    try:
        cl = _client(c, "sts", REGION)
        r = cl.get_caller_identity()
        rec.update({"http": 200, "acct": r.get("Account"),
                    "arn_tail": (r.get("Arn") or "")[-40:], "lat": round(time.time() - t, 2)})
    except Exception as e:
        code, msg, rid = _err_of(e)
        rec.update({"http": _http_of(e), "err_code": code, "err": msg,
                    "reqid": rid, "lat": round(time.time() - t, 2)})
    _write("fires_sts.jsonl", rec)
    return rec


def list_profiles(c):
    """S1: <=2 ListInferenceProfiles calls; pick system profile ARN per model token."""
    rec = _base("S1")
    rec.update({"calls": 0, "picks": {}, "pages": []})
    token = None
    summaries = []
    for page in range(2):
        if _cap_left() <= 0:
            rec["err_cap"] = "cap"
            break
        if not _cap_try():
            rec["err_cap"] = "cap"
            break
        rec["calls"] += 1
        t = time.time()
        try:
            cl = _client(c, "bedrock", REGION)
            kw = {"maxResults": 100}
            if token:
                kw["nextToken"] = token
            r = cl.list_inference_profiles(**kw)
            page_rows = r.get("inferenceProfileSummaries") or []
            summaries.extend(page_rows)
            token = r.get("nextToken")
            rec["pages"].append({"page": page, "http": 200, "n": len(page_rows),
                                 "next": bool(token), "lat": round(time.time() - t, 2)})
            if not token:
                break
        except Exception as e:
            code, msg, rid = _err_of(e)
            rec["pages"].append({"page": page, "http": _http_of(e), "err_code": code,
                                 "err": msg, "reqid": rid,
                                 "lat": round(time.time() - t, 2)})
            break
    picks = {}
    for mk, tok in BARE.items():
        cands = []
        for s in summaries:
            arn = s.get("inferenceProfileArn") or ""
            models = s.get("models") or []
            if any(tok in (m.get("modelArn") or "") for m in models):
                cands.append(s)
        cands.sort(key=lambda s: (
            0 if s.get("type") == "SYSTEM_DEFINED" else 1,
            0 if tok in (s.get("inferenceProfileName") or "") else 1,
            s.get("inferenceProfileId") or ""))
        if cands:
            s = cands[0]
            picks[mk] = {"arn": s.get("inferenceProfileArn"),
                         "name": s.get("inferenceProfileName"),
                         "id": s.get("inferenceProfileId"),
                         "type": s.get("type"), "status": s.get("status"),
                         "model_arns": [m.get("modelArn") for m in (s.get("models") or [])][:2]}
    rec["picks"] = picks
    rec["n_total"] = len(summaries)
    rec["http"] = 200 if summaries else (rec["pages"][-1].get("http") if rec["pages"] else None)
    rec["sample_names"] = [s.get("inferenceProfileName") for s in summaries[:10]]
    _write("fires_s1.jsonl", rec)
    return picks, rec


def fire_im(c, model_id, stage, lane, bar):
    """One InvokeModel shot; waits on the given barrier first (same-instant)."""
    if bar is not None:
        try:
            bar.wait(timeout=90)
        except Exception:
            _write("fires_im.jsonl", {"intent": INTENT, "tag": TAG, "stage": stage,
                                      "lane": lane, "arm": "im", "model": model_id,
                                      "status": "BARRIER_TIMEOUT", "ts": iso()})
            return
    rec = {"intent": INTENT, "tag": TAG, "stage": stage, "lane": lane, "arm": "im",
           "model": model_id, "region": REGION, "max_tokens": IM_MAXTOK,
           "t_epoch": round(time.time(), 3), "ts": iso()}
    if not _cap_try():
        _write("fires_cap.jsonl", dict(rec, status="CAP_SKIP"))
        return
    t = time.time()
    try:
        cl = _client(c, "bedrock-runtime", REGION)
        r = cl.invoke_model(modelId=model_id, contentType="application/json",
                            accept="application/json",
                            body=json.dumps({"anthropic_version": "bedrock-2023-05-31",
                                             "max_tokens": IM_MAXTOK,
                                             "messages": [{"role": "user",
                                                           "content": IM_PROMPT}]}))
        raw = r.get("body", b"")
        raw = raw.read() if hasattr(raw, "read") else raw
        txt = ""
        try:
            j = json.loads(raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw))
            if "content" in j:
                txt = " ".join((b.get("text") or "") for b in j.get("content") if isinstance(b, dict))
            else:
                txt = str(j.get("completion") or j.get("outputText") or j.get("text") or "")
            if not txt:
                txt = json.dumps(j)[:120]
        except Exception:
            txt = (raw.decode("utf-8", "replace")[:120] if isinstance(raw, bytes) else str(raw)[:120])
        rec.update({"status": 200, "chars": len(txt), "head": txt[:80],
                    "reqid": (r.get("ResponseMetadata", {}) or {}).get("RequestId"),
                    "lat": round(time.time() - t, 2)})
    except Exception as e:
        code, msg, rid = _err_of(e)
        rec.update({"status": _http_of(e), "err_code": code, "err": msg,
                    "reqid": rid, "lat": round(time.time() - t, 2)})
    _write("fires_im.jsonl", rec)


def _op_parse_stream(stream):
    """Parse OptimizePrompt event stream -> (chars, head, status, err_code, err)."""
    chars, head, code, err = 0, "", None, None
    try:
        it = iter(stream)
    except TypeError:
        return chars, head, 500, "STREAM_NOT_ITERABLE"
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


def fire_op(c, target_model, stage, lane, bar, text=None):
    """One OptimizePrompt shot; waits on the given barrier first (same-instant)."""
    if bar is not None:
        try:
            bar.wait(timeout=90)
        except Exception:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": stage,
                                      "lane": lane, "arm": "op", "model": target_model,
                                      "status": "BARRIER_TIMEOUT", "ts": iso()})
            return
    rec = {"intent": INTENT, "tag": TAG, "stage": stage, "lane": lane, "arm": "op",
           "api": "optimize_prompt", "model": target_model, "region": REGION,
           "t_epoch": round(time.time(), 3), "ts": iso()}
    if not _cap_try():
        _write("fires_cap.jsonl", dict(rec, status="CAP_SKIP"))
        return
    t = time.time()
    try:
        cl = _client(c, "bedrock-agent-runtime", REGION)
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
            "cap": CAP, "region": REGION, "im_max_tokens": IM_MAXTOK,
            "im_prompt_chars": len(IM_PROMPT), "im_prompt_sha12": IM_PROMPT_SHA12,
            "op_text_chars": len(OP_TEXT),
            "target_models": ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"],
            "acct": acct, "n_accounts": len(good),
            "stages": ["S0_sts", "S1_list_profiles(us. opus system ARN)",
                       "T-A 10 lane IM(us. profile, max_tokens=64)",
                       "T-B 10 lane OptimizePrompt(opus-5-5)",
                       "T-C 10 IM + 10 OP threading.Barrier(20)",
                       "S5 optional OP fable-5-2 x1"],
            "planned_aws": {"sts": 1, "list_profiles": 2, "TA": 10, "TB": 10, "TC": 20,
                            "op_fable": 1, "named_total": 44, "total_max": 46,
                            "slack": 2}}
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    json.dump({"acct": acct, "ak_sha12": good[0]["ak_sha12"],
               "sk_sha12": good[0]["sk_sha12"], "group": good[0].get("group")},
              open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    log("PLAN", json.dumps({k: plan[k] for k in ("acct", "cap", "t0_iso", "freeze_iso",
                                                "im_prompt_chars", "im_prompt_sha12",
                                                "n_accounts")}))
    log("ROSTER ok=%d" % len(good))


def phase_wait():
    outdir()
    t0 = _t0()
    end = min(t0 - MARGIN, time.time() + 500)
    log("WAIT_START", iso(), "end", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(end)))
    while True:
        now = time.time()
        if now >= end:
            break
        time.sleep(min(end - now, 25))
    log("WAIT_DONE", iso(), "remaining_s", round(t0 - time.time(), 1))


def phase_fire():
    loc_guard()
    outdir()
    step_start = time.time()
    t0 = _t0()
    accts = read_roster()
    c = accts[0] if accts else None
    if not c or not _account_ok(c):
        _write("skip.json", {"intent": INTENT, "tag": TAG,
                             "stage": "FIRE", "reason": "NO_ROSTER_LOCAL"})
        json.dump({"status": "NO_ROSTER_LOCAL", "ts": iso()},
                  open(os.path.join(OUT, "fire_done.json"), "w"))
        return
    if time.time() < t0:
        time.sleep(min(t0 - time.time(), 480))
    if time.time() > t0 + DEADLINE_OFF:
        _write("skip.json", {"intent": INTENT, "tag": TAG, "stage": "FIRE",
                             "reason": "FREEZE_MISS", "now": iso(),
                             "freeze": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                     time.gmtime(t0 + DEADLINE_OFF))})
        json.dump({"status": "FREEZE_MISS", "ts": iso()},
                  open(os.path.join(OUT, "fire_done.json"), "w"))
        return
    deadline = step_start + FIRE_BUDGET
    picks, created = {}, {}
    try:
        sts_check(c)
        picks, s1rec = list_profiles(c)
        sys_opus = (picks.get("opus") or {}).get("arn")
        if not sys_opus:
            _write("fires_s1.jsonl", {"intent": INTENT, "tag": TAG, "stage": "S1",
                                      "event": "noprofile", "ts": iso(),
                                      "err": "NO_OPUS_SYSTEM_PROFILE_ARN; degrade to bare modelId",
                                      "preset": "OPIM_NOPROFILE"})
        im_model = sys_opus or BARE["opus"]
        # ---- T-A: 10 lane IM same-instant
        if time.time() < deadline - 30:
            bar = _barrier(10)
            _run_threads([lambda i=i: fire_im(c, im_model, "T-A", i, bar) for i in range(10)])
        else:
            _write("fires_im.jsonl", {"intent": INTENT, "tag": TAG, "stage": "T-A",
                                      "event": "skip", "reason": "DEADLINE", "ts": iso()})
        time.sleep(TIER_SPACING)
        # ---- T-B: 10 lane OP same-instant
        if time.time() < deadline - 30:
            bar = _barrier(10)
            _run_threads([lambda i=i: fire_op(c, BARE["opus"], "T-B", i, bar) for i in range(10)])
        else:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "T-B",
                                      "event": "skip", "reason": "DEADLINE", "ts": iso()})
        time.sleep(TIER_SPACING)
        # ---- T-C: 10 IM + 10 OP same-instant
        if time.time() < deadline - 60 and _cap_left() >= 20:
            bar = _barrier(20)
            fns = [lambda i=i: fire_im(c, im_model, "T-C", i, bar) for i in range(10)]
            fns += [lambda i=i: fire_op(c, BARE["opus"], "T-C", i, bar) for i in range(10)]
            _run_threads(fns)
        else:
            _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "T-C",
                                      "event": "skip", "reason": "DEADLINE_OR_CAP", "ts": iso()})
        # ---- S5 optional: OP fable-5-2 x1
        if _cap_left() >= 1 and time.time() < deadline - 20:
            fire_op(c, BARE["fable"], "S5", 0, None)
    except Exception as e:
        _write("fires_op.jsonl", {"intent": INTENT, "tag": TAG, "stage": "FIRE",
                                  "event": "exception", "ts": iso(),
                                  "err": "%s: %s" % (e.__class__.__name__, str(e)[:220])})
    finally:
        json.dump({"status": "DONE", "ts": iso(), "aws_calls": CALLS[0],
                   "cap": CAP, "picks": {k: (v or {}).get("arn") for k, v in picks.items()}},
                  open(os.path.join(OUT, "fire_done.json"), "w"), indent=1)
        log("FIRE_DONE calls=%d cap=%d" % (CALLS[0], CAP))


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


def _arm_stat(rows):
    rows = [r for r in rows if r.get("status") not in ("CAP_SKIP", "BARRIER_TIMEOUT")
            and r.get("event") not in ("skip", "noprofile", "exception")]
    if not rows:
        return {"n": 0, "ok": 0, "r429": 0, "r400": 0, "r403": 0, "other": 0,
                "rate429": None, "chars_sum": 0, "chars_per_s": None}
    ok = sum(1 for r in rows if r.get("status") == 200 and (r.get("chars") or 0) > 0)
    r429 = sum(1 for r in rows if r.get("status") == 429)
    r400 = sum(1 for r in rows if r.get("status") == 400)
    r403 = sum(1 for r in rows if r.get("status") == 403)
    other = len(rows) - ok - r429 - r400 - r403
    chars = sum((r.get("chars") or 0) for r in rows)
    ts = [r.get("t_epoch") for r in rows if r.get("t_epoch")]
    el = None
    if ts:
        el = max(ts) - min(ts) + max((r.get("lat") or 0) for r in rows)
    return {"n": len(rows), "ok": ok, "r429": r429, "r400": r400, "r403": r403,
            "other": other,
            "rate429": round(r429 / len(rows), 3) if rows else None,
            "chars_sum": chars,
            "chars_per_s": round(chars / el, 1) if el and el > 0 else None}


def phase_sum():
    outdir()
    sts = _rows("fires_sts.jsonl")
    s1 = _rows("fires_s1.jsonl")
    im = _rows("fires_im.jsonl")
    op = _rows("fires_op.jsonl")
    capskip = _rows("fires_cap.jsonl")
    picks = {}
    for r in s1:
        if r.get("picks"):
            picks = r["picks"]
    noprofile = any(r.get("preset") == "OPIM_NOPROFILE" for r in s1)

    ta = [r for r in im if r.get("stage") == "T-A"]
    tb = [r for r in op if r.get("stage") == "T-B"]
    tci = [r for r in im if r.get("stage") == "T-C"]
    tco = [r for r in op if r.get("stage") == "T-C"]
    s5 = [r for r in op if r.get("stage") == "S5"]
    sa, sb, sci, sco, s5s = (_arm_stat(ta), _arm_stat(tb), _arm_stat(tci),
                             _arm_stat(tco), _arm_stat(s5))

    gated = []
    for r in op:
        blob = (str(r.get("err_code")) + " " + str(r.get("err"))).lower()
        if r.get("status") == 403 or "accessdenied" in blob or "quarantine" in blob:
            gated.append({"stage": r.get("stage"), "model": r.get("model"),
                          "status": r.get("status"), "err_code": r.get("err_code"),
                          "err": str(r.get("err"))[:200]})
    notes = []
    if noprofile:
        notes.append("OPIM_NOPROFILE: S1 found no opus system profile ARN; IM used bare modelId")
    verdict = "OPIM_PARTIAL"
    delta_tc = None
    delta_ta_tb = None
    if not sts and not im and not op:
        verdict = "OPIM_BLOCKED"
        notes.append("no records")
    elif gated:
        verdict = "OPIM_GATED"
        notes.append("OP denied: %s" % gated[0]["err"])
    elif sci["n"] >= 10 and sco["n"] >= 10:
        delta_tc = round(sco["rate429"] - sci["rate429"], 3)
        notes.append("delta_429_TC(op-im)=%s pp" % round(delta_tc * 100, 1))
        verdict = ("OPIM_INDEPENDENT" if delta_tc <= 0.10 else
                   "OPIM_SHARED" if delta_tc > 0.15 else "OPIM_PARTIAL")
    elif sa["n"] >= 10 and sb["n"] >= 10:
        delta_ta_tb = round(sb["rate429"] - sa["rate429"], 3)
        notes.append("delta_429_TB-TA=%s pp" % round(delta_ta_tb * 100, 1))
        verdict = ("OPIM_INDEPENDENT" if delta_ta_tb <= 0.10 else
                   "OPIM_SHARED" if delta_ta_tb > 0.15 else "OPIM_PARTIAL")
    else:
        notes.append("incomplete: T-A n=%d T-B n=%d T-C im/op=%d/%d" %
                     (sa["n"], sb["n"], sci["n"], sco["n"]))

    final = {"intent": INTENT, "tag": TAG, "verdict": verdict, "judged_at": iso(),
             "aws_calls": CALLS[0], "cap": CAP,
             "account": (sts[0].get("acct") if sts else None),
             "sts": sts,
             "s1": {"picks": picks, "noprofile": noprofile,
                    "errors": [p.get("err") for r in s1 for p in (r.get("pages") or [])
                               if p.get("http") not in (200, None)]},
             "arms": {"T-A_im": sa, "T-B_op": sb, "T-C_im": sci, "T-C_op": sco,
                      "S5_op_fable": s5s},
             "delta_429": {"tc_op_minus_im": delta_tc, "tb_minus_ta": delta_ta_tb},
             "gated": gated,
             "cap_skips": len(capskip),
             "notes": notes,
             "meaning": ("INDEPENDENT=OptimizePrompt has its own TPM/RPM bucket and stacks with "
                         "InvokeModel on the same account+region (action-axis amplification); "
                         "SHARED=OP shares the IM bucket (action axis closed); "
                         "GATED=OP plane denied for this account; NOPROFILE=S1 no us. opus ARN")}
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    json.dump({"sts": len(sts), "s1": len(s1), "im": len(im), "op": len(op),
               "cap": len(capskip), "aws_calls": CALLS[0]},
              open(os.path.join(OUT, "markers.json"), "w"), indent=1)
    log("FINAL", json.dumps({"verdict": verdict, "calls": CALLS[0],
                             "T-A": sa, "T-B": sb, "T-C_im": sci, "T-C_op": sco,
                             "S5": s5s, "notes": notes}))


def main():
    cmd = (len(os.environ.get("OPIM_CMD", "")) and os.environ["OPIM_CMD"]) or \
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
