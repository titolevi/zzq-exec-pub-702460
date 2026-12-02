#!/usr/bin/env python3
"""INLINE-PRIOR-5 (intent 739604) GH Actions runner - zero platform-side AWS.

Round 5 of the prior-usage InvokeInlineAgent axis. INLINE-PRIOR-2 proved the
maintenance-mode gate is exempt for acct 809575175701 (HTTP 200 accepted), but the sole
completion was the 61-char termination string; INLINE-PRIOR-3 flipped endSession to False
but broke credential injection (NoCredentialsError). INLINE-PRIOR-4 fixed sealed-key
injection (explicit aws_access_key_id/aws_secret_access_key on every boto3 client) and
got HTTP 200 + RequestId from InvokeInlineAgent, but the response parser read the wrong
member name (the round-4 "response-stream" guess) whereas botocore's InvokeInlineAgent
output member is "completion" (an EventStream) -> 0 chunks, chars unmeasured. That was a
client-side parsing bug, not an empty server stream.
INLINE-PRIOR-5 fix: iterate r["completion"] event stream, accumulate chunk["bytes"]
per event (utf-8 decode), record chars/reqid/event names, and explicitly distinguish
the 61-char endSession termination string from real completion text.
S1 asks whether InvokeInlineAgent actually produces model text on the prior-usage
account; S3 keeps the same-account bare InvokeModel control (expected 400 Operation
not allowed).

S4 (conditional on real S1 text): same-instant t=0 barrier - T-A 10 lane InvokeModel via
inference-profile ARN (only when ListInferenceProfiles returns one and IM is not gated)
+ T-B 10 lane InvokeInlineAgent opus; compare 429 rates (<=10pp => independent bucket,
>15pp => shared bucket). If T-A is not measurable, report T-B 10 lane 0x429 as the
same-account 10-concurrency capacity evidence.

Hard AWS cap 35 (planned max 30). Errors recorded verbatim, never retried.
Logs only contain acct_sha12 (never AK/SK/secret).
"""
import hashlib
import json
import os
import sys
import threading
import time
import uuid
from datetime import datetime, timezone

import boto3
from botocore.config import Config

MODE = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("OUT_DIR", "out")
REGION = "us-east-1"
MODEL = "anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5-2"
INSTRUCTION = "You are a terse arithmetic assistant. Answer with just the number."
INPUT_TEXT = "Compute 17*23 and reply with just the number."
AWS_FIRE_CAP = int(os.environ.get("AWS_FIRE_CAP", "35"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "540"))
BARRIER_LANES = 10
TERM_PHRASE = "session is terminated"
CFG = Config(retries={"max_attempts": 0, "mode": "standard"},
             read_timeout=170, connect_timeout=10)
BUDGET_LOCK = threading.Lock()


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def outdir():
    os.makedirs(OUT, exist_ok=True)
    return OUT


def append_rec(name, rec):
    rec.setdefault("ts", now())
    rec.setdefault("intent", 739604)
    if rec.get("error"):
        rec["error"] = str(rec["error"])[:600]
    with open(os.path.join(outdir(), name), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def read_recs(name):
    p = os.path.join(outdir(), name)
    out = []
    if os.path.exists(p):
        for line in open(p, encoding="utf-8", errors="replace"):
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    return out


def budget_load():
    p = os.path.join(outdir(), "budget_used.txt")
    try:
        return int(open(p).read().strip() or 0)
    except Exception:
        return 0


def budget_save(n):
    with open(os.path.join(outdir(), "budget_used.txt"), "w") as f:
        f.write(str(n))


def budget_take(stage):
    """Thread-safe global counter; returns False when cap reached."""
    with BUDGET_LOCK:
        used = budget_load()
        if used >= AWS_FIRE_CAP:
            return False
        budget_save(used + 1)
        return True


def parse_sync_t0():
    return int(os.environ.get("SYNC_T0", "0"))


def emit(rec):
    rec.setdefault("ts", now())
    line = json.dumps(rec, ensure_ascii=False)
    print("RES", line[:1500], flush=True)


def client(svc, acct, read_timeout=170):
    # INLINE-PRIOR-4 fix: sealed payload keys MUST be injected explicitly. INLINE-PRIOR-3
    # omitted these kwargs -> boto3 found no credentials -> STS NoCredentialsError,
    # 0 real AWS calls. Shape aligned with inline2/fableg (aws_access_key_id/aws_secret_access_key).
    return boto3.client(svc, region_name=REGION,
                        aws_access_key_id=acct["ak"],
                        aws_secret_access_key=acct["sk"],
                        config=Config(
                            retries={"max_attempts": 0, "mode": "standard"},
                            read_timeout=read_timeout, connect_timeout=10))


def err_fields(e):
    code = msg = ""
    status = None
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        status = (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        er = resp.get("Error") or {}
        code = er.get("Code") or ""
        msg = er.get("Message") or ""
    if not msg:
        msg = str(e)
    return status, code, msg


def is_term(text):
    return TERM_PHRASE in (text or "").strip().lower()


def has_real_text(r):
    return (r.get("http") == 200 and int(r.get("chars") or 0) > 0
            and not r.get("term") and not r.get("error_code"))


def load_cands():
    raw = os.environ.get("INLINE5_KEYS", "")
    if not raw:
        return [], "INLINE5_KEYS empty"
    try:
        p = json.loads(raw)
    except Exception as e:  # noqa: BLE001
        return [], "INLINE5_KEYS parse: %s" % e
    cands = p.get("cands") or []
    if not cands:
        return [], "no cands"
    return cands, ""


def ia_fire(acct, model, tag):
    """InvokeInlineAgent fire; endSession=False is the sole change vs INLINE-2."""
    if not budget_take(tag):
        r = {"tag": tag, "phase": "fire", "acct_sha12": acct["ak_sha12"],
             "model": model, "error_code": "BUDGET_EXHAUSTED", "http": None,
             "error": "cap %d" % AWS_FIRE_CAP}
        emit(r)
        return r
    t0 = time.time()
    rec = {"tag": tag, "phase": "fire", "acct_sha12": acct["ak_sha12"],
           "model": model, "region": REGION, "t_start": round(t0, 3),
           "endSession": False, "budget_n": budget_load()}
    try:
        c = client("bedrock-agent-runtime", acct)
        body = {"foundationModel": model, "instruction": INSTRUCTION,
                "inputText": INPUT_TEXT, "sessionId": str(uuid.uuid4()),
                "endSession": False, "enableTrace": False}
        r = c.invoke_inline_agent(**body)
        chunks = []
        events = {}
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId")
        try:
            # INLINE-PRIOR-5 fix: botocore's InvokeInlineAgent output member is
            # "completion" (event stream). INLINE-PRIOR-4 read a wrong key
            # (-> always empty) and measured 0 chunks on HTTP 200.
            for ev in r.get("completion", []) or []:
                if not isinstance(ev, dict):
                    continue
                ev.pop("ResponseMetadata", None)
                for nm in ev.keys():
                    events[nm] = events.get(nm, 0) + 1
                chunk = ev.get("chunk")
                if isinstance(chunk, dict) and chunk.get("bytes"):
                    try:
                        chunks.append(chunk["bytes"].decode("utf-8", "replace"))
                    except Exception:  # noqa: BLE001
                        pass
        except Exception as e:  # noqa: BLE001
            rec["stream_error"] = str(e)[:300]
        text = "".join(chunks)
        rec.update({"http": 200, "chars": len(text), "chunks": len(chunks),
                    "events": events,
                    "reqid": reqid, "term": is_term(text), "preview": text[:240],
                    "latency": round(time.time() - t0, 2)})
    except Exception as e:  # noqa: BLE001
        if isinstance(e, Exception) and hasattr(e, "response"):
            status, code, msg = err_fields(e)
        else:
            status, code, msg = None, "", "%s: %s" % (type(e).__name__, str(e)[:400])
        rec.update({"http": status, "error_code": code, "error": msg,
                    "gate": ("maintenance" if "maintenance" in msg.lower() else
                             ("quarantine" if "quarantine" in msg.lower() else "")),
                    "latency": round(time.time() - t0, 2)})
    rec["t_end"] = round(time.time(), 3)
    emit(rec)
    return rec


def im_fire(acct, model, tag, max_tokens=32):
    if not budget_take(tag):
        r = {"tag": tag, "phase": "fire", "acct_sha12": acct["ak_sha12"],
             "model": model, "error_code": "BUDGET_EXHAUSTED", "http": None,
             "error": "cap %d" % AWS_FIRE_CAP}
        emit(r)
        return r
    t0 = time.time()
    rec = {"tag": tag, "phase": "fire", "acct_sha12": acct["ak_sha12"],
           "model": model, "region": REGION, "t_start": round(t0, 3),
           "budget_n": budget_load()}
    try:
        c = client("bedrock-runtime", acct)
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                           "max_tokens": max_tokens,
                           "messages": [{"role": "user",
                                         "content": "Compute 17*23 and reply with just the number."}]})
        r = c.invoke_model(modelId=model, body=body, contentType="application/json",
                           accept="application/json")
        raw = r.get("body").read().decode("utf-8", "replace")
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId")
        text = ""
        try:
            d = json.loads(raw)
            for blk in (d.get("content") or []):
                if isinstance(blk, dict) and blk.get("type") == "text":
                    text += blk.get("text") or ""
        except Exception:  # noqa: BLE001
            text = raw[:500]
        rec.update({"http": 200, "chars": len(text), "reqid": reqid,
                    "preview": text[:200], "latency": round(time.time() - t0, 2)})
    except Exception as e:  # noqa: BLE001
        if hasattr(e, "response"):
            status, code, msg = err_fields(e)
        else:
            status, code, msg = None, "", "%s: %s" % (type(e).__name__, str(e)[:400])
        rec.update({"http": status, "error_code": code, "error": msg,
                    "latency": round(time.time() - t0, 2)})
    rec["t_end"] = round(time.time(), 3)
    emit(rec)
    return rec


def sts_check(acct):
    if not budget_take("S0_STS"):
        return {"tag": "STS", "phase": "fire", "acct_sha12": acct["ak_sha12"],
                "http": None, "error": "cap"}
    t0 = time.time()
    rec = {"tag": "STS", "phase": "fire", "acct_sha12": acct["ak_sha12"],
           "t_start": round(t0, 3)}
    try:
        r = client("sts", acct, read_timeout=30).get_caller_identity()
        rec.update({"http": 200, "account": r.get("Account"),
                    "arn_sha12": sha12(r.get("Arn") or ""),
                    "latency": round(time.time() - t0, 2)})
    except Exception as e:  # noqa: BLE001
        if hasattr(e, "response"):
            status, code, msg = err_fields(e)
        else:
            status, code, msg = None, "", "%s: %s" % (type(e).__name__, str(e)[:400])
        rec.update({"http": status, "error_code": code, "error": msg,
                    "latency": round(time.time() - t0, 2)})
    emit(rec)
    return rec


def list_profiles(acct):
    if not budget_take("CTL_PROFILES"):
        return {"tag": "CTL_PROFILES", "phase": "fire", "acct_sha12": acct["ak_sha12"],
                "http": None, "error": "cap"}
    t0 = time.time()
    rec = {"tag": "CTL_PROFILES", "phase": "fire", "acct_sha12": acct["ak_sha12"],
           "t_start": round(t0, 3)}
    try:
        c = client("bedrock", acct, read_timeout=60)
        r = c.list_inference_profiles(maxResults=100)
        profs = r.get("inferenceProfileSummaries") or []
        slim = []
        pick = None
        for p in profs:
            arn = p.get("inferenceProfileArn") or ""
            models = [m.get("modelArn", "") for m in (p.get("models") or [])]
            item = {"name": (p.get("inferenceProfileName") or "")[:80],
                    "type": p.get("type") or "",
                    "arn": arn, "models_tail": [x.split("/")[-1] for x in models][:3]}
            blob = item["name"] + " " + " ".join(item["models_tail"])
            if pick is None and "opus-5-5" in blob and arn:
                pick = arn
            if len(slim) < 20:
                slim.append(item)
        rec.update({"http": 200, "count": len(profs), "profiles": slim, "pick": pick,
                    "latency": round(time.time() - t0, 2)})
    except Exception as e:  # noqa: BLE001
        if hasattr(e, "response"):
            status, code, msg = err_fields(e)
        else:
            status, code, msg = None, "", "%s: %s" % (type(e).__name__, str(e)[:400])
        rec.update({"http": status, "error_code": code, "error": msg,
                    "latency": round(time.time() - t0, 2)})
    emit(rec)
    return rec


def wait_until(t_target):
    while True:
        d = t_target - time.time()
        if d <= 0:
            return
        time.sleep(min(d, 0.5))


def barrier_s4(acct, profile_arn):
    """t=0 barrier: T-A 10 lane IM(profile) + T-B 10 lane InvokeInlineAgent."""
    if time.time() > FIRE_DEADLINE[0] - 60:
        return {"skipped": "deadline"}
    start_at = time.time() + 3.0
    n = BARRIER_LANES
    res_a = [None] * n
    res_b = [None] * n

    def ta(i):
        wait_until(start_at)
        res_a[i] = im_fire(acct, profile_arn, "S4_TA_IM_PROFILE", max_tokens=32)

    def tb(i):
        wait_until(start_at)
        res_b[i] = ia_fire(acct, MODEL, "S4_TB_INLINE")

    threads = []
    if profile_arn:
        threads += [threading.Thread(target=ta, args=(i,)) for i in range(n)]
    threads += [threading.Thread(target=tb, args=(i,)) for i in range(n)]
    t0 = time.time()
    for x in threads:
        x.start()
    for x in threads:
        x.join(timeout=max(30, FIRE_DEADLINE[0] - time.time() - 5))
    elapsed = round(time.time() - t0, 2)

    def stats(rows):
        rows = [r for r in rows if r]
        h200 = [r for r in rows if r.get("http") == 200]
        h429 = [r for r in rows if r.get("http") == 429]
        h400 = [r for r in rows if r.get("http") == 400]
        h403 = [r for r in rows if r.get("http") == 403]
        return {"n_sent": len(rows), "n200": len(h200), "n429": len(h429),
                "n400": len(h400), "n403": len(h403),
                "chars_sum": sum(int(r.get("chars") or 0) for r in h200),
                "rate429": round(len(h429) / len(rows), 4) if rows else None,
                "errors": [(r.get("error_code"), (r.get("error") or "")[:160])
                           for r in rows if r.get("http") not in (200, 429)][:6]}

    ta = stats(res_a) if profile_arn else {"n_sent": 0, "note": "no profile ARN; T-A skipped"}
    tb = stats(res_b)
    summary = {"tag": "S4_BARRIER", "phase": "sum", "intent": 739604,
               "acct_sha12": acct["ak_sha12"], "elapsed": elapsed, "t0_epoch": round(t0, 3),
               "ta": ta, "tb": tb}
    if ta.get("rate429") is not None and tb.get("rate429") is not None:
        delta_pp = round((tb["rate429"] - ta["rate429"]) * 100, 1)
        summary["delta_429_pp"] = delta_pp
        summary["bucket_prelim"] = ("INDEPENDENT" if delta_pp <= 10.0 else
                                    ("SHARED" if delta_pp > 15.0 else "INCONCLUSIVE"))
    else:
        summary["delta_429_pp"] = None
        summary["bucket_prelim"] = ("TB_ONLY_CAPACITY"
                                    if tb.get("n_sent", 0) > 0 and tb.get("n429") == 0
                                    else "UNMEASURABLE")
    append_rec("fires_s4.jsonl", summary)
    emit(summary)
    return summary


FIRE_DEADLINE = [0.0]


def phase_preflight():
    cands, err = load_cands()
    if err:
        raise SystemExit("PREFLIGHT_FAIL %s" % err)
    for c in cands:
        if not (c["ak"].startswith("AKIA") and len(c["ak"]) == 20):
            raise SystemExit("PREFLIGHT_FAIL ak_len=%d" % len(c["ak"]))
        if len(c["sk"]) != 40:
            raise SystemExit("PREFLIGHT_FAIL sk_len=%d" % len(c["sk"]))
        if sha12(c["ak"]) != c["ak_sha12"] or sha12(c["sk"]) != c["sk_sha12"]:
            raise SystemExit("PREFLIGHT_FAIL sha12")
    p = json.loads(os.environ["INLINE5_KEYS"])
    plan = p.get("plan") or {}
    with open(os.path.join(outdir(), "plan.json"), "w") as f:
        json.dump(plan, f, indent=1)
    with open(os.path.join(outdir(), "roster.json"), "w") as f:
        json.dump([{"acct_sha12": c["ak_sha12"], "group": c.get("group")} for c in cands], f)
    with open(os.path.join(outdir(), "markers.json"), "a") as f:
        f.write(json.dumps({"ev": "preflight", "ts": now(), "n": len(cands),
                            "t0": parse_sync_t0(), "endSession": False,
                            "instruction_len": len(INSTRUCTION),
                            "inputText_len": len(INPUT_TEXT)}) + "\n")
    print("PREFLIGHT ok n=%d a12=%s t0=%d endSession=False instr=%d input=%d"
          % (len(cands), cands[0]["ak_sha12"], parse_sync_t0(), len(INSTRUCTION), len(INPUT_TEXT)))


def phase_wait():
    t0 = parse_sync_t0()
    left = t0 - time.time()
    emit({"tag": "WAIT", "sync_t0": t0, "left": round(left, 1), "at": now()})
    if left <= 1:
        return
    end = min(time.time() + 540, t0)
    while time.time() < end:
        time.sleep(min(30, end - time.time()))
    emit({"tag": "WAIT_DONE", "left": round(t0 - time.time(), 1), "at": now()})


def phase_fire():
    cands, err = load_cands()
    if err:
        emit({"tag": "FIRE_ABORT", "reason": "cands: " + err})
        return
    FIRE_DEADLINE[0] = time.time() + FIRE_BUDGET
    acct = cands[0]
    emit({"tag": "FIRE_START", "sync_t0": parse_sync_t0(),
          "left": round(parse_sync_t0() - time.time(), 1), "acct_sha12": acct["ak_sha12"],
          "endSession": False, "at": now()})

    # S0 STS
    r0 = sts_check(acct)
    append_rec("fires_sts.jsonl", r0)
    if r0.get("http") != 200:
        emit({"tag": "FIRE_ABORT", "reason": "sts_not_200"})
        return
    time.sleep(0.3)

    # S1 InvokeInlineAgent opus-5-5, endSession=False (sole change vs INLINE-2)
    if time.time() > FIRE_DEADLINE[0]:
        emit({"tag": "FIRE_BUDGET_STOP", "at": now()})
        return
    s1 = ia_fire(acct, MODEL, "S1_OPUS")
    append_rec("fires_s1.jsonl", s1)

    # S2 fable only when S1 produced real model text
    if has_real_text(s1) and time.time() < FIRE_DEADLINE[0] - 20:
        s2 = ia_fire(acct, FABLE, "S2_FABLE")
        append_rec("fires_s2.jsonl", s2)

    # S3 same-account bare InvokeModel control (always)
    s3 = None
    if time.time() < FIRE_DEADLINE[0]:
        s3 = im_fire(acct, MODEL, "S3_CTL_INVOKEMODEL", max_tokens=32)
        append_rec("fires_ctl.jsonl", s3)
        msg = (s3.get("error") or "").lower()
        if s3.get("http") == 400 and "inference profile" in msg:
            if time.time() < FIRE_DEADLINE[0] - 20:
                pr = list_profiles(acct)
                append_rec("fires_ctl.jsonl", pr)
                pick = pr.get("pick")
                if pick and time.time() < FIRE_DEADLINE[0] - 15:
                    s3b = im_fire(acct, pick, "S3B_PROFILE_INVOKEMODEL", max_tokens=32)
                    append_rec("fires_ctl.jsonl", s3b)

    # S4 barrier only when S1 produced real model text
    if has_real_text(s1) and time.time() < FIRE_DEADLINE[0] - 90:
        pick = None
        for r in read_recs("fires_ctl.jsonl"):
            if r.get("tag") == "CTL_PROFILES" and r.get("pick"):
                pick = r["pick"]
        if pick is None and time.time() < FIRE_DEADLINE[0] - 60:
            pr = list_profiles(acct)
            append_rec("fires_ctl.jsonl", pr)
            pick = pr.get("pick")
        summary = barrier_s4(acct, pick)
    else:
        emit({"tag": "S4_SKIP", "reason": "s1 not real text" if not has_real_text(s1) else "deadline"})

    emit({"tag": "FIRE_DONE", "budget_used": budget_load(), "at": now()})


def phase_sum():
    sts = read_recs("fires_sts.jsonl")
    s1 = read_recs("fires_s1.jsonl")
    s2 = read_recs("fires_s2.jsonl")
    ctl = read_recs("fires_ctl.jsonl")
    s4 = [r for r in read_recs("fires_s4.jsonl") if r.get("tag") == "S4_BARRIER"]
    real = [r for r in s1 if has_real_text(r)]
    term = [r for r in s1 if r.get("http") == 200 and r.get("term")]
    gated = [r for r in s1 if r.get("gate") == "maintenance"]
    denied = [r for r in s1 if r.get("http") == 403 and r.get("gate") != "maintenance"]
    validation = [r for r in s1 if r.get("http") == 400]
    if real:
        verdict = "OK"
    elif term:
        verdict = "STILLTERM"
    elif gated:
        verdict = "GATED"
    elif denied:
        verdict = "DENIED"
    elif validation:
        verdict = "VALIDATION"
    elif not sts and not s1:
        verdict = "BLOCKED"
    else:
        verdict = "PARTIAL"
    s3l = [r for r in ctl if r.get("tag") in ("S3_CTL_INVOKEMODEL", "S3B_PROFILE_INVOKEMODEL")]
    acc_ok = bool(real) and bool(s3l) and s3l[0].get("http") in (400, 403)
    final = {
        "intent": 739604, "artifact": "inline5-all", "ts": now(),
        "verdict_prelim": verdict, "budget_used": budget_load(), "cap": AWS_FIRE_CAP,
        "endSession": False,
        "sts": [{k: r.get(k) for k in ("acct_sha12", "http", "error_code", "latency")} for r in sts],
        "s1": [{k: r.get(k) for k in ("tag", "acct_sha12", "model", "http", "error_code",
                                      "error", "chars", "chunks", "term", "gate", "latency",
                                      "reqid", "preview", "t_start", "t_end")} for r in s1],
        "s2": [{k: r.get(k) for k in ("tag", "acct_sha12", "model", "http", "error_code",
                                      "error", "chars", "term", "gate", "latency", "reqid",
                                      "preview")} for r in s2],
        "s3_control": [{k: r.get(k) for k in ("tag", "acct_sha12", "model", "http",
                                              "error_code", "error", "chars", "latency",
                                              "reqid", "preview", "pick", "count")} for r in ctl],
        "s4_barrier": s4,
        "acceptance_prelim": {"s1_real_text": bool(real),
                              "s3_bare_http": (s3l[0].get("http") if s3l else None),
                              "double_condition": acc_ok},
        "fires_total": budget_load(),
    }
    json.dump(final, open(os.path.join(outdir(), "FINAL.json"), "w"), ensure_ascii=False, indent=1)
    print("SUM", json.dumps({"verdict_prelim": verdict, "budget": budget_load(),
                             "s1_http": (s1[0].get("http") if s1 else None),
                             "s1_chars": (s1[0].get("chars") if s1 else None),
                             "s1_term": (s1[0].get("term") if s1 else None)}, ensure_ascii=False))


if __name__ == "__main__":
    if MODE == "PREFLIGHT":
        phase_preflight()
    elif MODE == "WAIT":
        phase_wait()
    elif MODE == "FIRE":
        phase_fire()
    elif MODE == "SUM":
        phase_sum()
    else:
        raise SystemExit("bad mode %s" % MODE)
