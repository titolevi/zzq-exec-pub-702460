#!/usr/bin/env python3
"""INLINE-ENTITLED-1 runner (intent 740178). Fire only inside the GitHub Actions runner.

Research line 1 (bedrock-agent-runtime plane), the last remaining population for
InvokeInlineAgent real text: an IM-entitled account.

  role A = 227859502605 (IM/Converse 200 proven; root)
     S1 InvokeInlineAgent opus-5-5 (endSession=False, 17*23 short question)
     S2 InvokeInlineAgent fable-5-2 (only if S1 real text)
     S4 barrier 10x InvokeModel(us. profile opus ARN) vs 10x InvokeInlineAgent
        (only if S1 real text) -> 429-rate delta = bucket independence
  role B = 809575175701 (IM 400 'Operation not allowed'; OP never measured)
     S3 OptimizePrompt opus-5-5 + fable-5-2 (closes the INLINE5 leftover)

Hard cap CAP=34 (planned max 30). botocore retries disabled; no error is retried.
Fire returns within <=420s (FIRE_BUDGET). Logs carry acct_sha12 only; secrets never printed.
"""
import hashlib
import json
import os
import sys
import threading
import time
import uuid
from datetime import datetime, timezone

OUT = "out"
TAG = "INLINE_ENT"
INTENT = "740178"
REGION = os.environ.get("REGION", "us-east-1")
CAP = int(os.environ.get("CAP", "34"))
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "420"))
MODE = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("MODE", "PREFLIGHT")).upper()

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
PROFILE_OPUS_ARN_TMPL = "arn:aws:bedrock:%s:%s:inference-profile/us.anthropic.claude-opus-5-5"
INSTRUCTION = "You are a terse arithmetic assistant. Answer with just the number."
INPUT_TEXT = "Compute 17*23 and reply with just the number."
TERM_PHRASE = "session is terminated"
LANES = 10

_CLOCK = threading.Lock()
CALLS = {"n": 0}
DEADLINE = {"t": 0.0}
EMIT_LOCK = threading.Lock()


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def marker(name):
    try:
        os.makedirs(OUT, exist_ok=True)
        open(os.path.join(OUT, name), "a").write(now_iso() + "\n")
    except OSError:
        pass


def emit(fname, rec):
    try:
        os.makedirs(OUT, exist_ok=True)
        line = json.dumps(rec, ensure_ascii=False, sort_keys=True)
        with EMIT_LOCK:
            with open(os.path.join(OUT, fname), "a", encoding="utf-8") as f:
                f.write(line + "\n")
        print(line[:1200])
    except OSError:
        pass


def read_all():
    recs = []
    try:
        names = sorted(os.listdir(OUT))
    except OSError:
        return recs
    for n in names:
        if not n.endswith(".jsonl"):
            continue
        try:
            for line in open(os.path.join(OUT, n), "r", encoding="utf-8"):
                line = line.strip()
                if not line:
                    continue
                try:
                    recs.append(json.loads(line))
                except ValueError:
                    continue
        except OSError:
            continue
    return recs


def reserve():
    """Reserve one AWS call (CAP + fire deadline), atomic."""
    with _CLOCK:
        if DEADLINE["t"] and time.time() > DEADLINE["t"]:
            return False
        if CALLS["n"] >= CAP:
            return False
        CALLS["n"] += 1
        return True


def used():
    with _CLOCK:
        return CALLS["n"]


def t0_epoch():
    raw = os.environ.get("SYNC_T0_EPOCH", "")
    if raw:
        try:
            return float(raw)
        except ValueError:
            pass
    return 1796204700.0  # 2026-12-02T09:45:00Z


def wait_t0():
    t0 = t0_epoch()
    if os.path.exists(os.path.join(OUT, "fire_started.stamp")):
        print("WAIT_SKIP_FIRE_ALREADY_STARTED")
        return
    while True:
        d = t0 - time.time()
        if d <= 0:
            print("T0_REACHED")
            return
        time.sleep(min(60.0, d))


def load_accounts():
    raw = os.environ.get("INLINE_ENT_KEYS", "")
    if not raw:
        raise SystemExit("missing INLINE_ENT_KEYS")
    p = json.loads(raw)
    accts = p.get("accounts") or []
    if len(accts) != 2:
        raise SystemExit("expected 2 accounts, got %d" % len(accts))
    roles = sorted(a.get("role", "?") for a in accts)
    if roles != ["A", "B"]:
        raise SystemExit("roles mismatch: %s" % roles)
    for a in accts:
        if not (a.get("ak") and a.get("sk")):
            raise SystemExit("account %s missing ak/sk" % a.get("role"))
        if sha12(a["ak"]) != a.get("ak_sha12"):
            raise SystemExit("account %s ak sha mismatch" % a.get("role"))
        if sha12(a["sk"]) != a.get("sk_sha12"):
            raise SystemExit("account %s sk sha mismatch" % a.get("role"))
        if not a.get("exp_acct_sha12"):
            raise SystemExit("account %s missing exp_acct_sha12" % a.get("role"))
    return p


def client(c, service):
    import boto3
    from botocore.config import Config
    sess = boto3.Session(
        aws_access_key_id=c["ak"],
        aws_secret_access_key=c["sk"],
        region_name=REGION,
    )
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"}, connect_timeout=8, read_timeout=60)
    return sess.client(service, region_name=REGION, config=cfg)


def classify(msg):
    low = str(msg or "").lower()
    if "maintenance" in low:
        return "maintenance"
    if "quarantine" in low or "compromised" in low:
        return "quarantine"
    if "operation not allowed" in low or "not allowed" in low:
        return "not_allowed"
    if "no identity-based policy" in low or "accessdenied" in low:
        return "iam_deny"
    if "throttl" in low or "too many requests" in low:
        return "throttle"
    return None


def err_fields(e):
    out = {"error": str(e)[:600]}
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        md = resp.get("ResponseMetadata") or {}
        out["http"] = md.get("HTTPStatusCode")
        out["reqid"] = md.get("RequestId")
        err = resp.get("Error") or {}
        out["error_code"] = err.get("Code")
        out["error_msg"] = str(err.get("Message"))[:600]
        out["gate"] = classify(out["error_msg"])
    else:
        out["gate"] = classify(out["error"])
    return out


def account_exc(c, stage, e):
    """Per-account exception guard: never aborts the other account's stages."""
    emit("fires_exc.jsonl", {"ts": now_iso(), "tag": TAG, "stage": stage,
                             "role": (c or {}).get("role"),
                             "acct_sha12": (c or {}).get("exp_acct_sha12"),
                             "error": str(e)[:600]})
    print("ACCOUNT_EXC %s %s" % ((c or {}).get("role"), stage))


def has_text(rec):
    return bool(rec) and rec.get("http") == 200 and int(rec.get("chars") or 0) > 0 and not rec.get("term")


def sts_check(c):
    rec = {"ts": now_iso(), "tag": TAG, "stage": "S0_STS", "role": c.get("role"),
           "acct_sha12": c.get("exp_acct_sha12"), "ak_sha12": c.get("ak_sha12"),
           "action": "GetCallerIdentity"}
    info = {"rec": rec, "account": None}
    if not reserve():
        rec.update({"http": None, "skip": "CAP_OR_DEADLINE"})
        emit("fires_sts.jsonl", rec)
        return info
    t = time.time()
    try:
        cli = client(c, "sts")
        r = cli.get_caller_identity()
        acct_id = str(r.get("Account") or "")
        info["account"] = acct_id
        rec.update({"http": 200, "account_sha12": sha12(acct_id),
                    "acct_match": sha12(acct_id) == c.get("exp_acct_sha12")})
    except Exception as e:  # noqa: BLE001
        rec.update(err_fields(e))
    rec["lat"] = round(time.time() - t, 2)
    emit("fires_sts.jsonl", rec)
    return info


def parse_completion(r, rec):
    """completion EventStream -> text. Tallies every event name; unknown events <=200B."""
    text = ""
    events = {}
    unknowns = []
    try:
        for ev in (r.get("completion") or []):
            if not isinstance(ev, dict):
                events["non_dict"] = events.get("non_dict", 0) + 1
                continue
            for nm in ev.keys():
                events[nm] = events.get(nm, 0) + 1
            if "chunk" in ev:
                chunk = ev["chunk"]
                b = None
                if isinstance(chunk, dict):
                    b = chunk["bytes"] if "bytes" in chunk else None
                elif isinstance(chunk, (bytes, bytearray)):
                    b = chunk
                if isinstance(b, (bytes, bytearray)):
                    text += b.decode("utf-8", "replace")
                elif isinstance(b, str):
                    text += b
            elif "trace" in ev:
                pass
            else:
                if len(unknowns) < 3:
                    unknowns.append(str(ev)[:200])
    finally:
        rec["chunks"] = events.get("chunk", 0)
        rec["events"] = events
        rec["unknown_events"] = unknowns
        rec["chars"] = len(text)
        rec["text_sha12"] = sha12(text) if text else ""
        rec["text_head"] = text[:80].replace("\n", " ")
        rec["term"] = TERM_PHRASE in text.lower()
    return text


def inline_call(c, model, stage, extra=None):
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "role": c.get("role"),
           "acct_sha12": c.get("exp_acct_sha12"), "ak_sha12": c.get("ak_sha12"),
           "action": "InvokeInlineAgent", "model": model}
    if extra:
        rec.update(extra)
    if not reserve():
        rec.update({"http": None, "skip": "CAP_OR_DEADLINE", "chars": 0})
        emit("fires_inline.jsonl", rec)
        return rec
    t0 = time.time()
    try:
        cli = client(c, "bedrock-agent-runtime")
        body = {"foundationModel": model, "instruction": INSTRUCTION,
                "inputText": INPUT_TEXT, "sessionId": str(uuid.uuid4()),
                "endSession": False, "enableTrace": False}
        r = cli.invoke_inline_agent(**body)
        rec["http"] = 200
        rec["reqid"] = (r.get("ResponseMetadata") or {}).get("RequestId")
        parse_completion(r, rec)
    except Exception as e:  # noqa: BLE001
        f = err_fields(e)
        if rec.get("http") == 200:
            rec["stream_http"] = f.get("http")
            rec["stream_reqid"] = f.get("reqid")
            rec["stream_error_code"] = f.get("error_code")
            rec["stream_error_msg"] = f.get("error_msg")
            rec["error"] = f.get("error")
            rec["gate"] = f.get("gate")
        else:
            rec.update(f)
        rec.setdefault("chars", 0)
        rec.setdefault("chunks", 0)
    rec["lat"] = round(time.time() - t0, 2)
    emit("fires_inline.jsonl", rec)
    return rec


def im_call(c, model_arn, stage, extra=None):
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "role": c.get("role"),
           "acct_sha12": c.get("exp_acct_sha12"), "ak_sha12": c.get("ak_sha12"),
           "action": "InvokeModel", "model": "us.anthropic.claude-opus-5-5",
           "model_arn_sha12": sha12(model_arn)}
    if extra:
        rec.update(extra)
    if not reserve():
        rec.update({"http": None, "skip": "CAP_OR_DEADLINE", "chars": 0})
        emit("fires_s4.jsonl", rec)
        return rec
    t0 = time.time()
    try:
        cli = client(c, "bedrock-runtime")
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
                           "messages": [{"role": "user", "content": INPUT_TEXT}]})
        r = cli.invoke_model(modelId=model_arn, body=body,
                             contentType="application/json", accept="application/json")
        rec["http"] = 200
        rec["reqid"] = (r.get("ResponseMetadata") or {}).get("RequestId")
        raw = r["body"].read()
        j = json.loads(raw.decode("utf-8", "replace"))
        text = "".join(str(b.get("text", "")) for b in (j.get("content") or []) if isinstance(b, dict))
        rec["chars"] = len(text)
        rec["text_sha12"] = sha12(text) if text else ""
        rec["text_head"] = text[:80].replace("\n", " ")
        rec["stop_reason"] = j.get("stop_reason")
    except Exception as e:  # noqa: BLE001
        rec.update(err_fields(e))
        rec.setdefault("chars", 0)
    rec["lat"] = round(time.time() - t0, 2)
    emit("fires_s4.jsonl", rec)
    return rec


def op_call(c, model, stage):
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "role": c.get("role"),
           "acct_sha12": c.get("exp_acct_sha12"), "ak_sha12": c.get("ak_sha12"),
           "action": "OptimizePrompt", "model": model}
    if not reserve():
        rec.update({"http": None, "skip": "CAP_OR_DEADLINE", "chars": 0})
        emit("fires_op.jsonl", rec)
        return rec
    t0 = time.time()
    try:
        cli = client(c, "bedrock-agent-runtime")
        r = cli.optimize_prompt(input={"textPrompt": {"text": INPUT_TEXT}},
                                targetModelId=model)
        rec["http"] = 200
        rec["reqid"] = (r.get("ResponseMetadata") or {}).get("RequestId")
        text = ""
        evn = {}
        for ev in (r.get("optimizedPrompt") or []):
            if not isinstance(ev, dict):
                continue
            for nm in ev.keys():
                evn[nm] = evn.get(nm, 0) + 1
            e = ev.get("optimizedPromptEvent")
            if isinstance(e, dict):
                tp = (e.get("optimizedPrompt") or {}).get("textPrompt") or {}
                t = tp.get("text")
                if isinstance(t, str):
                    text = t
        rec["events"] = evn
        rec["chars"] = len(text)
        rec["text_sha12"] = sha12(text) if text else ""
        rec["text_head"] = text[:80].replace("\n", " ")
    except Exception as e:  # noqa: BLE001
        rec.update(err_fields(e))
        rec.setdefault("chars", 0)
    rec["lat"] = round(time.time() - t0, 2)
    emit("fires_op.jsonl", rec)
    return rec


def phase_s4(acctA, model_arn):
    """Same-instant barrier: 10 lanes T-A InvokeModel(us. profile opus) vs 10 lanes T-B InvokeInlineAgent."""
    results = []
    rlock = threading.Lock()
    barrier = threading.Barrier(2 * LANES, timeout=180)

    def lane(kind, idx):
        rec = {"ts": now_iso(), "tag": TAG, "stage": "S4_LANE", "role": acctA.get("role"),
               "acct_sha12": acctA.get("exp_acct_sha12"), "ak_sha12": acctA.get("ak_sha12"),
               "lane": kind, "idx": idx, "barrier_n": 2 * LANES}
        try:
            barrier.wait()
            rec["barrier_ok"] = True
            rec["t_fire"] = time.time()
        except Exception as be:  # noqa: BLE001
            rec["barrier_ok"] = False
            rec["error"] = "barrier:%s" % str(be)[:120]
            emit("fires_s4.jsonl", rec)
            return
        if kind == "T_A_IM":
            r = im_call(acctA, model_arn, "S4_T_A_IM",
                        extra={"lane": kind, "idx": idx, "t_fire": rec["t_fire"], "barrier_ok": True})
        else:
            r = inline_call(acctA, MODEL_OPUS, "S4_T_B_INLINE",
                            extra={"lane": kind, "idx": idx, "t_fire": rec["t_fire"], "barrier_ok": True})
        with rlock:
            results.append(r)

    threads = []
    for i in range(LANES):
        threads.append(threading.Thread(target=lane, args=("T_A_IM", i)))
        threads.append(threading.Thread(target=lane, args=("T_B_INLINE", i)))
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=240)

    def rate(kind):
        rs = [r for r in results if r.get("lane") == kind]
        n = len(rs)
        ok = sum(1 for r in rs if r.get("http") == 200)
        r429 = sum(1 for r in rs if r.get("http") == 429)
        return {"n": n, "http200": ok, "http429": r429,
                "r429_pct": round(100.0 * r429 / n, 1) if n else None,
                "chars_sum": sum(int(r.get("chars") or 0) for r in rs)}

    tfs = [r.get("t_fire") for r in results if r.get("t_fire")]
    spread_ms = round((max(tfs) - min(tfs)) * 1000.0, 1) if len(tfs) > 1 else None
    ra, rb = rate("T_A_IM"), rate("T_B_INLINE")
    delta = None
    if ra["r429_pct"] is not None and rb["r429_pct"] is not None:
        delta = round(abs(rb["r429_pct"] - ra["r429_pct"]), 1)
    summary = {"ts": now_iso(), "tag": TAG, "stage": "S4_SUMMARY",
               "acct_sha12": acctA.get("exp_acct_sha12"),
               "barrier_spread_ms": spread_ms, "T_A_IM": ra, "T_B_INLINE": rb,
               "delta_429_pp": delta, "n_results": len(results),
               "n_threads": 2 * LANES}
    emit("fires_s4.jsonl", summary)
    return summary


def phase_fire():
    wait_t0()
    if os.path.exists(os.path.join(OUT, "fire_started.stamp")):
        print("FIRE_SKIP_ALREADY_STARTED")
        return 0
    marker("fire_started.stamp")
    DEADLINE["t"] = time.time() + FIRE_BUDGET
    payload = load_accounts()
    accts = payload.get("accounts") or []
    acctA = [a for a in accts if a.get("role") == "A"][0]
    acctB = [a for a in accts if a.get("role") == "B"][0]
    print("FIRE_START tag=%s t0=%s cap=%s budget=%ss A=%s B=%s" % (
        TAG, now_iso(), CAP, FIRE_BUDGET, acctA.get("acct_sha12"), acctB.get("acct_sha12")))

    # S0: STS both (Account must match)
    stsA = sts_check(acctA)
    stsB = sts_check(acctB)

    # S1/S2 on A
    s1 = None
    s2 = None
    try:
        a_ok = stsA["rec"].get("http") == 200 and stsA["rec"].get("acct_match")
        if a_ok:
            s1 = inline_call(acctA, MODEL_OPUS, "S1_INLINE_OPUS")
            if has_text(s1):
                s2 = inline_call(acctA, MODEL_FABLE, "S2_INLINE_FABLE")
        else:
            emit("fires_inline.jsonl", {"ts": now_iso(), "tag": TAG, "stage": "S1_INLINE_OPUS",
                                        "role": "A", "acct_sha12": acctA.get("exp_acct_sha12"),
                                        "skip": "STS_NOT_OK_OR_ACCT_MISMATCH", "http": None, "chars": 0})
    except Exception as e:  # noqa: BLE001
        account_exc(acctA, "S1_S2", e)

    # S3: B OptimizePrompt (opus + fable) — closes the INLINE5 leftover
    try:
        b_ok = stsB["rec"].get("http") == 200 and stsB["rec"].get("acct_match")
        if b_ok:
            op_call(acctB, MODEL_OPUS, "S3_OP_OPUS")
            op_call(acctB, MODEL_FABLE, "S3_OP_FABLE")
        else:
            emit("fires_op.jsonl", {"ts": now_iso(), "tag": TAG, "stage": "S3_OP_OPUS",
                                    "role": "B", "acct_sha12": acctB.get("exp_acct_sha12"),
                                    "skip": "STS_NOT_OK_OR_ACCT_MISMATCH", "http": None, "chars": 0})
    except Exception as e:  # noqa: BLE001
        account_exc(acctB, "S3", e)

    # S4: same-instant barrier, only if S1 produced real text
    try:
        if has_text(s1) and stsA["rec"].get("acct_match") and stsA["account"]:
            arn = PROFILE_OPUS_ARN_TMPL % (REGION, stsA["account"])
            phase_s4(acctA, arn)
        else:
            emit("fires_s4.jsonl", {"ts": now_iso(), "tag": TAG, "stage": "S4_SUMMARY",
                                    "acct_sha12": acctA.get("exp_acct_sha12"),
                                    "skip": "S1_NOT_REAL_TEXT" if not has_text(s1) else "ACCT_UNRESOLVED",
                                    "barrier_spread_ms": None})
    except Exception as e:  # noqa: BLE001
        account_exc(acctA, "S4", e)

    print("FIRE_DONE used=%d/%d wall=%.1fs" % (used(), CAP, time.time() - (DEADLINE["t"] - FIRE_BUDGET)))
    return 0


def phase_preflight():
    payload = load_accounts()
    os.makedirs(OUT, exist_ok=True)
    plan = {"ts": now_iso(), "tag": TAG, "intent": INTENT, "region": REGION,
            "cap": CAP, "fire_budget_s": FIRE_BUDGET, "t0_epoch": t0_epoch(),
            "t0_iso": datetime.fromtimestamp(t0_epoch(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "models": {"opus": MODEL_OPUS, "fable": MODEL_FABLE},
            "profile_opus_arn_tmpl": PROFILE_OPUS_ARN_TMPL,
            "stages": ["S0_STS", "S1_INLINE_OPUS", "S2_INLINE_FABLE", "S3_OP_OPUS", "S3_OP_FABLE",
                       "S4_BARRIER_10xIM_vs_10xINLINE"],
            "planned_max": 30}
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    roster = []
    for a in payload["accounts"]:
        roster.append({"role": a.get("role"), "acct_sha12": a.get("exp_acct_sha12"),
                       "ak_sha12": a.get("ak_sha12"), "sk_sha12": a.get("sk_sha12"),
                       "group": a.get("group"), "im_verdict": a.get("im_verdict")})
    json.dump(roster, open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    print("PREFLIGHT_OK tag=%s accounts=%d t0=%s cap=%d" % (TAG, len(roster), plan["t0_iso"], CAP))
    return 0


def phase_wait():
    os.makedirs(OUT, exist_ok=True)
    wait_t0()
    return 0


def phase_sum():
    recs = read_all()
    by = {}
    for r in recs:
        st = r.get("stage") or "?"
        b = by.setdefault(st, {"n": 0, "http200": 0, "http429": 0, "chars_sum": 0})
        b["n"] += 1
        if r.get("http") == 200:
            b["http200"] += 1
        if r.get("http") == 429:
            b["http429"] += 1
        b["chars_sum"] += int(r.get("chars") or 0)
    s1 = [r for r in recs if r.get("stage") == "S1_INLINE_OPUS"]
    s1_ok = any(r.get("http") == 200 and int(r.get("chars") or 0) > 0 and not r.get("term") for r in s1)
    s4 = [r for r in recs if r.get("stage") == "S4_SUMMARY"]
    final = {"ts": now_iso(), "tag": TAG, "intent": INTENT, "region": REGION, "cap": CAP,
             "budget_used": used(), "n_records": len(recs), "stages": by,
             "s1_real_text": s1_ok, "s4_summary": (s4[-1] if s4 else None)}
    os.makedirs(OUT, exist_ok=True)
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1, ensure_ascii=False)
    print(json.dumps(final, ensure_ascii=False)[:2000])
    return 0


def main():
    if MODE == "PREFLIGHT":
        return phase_preflight()
    if MODE == "WAIT":
        os.makedirs(OUT, exist_ok=True)
        wait_t0()
        return 0
    if MODE == "FIRE":
        return phase_fire()
    if MODE == "SUM":
        return phase_sum()
    raise SystemExit("unknown MODE %s" % MODE)


if __name__ == "__main__":
    sys.exit(main())
