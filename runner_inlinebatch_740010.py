#!/usr/bin/env python3
"""INLINEBATCH runner (intent 740010) — research line 1, 2nd producing action population batch.

Serial, staggered InvokeInlineAgent (bedrock-agent-runtime) against the exact OPBATCH2 roster
(7 NO_INVOKE-but-not-DEAD candidates + positive control 650251731833 whose OptimizePrompt is
NFIRE-proven 200). Same roster, same T0 family; this arm swaps the action:
  S0  PC: STS 1 -> InvokeInlineAgent(opus-5-5) 1
  S1  per candidate (serial, 2-5s random jitter between accounts):
        STS 1 (InvalidClientTokenId => DEAD, IA skipped) -> InvokeInlineAgent(opus-5-5) 1
Defensive response parsing (INLINE4/INLINE5 lessons baked in):
  - iterate r["completion"] EventStream; count every event name seen
  - decode chunk["bytes"] (bytes or str) and accumulate chars
  - unknown / non-chunk events kept verbatim (json, <=200B) in unknown_events (<=5)
  - per-account exception can never abort the remaining accounts (account_exc marker)
InvokeInlineAgent args: endSession=False, non-empty inputText (~45 chars), instruction >=40,
explicit aws_access_key_id/aws_secret_access_key injection, no agent role ARN argument.
Hard cap CAP (default 28, planned max 16 used: STS<=8 + IA<=8); botocore retries disabled;
fire <=300s. Logs carry acct_sha12 only; no plaintext credentials ever printed.
"""
import hashlib
import json
import os
import random
import time
from datetime import datetime, timezone

OUT = "out"
STAGE = ((os.sys.argv[1] if len(os.sys.argv) > 1 else os.environ.get("STAGE", "PREFLIGHT")) or "").upper()
TAG = os.environ.get("TAG", "INLINEBATCH")
INTENT = os.environ.get("INTENT", "740010")
CAP = int(os.environ.get("CAP", "28"))
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "300"))
REGION = os.environ.get("REGION", "us-east-1")
MODELS = {"opus": "anthropic.claude-opus-5-5"}
INSTRUCTION = "You are a terse arithmetic assistant. Answer with just the number."
INPUT_TEXT = "Compute 17*23 and reply with just the number."  # len 45
END_SESSION = False
TERM_PHRASE = "session is terminated"

CFG = None
CALLS = {"n": 0}


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def outdir():
    os.makedirs(OUT, exist_ok=True)


def emit(name, rec):
    outdir()
    with open(os.path.join(OUT, name), "a", encoding="utf-8") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(json.dumps(rec, ensure_ascii=False)[:400])


def marker(name, **kw):
    rec = {"ts": now_iso(), "tag": TAG, "marker": name}
    rec.update(kw)
    emit("markers.jsonl", rec)


def load_payload():
    raw = os.environ.get("INLINEBATCH_KEYS", "")
    if not raw:
        print("FATAL: INLINEBATCH_KEYS empty")
        return None
    try:
        p = json.loads(raw)
    except Exception as e:  # noqa: BLE001
        print("FATAL: INLINEBATCH_KEYS not JSON: %s" % e)
        return None
    if not isinstance(p, dict):
        print("FATAL: payload not dict")
        return None
    if not isinstance(p.get("cands"), list):
        print("FATAL: payload.cands not list")
        return None
    return p


def t0_epoch():
    s = os.environ.get("SYNC_T0", "").strip()
    if not s:
        return 0
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%MZ", "%Y-%m-%d %H:%M:%S"):
        try:
            return int(datetime.strptime(s, fmt).replace(tzinfo=timezone.utc).timestamp())
        except ValueError:
            pass
    return 0


def deadline_epoch():
    return t0_epoch() + FIRE_BUDGET


def _boto_cfg():
    global CFG
    if CFG is None:
        from botocore.config import Config
        CFG = Config(retries={"max_attempts": 0}, connect_timeout=8, read_timeout=60,
                     tcp_keepalive=True)
    return CFG


def client(c, service):
    """Explicit credential injection (never a bare shared session)."""
    import boto3
    return boto3.client(
        service, region_name=REGION,
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        config=_boto_cfg())


def reserve():
    """Global hard cap + fire budget gate (budget only when SYNC_T0 is set)."""
    if CALLS["n"] >= CAP:
        marker("skip_cap", used=CALLS["n"], cap=CAP)
        return False
    if t0_epoch() and time.time() > deadline_epoch():
        marker("skip_budget", used=CALLS["n"], ts=now_iso())
        return False
    return True


def sts_probe(c):
    rec = {"ts": now_iso(), "tag": TAG, "stage": "STS", "group": c.get("group"),
           "ak_sha12": c.get("ak_sha12"), "exp_acct_sha12": c.get("exp_acct_sha12"),
           "im_verdict": c.get("im_verdict")}
    t = time.time()
    if not reserve():
        rec.update({"status": "skipped"})
        return rec, False
    CALLS["n"] += 1
    try:
        from botocore.exceptions import ClientError
        sts = client(c, "sts")
        try:
            r = sts.get_caller_identity()
            acct = str(r.get("Account") or "")
            arn = str(r.get("Arn") or "")
            rec.update({"http": 200, "status": 200, "ok": True,
                        "live_acct_sha12": sha12(acct),
                        "arn_sha12": sha12(arn),
                        "acct_match": bool(c.get("exp_acct_sha12")) and sha12(acct) == c.get("exp_acct_sha12"),
                        "latency": round(time.time() - t, 3)})
            return rec, True
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            msg = e.response.get("Error", {}).get("Message", "")
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            dead = code in ("InvalidClientTokenId", "ExpiredToken", "InvalidAccessKeyId") \
                or "security token included in the request is invalid" in msg
            rec.update({"http": http, "status": "err", "error_code": code,
                        "error": msg[:300], "dead": dead, "latency": round(time.time() - t, 3)})
            return rec, False
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:300], "latency": round(time.time() - t, 3)})
        return rec, False


def extract_inline(r):
    """Defensive completion parsing: event names + raw keys, chunk-byte decode, <=200B unknowns."""
    text = ""
    chunks = []
    events = {}
    unknown = []
    resp_members = []
    stream_error = ""
    stream = None
    if isinstance(r, dict):
        try:
            resp_members = sorted([k for k in r.keys() if k != "ResponseMetadata"])[:10]
        except Exception:  # noqa: BLE001
            resp_members = []
        stream = r.get("completion")
    if stream is None:
        return text, chunks, events, unknown, resp_members, stream_error
    try:
        for ev in stream:
            if not isinstance(ev, dict):
                if len(unknown) < 5:
                    unknown.append({"raw": repr(ev)[:200]})
                continue
            ev2 = {k: v for k, v in ev.items() if k != "ResponseMetadata"}
            for nm in ev2.keys():
                events[nm] = events.get(nm, 0) + 1
            chunk = ev2.get("chunk")
            if isinstance(chunk, dict) and chunk.get("bytes") is not None:
                b = chunk.get("bytes")
                try:
                    if isinstance(b, bytes):
                        chunks.append(b.decode("utf-8", "replace"))
                    elif isinstance(b, str):
                        chunks.append(b)
                except Exception:  # noqa: BLE001
                    pass
            else:
                if len(unknown) < 5:
                    unknown.append({"keys": sorted(ev2.keys())[:8],
                                    "raw": json.dumps(ev2, ensure_ascii=False, default=str)[:200]})
    except Exception as e:  # noqa: BLE001
        stream_error = str(e)[:300]
    text = "".join(chunks)
    return text, chunks, events, unknown, resp_members, stream_error


def ia_call(c, stage, extra=None):
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "group": c.get("group"),
           "ak_sha12": c.get("ak_sha12"), "exp_acct_sha12": c.get("exp_acct_sha12"),
           "im_verdict": c.get("im_verdict"), "model": MODELS["opus"],
           "action": "InvokeInlineAgent", "end_session": END_SESSION,
           "instruction_len": len(INSTRUCTION), "input_len": len(INPUT_TEXT)}
    if extra:
        rec.update(extra)
    t = time.time()
    if not reserve():
        rec.update({"status": "skipped"})
        return rec
    CALLS["n"] += 1
    try:
        from botocore.exceptions import ClientError
        rt = client(c, "bedrock-agent-runtime")
        try:
            r = rt.invoke_inline_agent(
                foundationModel=MODELS["opus"],
                instruction=INSTRUCTION,
                inputText=INPUT_TEXT,
                sessionId=sha12(c.get("ak_sha12") or "acct") + "-" + str(int(t)),
                endSession=False,
                enableTrace=False)
            text, chunks, events, unknown, resp_members, stream_error = extract_inline(r)
            reqid = ""
            try:
                reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
            except Exception:  # noqa: BLE001
                pass
            low = text.lower()
            term = TERM_PHRASE in low
            rec.update({"http": 200, "status": 200, "chars": len(text),
                        "chunks": len(chunks), "events": events,
                        "unknown_events": unknown, "resp_members": resp_members,
                        "stream_error": stream_error, "term_phrase": term,
                        "text_head": text[:120].replace("\n", " "),
                        "reqid": reqid, "latency": round(time.time() - t, 3)})
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            msg = e.response.get("Error", {}).get("Message", "")
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            low = msg.lower()
            rec.update({"http": http, "status": "err", "error_code": code, "error": msg[:300],
                        "quarantine": "quarantine" in low,
                        "iam_deny": ("not authorized to perform" in low)
                                    or ("no identity-based policy" in low),
                        "operation_not_allowed": "Operation not allowed" in msg,
                        "maintenance": "maintenance" in low,
                        "reqid": (e.response.get("ResponseMetadata") or {}).get("RequestId", ""),
                        "latency": round(time.time() - t, 3)})
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:300], "latency": round(time.time() - t, 3)})
    return rec


def run_account(c, stage, sink):
    sts_rec, ok = sts_probe(c)
    emit(sink, sts_rec)
    if not ok:
        return {"sts": sts_rec, "ia": None}
    ia = ia_call(c, stage + "_IA", extra={"live_acct_sha12": sts_rec.get("live_acct_sha12")})
    emit(sink, ia)
    return {"sts": sts_rec, "ia": ia}


def phase_preflight():
    payload = load_payload()
    if payload is None:
        return 1
    plan = {
        "intent": INTENT, "tag": TAG, "region": REGION, "models": MODELS,
        "action": "InvokeInlineAgent", "instruction": INSTRUCTION, "input_text": INPUT_TEXT,
        "end_session": END_SESSION,
        "cap": CAP, "fire_budget_s": FIRE_BUDGET, "sync_t0": os.environ.get("SYNC_T0", ""),
        "pc": bool(payload.get("pc")), "n_cands": len(payload["cands"]),
        "planned_max_calls": (2 if payload.get("pc") else 0) + 2 * len(payload["cands"]),
        "at": now_iso(),
    }
    outdir()
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    roster = []
    if payload.get("pc"):
        p = payload["pc"]
        roster.append({"group": p.get("group", "pc"), "ak_sha12": p.get("ak_sha12"),
                       "exp_acct_sha12": p.get("exp_acct_sha12"),
                       "im_verdict": p.get("im_verdict")})
    for c in payload["cands"]:
        roster.append({"group": c.get("group"), "ak_sha12": c.get("ak_sha12"),
                       "exp_acct_sha12": c.get("exp_acct_sha12"),
                       "im_verdict": c.get("im_verdict")})
    json.dump(roster, open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    print("preflight ok: pc=%s cands=%d cap=%d t0=%s" % (
        bool(payload.get("pc")), len(payload["cands"]), CAP, plan["sync_t0"]))
    return 0


def wait_t0():
    t0 = t0_epoch()
    if not t0:
        print("WARN: no SYNC_T0; firing immediately")
        return
    while True:
        left = t0 - time.time()
        if left <= 0:
            break
        print("wait %.0fs to T0 (%s)" % (left, os.environ.get("SYNC_T0")))
        time.sleep(min(left, 60))
    print("T0 reached at %s" % now_iso())


def phase_fire():
    payload = load_payload()
    if payload is None:
        return 1
    wait_t0()
    stamp = os.path.join(OUT, "fire_started.stamp")
    if os.path.exists(stamp):
        marker("fire_skip_duplicate")
        print("SKIP: fire already started in this job")
        return 0
    with open(stamp, "w") as _sf:
        _sf.write(now_iso() + "\n")
    marker("fire_start", used=CALLS["n"], cap=CAP, t0=os.environ.get("SYNC_T0", ""))
    pc = payload.get("pc")
    cands = payload.get("cands") or []
    ia200 = []

    # S0: positive control (its OptimizePrompt is NFIRE-proven 200 => method sanity anchor)
    if pc:
        try:
            r = run_account(pc, "S0", "fires_s0.jsonl")
        except Exception as e:  # noqa: BLE001
            marker("account_exc", group="pc", ak_sha12=pc.get("ak_sha12"), error=str(e)[:200])
            r = {}
        if r.get("ia") and r["ia"].get("status") == 200:
            ia200.append(pc)
            marker("pc_ia_200", chars=r["ia"].get("chars"))
        else:
            ia = r.get("ia") or {}
            marker("pc_not_200", status=ia.get("status"), http=ia.get("http"),
                   error_code=ia.get("error_code"),
                   note="positive control not 200 => verdict must flag methodological risk")
    else:
        marker("no_pc")

    # S1: per candidate, serial + jitter; one bad account can never abort the loop
    stopped = False
    for i, c in enumerate(cands):
        if CALLS["n"] >= CAP or (t0_epoch() and time.time() > deadline_epoch()):
            marker("budget_stop_s1", idx=i, used=CALLS["n"])
            stopped = True
            break
        try:
            r = run_account(c, "S1", "fires_s1.jsonl")
        except Exception as e:  # noqa: BLE001
            marker("account_exc", group=c.get("group"), ak_sha12=c.get("ak_sha12"),
                   error=str(e)[:200])
            r = {}
        if r.get("ia") and r["ia"].get("status") == 200:
            ia200.append(c)
        if i < len(cands) - 1:
            jitter = round(random.uniform(2, 5), 2)
            time.sleep(jitter)
            marker("jitter", sec=jitter, after_group=c.get("group"))
    if stopped:
        marker("s1_incomplete")

    marker("fire_done", used=CALLS["n"], cap=CAP, ia200=len(ia200))
    return 0


def phase_sum():
    outdir()
    agg = {"intent": INTENT, "tag": TAG, "at": now_iso(), "used": CALLS["n"], "cap": CAP}
    stages = {}
    errs = []
    chars_sum = 0
    for name in ("fires_s0.jsonl", "fires_s1.jsonl"):
        p = os.path.join(OUT, name)
        if not os.path.exists(p):
            continue
        for line in open(p):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            st = r.get("stage")
            if st == "STS" or (st or "").endswith("_STS"):
                key = "STS"
            else:
                key = st or "?"
            d = stages.setdefault(key, {"n": 0, "http200": 0, "err": 0, "chars": 0, "events": {}})
            d["n"] += 1
            if r.get("status") == 200:
                d["http200"] += 1
            if r.get("status") == "err":
                d["err"] += 1
                errs.append({"ak_sha12": r.get("ak_sha12"), "stage": st,
                             "code": r.get("error_code"), "error": (r.get("error") or "")[:160],
                             "quarantine": bool(r.get("quarantine")),
                             "iam_deny": bool(r.get("iam_deny"))})
            if isinstance(r.get("chars"), int):
                d["chars"] += r["chars"]
                chars_sum += r["chars"]
            ev = r.get("events")
            if isinstance(ev, dict):
                for k, v in ev.items():
                    if isinstance(v, int):
                        d["events"][k] = d["events"].get(k, 0) + v
    agg["stages"] = stages
    agg["chars_sum"] = chars_sum
    agg["errors"] = errs[:20]
    agg["sync_t0"] = os.environ.get("SYNC_T0", "")
    agg["deadline"] = datetime.fromtimestamp(deadline_epoch(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") if t0_epoch() else ""
    json.dump(agg, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print(json.dumps(agg, ensure_ascii=False)[:1200])
    return 0


def main():
    print("STAGE=%s tag=%s intent=%s cap=%d at=%s" % (STAGE, TAG, INTENT, CAP, now_iso()))
    if STAGE == "PREFLIGHT":
        return phase_preflight()
    if STAGE == "WAIT":
        wait_t0()
        return 0
    if STAGE == "FIRE":
        return phase_fire()
    if STAGE == "SUM":
        return phase_sum()
    print("unknown STAGE %s" % STAGE)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
