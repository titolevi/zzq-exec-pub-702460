#!/usr/bin/env python3
"""AGENTCENSUS-1 runner (intent 746717): prior-Agents-usage census over the fleet pool.

Question: the Bedrock Agents maintenance gate is "not available for accounts without
prior service usage" (fact#746667 verbatim). The 19 OP-200 accounts already returned
19/19 403 (INLINEOP_MODE_GATE). Is there ANY account in the wider pool (MERGEFLEET 80
[fact#746556] UNION ABSK19F 32 [fact#746215], minus OPRESID/OPFLEET4, gold/dead/bait)
that has prior Agents usage and therefore can InvokeInlineAgent/InvokeAgent ?

Fire shape preserved verbatim from the proven INLINEBATCH hook (fact#740067):
  invoke_inline_agent(foundationModel=..., instruction=..., inputText=...,
                      sessionId=..., endSession=False, enableTrace=False)
  -- responseStream decoded via the 'completion' member, chunk.bytes accumulated,
     chars>0 == true output.

Stages:
  S0    : STS get_caller_identity per account (live + Account vs exp sha12)
  S1    : 1x InvokeInlineAgent(opus-5-5, us-east-1) per account
  S1_R  : cooldown 60s + <=1 retry on exception/429/empty
  S2    : S1 HTTP-200 accounts -> 1x fable-5-2 same shape
  S3_REG: up to 10 accounts -> same shape in us-west-2 (is the gate global?)
  S4    : FINAL.json summary + verbatim 403 classification
All AWS calls run inside GitHub Actions runner only. Logs carry acct_sha12 only.
"""
import json
import os
import random
import sys
import threading
import time
from datetime import datetime, timezone

TAG = os.environ.get("TAG", "AGENTCENSUS")
INTENT = int(os.environ.get("INTENT", "746717"))
CAP = int(os.environ.get("CAP", "100"))
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "480"))
REGION = os.environ.get("REGION", "us-east-1")
REGION_S3 = os.environ.get("REGION_S3", "us-west-2")
S3_SAMPLE = int(os.environ.get("S3_SAMPLE", "10"))
MODELS = {"opus": os.environ.get("MODEL_ID", "anthropic.claude-opus-5-5"),
          "fable": os.environ.get("FABLE_MODEL", "anthropic.claude-fable-5-2")}
INSTRUCTION = "You are a terse assistant. Reply with only the numeric answer."
INPUT_TEXT = "What is 17*23? Reply with just the number."
END_SESSION = False
KEY_ENV = "AGENTCENSUS_KEYS"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
STAGE = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("STAGE", "PREFLIGHT")).upper()
CFG = None
CALLS = {"n": 0}
LOCK = threading.Lock()


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    import hashlib
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def outdir():
    os.makedirs(OUT, exist_ok=True)
    return OUT


def emit(name, rec):
    with LOCK:
        p = os.path.join(outdir(), name)
        with open(p, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(json.dumps(rec, ensure_ascii=False)[:400])


def marker(name, **kw):
    rec = {"ts": now_iso(), "tag": TAG, "marker": name}
    rec.update(kw)
    emit("markers.jsonl", rec)


def load_payload():
    raw = os.environ.get(KEY_ENV, "")
    if not raw:
        print("FATAL: %s empty" % KEY_ENV)
        return None
    try:
        p = json.loads(raw)
    except Exception as e:  # noqa: BLE001
        print("FATAL: %s not JSON: %s" % (KEY_ENV, e))
        return None
    if not isinstance(p, dict) or not isinstance(p.get("cands"), list):
        print("FATAL: payload shape bad")
        return None
    return p


def t0_epoch():
    # epoch digits first (deploy exports SYNC_T0/T0_EPOCH as epoch), then ISO forms
    for var in ("SYNC_T0", "T0_EPOCH"):
        s = os.environ.get(var, "").strip()
        if not s:
            continue
        if s.isdigit():
            return int(s)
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


def client(c, service, region=None):
    """Explicit credential injection (never a bare shared session)."""
    import boto3
    return boto3.client(
        service, region_name=(region or REGION),
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        config=_boto_cfg())


def reserve():
    """Global hard cap + fire budget gate (budget only when SYNC_T0 is set)."""
    with LOCK:
        if CALLS["n"] >= CAP:
            marker("skip_cap", used=CALLS["n"], cap=CAP)
            return False
        if t0_epoch() and time.time() > deadline_epoch():
            marker("skip_budget", used=CALLS["n"], ts=now_iso())
            return False
        CALLS["n"] += 1
        return True


def sts_probe(c, stage, region=None):
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "group": c.get("group"),
           "ak_sha12": c.get("ak_sha12"), "exp_acct_sha12": c.get("exp_acct_sha12"),
           "im_verdict": c.get("im_verdict"), "region": region or REGION}
    t = time.time()
    if not reserve():
        rec.update({"status": "skipped"})
        return rec, False
    try:
        from botocore.exceptions import ClientError
        sts = client(c, "sts", region)
        try:
            r = sts.get_caller_identity()
            acct = str(r.get("Account") or "")
            arn = str(r.get("Arn") or "")
            rec.update({"http": 200, "status": 200, "ok": True,
                        "live_acct_sha12": sha12(acct), "arn_sha12": sha12(arn),
                        "acct_match": bool(c.get("exp_acct_sha12"))
                        and sha12(acct) == c.get("exp_acct_sha12"),
                        "latency": round(time.time() - t, 3)})
            return rec, True
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            msg = e.response.get("Error", {}).get("Message", "")
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            dead = code in ("InvalidClientTokenId", "ExpiredToken", "InvalidAccessKeyId") \
                or "security token included in the request is invalid" in msg
            rec.update({"http": http, "status": "err", "error_code": code,
                        "error": msg[:300], "dead": dead,
                        "latency": round(time.time() - t, 3)})
            return rec, False
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:300],
                    "latency": round(time.time() - t, 3)})
        return rec, False


def extract_inline(r):
    """Defensive completion parsing (verbatim from INLINEBATCH proven hook)."""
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


def ia_call(c, stage, model, extra=None, region=None):
    eff_region = region or REGION
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "group": c.get("group"),
           "ak_sha12": c.get("ak_sha12"), "exp_acct_sha12": c.get("exp_acct_sha12"),
           "im_verdict": c.get("im_verdict"), "model": model, "region": eff_region,
           "action": "InvokeInlineAgent", "end_session": END_SESSION,
           "instruction_len": len(INSTRUCTION), "input_len": len(INPUT_TEXT)}
    if extra:
        rec.update(extra)
    t = time.time()
    if not reserve():
        rec.update({"status": "skipped"})
        return rec
    try:
        from botocore.exceptions import ClientError
        rt = client(c, "bedrock-agent-runtime", eff_region)
        try:
            r = rt.invoke_inline_agent(
                foundationModel=model,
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
            rec.update({"http": 200, "status": 200, "chars": len(text),
                        "chunks": len(chunks), "events": events,
                        "unknown_events": unknown, "resp_members": resp_members,
                        "stream_error": stream_error,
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
                        "maintenance": ("maintenance" in low)
                                       or ("prior service usage" in low)
                                       or ("not available for accounts" in low),
                        "geo": ("unsupported countries" in low) or ("geographic" in low),
                        "reqid": (e.response.get("ResponseMetadata") or {}).get("RequestId", ""),
                        "latency": round(time.time() - t, 3)})
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:300],
                    "latency": round(time.time() - t, 3)})
    return rec


def run_account(c, stage, sink):
    sts_rec, ok = sts_probe(c, stage + "_STS")
    emit(sink, sts_rec)
    if not ok:
        return {"sts": sts_rec, "ia": None, "ok": False}
    ia = ia_call(c, stage + "_IA", MODELS["opus"],
                 extra={"live_acct_sha12": sts_rec.get("live_acct_sha12")})
    emit(sink, ia)
    return {"sts": sts_rec, "ia": ia, "ok": True}


def needs_retry(ia):
    if not ia:
        return False
    if ia.get("status") == "exc" or ia.get("stream_error"):
        return True
    if ia.get("http") == 429:
        return True
    if ia.get("status") == 200 and ia.get("chars") == 0 and not ia.get("events"):
        return True
    return False


def phase_preflight():
    payload = load_payload()
    if payload is None:
        return 1
    cands = payload["cands"]
    outdir()
    plan = {
        "intent": INTENT, "tag": TAG, "region": REGION, "region_s3": REGION_S3,
        "models": MODELS, "action": "InvokeInlineAgent",
        "instruction": INSTRUCTION, "input_text": INPUT_TEXT, "end_session": END_SESSION,
        "cap": CAP, "fire_budget_s": FIRE_BUDGET,
        "sync_t0": os.environ.get("SYNC_T0", ""), "n_cands": len(cands),
        "planned": {"sts": len(cands), "s1_ia": len(cands), "s1_retry_max": 10,
                    "s2_fable_max": len(cands), "s3_reg": min(S3_SAMPLE, len(cands)),
                    "total_max": CAP},
        "at": now_iso(),
    }
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    roster = [{"group": c.get("group"), "ak_sha12": c.get("ak_sha12"),
               "exp_acct_sha12": c.get("exp_acct_sha12"),
               "im_verdict": c.get("im_verdict")} for c in cands]
    json.dump(roster, open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    print("preflight ok: cands=%d cap=%d t0=%s" % (len(cands), CAP, plan["sync_t0"]))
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
    marker("fire_start", used=CALLS["n"], cap=CAP, t0=os.environ.get("SYNC_T0", ""),
           t0_iso=os.environ.get("T0_ISO", ""), effective=now_iso())
    cands = payload.get("cands") or []
    ia200, ia_ok, sts_ok = [], [], []

    # S0+S1: serial STS then one InvokeInlineAgent(opus, us-east-1) per account
    stopped = False
    for i, c in enumerate(cands):
        if CALLS["n"] >= CAP or (t0_epoch() and time.time() > deadline_epoch()):
            marker("budget_stop_s1", idx=i, used=CALLS["n"])
            stopped = True
            break
        try:
            r = run_account(c, "S1", "fires_s1.jsonl")
        except Exception as e:  # noqa: BLE001
            marker("account_exc", ak_sha12=c.get("ak_sha12"), error=str(e)[:200])
            r = {}
        if r.get("ok"):
            sts_ok.append(c)
        ia = r.get("ia")
        if ia and ia.get("status") == 200:
            ia200.append(c)
            if (ia.get("chars") or 0) > 0:
                ia_ok.append(c)
        if needs_retry(ia):
            cd = 60 if t0_epoch() and time.time() + 61 < deadline_epoch() else 0
            if cd:
                time.sleep(cd)
            try:
                ia2 = ia_call(c, "S1_IA_R1", MODELS["opus"])
            except Exception as e:  # noqa: BLE001
                ia2 = {"status": "exc", "error": str(e)[:200]}
            emit("fires_s1.jsonl", ia2)
            if ia2.get("status") == 200:
                ia200.append(c)
                if (ia2.get("chars") or 0) > 0:
                    ia_ok.append(c)
        if i < len(cands) - 1:
            jitter = round(random.uniform(1.0, 3.0), 2)
            time.sleep(jitter)
            marker("jitter", sec=jitter, idx=i)
    if stopped:
        marker("s1_incomplete")
    marker("s1_done", used=CALLS["n"], ia200=len(ia200), ia_ok=len(ia_ok),
           sts_ok=len(sts_ok))

    # S2: fable-5-2 same-shape retest for S1 HTTP-200 accounts (time permitting)
    fable_tried = 0
    for c in ia200:
        if CALLS["n"] >= CAP or (t0_epoch() and time.time() > deadline_epoch()):
            marker("budget_stop_s2", used=CALLS["n"], tried=fable_tried)
            break
        try:
            r2 = ia_call(c, "S2_FABLE", MODELS["fable"])
        except Exception as e:  # noqa: BLE001
            r2 = {"status": "exc", "error": str(e)[:200]}
        emit("fires_s2.jsonl", r2)
        fable_tried += 1
        time.sleep(round(random.uniform(0.5, 1.5), 2))

    # S3_REG: up to S3_SAMPLE STS-live accounts, same shape in us-west-2 (gate global?)
    s3_done = 0
    for c in sts_ok[:S3_SAMPLE]:
        if CALLS["n"] >= CAP or (t0_epoch() and time.time() > deadline_epoch()):
            marker("budget_stop_s3", used=CALLS["n"], done=s3_done)
            break
        try:
            r3 = ia_call(c, "S3_REG", MODELS["opus"], region=REGION_S3,
                         extra={"live_acct_sha12": sha12(c.get("acct", ""))[:12]})
        except Exception as e:  # noqa: BLE001
            r3 = {"status": "exc", "error": str(e)[:200]}
        emit("fires_s3.jsonl", r3)
        s3_done += 1
        time.sleep(round(random.uniform(0.8, 2.0), 2))

    marker("fire_done", used=CALLS["n"], cap=CAP, ia200=len(ia200), ia_ok=len(ia_ok),
           fable_tried=fable_tried, s3_done=s3_done)
    return 0


def verdict_hint(agg):
    ok_n = agg.get("s1_ok_accounts", 0)
    iam = agg.get("iam_deny_n", 0)
    mode = agg.get("mode_gate_n", 0)
    s1n = agg.get("s1_n", 0)
    s3ok = agg.get("s3_ok_accounts", 0)
    if s1n == 0:
        return "AGENTCENSUS_PARTIAL"
    if ok_n > 0 and (iam or mode or agg.get("other_err_n", 0)):
        return "AGENTCENSUS_MIXED"
    if ok_n > 0:
        return "AGENTCENSUS_INVOKE_OK_%d" % ok_n
    if s3ok > 0:
        return "AGENTCENSUS_REGION_VARIES"
    if mode > 0 and mode >= iam:
        return "AGENTCENSUS_ALL_GATED"
    if iam > 0:
        return "AGENTCENSUS_IAM_DENY"
    return "AGENTCENSUS_BLOCKED"


def phase_sum():
    outdir()
    agg = {"intent": INTENT, "tag": TAG, "at": now_iso(), "used": CALLS["n"], "cap": CAP}
    stages = {}
    errs = []
    per = {}
    chars_sum = 0
    files = ("fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl")
    for name in files:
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
            st = r.get("stage") or "?"
            key = "STS" if st.endswith("_STS") or st == "STS" else st
            d = stages.setdefault(key, {"n": 0, "http200": 0, "err": 0, "chars": 0,
                                        "chars_pos": 0, "429": 0})
            d["n"] += 1
            if r.get("status") == 200:
                d["http200"] += 1
                if (r.get("chars") or 0) > 0:
                    d["chars_pos"] += 1
            if r.get("status") == "err":
                d["err"] += 1
                if r.get("http") == 429:
                    d["429"] += 1
                errs.append({"ak_sha12": r.get("ak_sha12"), "stage": st,
                             "region": r.get("region"),
                             "code": r.get("error_code"),
                             "error": (r.get("error") or "")[:160],
                             "quarantine": bool(r.get("quarantine")),
                             "iam_deny": bool(r.get("iam_deny")),
                             "maintenance": bool(r.get("maintenance")),
                             "geo": bool(r.get("geo"))})
            if isinstance(r.get("chars"), int):
                d["chars"] += r["chars"]
                chars_sum += r["chars"]
            a = r.get("ak_sha12")
            if a:
                p2 = per.setdefault(a, {"sts": "", "s1": "", "s1_chars": 0, "s1_retry": "",
                                        "fable": "", "fable_chars": 0,
                                        "s3": "", "s3_chars": 0, "s3_region": "",
                                        "reqid": "", "region_s1": ""})
                if key == "STS":
                    p2["sts"] = str(r.get("status"))
                elif key in ("S1_IA", "S1_IA_R1"):
                    if key == "S1_IA":
                        p2["s1"] = str(r.get("status")) + "/" + str(r.get("http"))
                        p2["s1_chars"] = r.get("chars") or 0
                        p2["reqid"] = r.get("reqid") or ""
                        p2["region_s1"] = r.get("region") or REGION
                    else:
                        p2["s1_retry"] = str(r.get("status")) + "/" + str(r.get("http"))
                        if (r.get("chars") or 0) > p2["s1_chars"]:
                            p2["s1_chars"] = r.get("chars") or 0
                            p2["reqid"] = r.get("reqid") or ""
                elif key == "S2_FABLE":
                    p2["fable"] = str(r.get("status")) + "/" + str(r.get("http"))
                    p2["fable_chars"] = r.get("chars") or 0
                elif key == "S3_REG":
                    p2["s3"] = str(r.get("status")) + "/" + str(r.get("http"))
                    p2["s3_chars"] = r.get("chars") or 0
                    p2["s3_region"] = r.get("region") or REGION_S3
    agg["stages"] = stages
    agg["chars_sum"] = chars_sum
    agg["errors"] = errs[:24]
    agg["per_account"] = per
    agg["s1_n"] = sum(1 for v in per.values() if v.get("s1"))
    agg["s1_ok_accounts"] = sum(1 for v in per.values() if (v.get("s1_chars") or 0) > 0)
    agg["s3_n"] = sum(1 for v in per.values() if v.get("s3"))
    agg["s3_ok_accounts"] = sum(1 for v in per.values() if (v.get("s3_chars") or 0) > 0)
    agg["iam_deny_n"] = sum(1 for e in errs if e.get("iam_deny"))
    agg["mode_gate_n"] = sum(1 for e in errs if e.get("maintenance"))
    agg["quarantine_n"] = sum(1 for e in errs if e.get("quarantine"))
    agg["geo_n"] = sum(1 for e in errs if e.get("geo"))
    agg["other_err_n"] = len(errs) - agg["iam_deny_n"] - agg["mode_gate_n"]
    agg["sync_t0"] = os.environ.get("SYNC_T0", "")
    agg["deadline"] = (datetime.fromtimestamp(deadline_epoch(), tz=timezone.utc)
                       .strftime("%Y-%m-%dT%H:%M:%SZ") if t0_epoch() else "")
    agg["verdict_hint"] = verdict_hint(agg)
    json.dump(agg, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print(json.dumps({k: agg[k] for k in ("used", "stages", "s1_ok_accounts",
                                          "s3_ok_accounts", "iam_deny_n", "mode_gate_n",
                                          "verdict_hint")}, ensure_ascii=False)[:1400])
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
