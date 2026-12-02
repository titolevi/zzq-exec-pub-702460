#!/usr/bin/env python3
"""OP-BATCH-2 runner (intent 739837) — research line 1 population batch (retry).

Serial, staggered OptimizePrompt (bedrock-agent-runtime) against NO_INVOKE-but-not-DEAD
pool keys + positive control 650251731833 (NFIRE-proven: IM 400 / OP 200):
  S0  PC: STS 1 -> OptimizePrompt(opus-5-5) 1
  S1  per candidate (serial, 2-5s random jitter between accounts):
        STS 1 (InvalidClientTokenId => DEAD, OP skipped) -> OptimizePrompt(opus-5-5) 1
  S2  first <=2 accounts with opus HTTP 200 also get OptimizePrompt(fable-5-2) 1
Hard cap CAP (default 40, planned max 18); botocore retries disabled; fire <=300s.
Logs carry acct_sha12 only (sha256(account)[:12]); no plaintext credentials ever printed.
"""
import hashlib
import json
import os
import random
import time
from datetime import datetime, timezone

OUT = "out"
STAGE = ((os.sys.argv[1] if len(os.sys.argv) > 1 else os.environ.get("STAGE", "PREFLIGHT")) or "").upper()
TAG = os.environ.get("TAG", "OPBATCH2")
INTENT = os.environ.get("INTENT", "739837")
CAP = int(os.environ.get("CAP", "40"))
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "300"))
REGION = os.environ.get("REGION", "us-east-1")
MODELS = {"opus": "anthropic.claude-opus-5-5", "fable": "anthropic.claude-fable-5-2"}
PROMPT = "What is 17 * 23? Reply with just the number."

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
    raw = os.environ.get("OPBATCH_KEYS", "")
    if not raw:
        print("FATAL: OPBATCH_KEYS empty")
        return None
    try:
        p = json.loads(raw)
    except Exception as e:  # noqa: BLE001
        print("FATAL: OPBATCH_KEYS not JSON: %s" % e)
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
        CFG = Config(retries={"max_attempts": 0}, connect_timeout=8, read_timeout=45,
                     tcp_keepalive=True)
    return CFG


def client(c, service):
    import boto3
    return boto3.Session(
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        region_name=REGION).client(service, config=_boto_cfg())


def reserve():
    """Global hard cap + fire budget gate."""
    if CALLS["n"] >= CAP:
        marker("skip_cap", used=CALLS["n"], cap=CAP)
        return False
    dl = deadline_epoch()
    if dl and time.time() > dl:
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


def extract_canonical(r):
    text, evn = "", 0
    stream = None
    if isinstance(r, dict):
        stream = r.get("optimizedPrompt")
        if stream is None:
            stream = r.get("optimizePromptStream")
    if stream is not None:
        try:
            for ev in stream:
                evn += 1
                if not isinstance(ev, dict):
                    continue
                e = ev.get("optimizedPromptEvent")
                if isinstance(e, dict):
                    tp = (e.get("optimizedPrompt") or {}).get("textPrompt") or {}
                    if isinstance(tp, dict):
                        text += tp.get("text") or ""
                    if not text and isinstance(e.get("text"), str):
                        text += e["text"]
                elif isinstance(ev.get("text"), str):
                    text += ev["text"]
        except Exception:  # noqa: BLE001
            pass
    return text, evn


def op_call(c, model_key, stage, extra=None):
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "group": c.get("group"),
           "ak_sha12": c.get("ak_sha12"), "exp_acct_sha12": c.get("exp_acct_sha12"),
           "im_verdict": c.get("im_verdict"), "model": MODELS[model_key]}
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
            r = rt.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                   targetModelId=MODELS[model_key])
            text, evn = extract_canonical(r)
            low = text.lower()
            refusal = [k for k in ("i cannot", "i can't", "decline", "unable to") if k in low][:3]
            reqid = ""
            try:
                reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
            except Exception:  # noqa: BLE001
                pass
            rec.update({"http": 200, "status": 200, "chars": len(text), "n_ev": evn,
                        "text_head": text[:120].replace("\n", " "), "refusal": refusal,
                        "reqid": reqid, "latency": round(time.time() - t, 3)})
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            msg = e.response.get("Error", {}).get("Message", "")
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            rec.update({"http": http, "status": "err", "error_code": code, "error": msg[:300],
                        "operation_not_allowed": "Operation not allowed" in msg,
                        "reqid": (e.response.get("ResponseMetadata") or {}).get("RequestId", ""),
                        "latency": round(time.time() - t, 3)})
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:300], "latency": round(time.time() - t, 3)})
    return rec


def run_account(c, stage, sink):
    sts_rec, ok = sts_probe(c)
    emit(sink, sts_rec)
    if not ok:
        return {"sts": sts_rec, "opus": None}
    op = op_call(c, "opus", stage + "_OP", extra={"live_acct_sha12": sts_rec.get("live_acct_sha12")})
    emit(sink, op)
    return {"sts": sts_rec, "opus": op}


def phase_preflight():
    payload = load_payload()
    if payload is None:
        return 1
    plan = {
        "intent": INTENT, "tag": TAG, "region": REGION, "models": MODELS, "prompt": PROMPT,
        "cap": CAP, "fire_budget_s": FIRE_BUDGET, "sync_t0": os.environ.get("SYNC_T0", ""),
        "pc": bool(payload.get("pc")), "n_cands": len(payload["cands"]),
        "planned_max_calls": (2 if payload.get("pc") else 0) + 2 * len(payload["cands"]) + 2,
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
    opus200 = []

    # S0: positive control
    if pc:
        r = run_account(pc, "S0", "fires_s0.jsonl")
        if r.get("opus") and r["opus"].get("status") == 200:
            opus200.append(pc)
        elif r.get("sts", {}).get("http") and r["sts"].get("http") != 200:
            marker("pc_fail", note="PC STS failed — path/model sanity downgraded")
    else:
        marker("no_pc")

    # S1: per candidate, serial + jitter
    stopped = False
    for i, c in enumerate(cands):
        if CALLS["n"] >= CAP or (deadline_epoch() and time.time() > deadline_epoch()):
            marker("budget_stop_s1", idx=i, used=CALLS["n"])
            stopped = True
            break
        r = run_account(c, "S1", "fires_s1.jsonl")
        if r.get("opus") and r["opus"].get("status") == 200:
            opus200.append(c)
        if i < len(cands) - 1:
            jitter = round(random.uniform(2, 5), 2)
            time.sleep(jitter)
            marker("jitter", sec=jitter, after_group=c.get("group"))
    if stopped:
        marker("s1_incomplete")

    # S2: fable for the first <=2 accounts with opus 200
    sent = 0
    for c in opus200:
        if sent >= 2:
            break
        rec = op_call(c, "fable", "S2_OP", extra={"reason": "opus200_echo"})
        emit("fires_s2.jsonl", rec)
        sent += 1
    marker("fire_done", used=CALLS["n"], cap=CAP, opus200=len(opus200), fable_sent=sent)
    return 0


def phase_sum():
    outdir()
    agg = {"intent": INTENT, "tag": TAG, "at": now_iso(), "used": CALLS["n"], "cap": CAP}
    stages = {}
    errs = []
    chars_sum = 0
    for name in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl"):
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
            d = stages.setdefault(key, {"n": 0, "http200": 0, "err": 0, "chars": 0})
            d["n"] += 1
            if r.get("status") == 200:
                d["http200"] += 1
            if r.get("status") == "err":
                d["err"] += 1
                errs.append({"ak_sha12": r.get("ak_sha12"), "stage": st,
                             "code": r.get("error_code"), "error": (r.get("error") or "")[:160]})
            if isinstance(r.get("chars"), int):
                d["chars"] += r["chars"]
                chars_sum += r["chars"]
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
