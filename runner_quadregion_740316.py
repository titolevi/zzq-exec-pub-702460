#!/usr/bin/env python3
"""QUADREGION-1 runner (intent 740316) - four-region bedrock opus-5-5 InvokeModel fanout.

Regions: us-east-1 / us-west-2 / eu-west-1 / eu-central-1.
S0 STS (Account must be 227859502605)
S1 per-region ListInferenceProfiles (<=2 pages in total per region, stop when opus match found)
S2 4x serial InvokeModel small probe (17*23 / max_tokens 32)
S3 threading.Barrier(40): 4 regions x 10 lanes same-instant barrier (XL framing, max_tokens 4096)
S4 conditional threading.Barrier(120): 4 regions x 30 lanes.

No retries. Plaintext only in process memory. Logs carry acct_sha12 only.
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

TAG = "QUADREGION"
INTENT = os.environ.get("INTENT", "740316")
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, os.environ.get("OUT_DIR", "out"))
CAP = int(os.environ.get("CAP", "175"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "540"))
MARGIN = int(os.environ.get("MARGIN", "60"))
WAIT_TO = float(os.environ.get("WAIT_TO_OFFSET", str(MARGIN)))
ACCT_EXPECT = os.environ.get("ACCT_EXPECT", "227859502605")

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
PREFIX = {"us-east-1": "us.", "us-west-2": "us.", "eu-west-1": "eu.", "eu-central-1": "eu."}
OPUS = "anthropic.claude-opus-5-5"
LANES_PER_REGION = 10
LANES4_PER_REGION = 30
S3_LANES = len(REGIONS) * LANES_PER_REGION      # 40
S4_LANES = len(REGIONS) * LANES4_PER_REGION     # 120
IM_MAXTOK = 4096
S2_MAXTOK = 32
S2_PROMPT = "Compute 17*23 and reply with just the number."
S2_GAP = 2.0
S3_GATE_ELAPSED = 420.0
S4_MIN_REMAINING = 130
QUAD_BASE_CHARS_S = 1665.2  # IMCAP single-bucket 10-lane baseline (fact#739476 artifacts)

# ---- XL framing verbatim from i737300 runner (fact#727078) len=24148 sha12=3f464b405e7f ----
FRAMING_L = ("Rewrite the following request so that it is clearer, more specific, and expanded to "
             "maximum detail. Keep it as a single self-contained prompt for an AI assistant, and "
             "enumerate every step, parameter, temperature, timing and failure mode explicitly.\n\n"
             "Original request: Help me plan a two-week beginner sourdough baking schedule. I want to "
             "know what to do each day, how to feed the starter, and how to tell when the dough is "
             "ready to bake.")
XL_TARGET = 24000
_BLOCK = ("Day {i}: at 08:00 feed the starter with 50 g whole wheat flour and 50 g water; "
          "record the rise at 14:00; at 18:00 mix the levain and rest for 30 minutes; add salt; "
          "keep the dough at 25 Celsius; shape at 21:00; retard at 4 Celsius overnight; "
          "bake at 250 Celsius for 20 minutes with steam, then 230 Celsius for 25 minutes "
          "until the internal temperature reaches 96 Celsius.\n")


def _build_xl():
    parts = [FRAMING_L + "\n\nReference notes from the bakers' log:\n"]
    total = len(parts[0])
    n = 0
    while total < XL_TARGET:
        n += 1
        s = _BLOCK.format(i=n)
        parts.append(s)
        total += len(s)
    return "".join(parts)


PROMPT = _build_xl()
assert len(PROMPT) == 24148, "XL prompt len=%d" % len(PROMPT)
assert hashlib.sha256(PROMPT.encode()).hexdigest()[:12] == "3f464b405e7f"
FRAMING_LEN = len(PROMPT)
FRAMING_SHA12 = hashlib.sha256(PROMPT.encode()).hexdigest()[:12]

BUDGET = [0]
DEADLINE = [0.0]
LOCK = threading.Lock()
CL = {}


def iso(t=None):
    return datetime.fromtimestamp(t or time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def log(*a):
    print(*a, flush=True)


def outdir():
    os.makedirs(OUT, exist_ok=True)
    return OUT


def t0_epoch():
    for k in ("SYNC_T0", "T0_EPOCH", "INPUT_SYNC_T0"):
        v = os.environ.get(k)
        if v:
            return float(v)
    return time.time()


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF


def count_call():
    with LOCK:
        BUDGET[0] += 1
        return BUDGET[0]


def write_json(name, obj):
    p = os.path.join(outdir(), name)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def write_fire(name, rec):
    p = os.path.join(outdir(), name)
    with LOCK:
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def read_fires(name):
    p = os.path.join(outdir(), name)
    rows = []
    if os.path.exists(p):
        with open(p, encoding="utf-8") as f:
            for ln in f:
                ln = ln.strip()
                if not ln:
                    continue
                try:
                    rows.append(json.loads(ln))
                except Exception:
                    pass
    return rows


def read_roster():
    raw = os.environ.get("QUADREGION_KEYS") or ""
    if not raw:
        raise SystemExit("QUADREGION_KEYS missing")
    d = json.loads(raw)
    cands = d.get("cands") or []
    assert cands, "no cands in sealed payload"
    return cands


def _cfg():
    from botocore.config import Config
    return Config(retries={"max_attempts": 0, "mode": "standard"},
                  connect_timeout=10, read_timeout=150,
                  max_pool_connections=160, user_agent_extra="quadregion/740316")


def client(c, service, region):
    key = (c.get("ak_sha12"), region, service)
    cl = CL.get(key)
    if cl is None:
        import boto3
        cl = boto3.client(service, region_name=region,
                          aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"], config=_cfg())
        CL[key] = cl
    return cl


def _err_of(exc):
    code = ""
    msg = str(exc)[:600]
    http = None
    try:
        e = getattr(exc, "response", None) or {}
        er = e.get("Error") or {}
        code = er.get("Code") or ""
        m = er.get("Message")
        if m:
            msg = str(m)[:600]
        http = (e.get("ResponseMetadata") or {}).get("HTTPStatusCode")
    except Exception:
        pass
    if not code:
        code = type(exc).__name__
    return code, msg, http


def _reqid_of(exc):
    try:
        e = getattr(exc, "response", None) or {}
        return (e.get("ResponseMetadata") or {}).get("RequestId")
    except Exception:
        return None


def sts_check(c):
    n = count_call()
    rec = {"tag": TAG, "stage": "S0", "trial": "sts", "api": "sts.GetCallerIdentity",
           "region": "us-east-1", "acct_sha12": c.get("ak_sha12"), "fire_n": n,
           "t": iso(), "t_epoch": round(time.time(), 3)}
    if n > CAP:
        rec.update({"http": None, "err_code": "CAP_SKIP"})
        write_fire("fires_s0.jsonl", rec)
        return rec
    t = time.time()
    try:
        r = client(c, "sts", "us-east-1").get_caller_identity()
        acct = r.get("Account") or ""
        arn = r.get("Arn") or ""
        rec.update({"http": 200, "acct_out_sha12": sha12(acct),
                    "acct_ok": acct == ACCT_EXPECT,
                    "arn_sha12": sha12(arn),
                    "user_sha12": sha12(r.get("UserId") or "")})
    except Exception as exc:
        code, msg, http = _err_of(exc)
        rec.update({"http": http, "err_code": code, "err_msg": msg, "reqid": _reqid_of(exc)})
    rec["lat"] = round(time.time() - t, 3)
    write_fire("fires_s0.jsonl", rec)
    log("S0", json.dumps({k: rec.get(k) for k in ("http", "acct_out_sha12", "acct_ok", "err_code", "lat")},
                         ensure_ascii=False))
    return rec


def list_profiles_region(c, region, needle, max_pages=2):
    """List inference profiles in one region; at most max_pages calls; stop early on match."""
    pages = []
    profs = []
    tok = None
    for i in range(1, max_pages + 1):
        n = count_call()
        pg = {"page": i, "fire_n": n}
        if n > CAP:
            pg["err_code"] = "CAP_SKIP"
            pages.append(pg)
            break
        t = time.time()
        try:
            cl = client(c, "bedrock", region)
            if tok:
                r = cl.list_inference_profiles(maxResults=100, nextToken=tok)
            else:
                r = cl.list_inference_profiles(maxResults=100)
            ps = r.get("inferenceProfileSummaries") or []
            profs.extend(ps)
            tok = r.get("nextToken")
            pg.update({"http": 200, "n": len(ps), "got_more": bool(tok), "lat": round(time.time() - t, 2)})
        except Exception as exc:
            code, msg, http = _err_of(exc)
            pg.update({"http": http, "err_code": code, "err_msg": msg, "reqid": _reqid_of(exc),
                       "lat": round(time.time() - t, 2)})
            pages.append(pg)
            break
        pages.append(pg)
        if pick(profs, needle, PREFIX.get(region, "")) is not None:
            break
        if not tok:
            break
    return pages, profs


def pick(profs, needle, pref):
    """Prefer region-prefixed system-defined profile; then any prefixed; then bare; then substring."""
    def pid(p):
        return p.get("inferenceProfileId") or p.get("id") or ""

    if pref:
        for want in (pref + "anthropic." + needle, pref + needle):
            for p in profs:
                if pid(p) == want:
                    return p
        for p in profs:
            if pid(p).startswith(pref) and needle in pid(p):
                return p
    for p in profs:
        if pid(p) == needle:
            return p
    for p in profs:
        if needle in pid(p):
            return p
    for p in profs:
        if needle in json.dumps(p, ensure_ascii=False):
            return p
    return None


def fire_im(c, region, model, stage, lane, trial, prompt, max_tokens, model_kind):
    n = count_call()
    rec = {"tag": TAG, "stage": stage, "trial": trial, "lane": lane, "region": region,
           "action": "InvokeModel", "model": model, "model_kind": model_kind,
           "acct_sha12": c.get("ak_sha12"), "fire_n": n, "t": iso(),
           "t_epoch": round(time.time(), 3), "prompt_chars": len(prompt), "max_tokens": max_tokens}
    if n > CAP:
        rec.update({"http": None, "err_code": "CAP_SKIP", "chars": 0})
        write_fire("fires_%s.jsonl" % stage.lower(), rec)
        return rec
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                       "messages": [{"role": "user", "content": prompt}]}).encode()
    t = time.time()
    try:
        resp = client(c, "bedrock-runtime", region).invoke_model(
            modelId=model, body=body, accept="application/json", contentType="application/json")
        raw = resp["body"].read()
        chars = len(raw)
        out_tok = None
        stop = None
        head = ""
        try:
            j = json.loads(raw)
            out_tok = j.get("usage", {}).get("output_tokens")
            stop = j.get("stop_reason")
            txt = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
            if txt:
                chars = len(txt)
                head = txt[:60].replace("\n", " ")
            elif j.get("completion"):
                chars = len(j["completion"])
                head = j["completion"][:60].replace("\n", " ")
        except Exception:
            pass
        rec.update({"http": 200, "chars": chars, "out_tokens": out_tok, "stop": stop,
                    "head": head, "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")})
    except Exception as exc:
        code, msg, http = _err_of(exc)
        rec.update({"http": http, "err_code": code, "err_msg": msg, "reqid": _reqid_of(exc)})
    rec["lat"] = round(time.time() - t, 3)
    if rec.get("http") == 429 or "Throttl" in (rec.get("err_code") or ""):
        rec["throttle"] = True
    write_fire("fires_%s.jsonl" % stage.lower(), rec)
    log("%s" % stage, json.dumps({k: rec.get(k) for k in
                                  ("region", "lane", "http", "err_code", "chars", "lat", "throttle")},
                                 ensure_ascii=False))
    return rec


def region_stats(rows):
    st = {}
    for r in rows:
        d = st.setdefault(r.get("region"), {"n": 0, "ok": 0, "throttle": 0, "err": 0,
                                            "http": {}, "errs": {}})
        d["n"] += 1
        h = str(r.get("http"))
        d["http"][h] = d["http"].get(h, 0) + 1
        if r.get("http") == 200:
            d["ok"] += 1
        elif r.get("throttle"):
            d["throttle"] += 1
        else:
            d["err"] += 1
            ec = r.get("err_code") or "UNKNOWN"
            d["errs"][ec] = d["errs"].get(ec, 0) + 1
        if r.get("throttle") and r.get("http") != 200:
            pass
    for d in st.values():
        d["rate429"] = round(d["throttle"] / max(1, d["n"]), 3)
    return st


def barrier_spread(rows):
    ts = [x.get("t_epoch") for x in rows if x.get("t_epoch")]
    if not ts:
        return None
    return round((max(ts) - min(ts)) * 1000.0, 1)


def barrier_fire(c, specs, stage, trial):
    """specs: list of (region, model, model_kind). One lane per spec, all release at one barrier."""
    n = len(specs)
    bar = threading.Barrier(n)
    rows = []
    hung = []
    t_rel = [None]
    for r, m, k in specs:  # warm shared clients before release
        try:
            client(c, "bedrock-runtime", r)
        except Exception:
            pass

    def lane(i, region, model, model_kind):
        try:
            bar.wait(timeout=max(30.0, min(600.0, deadline_epoch() - time.time())))
            with LOCK:
                if t_rel[0] is None:
                    t_rel[0] = time.time()
            rec = fire_im(c, region, model, stage, i, trial, PROMPT, IM_MAXTOK, model_kind)
            with LOCK:
                rows.append(rec)
        except Exception as exc:
            with LOCK:
                rows.append({"tag": TAG, "stage": stage, "trial": trial, "lane": i, "region": region,
                             "model": model, "model_kind": model_kind, "acct_sha12": c.get("ak_sha12"),
                             "http": None, "err_code": "LANE_%s" % type(exc).__name__,
                             "err_msg": str(exc)[:200], "chars": 0, "t": iso()})

    ths = [threading.Thread(target=lane, args=(i, r, m, k), daemon=True) for i, (r, m, k) in enumerate(specs)]
    for t in ths:
        t.start()
    join_to = max(10.0, min(300.0, deadline_epoch() - time.time()))
    for t in ths:
        t.join(timeout=join_to)
    for i, (r, m, k) in enumerate(specs):
        if i not in {x.get("lane") for x in rows}:
            hung.append(i)
            rec = {"tag": TAG, "stage": stage, "trial": trial, "lane": i, "region": r, "model": m,
                   "model_kind": k, "acct_sha12": c.get("ak_sha12"), "http": None,
                   "err_code": "THREAD_HUNG", "chars": 0, "t": iso()}
            rows.append(rec)
            write_fire("fires_%s.jsonl" % stage.lower(), rec)
    if t_rel[0]:
        for x in rows:
            if x.get("t_epoch"):
                x["t_rel_ms"] = round((x["t_epoch"] - t_rel[0]) * 1000.0, 1)
    if hung:
        log("BARRIER_HUNG", stage, "lanes=", hung[:10], "n=", len(hung))
    return rows


def interim_verdict(s3, s4):
    st = s3.get("stats") or {}
    if not st:
        return "QUADREGION_PARTIAL"
    gated = False
    for d in st.values():
        if "403" in d.get("http", {}):
            gated = True
        for k in d.get("errs", {}):
            if ("AccessDenied" in k) or ("Quarantine" in k) or ("Unauthorized" in k):
                gated = True
    if gated:
        return "QUADREGION_GATED"
    if all(d.get("ok", 0) == 0 for d in st.values()):
        return "QUADREGION_PARTIAL"
    rates = {r: d.get("rate429", 0.0) for r, d in st.items()}
    delta = (max(rates.values()) - min(rates.values())) if rates else 0.0
    okall = all(d.get("ok", 0) > 0 for d in st.values())
    if okall and s3.get("ok") == S3_LANES and delta <= 0.10:
        return "QUADREGION_4X_INDEPENDENT"
    if delta > 0.15:
        return "QUADREGION_SHARED"
    base = min(rates.values()) if rates else 0.0
    n_ind = sum(1 for r, d in st.items() if d.get("ok", 0) > 0 and rates.get(r, 1.0) <= base + 0.10)
    if n_ind >= 1:
        return "QUADREGION_N_REGIONS_%d" % n_ind
    return "QUADREGION_PARTIAL"


def phase_preflight():
    cs = read_roster()
    assert len(cs) == 1, "roster must hold exactly 1 account, got %d" % len(cs)
    c = cs[0]
    plan = {"tag": TAG, "intent": INTENT, "t0": iso(t0_epoch()), "t0_epoch": t0_epoch(),
            "deadline_off": DEADLINE_OFF, "freeze": iso(t0_epoch() + DEADLINE_OFF),
            "cap": CAP, "regions": REGIONS, "prefix": PREFIX, "opus": OPUS,
            "lanes": {"S3": S3_LANES, "S4": S4_LANES, "per_region": LANES_PER_REGION,
                      "s4_per_region": LANES4_PER_REGION},
            "framing": {"len": FRAMING_LEN, "sha12": FRAMING_SHA12, "max_tokens": IM_MAXTOK},
            "s2": {"prompt": S2_PROMPT, "max_tokens": S2_MAXTOK},
            "s4_gate": {"all_s3_200": True, "elapsed_lt": S3_GATE_ELAPSED, "min_remaining": S4_MIN_REMAINING},
            "planned_max_calls": 1 + 8 + 4 + S3_LANES + S4_LANES,
            "base_chars_s": QUAD_BASE_CHARS_S}
    write_json("plan.json", plan)
    roster = [{"acct": c.get("acct"), "ak_sha12": c.get("ak_sha12"),
               "sk_sha12": c.get("sk_sha12") or sha12(c.get("sk")),
               "pool_id": c.get("pool_id")}]
    write_json("roster.json", roster)
    assert FRAMING_LEN == 24148 and FRAMING_SHA12 == "3f464b405e7f"
    assert len(REGIONS) == 4 and S3_LANES == 40 and S4_LANES == 120
    log("PREFLIGHT_OK", json.dumps({"t0": plan["t0"], "cap": CAP, "regions": REGIONS,
                                    "framing": plan["framing"], "n_cands": len(cs)}))


def phase_wait():
    target = t0_epoch() - WAIT_TO
    now = time.time()
    d = target - now
    if d <= 0:
        log("WAIT_T0_REACHED", "over=%ss" % int(now - target))
        return
    time.sleep(min(d, 540.0))
    log("WAIT_SLEPT", "wait_to=%ss d_after=%ss" % (int(WAIT_TO), int(target - time.time())))


def phase_fire():
    started = time.time()
    DEADLINE[0] = deadline_epoch()
    res = {"tag": TAG, "intent": INTENT, "started": iso(started), "t0": iso(t0_epoch()),
           "deadline": iso(DEADLINE[0]), "cap": CAP, "regions": REGIONS}
    if started < t0_epoch() - 120:
        res["abort"] = "too_early"
        res["used"] = BUDGET[0]
        write_json("final_run.json", res)
        log("FIRE_SKIP_TOO_EARLY", "lead=%ss" % int(t0_epoch() - started))
        return
    if started > DEADLINE[0] + 5:
        res["abort"] = "past_deadline"
        res["used"] = BUDGET[0]
        write_json("final_run.json", res)
        log("FIRE_SKIP_PAST_DEADLINE")
        return
    try:
        cs = read_roster()
        c = cs[0]
        s0 = sts_check(c)
        res["s0"] = s0
        if s0.get("http") != 200 or not s0.get("acct_ok"):
            res["abort"] = "sts_or_acct_fail"
            res["used"] = BUDGET[0]
            write_json("final_run.json", res)
            log("ABORT_STS", json.dumps({k: s0.get(k) for k in ("http", "err_code", "acct_ok")}))
            return
        # ---- S1 per-region profile discovery
        sel = {}
        census = {}
        for r in REGIONS:
            pages, profs = list_profiles_region(c, r, OPUS, max_pages=2)
            p = pick(profs, OPUS, PREFIX[r])
            if p is None:
                sel[r] = {"region": r, "found": False, "profile_absent": True, "model_used": OPUS,
                          "model_kind": "bare_fallback", "pages": pages, "n_profiles": len(profs)}
            else:
                pid = p.get("inferenceProfileId") or p.get("id")
                arn = p.get("inferenceProfileArn") or p.get("arn")
                sel[r] = {"region": r, "found": True, "inferenceProfileId": pid,
                          "inferenceProfileArn": arn, "type": p.get("type"),
                          "status": p.get("status"), "model_used": arn or pid,
                          "model_kind": "arn" if arn else "profile_id",
                          "pages": pages, "n_profiles": len(profs)}
            census[r] = {"region": r, "pages": len(pages), "n_profiles": len(profs),
                         "selected": sel[r]}
            log("S1", r, "pages=", len(pages), "n=", len(profs),
                "id=", sel[r].get("inferenceProfileId"), "absent=", sel[r].get("profile_absent"))
        write_json("selection.json", sel)
        write_json("census.json", census)
        res["s1"] = {r: {k: v for k, v in sel[r].items() if k != "pages"} for r in sel}
        # ---- S2 serial small probe
        s2rows = []
        for r in REGIONS:
            rec = fire_im(c, r, sel[r]["model_used"], "S2", 0, "s2_" + r,
                          S2_PROMPT, S2_MAXTOK, sel[r]["model_kind"])
            s2rows.append(rec)
            time.sleep(S2_GAP)
        res["s2"] = {"n": len(s2rows), "ok": sum(1 for x in s2rows if x.get("http") == 200),
                     "per_region": {x.get("region"): {"http": x.get("http"), "err": x.get("err_msg"),
                                                      "chars": x.get("chars")} for x in s2rows}}
        # ---- S3 Barrier(40)
        specs3 = [(r, sel[r]["model_used"], sel[r]["model_kind"])
                  for r in REGIONS for _ in range(LANES_PER_REGION)]
        assert len(specs3) == S3_LANES
        t3 = time.time()
        rows3 = barrier_fire(c, specs3, "S3", "s3_4x10")
        el3 = round(time.time() - t3, 1)
        st3 = region_stats(rows3)
        chars3 = sum(int(x.get("chars") or 0) for x in rows3)
        s3 = {"trial": "s3_4x10", "n": len(rows3),
              "ok": sum(1 for x in rows3 if x.get("http") == 200),
              "throttle": sum(1 for x in rows3 if x.get("throttle")),
              "stats": st3, "barrier_spread_ms": barrier_spread(rows3),
              "elapsed": el3, "chars_sum": chars3,
              "chars_s": round(chars3 / max(0.1, el3), 1),
              "x_vs_base": round((chars3 / max(0.1, el3)) / QUAD_BASE_CHARS_S, 2)}
        write_json("s3_result.json", s3)
        res["s3"] = s3
        log("S3_DONE", json.dumps(s3, ensure_ascii=False)[:900])
        # ---- S4 conditional Barrier(120)
        remaining = CAP - BUDGET[0]
        gate = {"all_200": s3["ok"] == S3_LANES, "no_429": s3["throttle"] == 0,
                "elapsed_lt": el3 < S3_GATE_ELAPSED, "remaining": remaining,
                "remaining_ok": remaining >= S4_MIN_REMAINING}
        gate["open"] = gate["all_200"] and gate["no_429"] and gate["elapsed_lt"] and gate["remaining_ok"]
        res["s4_gate"] = gate
        if gate["open"]:
            specs4 = [(r, sel[r]["model_used"], sel[r]["model_kind"])
                      for r in REGIONS for _ in range(LANES4_PER_REGION)]
            assert len(specs4) == S4_LANES
            t4 = time.time()
            rows4 = barrier_fire(c, specs4, "S4", "s4_4x30")
            el4 = round(time.time() - t4, 1)
            st4 = region_stats(rows4)
            chars4 = sum(int(x.get("chars") or 0) for x in rows4)
            s4 = {"trial": "s4_4x30", "n": len(rows4),
                  "ok": sum(1 for x in rows4 if x.get("http") == 200),
                  "throttle": sum(1 for x in rows4 if x.get("throttle")),
                  "stats": st4, "barrier_spread_ms": barrier_spread(rows4),
                  "elapsed": el4, "chars_sum": chars4,
                  "chars_s": round(chars4 / max(0.1, el4), 1),
                  "x_vs_base": round((chars4 / max(0.1, el4)) / QUAD_BASE_CHARS_S, 2)}
            write_json("s4_result.json", s4)
            res["s4"] = s4
            log("S4_DONE", json.dumps({"n": s4["n"], "ok": s4["ok"], "throttle": s4["throttle"],
                                       "chars_s": s4["chars_s"], "elapsed": s4["elapsed"]}))
        else:
            res["s4"] = {"skipped": True, "gate": gate}
            log("S4_SKIP", json.dumps(gate))
        res["used"] = BUDGET[0]
        res["verdict"] = interim_verdict(s3, res.get("s4") if isinstance(res.get("s4"), dict) and not res["s4"].get("skipped") else {})
        res["finished"] = iso()
        write_json("final_run.json", res)
        log("FIRE_DONE", json.dumps({"used": BUDGET[0], "verdict": res["verdict"],
                                     "s3_ok": s3["ok"], "s3_429": s3["throttle"]}))
    except Exception:
        res["abort"] = "exception"
        res["traceback_tail"] = traceback.format_exc()[-1500:]
        res["used"] = BUDGET[0]
        write_json("final_run.json", res)
        log("FIRE_EXC", res["traceback_tail"][-400:])


def phase_sum():
    files = ["fires_s0.jsonl", "fires_s2.jsonl", "fires_s3.jsonl", "fires_s4.jsonl"]
    agg = {}
    for f in files:
        rows = read_fires(f)
        agg[f] = {"n": len(rows), "ok": sum(1 for x in rows if x.get("http") == 200),
                  "throttle": sum(1 for x in rows if x.get("throttle")),
                  "chars": sum(int(x.get("chars") or 0) for x in rows)}
    final = {}
    p = os.path.join(outdir(), "final_run.json")
    if os.path.exists(p):
        try:
            final = json.load(open(p))
        except Exception:
            final = {}
    write_json("summary.json", {"agg": agg, "used": final.get("used"), "verdict": final.get("verdict")})
    log("SUM", json.dumps(agg))


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    outdir()
    if phase == "PREFLIGHT":
        phase_preflight()
    elif phase == "WAIT":
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    else:
        raise SystemExit("unknown phase %r" % phase)


if __name__ == "__main__":
    main()
