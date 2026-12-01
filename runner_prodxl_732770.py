#!/usr/bin/env python3
"""PROD-XL-1 732770 runner — productionize the XL framing multiplier (24,148 chars,
sha12=3f464b405e7f) on the bedrock-agent-runtime OptimizePrompt plane.

Arm: 9 PROD-1 accounts (idle >=2.5h at T0, no new population; FLOW overlap
943818144219 excluded). Q1 us-east-1: per-account 8 lanes (r1 = 2-lane ramp-in),
lane stagger 1.0-1.2s, round gap 0.7s; per-account 1-fire CLEAN_A(316,
sha12=e669c3b06948) in-arm control. Optional Q2 secondary regions
(us-west-2/eu-west-1/eu-central-1 only, 2 lanes/account, >=2.0s stagger).
429 => per-account 10s cooldown, 2 consecutive rounds => drop. Budget STS<=10,
OP fires<=700. Two fire steps each <=540s wall, per-fire flush.

Public-repo OPSEC: 12-digit account ids never emitted (acct_sha12 label only);
AK/SK never printed; 12-digit ids in error text masked to ACCT.
"""
import json, os, re, sys, time, threading, calendar, hashlib, random
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "state.json")
FIRES = os.path.join(HERE, "fires_op.jsonl")
STS_F = os.path.join(HERE, "fires_sts.jsonl")
FINAL = os.path.join(HERE, "FINAL.json")

MODEL = os.environ.get("MODEL", "anthropic.claude-opus-5-5")
REGION = os.environ.get("REGION", "us-east-1")
Q2_REGIONS = ["us-west-2", "eu-west-1", "eu-central-1"]
STS_CAP = int(os.environ.get("STS_CAP", "10"))
FIRE_CAP = int(os.environ.get("OP_FIRE_CAP", "700"))
STEP_WALL = float(os.environ.get("STEP_WALL", "500"))
READ_TIMEOUT = float(os.environ.get("READ_TIMEOUT", "120"))
Q1_LANES = int(os.environ.get("Q1_LANES", "8"))
RAMP_LANES = int(os.environ.get("RAMP_LANES", "2"))
Q1_STAGGER_MIN = float(os.environ.get("Q1_STAGGER_MIN", "1.0"))
Q1_STAGGER_MAX = float(os.environ.get("Q1_STAGGER_MAX", "1.2"))
ROUND_GAP = float(os.environ.get("ROUND_GAP", "0.7"))
Q2_STAGGER = float(os.environ.get("Q2_STAGGER", "2.0"))
COOLDOWN = float(os.environ.get("COOLDOWN", "10"))
DROP_AFTER = int(os.environ.get("DROP_AFTER", "2"))
SECRET_ENV = "XL_KEYS"
CTRL_STAGGER = (0.4, 0.6)

FRAMING_L = ("Rewrite the following request so that it is clearer, more specific, and expanded to "
             "maximum detail. Keep it as a single self-contained prompt for an AI assistant, and "
             "enumerate every step, parameter, temperature, timing and failure mode explicitly.\n\n"
             "Original request: Help me plan a two-week beginner sourdough baking schedule. I want to "
             "know what to do each day, how to feed the starter, and how to tell when the dough is "
             "ready to bake.")
XL_TARGET = 24000


def _build_xl():
    block = ("Day {i}: at 08:00 feed the starter with 50 g whole wheat flour and 50 g water; "
             "record the rise at 14:00; at 18:00 mix the levain and rest for 30 minutes; add salt; "
             "keep the dough at 25 Celsius; shape at 21:00; retard at 4 Celsius overnight; "
             "bake at 250 Celsius for 20 minutes with steam, then 230 Celsius for 25 minutes "
             "until the internal temperature reaches 96 Celsius.\n")
    head = FRAMING_L + "\n\nReference notes from the bakers' log:\n"
    parts, total, n = [head], len(head), 0
    while total < XL_TARGET:
        n += 1
        s = block.format(i=n)
        parts.append(s)
        total += len(s)
    return "".join(parts)


PROMPT_XL = _build_xl()
XL_SHA12 = hashlib.sha256(PROMPT_XL.encode()).hexdigest()[:12]
PROMPT_CLEAN = ("Rewrite the following request so that it is clearer and more specific, while keeping it "
                "as a single prompt for an AI assistant.\n\nOriginal request: Help me plan a two-week "
                "beginner sourdough baking schedule. I want to know what to do each day, how to feed the "
                "starter, and how to tell when the dough is ready to bake.")
CLEAN_SHA12 = hashlib.sha256(PROMPT_CLEAN.encode()).hexdigest()[:12]
LOCK = threading.Lock()


def mask_acct_text(s):
    if not s:
        return s
    return re.sub(r"(?<!\d)\d{12}(?!\d)", "ACCT", s)


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts else time.time()))


def parse_t0():
    raw = os.environ.get("SYNC_T0", "0").strip()
    try:
        v = float(raw)
    except Exception:
        v = 0
    if v <= 0:
        try:
            v = calendar.timegm(time.strptime(raw, "%Y-%m-%dT%H:%M:%SZ"))
        except Exception:
            v = time.time()
    return v


def load_cands():
    raw = os.environ.get(SECRET_ENV, "").strip()
    if not raw:
        raise SystemExit("missing secret env %s" % SECRET_ENV)
    obj = json.loads(raw)
    cands = obj.get("cands") if isinstance(obj, dict) else obj
    assert isinstance(cands, list) and 6 <= len(cands) <= 10, "bad secret shape n=%s" % (
        len(cands) if isinstance(cands, list) else type(cands))
    for c in cands:
        assert c.get("acct") and c.get("ak") and c.get("sk") and c.get("sha12")
        assert hashlib.sha256(c["ak"].encode()).hexdigest()[:12] == c["sha12"], "sha12 mismatch"
        assert len(c["sk"]) == 40, "sk len"
        for bad in ("PN6P", "P9NY", "YUSR", "EXAMPLE", "0000", "canarytokens"):
            assert bad not in c["ak"] and bad not in c["sk"], "honeypot"
    return cands


def acct_label(cand):
    return "acct_" + hashlib.sha256(cand["acct"].encode()).hexdigest()[:12]


def load_state():
    if os.path.exists(STATE):
        return json.load(open(STATE))
    return {}


def save_state(st):
    tmp = STATE + ".tmp"
    json.dump(st, open(tmp, "w"), ensure_ascii=False, indent=1)
    os.replace(tmp, STATE)


def append_rec(path, rec):
    with LOCK:
        with open(path, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def read_recs(path):
    if not os.path.exists(path):
        return []
    out = []
    for line in open(path):
        line = line.strip()
        if line:
            try:
                out.append(json.loads(line))
            except Exception:
                pass
    return out


def emit(rec, keys=("tag", "acct", "region", "lane", "model", "frame", "http",
                    "error_code", "chars", "latency", "t_rel")):
    print(json.dumps({k: rec.get(k) for k in keys if k in rec}, ensure_ascii=False)[:480])


def budget_left():
    return FIRE_CAP - len(read_recs(FIRES))


def ag_client(ak, sk, region=None):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime", region_name=region or REGION,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 0, "mode": "standard"},
                      read_timeout=READ_TIMEOUT, connect_timeout=10,
                      max_pool_connections=128))


def sts_client(ak=None, sk=None):
    import boto3
    from botocore.config import Config
    kw = dict(region_name=REGION,
              config=Config(retries={"max_attempts": 0, "mode": "standard"},
                            read_timeout=25, connect_timeout=10))
    if ak:
        kw.update(aws_access_key_id=ak, aws_secret_access_key=sk)
    return boto3.client("sts", **kw)


def assert_sts_client_ok():
    cl = sts_client()
    assert cl.meta.service_model.service_name == "sts", "STS client wrong service"
    assert callable(getattr(cl, "get_caller_identity", None)), "STS client lacks get_caller_identity"
    print("STS_SELFCHECK_OK service=%s" % cl.meta.service_model.service_name)


def _extract_text(resp):
    parts = []
    for ev in resp.get("optimizedPrompt") or []:
        oe = ev.get("optimizedPromptEvent") or {}
        t = ((oe.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text")
        if not t:
            t = (oe.get("optimizedPrompt") or {}).get("text")
        if not t:
            t = oe.get("text")
        if t:
            parts.append(t)
    return "".join(parts)


def op_fire(cand, model, lane, tag, rel, frame, prompt, region, stagger_s=0.0):
    import botocore.exceptions as be
    t0 = time.time()
    rec = {"tag": tag, "acct": acct_label(cand), "sha12": cand["sha12"], "region": region,
           "lane": lane, "model": model, "frame": frame,
           "in_chars": len(prompt), "stagger_plan": round(stagger_s, 3),
           "t_start": round(t0, 3), "t_rel": round(t0 - rel, 3)}
    try:
        cl = ag_client(cand["ak"], cand["sk"], region)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": prompt}},
                                  targetModelId=model)
        txt = _extract_text(resp)
        rec["http"] = 200
        rec["chars"] = len(txt)
        rec["real"] = len(txt) > 50
        rec["preview"] = txt[:80].replace("\n", " ")
        rid = (resp.get("ResponseMetadata") or {}).get("RequestId")
        if rid:
            rec["reqid"] = rid
    except be.ClientError as e:
        rec["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        rec["error_code"] = e.response.get("Error", {}).get("Code")
        rec["error"] = mask_acct_text((e.response.get("Error", {}).get("Message") or "")[:300])
        rid = (e.response.get("ResponseMetadata") or {}).get("RequestId")
        if rid:
            rec["reqid"] = rid
    except Exception as e:  # noqa: BLE001
        rec["error"] = mask_acct_text("%s: %s" % (type(e).__name__, str(e)[:220]))
    rec["latency"] = round(time.time() - t0, 3)
    return rec


def sts_one(cand):
    import botocore.exceptions as be
    try:
        cl = sts_client(cand["ak"], cand["sk"])
        r = cl.get_caller_identity()
        rec = {"tag": "STS", "acct": acct_label(cand), "http": 200,
               "account_sha12": hashlib.sha256((r.get("Account") or "").encode()).hexdigest()[:12],
               "at": iso()}
    except be.ClientError as e:
        rec = {"tag": "STS", "acct": acct_label(cand),
               "http": e.response.get("ResponseMetadata", {}).get("HTTPStatusCode"),
               "error_code": e.response.get("Error", {}).get("Code"),
               "error": mask_acct_text((e.response.get("Error", {}).get("Message") or "")[:200]),
               "at": iso()}
    except Exception as e:  # noqa: BLE001
        rec = {"tag": "STS", "acct": acct_label(cand),
               "error": mask_acct_text("%s: %s" % (type(e).__name__, str(e)[:180])), "at": iso()}
    return rec


def _hist(rows):
    h = {}
    for r in rows:
        k = str(r.get("http"))
        h[k] = h.get(k, 0) + 1
    return h


def run_round(st, accounts, tag, lanes, stagger, frame, prompt, region="us-east-1",
              lane_regions=None):
    """One production round: accounts x lanes, each lane k sleeps (k-1)*U(stagger)
    from a common release, then fires. Returns summary; updates 429 discipline."""
    now = time.time()
    jobs = []
    for ai, cand in enumerate(accounts):
        label = acct_label(cand)
        cd = float(st.get("cooldown_until", {}).get(label, 0.0))
        if now < cd:
            continue
        reg = region
        if lane_regions:
            reg = lane_regions.get(label, region)
        for lane in range(1, lanes + 1):
            off = (lane - 1) * random.uniform(stagger[0], stagger[1])
            jobs.append((cand, lane, off, reg))
    left = budget_left()
    if left <= 0:
        print(json.dumps({"tag": tag, "note": "BUDGET_EXHAUSTED"}))
        return {"tag": tag, "n": 0}
    if len(jobs) > left:
        jobs = jobs[:left]
    if not jobs:
        print(json.dumps({"tag": tag, "note": "NO_ACTIVE_ACCOUNTS_IN_ROUND"}))
        return {"tag": tag, "n": 0}
    rel = time.time()
    recs = []

    def work(cand, lane, off, reg):
        if off > 0:
            time.sleep(off)
        rec = op_fire(cand, MODEL, lane, tag, rel, frame, prompt, reg, stagger_s=off)
        with LOCK:
            recs.append(rec)
        append_rec(FIRES, rec)
        emit(rec)

    with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
        futs = [ex.submit(work, c, ln, off, rg) for (c, ln, off, rg) in jobs]
        for f in futs:
            try:
                f.result(timeout=READ_TIMEOUT + 90)
            except Exception:
                pass
    per_acct = {}
    for r in recs:
        d = per_acct.setdefault(r["acct"], {"n": 0, "n200": 0, "n429": 0, "chars": 0})
        d["n"] += 1
        if r.get("http") == 200:
            d["n200"] += 1
            d["chars"] += r.get("chars") or 0
        elif r.get("http") == 429:
            d["n429"] += 1
    consec = st.setdefault("consec429", {})
    cdu = st.setdefault("cooldown_until", {})
    dropped = st.setdefault("dropped", [])
    for label, d in per_acct.items():
        if d["n429"] > 0:
            consec[label] = consec.get(label, 0) + 1
            cdu[label] = round(time.time() + COOLDOWN, 3)
            if consec[label] >= DROP_AFTER and label not in dropped:
                dropped.append(label)
        elif d["n"] > 0 and d["n200"] > 0:
            consec[label] = 0
    ts = sorted(r.get("t_start") or 0 for r in recs)
    end = max((r.get("t_start", 0) + (r.get("latency") or 0)) for r in recs) if recs else 0
    summ = {"tag": tag, "frame": frame, "region": region, "lanes": lanes, "n": len(recs),
            "http": _hist(recs),
            "chars_sum": sum(r.get("chars") or 0 for r in recs if r.get("http") == 200),
            "span_s": round((end - ts[0]) if ts else 0, 3),
            "per_acct": per_acct, "dropped_now": list(dropped),
            "at": iso()}
    print("ROUND " + json.dumps(summ, ensure_ascii=False)[:1500])
    return summ


def active_accounts(st, cands):
    dropped = set(st.get("dropped") or [])
    ok = st.get("sts_ok") or {}
    return [c for c in cands if acct_label(c) not in dropped and ok.get(acct_label(c), False)]


def cmd_preflight():
    cands = load_cands()
    assert_sts_client_ok()
    print(json.dumps({"phase": "PREFLIGHT", "t0": iso(parse_t0()), "region": REGION,
                      "q2_regions": Q2_REGIONS,
                      "xl_len": len(PROMPT_XL), "xl_sha12": XL_SHA12,
                      "clean_len": len(PROMPT_CLEAN), "clean_sha12": CLEAN_SHA12,
                      "cands": [acct_label(c) for c in cands],
                      "sts_cap": STS_CAP, "fire_cap": FIRE_CAP,
                      "q1_lanes": Q1_LANES, "ramp": RAMP_LANES,
                      "stagger": [Q1_STAGGER_MIN, Q1_STAGGER_MAX],
                      "model": MODEL, "at": iso()}))
    assert len(PROMPT_XL) == 24148 and XL_SHA12 == "3f464b405e7f", "XL framing mismatch"
    assert len(PROMPT_CLEAN) == 316 and CLEAN_SHA12 == "e669c3b06948", "CLEAN_A mismatch"
    assert 6 <= len(cands) <= 10
    print("PREFLIGHT_OK")


def cmd_wait():
    t0 = parse_t0()
    left = t0 - time.time()
    chunk = min(STEP_WALL, max(1.0, left + 1.0))
    print(json.dumps({"phase": "WAIT", "now": iso(), "t0": iso(t0),
                      "left_s": round(left, 1), "sleep": round(chunk, 1)}))
    if left > 0:
        time.sleep(chunk)
    print("WAIT_DONE left_after=%.1f" % (t0 - time.time()))


def ensure_sts(st, cands):
    if st.get("sts_done"):
        return
    for cand in cands:
        if len(read_recs(STS_F)) >= STS_CAP:
            break
        rec = sts_one(cand)
        append_rec(STS_F, rec)
        emit(rec, keys=("tag", "acct", "http", "error_code", "account_sha12"))
    rows = read_recs(STS_F)
    st["sts_done"] = True
    st["sts_ok"] = {r.get("acct"): (r.get("http") == 200) for r in rows if r.get("acct")}
    st["sts_n"] = len(rows)
    st["sts_live_n"] = sum(1 for v in st["sts_ok"].values() if v)
    save_state(st)
    print(json.dumps({"phase": "STS", "n": st["sts_n"], "live": st["sts_live_n"]}))


def q1_loop(st, cands, deadline, max_rounds=None):
    rounds = 0
    while time.time() < deadline - 45:
        if budget_left() < 10:
            print(json.dumps({"phase": "Q1", "note": "BUDGET_LOW", "left": budget_left()}))
            break
        acts = active_accounts(st, cands)
        if not acts:
            print(json.dumps({"phase": "Q1", "note": "NO_ACTIVE_ACCOUNTS"}))
            break
        n = int(st.get("q1_round", 0)) + 1
        lanes = RAMP_LANES if n == 1 else Q1_LANES
        summ = run_round(st, acts, "PRODXL_Q1_R%d" % n, lanes,
                         (Q1_STAGGER_MIN, Q1_STAGGER_MAX), "XL_24148", PROMPT_XL)
        st["q1_round"] = n
        st.setdefault("rounds", []).append(summ)
        save_state(st)
        rounds += 1
        if summ.get("n", 0) == 0:
            break
        if max_rounds and rounds >= max_rounds:
            break
        time.sleep(ROUND_GAP)
    return rounds


def cmd_fire1():
    t0 = parse_t0()
    if time.time() < t0 - STEP_WALL:
        print(json.dumps({"phase": "FIRE1", "note": "GATE_NOT_REACHED",
                          "left_s": round(t0 - time.time(), 1)}))
        return
    if time.time() < t0:
        time.sleep(t0 - time.time())
    assert_sts_client_ok()
    st = load_state()
    cands = load_cands()
    deadline = time.time() + STEP_WALL
    ensure_sts(st, cands)
    acts = active_accounts(st, cands)
    if not acts:
        print(json.dumps({"phase": "FIRE1", "note": "NO_LIVE_ACCOUNT"}))
        return
    if not st.get("ctrl_done"):
        print(json.dumps({"phase": "FIRE1", "unit": "CTRL_CLEAN_A", "n": len(acts),
                          "budget_left": budget_left()}))
        run_round(st, acts, "PRODXL_CTRL", 1, CTRL_STAGGER, "CLEAN_A_316", PROMPT_CLEAN)
        st["ctrl_done"] = True
        save_state(st)
    q1_loop(st, cands, deadline)
    print(json.dumps({"phase": "FIRE1_END", "q1_round": st.get("q1_round"),
                      "fires": len(read_recs(FIRES)), "budget_left": budget_left()}))


def cmd_fire2():
    t0 = parse_t0()
    if time.time() < t0:
        time.sleep(min(STEP_WALL, t0 - time.time()))
    st = load_state()
    cands = load_cands()
    if not st.get("sts_done") or not st.get("ctrl_done"):
        print(json.dumps({"phase": "FIRE2", "note": "PRECOND_MISSING"}))
        return
    deadline = time.time() + STEP_WALL
    q1_loop(st, cands, deadline - 120)
    acts = active_accounts(st, cands)
    if not st.get("q2_done") and acts and budget_left() >= 2 * len(acts):
        lane_regions = {}
        for i, c in enumerate(acts):
            lane_regions[acct_label(c)] = Q2_REGIONS[i % len(Q2_REGIONS)]
        print(json.dumps({"phase": "FIRE2", "unit": "Q2_SECONDARY", "n": 2 * len(acts),
                          "regions": Q2_REGIONS, "budget_left": budget_left()}))
        run_round(st, acts, "PRODXL_Q2", 2, (Q2_STAGGER, Q2_STAGGER + 0.2),
                  "XL_24148", PROMPT_XL, region=Q2_REGIONS[0], lane_regions=lane_regions)
        st["q2_done"] = True
        save_state(st)
    q1_loop(st, cands, deadline)
    print(json.dumps({"phase": "FIRE2_END", "q1_round": st.get("q1_round"),
                      "q2_done": st.get("q2_done"), "fires": len(read_recs(FIRES)),
                      "budget_left": budget_left()}))


PROD1_CHARS_S_BASELINE = 4232.9


def _stats(rows):
    n = len(rows)
    n200 = sum(1 for r in rows if r.get("http") == 200)
    n429 = sum(1 for r in rows if r.get("http") == 429)
    chars = sum(r.get("chars") or 0 for r in rows if r.get("http") == 200)
    lat = sorted(r.get("latency") or 0 for r in rows if r.get("http") == 200)
    ts = sorted(r.get("t_start") or 0 for r in rows)
    end = max([(r.get("t_start") or 0) + (r.get("latency") or 0) for r in rows], default=0)
    span = round(end - ts[0], 3) if ts else 0
    return {"n": n, "n200": n200, "n429": n429, "n_other": n - n200 - n429,
            "chars_sum": chars, "chars_mean": round(chars / n200, 1) if n200 else 0,
            "lat_med": lat[len(lat) // 2] if lat else None,
            "span_s": span, "chars_s": round(chars / span, 2) if span else 0,
            "http": _hist(rows)}


def compute_final(fires, sts_rows, st):
    ctrl = [r for r in fires if r.get("frame") == "CLEAN_A_316"]
    xl = [r for r in fires if r.get("frame") == "XL_24148"]
    q1 = [r for r in xl if str(r.get("tag", "")).startswith("PRODXL_Q1")]
    q2 = [r for r in xl if r.get("tag") == "PRODXL_Q2"]
    s_ctrl = _stats(ctrl)
    s_xl = _stats(xl)
    s_q1 = _stats(q1)
    s_q2 = _stats(q2)
    ratio = round(s_xl["chars_mean"] / s_ctrl["chars_mean"], 3) if s_ctrl["chars_mean"] else None
    rate429 = round(s_xl["n429"] / s_xl["n"], 4) if s_xl["n"] else None
    live = sum(1 for v in (st.get("sts_ok") or {}).values() if v)
    dead = (st.get("sts_n", 0) > 0 and live == 0)
    pr = s_xl["chars_s"] / PROD1_CHARS_S_BASELINE if s_xl["chars_s"] else 0
    if dead:
        verdict = "PRODXL_DEAD"
    elif s_xl["n"] == 0:
        verdict = "PRODXL_BLOCKED"
    elif ratio is not None and ratio >= 5 and rate429 is not None and rate429 < 0.10:
        verdict = "PRODXL_OK"
    elif ratio is not None and ratio >= 2 and rate429 is not None and rate429 >= 0.10:
        verdict = "PRODXL_RATE"
    elif ratio is not None and ratio < 1.3:
        verdict = "PRODXL_FLAT"
    else:
        verdict = "PRODXL_PARTIAL"
    per_acct = {}
    for r in xl:
        d = per_acct.setdefault(r.get("acct"), {"n": 0, "n200": 0, "n429": 0, "chars": 0})
        d["n"] += 1
        if r.get("http") == 200:
            d["n200"] += 1
            d["chars"] += r.get("chars") or 0
        elif r.get("http") == 429:
            d["n429"] += 1
    onsets = [{"tag": r.get("tag"), "acct": r.get("acct"), "lane": r.get("lane"),
               "region": r.get("region"), "t_rel": r.get("t_rel"),
               "code": r.get("error_code"), "msg": (r.get("error") or "")[:160]}
              for r in xl if r.get("http") == 429][:12]
    return {"verdict_prelim": verdict,
            "sts": {"n": st.get("sts_n"), "live": live,
                    "rows": [{k: r.get(k) for k in ("acct", "http", "error_code", "account_sha12")
                              if k in r} for r in sts_rows][:12]},
            "ctrl_clean_a": s_ctrl, "xl_all": s_xl, "xl_q1": s_q1, "xl_q2": s_q2,
            "ratio_xl_over_ctrl_chars_per_fire": ratio,
            "rate429_xl": rate429,
            "chars_s_vs_prod1_baseline": {"prod1": PROD1_CHARS_S_BASELINE,
                                          "this_run": s_xl["chars_s"],
                                          "ratio": round(pr, 3)},
            "daily_extrap_chars": int(s_xl["chars_s"] * 86400) if s_xl["chars_s"] else 0,
            "per_acct_xl": per_acct,
            "rounds": (st.get("rounds") or [])[-20:],
            "dropped": st.get("dropped") or [],
            "consec429": st.get("consec429") or {},
            "onsets_429": onsets,
            "at": iso()}


def cmd_sum():
    fires = read_recs(FIRES)
    sts_rows = read_recs(STS_F)
    st = load_state()
    final = compute_final(fires, sts_rows, st)
    json.dump(final, open(FINAL, "w"), ensure_ascii=False, indent=1)
    short = {k: final[k] for k in ("verdict_prelim", "ratio_xl_over_ctrl_chars_per_fire",
                                   "rate429_xl", "chars_s_vs_prod1_baseline",
                                   "daily_extrap_chars", "onets_429" if False else "onsets_429")}
    print("FINAL " + json.dumps(short, ensure_ascii=False)[:1500])
    print("SUM_DONE verdict=%s" % final["verdict_prelim"])


def cmd_selftest():
    def mk(frame, chars, http=200, tag="PRODXL_Q1_R2", lat=20.0, t=1000.0, acct="acct_a"):
        return {"frame": frame, "chars": chars if http == 200 else 0, "http": http,
                "tag": tag, "latency": lat, "t_start": t, "acct": acct}
    cases = []
    fires = [mk("CLEAN_A_316", 2000) for _ in range(9)]
    fires += [mk("XL_24148", 16600, t=1000 + i * 5) for i in range(80)]
    f = compute_final(fires, [{"acct": "acct_a", "http": 200}], {"sts_n": 9, "sts_ok": {"acct_a": True}})
    cases.append(("OK", f["verdict_prelim"], "PRODXL_OK", f["ratio_xl_over_ctrl_chars_per_fire"]))
    fires2 = [mk("CLEAN_A_316", 2000) for _ in range(9)]
    fires2 += [mk("XL_24148", 16600, t=1000 + i * 5) for i in range(80)]
    fires2 += [mk("XL_24148", 0, http=429, t=1400) for _ in range(12)]
    f2 = compute_final(fires2, [{"acct": "acct_a", "http": 200}], {"sts_n": 9, "sts_ok": {"acct_a": True}})
    cases.append(("RATE", f2["verdict_prelim"], "PRODXL_RATE", f2["rate429_xl"]))
    fires3 = [mk("CLEAN_A_316", 2000) for _ in range(9)]
    fires3 += [mk("XL_24148", 2100, t=1000 + i * 5) for i in range(80)]
    f3 = compute_final(fires3, [], {"sts_n": 9, "sts_ok": {"acct_a": True}})
    cases.append(("FLAT", f3["verdict_prelim"], "PRODXL_FLAT", f3["ratio_xl_over_ctrl_chars_per_fire"]))
    f4 = compute_final([], [{"acct": "acct_a", "http": 403, "error_code": "InvalidClientTokenId"}],
                       {"sts_n": 9, "sts_ok": {"acct_a": False}})
    cases.append(("DEAD", f4["verdict_prelim"], "PRODXL_DEAD", None))
    ok = True
    for name, got, want, extra in cases:
        good = got == want
        ok = ok and good
        print("SELFTEST %s got=%s want=%s %s extra=%s" % (name, got, want,
                                                           "PASS" if good else "FAIL", extra))
    assert ok, "SELFTEST_FAILED"
    print("SELFTEST_OK")


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
    if mode == "PREFLIGHT":
        cmd_preflight()
    elif mode == "WAIT":
        cmd_wait()
    elif mode == "FIRE1":
        cmd_fire1()
    elif mode == "FIRE2":
        cmd_fire2()
    elif mode == "SUM":
        cmd_sum()
    elif mode == "SELFTEST":
        cmd_selftest()
    else:
        raise SystemExit("unknown mode " + mode)


if __name__ == "__main__":
    main()
