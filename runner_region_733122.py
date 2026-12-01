#!/usr/bin/env python3
"""REGION-INFLIGHT-1 (intent 733122) runner.

Question: is the OptimizePrompt in-flight/burst limit ACCOUNT-GLOBAL or PER-REGION?
Same account + same XL framing (24,148 chars sha12=3f464b405e7f) + same
bedrock-agent-runtime optimize_prompt as MULT C1 (which fired 40 lanes in ONE
region at one instant -> 6x200 / 34x429, fact#733096). The ONLY change here:
4 regions x 10 lanes, every lane's first shot aligned at the same instant t=0.

  Round A: main acct (740071383736 sha12=d8599eafd457, same as MULT C1) 4x10 barrier
  Round B: secondary acct (780193444723) same design at T0+90s (no in-flight overlap)
  Fable control: 1 fire per region (anthropic.claude-fable-5-2) after Round B

Interpretation vs MULT C1 baseline (6x200/34x429):
  total 200 >= 20 (~4 regions x 6 burst) with 429s spread over regions
      => REGION_INDEPENDENT  (per-region burst/in-flight bucket -> same key x4)
  total 200 <= 8 AND 429 >= 30 (same shape as C1)
      => REGION_GLOBAL_INFLIGHT (account-global in-flight cap -> x1)
  anything in between => REGION_PARTIAL (per-region matrix + recollect)

Budget: STS <=2, OP fires <=90 (40+40+4=84). botocore retries=0.
Phases: PREFLIGHT | WAIT | FIREA | FIREB | SUM
"""
import hashlib, json, os, random, re, sys, threading, time, calendar
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "state.json")
FIRES = os.path.join(HERE, "fires_op.jsonl")
STS_F = os.path.join(HERE, "fires_sts.jsonl")
FINAL = os.path.join(HERE, "FINAL.json")

MODEL = os.environ.get("MODEL", "anthropic.claude-opus-5-5")
FABLE = os.environ.get("FABLE", "anthropic.claude-fable-5-2")
REGIONS = [r.strip() for r in os.environ.get(
    "REGIONS", "us-east-1,us-west-2,eu-west-1,eu-central-1").split(",") if r.strip()]
LANES_PER_REGION = int(os.environ.get("LANES_PER_REGION", "10"))
STS_CAP = int(os.environ.get("STS_CAP", "2"))
FIRE_CAP = int(os.environ.get("OP_FIRE_CAP", "90"))
STEP_WALL = float(os.environ.get("STEP_WALL", "500"))
READ_TIMEOUT = float(os.environ.get("READ_TIMEOUT", "280"))
ROUNDB_DELAY = float(os.environ.get("ROUNDB_DELAY", "90"))
SECRET_ENV = "REGION_KEYS"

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
    assert isinstance(cands, list) and 1 <= len(cands) <= 2, "bad secret shape"
    for c in cands:
        assert c.get("acct") and c.get("ak") and c.get("sk")
        assert c.get("acct_sha12"), "payload missing acct_sha12"
    return cands


def acct_label(cand):
    return "acct_" + hashlib.sha256(cand["acct"].encode()).hexdigest()[:12]


def load_state():
    if os.path.exists(STATE):
        try:
            return json.load(open(STATE))
        except Exception:
            return {}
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


def emit(rec, keys=("tag", "acct", "sha12", "region", "lane", "model", "http",
                    "error_code", "chars", "latency", "t_rel")):
    print(json.dumps({k: rec.get(k) for k in keys if k in rec}, ensure_ascii=False)[:480])


def budget_left():
    return FIRE_CAP - len(read_recs(FIRES))


def ag_client(ak, sk, region):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime", region_name=region,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 0, "mode": "standard"},
                      read_timeout=READ_TIMEOUT, connect_timeout=10,
                      max_pool_connections=64))


def sts_client(ak=None, sk=None):
    """Dedicated STS client (fact#732475 regression: never STS on agent-runtime client)."""
    import boto3
    from botocore.config import Config
    kw = dict(region_name="us-east-1",
              config=Config(retries={"max_attempts": 0, "mode": "standard"},
                            read_timeout=25, connect_timeout=10))
    if ak:
        kw.update(aws_access_key_id=ak, aws_secret_access_key=sk)
    return boto3.client("sts", **kw)


def assert_sts_client_ok():
    cl = sts_client()
    assert cl.meta.service_model.service_name == "sts", "STS client wrong service"
    assert callable(getattr(cl, "get_caller_identity", None)), "STS client lacks get_caller_identity"
    bad = ag_client("AKIA" + "0" * 16, "A" * 40, REGIONS[0])
    assert not hasattr(bad, "get_caller_identity"), \
        "regression: agent-runtime client unexpectedly exposes get_caller_identity"
    print("STS_SELFCHECK_OK service=%s buggy_client_has_method=%s" %
          (cl.meta.service_model.service_name, hasattr(bad, "get_caller_identity")))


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


def op_fire(cl, cand, model, lane, tag, rel, region):
    import botocore.exceptions as be
    t0 = time.time()
    rec = {"tag": tag, "acct": acct_label(cand), "sha12": cand["sha12"], "region": region,
           "lane": lane, "model": model, "frame": "XL_24148", "frame_sha12": XL_SHA12,
           "t_start": round(t0, 3), "t_rel": round(t0 - rel, 3)}
    try:
        resp = cl.optimize_prompt(input={"textPrompt": {"text": PROMPT_XL}},
                                  targetModelId=model)
        txt = _extract_text(resp)
        rec["http"] = 200
        rec["chars"] = len(txt)
        rec["real"] = len(txt) > 50
        rec["preview"] = txt[:100].replace("\n", " ")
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
        rec = {"tag": "STS", "acct": acct_label(cand),
               "account_sha12": hashlib.sha256((r.get("Account") or "").encode()).hexdigest()[:12],
               "http": 200, "at": iso()}
    except be.ClientError as e:
        rec = {"tag": "STS", "acct": acct_label(cand),
               "http": e.response.get("ResponseMetadata", {}).get("HTTPStatusCode"),
               "error_code": e.response.get("Error", {}).get("Code"),
               "error": mask_acct_text((e.response.get("Error", {}).get("Message") or "")[:200]),
               "at": iso()}
    except Exception as e:  # noqa: BLE001
        rec = {"tag": "STS", "acct": acct_label(cand),
               "error": mask_acct_text("%s: %s" % (type(e).__name__, str(e)[:180])),
               "at": iso()}
    rec["acct_match"] = (rec.get("account_sha12") == cand["acct_sha12"]) \
        if rec.get("account_sha12") else None
    return rec


def barrier_fire_regions(cand, tag):
    """4 regions x LANES_PER_REGION lanes, every lane fires its single shot at one
    barrier instant. Same parameters as MULT C1 (one shot per lane, no stagger)."""
    done = {(r.get("region"), r.get("lane")) for r in read_recs(FIRES) if r.get("tag") == tag}
    specs = [(reg, ln) for reg in REGIONS for ln in range(1, LANES_PER_REGION + 1)]
    todo = [(reg, ln) for (reg, ln) in specs if (reg, ln) not in done]
    if not todo:
        print(json.dumps({"tag": tag, "note": "ALL_DONE_ALREADY"}))
        return []
    if len(todo) > budget_left():
        print(json.dumps({"tag": tag, "note": "BUDGET_SKIP", "need": len(todo),
                          "left": budget_left()}))
        return []
    barrier = threading.Barrier(len(todo) + 1)
    recs = []
    lock = threading.Lock()

    def work(region, lane):
        try:
            cl = ag_client(cand["ak"], cand["sk"], region)
        except Exception as e:  # noqa: BLE001
            rec = {"tag": tag, "acct": acct_label(cand), "sha12": cand["sha12"],
                   "region": region, "lane": lane,
                   "error": "CLIENT_INIT %s: %s" % (type(e).__name__, str(e)[:150]),
                   "t_start": round(time.time(), 3)}
            with lock:
                recs.append(rec)
            append_rec(FIRES, rec)
            try:
                barrier.wait(timeout=90)
            except Exception:
                pass
            return
        try:
            barrier.wait(timeout=240)
        except Exception:
            pass
        rec = op_fire(cl, cand, MODEL, lane, tag, rel, region)
        with lock:
            recs.append(rec)
        append_rec(FIRES, rec)
        emit(rec)

    with ThreadPoolExecutor(max_workers=len(todo)) as ex:
        futs = [ex.submit(work, reg, ln) for (reg, ln) in todo]
        time.sleep(0.5)
        rel = time.time()
        try:
            barrier.wait(timeout=240)
        except Exception:
            pass
        for f in futs:
            try:
                f.result(timeout=READ_TIMEOUT + 180)
            except Exception:
                pass
    print(json.dumps({"tag": tag, "note": "BATCH_DONE", "n": len(recs),
                      "http": _hist(recs),
                      "t_rel": sorted({r.get("t_rel") for r in recs if r.get("t_rel") is not None})[:3]}))
    return recs


def _hist(rows):
    h = {}
    for r in rows:
        k = str(r.get("http"))
        h[k] = h.get(k, 0) + 1
    return h


def round_stats(tag):
    rows = [r for r in read_recs(FIRES) if r.get("tag") == tag]
    per = {}
    for reg in REGIONS:
        rr = [r for r in rows if r.get("region") == reg]
        per[reg] = {"n": len(rr),
                    "n200": sum(1 for r in rr if r.get("http") == 200),
                    "n429": sum(1 for r in rr if r.get("http") == 429),
                    "n_other": sum(1 for r in rr if r.get("http") not in (200, 429)),
                    "chars": sum(r.get("chars") or 0 for r in rr if r.get("http") == 200)}
    n = len(rows)
    n200 = sum(d["n200"] for d in per.values())
    n429 = sum(d["n429"] for d in per.values())
    ts = sorted(r.get("t_start") or 0 for r in rows)
    tr = sorted(r.get("t_rel") for r in rows if r.get("t_rel") is not None)
    return {"tag": tag, "n": n, "n200": n200, "n429": n429, "n_other": n - n200 - n429,
            "chars": sum(d["chars"] for d in per.values()),
            "t_span": round(ts[-1] - ts[0], 3) if ts else None,
            "t_rel_min": tr[0] if tr else None, "t_rel_max": tr[-1] if tr else None,
            "per_region": per,
            "errors": [{"region": r.get("region"), "lane": r.get("lane"), "http": r.get("http"),
                        "code": r.get("error_code"), "msg": r.get("error"),
                        "t_rel": r.get("t_rel"), "lat": r.get("latency")}
                       for r in rows if r.get("http") != 200][:16]}


def verdict_of(st, label):
    if not st or st.get("n", 0) < 4:
        return "REGION_PARTIAL", ["%s incomplete" % label]
    n200, n429 = st["n200"], st["n429"]
    pr = st["per_region"]
    min_reg_200 = min(d["n200"] for d in pr.values())
    tot429 = n429
    max429share = max((d["n429"] / tot429) if tot429 else 0.0 for d in pr.values())
    notes = ["n200=%d n429=%d min_region_200=%d max429share=%.2f" %
             (n200, n429, min_reg_200, max429share)]
    if n200 >= 20 and min_reg_200 >= 3 and max429share <= 0.80:
        return "REGION_INDEPENDENT", notes
    if n200 <= 8 and n429 >= 30:
        return "REGION_GLOBAL_INFLIGHT", notes
    return "REGION_PARTIAL", notes


def cmd_preflight():
    cands = load_cands()
    assert_sts_client_ok()
    assert len(PROMPT_XL) == 24148 and XL_SHA12 == "3f464b405e7f", "XL framing mismatch"
    assert len(REGIONS) == 4 and LANES_PER_REGION == 10, "design must be 4 regions x 10 lanes"
    print(json.dumps({"phase": "PREFLIGHT", "t0": iso(parse_t0()),
                      "regions": REGIONS, "lanes_per_region": LANES_PER_REGION,
                      "prompt_len": len(PROMPT_XL), "prompt_sha12": XL_SHA12,
                      "cands": [acct_label(c) for c in cands],
                      "sts_cap": STS_CAP, "fire_cap": FIRE_CAP,
                      "model": MODEL, "fable": FABLE, "at": iso()}))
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


def _get_live(st):
    cands = load_cands()
    return next((c for c in cands if acct_label(c) == st.get("live_a")), None)


def cmd_firea():
    t0 = parse_t0()
    if time.time() < t0 - STEP_WALL:
        print(json.dumps({"phase": "FIREA", "note": "GATE_NOT_REACHED",
                          "left_s": round(t0 - time.time(), 1)}))
        return
    if time.time() < t0:
        time.sleep(t0 - time.time())
    st = load_state()
    if time.time() > t0 + 600:
        st["window_missed"] = True
        save_state(st)
        print(json.dumps({"phase": "FIREA", "note": "WINDOW_MISSED",
                          "now": iso(), "t0": iso(t0)}))
        return
    assert_sts_client_ok()
    cands = load_cands()
    if not st.get("sts_done"):
        live = None
        for cand in cands:
            if len(read_recs(STS_F)) >= STS_CAP:
                break
            rec = sts_one(cand)
            append_rec(STS_F, rec)
            emit(rec)
            if rec.get("http") == 200:
                live = cand
                break
        st["sts_done"] = True
        st["live_a"] = acct_label(live) if live else None
        st["sts_n"] = len(read_recs(STS_F))
        save_state(st)
        if not live:
            print(json.dumps({"phase": "FIREA", "note": "NO_LIVE_ACCOUNT"}))
            return
    live = _get_live(st)
    if not live:
        print(json.dumps({"phase": "FIREA", "note": "NO_LIVE_ACCOUNT"}))
        return
    if not st.get("round_a_done"):
        print(json.dumps({"phase": "FIREA", "unit": "ROUND_A", "acct": acct_label(live),
                          "regions": REGIONS, "lanes": LANES_PER_REGION,
                          "n": len(REGIONS) * LANES_PER_REGION, "budget_left": budget_left()}))
        barrier_fire_regions(live, "ROUND_A")
        ra = round_stats("ROUND_A")
        v, notes = verdict_of(ra, "A")
        st["round_a_done"] = True
        st["round_a"] = ra
        st["round_a_verdict"] = v
        save_state(st)
        print("ROUND_A_STATS " + json.dumps(ra, ensure_ascii=False)[:1500])
        print("ROUND_A_VERDICT " + v + " | " + "; ".join(notes))


def cmd_fireb():
    t0 = parse_t0()
    target_b = t0 + ROUNDB_DELAY
    if time.time() < target_b:
        time.sleep(min(STEP_WALL, target_b - time.time()))
    if time.time() < target_b:
        # one more chunk if needed
        time.sleep(min(STEP_WALL, target_b - time.time()))
    st = load_state()
    if st.get("window_missed") or time.time() > t0 + 780:
        st["window_missed_b"] = True
        save_state(st)
        print(json.dumps({"phase": "FIREB", "note": "WINDOW_MISSED", "now": iso()}))
        return
    live_a = _get_live(st)
    cands = load_cands()
    if not live_a:
        print(json.dumps({"phase": "FIREB", "note": "NO_LIVE_A"}))
        return
    # pick account B: the other cand (STS-check it if budget allows), else repeat A
    acct_b = None
    other = next((c for c in cands if acct_label(c) != st.get("live_a")), None)
    if other is not None and len(read_recs(STS_F)) < STS_CAP:
        rec = sts_one(other)
        append_rec(STS_F, rec)
        emit(rec)
        st["sts_n"] = len(read_recs(STS_F))
        st["sts_b"] = rec.get("http")
        save_state(st)
        if rec.get("http") == 200:
            acct_b = other
    elif other is not None and st.get("sts_b") == 200:
        acct_b = other
    if acct_b is None:
        acct_b = live_a
        print(json.dumps({"phase": "FIREB", "note": "B_FALLBACK_TO_A" if other is not None
                          and st.get("sts_b") != 200 else "B_REPEAT_A"}))
    if not st.get("round_b_done"):
        print(json.dumps({"phase": "FIREB", "unit": "ROUND_B", "acct": acct_label(acct_b),
                          "regions": REGIONS, "lanes": LANES_PER_REGION,
                          "n": len(REGIONS) * LANES_PER_REGION, "budget_left": budget_left()}))
        barrier_fire_regions(acct_b, "ROUND_B")
        rb = round_stats("ROUND_B")
        v, notes = verdict_of(rb, "B")
        st["round_b_done"] = True
        st["round_b"] = rb
        st["round_b_verdict"] = v
        save_state(st)
        print("ROUND_B_STATS " + json.dumps(rb, ensure_ascii=False)[:1500])
        print("ROUND_B_VERDICT " + v + " | " + "; ".join(notes))
    # fable control: one fire per region, sequential
    fable_done = {r.get("region") for r in read_recs(FIRES) if r.get("tag") == "FABLE_CTRL"}
    fb_cand = acct_b if acct_b else live_a
    for reg in REGIONS:
        if reg in fable_done:
            continue
        if budget_left() <= 0:
            break
        try:
            cl = ag_client(fb_cand["ak"], fb_cand["sk"], reg)
        except Exception as e:  # noqa: BLE001
            append_rec(FIRES, {"tag": "FABLE_CTRL", "acct": acct_label(fb_cand),
                               "region": reg, "lane": 0, "model": FABLE,
                               "error": "CLIENT_INIT %s" % str(e)[:120],
                               "t_start": round(time.time(), 3)})
            continue
        rel = time.time()
        rec = op_fire(cl, fb_cand, FABLE, 0, "FABLE_CTRL", rel, reg)
        append_rec(FIRES, rec)
        emit(rec)
        time.sleep(1.2)


def cmd_sum():
    st = load_state()
    ra = st.get("round_a") or round_stats("ROUND_A")
    rb = st.get("round_b") or round_stats("ROUND_B")
    fb = round_stats("FABLE_CTRL")
    sts_rows = read_recs(STS_F)
    sts_ok = sum(1 for r in sts_rows if r.get("http") == 200)
    if sts_ok == 0:
        verdict = "REGION_DEAD"
        notes = ["no live STS account"]
    elif st.get("window_missed"):
        verdict = "REGION_BLOCKED"
        notes = ["window missed: fire window closed before T0 run"]
    elif not st.get("round_a_done"):
        verdict = "REGION_PARTIAL"
        notes = ["Round A missing"]
    else:
        va = st.get("round_a_verdict") or verdict_of(ra, "A")[0]
        vb = st.get("round_b_verdict") or verdict_of(rb, "B")[0]
        notes = ["A=%s B=%s" % (va, vb),
                 "C1 baseline fact#733096: 6x200/34x429 (1 region x 40 lanes)"]
        if va == "REGION_INDEPENDENT" and vb in ("REGION_INDEPENDENT", "REGION_PARTIAL"):
            verdict = "REGION_INDEPENDENT"
        elif va == "REGION_GLOBAL_INFLIGHT" and vb in ("REGION_GLOBAL_INFLIGHT", "REGION_PARTIAL"):
            verdict = "REGION_GLOBAL_INFLIGHT"
        else:
            verdict = "REGION_PARTIAL"
    final = {"intent": 733122, "verdict": verdict, "notes": notes,
             "t0": iso(parse_t0()), "at": iso(),
             "regions": REGIONS, "lanes_per_region": LANES_PER_REGION,
             "model": MODEL, "fable": FABLE,
             "frame": "XL_24148", "frame_sha12": XL_SHA12,
             "sts_ok": sts_ok, "sts_n": len(sts_rows),
             "sts": [{"acct": r.get("acct"), "http": r.get("http"),
                      "acct_match": r.get("acct_match"), "code": r.get("error_code")}
                     for r in sts_rows],
             "round_a": ra, "round_b": rb, "fable_ctrl": fb,
             "fires": len(read_recs(FIRES)),
             "c1_baseline": {"run": 46640932642, "n": 40, "n200": 6, "n429": 34,
                             "regions": ["us-east-1"], "fact": 733096},
             "window": {"t0": iso(parse_t0()), "roundb": iso(parse_t0() + ROUNDB_DELAY),
                        "hard_end": iso(parse_t0() + 900)}}
    json.dump(final, open(FINAL, "w"), ensure_ascii=False, indent=1)
    print("FINAL " + json.dumps({"verdict": verdict, "a": {k: ra.get(k) for k in
          ("n", "n200", "n429", "per_region")} if ra else None}, ensure_ascii=False)[:1500])


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
    {"PREFLIGHT": cmd_preflight, "WAIT": cmd_wait, "FIREA": cmd_firea,
     "FIREB": cmd_fireb, "SUM": cmd_sum}[cmd.upper()]()
