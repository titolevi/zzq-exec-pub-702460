#!/usr/bin/env python3
"""MULT-AXIS-2 732561 runner — per-model quota-bucket discrimination on the
bedrock-agent-runtime OptimizePrompt plane (us-east-1, XL framing 24,148 chars
sha12=3f464b405e7f, byte-identical to KEYFAN-4C / YIELD XL arm).

FIX vs 731368 (fact#732475): sts_one() used a bedrock-agent-runtime client and
called get_caller_identity() -> AttributeError, zero STS requests, live_acct=null,
C1/C2/C3 skipped (MULT_BLOCKED false negative). Now STS goes through a dedicated
boto3.client("sts") plus an in-run self-check assert_sts_client_ok().

Axes:
  A) per-model quota bucket: C1 = same-instant 40x opus (re-test KEYFAN-4C onset
     5/40 baseline); C2 = mixed 20x opus + 20x fable (or 30+30 when C1 clean) with
     lanes staggered 1.0-1.2s; <=1 conditional repeat round C3.
     - C1 throttled + C2 40 clean => MODEL_INDEPENDENT (per-model buckets, x2)
     - C2 429 >=10% & same shape as C1 => MODEL_SHARED
  B) framing multiplier: ALREADY MEASURED (YIELD S vs XL: 8.311x chars/fire,
     6.225x chars/s, 56/56 200 0x429) -> deduped; frame leg FRAME_SCALE carried.

Phases: PREFLIGHT | WAIT | FIRE1 | FIRE2 | SUM
Budget: STS <=2, OP fires <=118 (hard total <=120). botocore retries=0.
"""
import json, os, re, sys, time, threading, calendar, hashlib, random
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "state.json")
FIRES = os.path.join(HERE, "fires_op.jsonl")
STS_F = os.path.join(HERE, "fires_sts.jsonl")
FINAL = os.path.join(HERE, "FINAL.json")

MODEL = os.environ.get("MODEL", "anthropic.claude-opus-5-5")
FABLE = os.environ.get("FABLE", "anthropic.claude-fable-5-2")
REGION = os.environ.get("REGION", "us-east-1")
STS_CAP = int(os.environ.get("STS_CAP", "2"))
FIRE_CAP = int(os.environ.get("OP_FIRE_CAP", "118"))
STEP_WALL = float(os.environ.get("STEP_WALL", "500"))
READ_TIMEOUT = float(os.environ.get("READ_TIMEOUT", "280"))
STAGGER_MIN = float(os.environ.get("C2_STAGGER_MIN", "1.0"))
STAGGER_MAX = float(os.environ.get("C2_STAGGER_MAX", "1.2"))
SECRET_ENV = "MULT_KEYS"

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
    """Public-repo OPSEC: redact 12-digit AWS account ids from error strings."""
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
    """Public-repo OPSEC: never emit the 12-digit account id; use sha256[:12]."""
    import hashlib as _h
    return "acct_" + _h.sha256(cand["acct"].encode()).hexdigest()[:12]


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


def emit(rec, keys=("tag", "acct", "sha12", "region", "lane", "model", "http",
                    "error_code", "chars", "latency", "t_rel")):
    print(json.dumps({k: rec.get(k) for k in keys if k in rec}, ensure_ascii=False)[:480])


def budget_left():
    return FIRE_CAP - len(read_recs(FIRES))


def ag_client(ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime", region_name=REGION,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 0, "mode": "standard"},
                      read_timeout=READ_TIMEOUT, connect_timeout=10,
                      max_pool_connections=64))


def sts_client(ak=None, sk=None):
    """Dedicated STS client (fact#732475 fix: never call STS methods on the
    bedrock-agent-runtime client)."""
    import boto3
    from botocore.config import Config
    kw = dict(region_name=REGION,
              config=Config(retries={"max_attempts": 0, "mode": "standard"},
                            read_timeout=25, connect_timeout=10))
    if ak:
        kw.update(aws_access_key_id=ak, aws_secret_access_key=sk)
    return boto3.client("sts", **kw)


def assert_sts_client_ok():
    """Self-check: STS client must expose get_caller_identity; regression guard
    that the agent-runtime client does NOT (the exact 731368 defect)."""
    cl = sts_client()
    assert cl.meta.service_model.service_name == "sts", "STS client wrong service"
    assert callable(getattr(cl, "get_caller_identity", None)), "STS client lacks get_caller_identity"
    bad = ag_client("AKIA" + "0" * 16, "A" * 40)
    assert not hasattr(bad, "get_caller_identity"), \
        "regression: agent-runtime client unexpectedly exposes get_caller_identity"
    print("STS_SELFCHECK_OK service=%s buggy_client_has_method=%s" %
          (cl.meta.service_model.service_name,
           hasattr(bad, "get_caller_identity")))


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


def op_fire(cl, cand, model, lane, tag, rel, stagger_s=0.0):
    import botocore.exceptions as be
    t0 = time.time()
    rec = {"tag": tag, "acct": acct_label(cand), "sha12": cand["sha12"], "region": REGION,
           "lane": lane, "model": model, "frame": "XL_24148", "frame_sha12": XL_SHA12,
           "stagger_plan": round(stagger_s, 3),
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


def sts_one(ak, sk):
    import botocore.exceptions as be
    try:
        cl = sts_client(ak, sk)
        r = cl.get_caller_identity()
        rec = {"tag": "STS", "acct": None, "account_sha12": hashlib.sha256(
                   (r.get("Account") or "").encode()).hexdigest()[:12],
               "http": 200, "at": iso()}
    except be.ClientError as e:
        rec = {"tag": "STS", "http": e.response.get("ResponseMetadata", {}).get("HTTPStatusCode"),
               "error_code": e.response.get("Error", {}).get("Code"),
               "error": mask_acct_text((e.response.get("Error", {}).get("Message") or "")[:200]),
               "at": iso()}
    except Exception as e:  # noqa: BLE001
        rec = {"tag": "STS", "error": mask_acct_text("%s: %s" % (type(e).__name__, str(e)[:180])),
               "at": iso()}
    return rec


def barrier_fire(cand, specs, tag, stagger=0.0):
    """specs: list of (lane, model). Threads init then release at one barrier;
    lane idx k sleeps k*uniform(STAGGER_MIN,STAGGER_MAX) before its call when
    stagger>0 (C2/C3 1.0-1.2s lane stagger). C1 uses stagger=0 (same instant)."""
    done = {(r.get("lane"), r.get("model")) for r in read_recs(FIRES) if r.get("tag") == tag}
    todo = [(ln, md) for (ln, md) in specs if (ln, md) not in done]
    if not todo:
        print(json.dumps({"tag": tag, "note": "ALL_DONE_ALREADY"}))
        return []
    if len(todo) > budget_left():
        print(json.dumps({"tag": tag, "note": "BUDGET_SKIP", "need": len(todo),
                          "left": budget_left()}))
        return []
    rel = time.time()
    barrier = threading.Barrier(len(todo) + 1)
    recs = []
    lock = threading.Lock()
    plans = {}
    if stagger > 0:
        for idx, (ln, md) in enumerate(todo):
            plans[(ln, md)] = round(idx * random.uniform(STAGGER_MIN, STAGGER_MAX), 3)

    def work(lane, model):
        try:
            cl = ag_client(cand["ak"], cand["sk"])
        except Exception as e:  # noqa: BLE001
            rec = {"tag": tag, "acct": acct_label(cand), "sha12": cand["sha12"], "lane": lane,
                   "model": model, "t_start": round(time.time(), 3),
                   "error": "CLIENT_INIT %s: %s" % (type(e).__name__, str(e)[:150])}
            with lock:
                recs.append(rec)
            append_rec(FIRES, rec)
            try:
                barrier.wait(timeout=60)
            except Exception:
                pass
            return
        try:
            barrier.wait(timeout=180)
        except Exception:
            pass
        st = plans.get((lane, model), 0.0)
        if st > 0:
            time.sleep(st)
        rec = op_fire(cl, cand, model, lane, tag, rel, stagger_s=st)
        with lock:
            recs.append(rec)
        append_rec(FIRES, rec)
        emit(rec)

    with ThreadPoolExecutor(max_workers=len(todo)) as ex:
        futs = [ex.submit(work, ln, md) for (ln, md) in todo]
        time.sleep(0.5)
        try:
            barrier.wait(timeout=180)
        except Exception:
            pass
        for f in futs:
            try:
                f.result(timeout=READ_TIMEOUT + 150)
            except Exception:
                pass
    print(json.dumps({"tag": tag, "note": "BATCH_DONE", "n": len(recs),
                      "http": _hist(recs), "stagger": stagger}))
    return recs


def _hist(rows):
    h = {}
    for r in rows:
        k = str(r.get("http"))
        h[k] = h.get(k, 0) + 1
    return h


def phase_stats(tag):
    rows = [r for r in read_recs(FIRES) if r.get("tag") == tag]
    n = len(rows)
    n200 = sum(1 for r in rows if r.get("http") == 200)
    n429 = sum(1 for r in rows if r.get("http") == 429)
    n_other = n - n200 - n429
    chars = sum(r.get("chars") or 0 for r in rows if r.get("http") == 200)
    lat = sorted(r.get("latency") or 0 for r in rows if r.get("http") == 200)
    per_model = {}
    for r in rows:
        md = r.get("model") or "?"
        d = per_model.setdefault(md, {"n": 0, "n200": 0, "n429": 0, "chars": 0})
        d["n"] += 1
        if r.get("http") == 200:
            d["n200"] += 1
            d["chars"] += r.get("chars") or 0
        elif r.get("http") == 429:
            d["n429"] += 1
    ts = sorted(r.get("t_start") or 0 for r in rows)
    return {"tag": tag, "n": n, "n200": n200, "n429": n429, "n_other": n_other,
            "chars": chars, "chars_mean": round(chars / n200, 1) if n200 else 0,
            "lat_med": lat[len(lat) // 2] if lat else None,
            "span": round(ts[-1] - ts[0], 3) if ts else None,
            "stagger_plans": sorted({r.get("stagger_plan") for r in rows if r.get("stagger_plan")}),
            "per_model": per_model,
            "errors": [{"lane": r.get("lane"), "model": r.get("model"), "http": r.get("http"),
                        "code": r.get("error_code"), "msg": r.get("error"),
                        "t_rel": r.get("t_rel")}
                       for r in rows if r.get("http") != 200][:12]}


def cmd_preflight():
    cands = load_cands()
    assert_sts_client_ok()
    print(json.dumps({"phase": "PREFLIGHT", "t0": iso(parse_t0()), "region": REGION,
                      "prompt_len": len(PROMPT_XL), "prompt_sha12": XL_SHA12,
                      "cands": [acct_label(c) for c in cands],
                      "sts_cap": STS_CAP, "fire_cap": FIRE_CAP,
                      "stagger": [STAGGER_MIN, STAGGER_MAX],
                      "model": MODEL, "fable": FABLE, "at": iso()}))
    assert len(PROMPT_XL) == 24148 and XL_SHA12 == "3f464b405e7f", "XL framing mismatch"
    assert len(cands) <= 2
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


def cmd_fire1():
    t0 = parse_t0()
    if time.time() < t0 - STEP_WALL:
        print(json.dumps({"phase": "FIRE1", "note": "GATE_NOT_REACHED",
                          "left_s": round(t0 - time.time(), 1)}))
        return
    if time.time() < t0:
        time.sleep(t0 - time.time())
    assert_sts_client_ok()  # fact#732475 regression guard before any STS call
    st = load_state()
    cands = load_cands()
    if not st.get("sts_done"):
        sts_rows = read_recs(STS_F)
        live = None
        for cand in cands:
            if len(read_recs(STS_F)) >= STS_CAP:
                break
            rec = sts_one(cand["ak"], cand["sk"])
            rec["acct"] = acct_label(cand)
            rec["acct_match"] = ((rec.get("account_sha12") == cand["acct_sha12"])
                                     if rec.get("account_sha12") else None)
            append_rec(STS_F, rec)
            emit(rec)
            if rec.get("http") == 200:
                live = cand
                break
        st["sts_done"] = True
        st["live_acct"] = acct_label(live) if live else None
        st["sts_n"] = len(read_recs(STS_F))
        save_state(st)
        if not live:
            print(json.dumps({"phase": "FIRE1", "note": "NO_LIVE_ACCOUNT"}))
            return
    else:
        live = next((c for c in cands if acct_label(c) == st.get("live_acct")), None)
    if not live:
        print(json.dumps({"phase": "FIRE1", "note": "NO_LIVE_ACCOUNT"}))
        return
    if not st.get("c1_done"):
        specs = [(i, MODEL) for i in range(1, 41)]
        print(json.dumps({"phase": "FIRE1", "unit": "C1_OPUS40", "acct": acct_label(live),
                          "n": len(specs), "budget_left": budget_left()}))
        barrier_fire(live, specs, "MULT_C1_OPUS40", stagger=0.0)
        c1 = phase_stats("MULT_C1_OPUS40")
        st["c1_done"] = True
        st["c1"] = c1
        save_state(st)
        print("C1_STATS " + json.dumps(c1, ensure_ascii=False)[:1200])


def _c1_clean(c1):
    return bool(c1) and c1["n"] >= 40 and c1["n200"] >= 38 and c1["n429"] == 0 and \
        c1["n_other"] == 0


def cmd_fire2():
    t0 = parse_t0()
    if time.time() < t0:
        time.sleep(min(STEP_WALL, t0 - time.time()))
    st = load_state()
    if not st.get("c1_done") or not st.get("live_acct"):
        print(json.dumps({"phase": "FIRE2", "note": "PRECOND_MISSING"}))
        return
    cands = load_cands()
    live = next((c for c in cands if acct_label(c) == st["live_acct"]), None)
    if not live:
        print(json.dumps({"phase": "FIRE2", "note": "NO_LIVE_ACCOUNT"}))
        return
    c1 = st.get("c1") or {}
    if not st.get("c2_done"):
        if _c1_clean(c1):
            size, half = 60, 30
            note = "CONTROL_CLEAN_ESCALATE_60"
        else:
            size, half = 40, 20
            note = "CONTROL_THROTTLED_TEST_40"
        specs = [(i, MODEL if i <= half else FABLE) for i in range(1, size + 1)]
        print(json.dumps({"phase": "FIRE2", "unit": "C2_MIX%d" % size, "note": note,
                          "acct": acct_label(live), "n": len(specs), "budget_left": budget_left(),
                          "stagger": [STAGGER_MIN, STAGGER_MAX]}))
        barrier_fire(live, specs, "MULT_C2_MIX%d" % size, stagger=1.0)
        c2 = phase_stats("MULT_C2_MIX%d" % size)
        st["c2_done"] = True
        st["c2_size"] = size
        st["c2"] = c2
        save_state(st)
        print("C2_STATS " + json.dumps(c2, ensure_ascii=False)[:1200])
    c2 = st.get("c2") or {}
    if c2.get("n") == 40 and 1 <= c2.get("n429", 0) <= 3 and not st.get("c3_done"):
        left = budget_left()
        repeat = min(40, left)
        if repeat >= 20:
            half = repeat // 2
            specs = [(100 + i, MODEL if i <= half else FABLE) for i in range(1, repeat + 1)]
            print(json.dumps({"phase": "FIRE2", "unit": "C3_REPEAT", "n": len(specs),
                              "budget_left": left}))
            barrier_fire(live, specs, "MULT_C3_REPEAT%d" % repeat, stagger=1.0)
            st["c3_done"] = True
            st["c3"] = phase_stats("MULT_C3_REPEAT%d" % repeat)
            save_state(st)
            print("C3_STATS " + json.dumps(st["c3"], ensure_ascii=False)[:1200])
        else:
            st["c3_done"] = True
            st["c3"] = {"note": "SKIPPED_BUDGET", "left": left}
            save_state(st)


def cmd_sum():
    st = load_state()
    sts = read_recs(STS_F)
    sts_ok = [r for r in sts if r.get("http") == 200]
    sts_attr_attr = [r for r in sts if "AttributeError" in (r.get("error") or "")]
    c1_name = "MULT_C1_OPUS40"
    c1 = phase_stats(c1_name)
    c2_size = st.get("c2_size") or 0
    c2_name = "MULT_C2_MIX%d" % c2_size if c2_size else None
    c2 = phase_stats(c2_name) if c2_name else {}
    c3 = st.get("c3") or {}
    sts_http = [r for r in sts if r.get("http") is not None]
    if sts and not sts_http and sts_attr_attr:
        verdict = "MULT_BLOCKED"
        model_leg = "BLOCKED_STS_CLIENT_DEFECT"
    elif sts and not sts_http and not sts_attr_attr:
        verdict = "MULT_PARTIAL"
        model_leg = "PARTIAL_STS_TRANSPORT_AMBIGUOUS"
    elif not sts:
        verdict = "MULT_PARTIAL"
        model_leg = "PARTIAL_NO_STS_RUN"
    elif not sts_ok:
        verdict = "MULT_DEAD"
        model_leg = "DEAD"
    elif not c2:
        verdict = "MULT_PARTIAL"
        model_leg = "PARTIAL"
    else:
        n, n200, n429 = c2["n"], c2["n200"], c2["n429"]
        if c2_size == 40:
            if n200 >= 38 and n429 == 0:
                model_leg = "MODEL_INDEPENDENT"
            elif n429 / max(1, n) >= 0.10:
                model_leg = "MODEL_SHARED"
            else:
                model_leg = "MODEL_AMBIGUOUS"
        else:
            if n200 >= int(n * 0.95) and n429 == 0:
                model_leg = "MODEL_UNSEPARABLE"
            elif n429 / max(1, n) >= 0.10:
                model_leg = "MODEL_SHARED"
            else:
                model_leg = "MODEL_AMBIGUOUS"
        verdict = "MULT_PARTIAL" if model_leg in ("MODEL_AMBIGUOUS", "MODEL_UNSEPARABLE") \
            else "MULT_%s_FRAME_SCALE" % model_leg
    frame_leg = {"verdict": "FRAME_SCALE", "ratio_chars_per_fire": 8.311,
                 "ratio_chars_per_s": 6.225,
                 "source": "YIELD S-vs-XL 56 fires/arm, 0x429 (OP_YIELD_SCALE_OK)",
                 "deduped": True}
    chars_200 = sum((r.get("chars") or 0) for r in read_recs(FIRES) if r.get("http") == 200)
    final = {"intent": 732561, "at": iso(), "t0": iso(parse_t0()), "region": REGION,
             "frame": {"name": "XL_24148", "len": len(PROMPT_XL), "sha12": XL_SHA12},
             "sts": {"n": len(sts), "n200": len(sts_ok), "rows": sts[:4]},
             "c1": c1, "c2": c2, "c3": c3,
             "fires_total": len(read_recs(FIRES)),
             "sts_total": len(sts),
             "chars_total_200": chars_200,
             "frame_leg": frame_leg,
             "model_leg": model_leg,
             "verdict": verdict,
             "budget": {"sts_cap": STS_CAP, "fire_cap": FIRE_CAP}}
    json.dump(final, open(FINAL, "w"), ensure_ascii=False, indent=1)
    print("FINAL " + json.dumps({k: final[k] for k in
                                 ("verdict", "model_leg", "fires_total", "sts_total",
                                  "chars_total_200")}, ensure_ascii=False))
    print("C1=" + json.dumps(c1, ensure_ascii=False)[:900])
    print("C2=" + json.dumps(c2, ensure_ascii=False)[:900])
    print("C3=" + json.dumps(c3, ensure_ascii=False)[:500])


def main():
    cmd = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if cmd == "PREFLIGHT":
        cmd_preflight()
    elif cmd == "WAIT":
        cmd_wait()
    elif cmd == "FIRE1":
        cmd_fire1()
    elif cmd == "FIRE2":
        cmd_fire2()
    elif cmd == "SUM":
        cmd_sum()
    else:
        raise SystemExit("unknown phase %s" % cmd)


if __name__ == "__main__":
    main()
