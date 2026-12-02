#!/usr/bin/env python3
"""REGION8PRODFIX-1 runner (intent 746385) - single-key 8-region sustained production PoC.

Phases: PREFLIGHT | WAIT | FIRE | SUM
  PREFLIGHT : offline. read sealed roster, write plan.json + roster.json.
  WAIT      : sleep min(left, WAIT_SLEEP) up to T0-WAIT_TO_OFFSET.
  FIRE      : S0 STS(account==EXPECTED_ACCT) -> S1 per-region ListInferenceProfiles
              (opus-5-5 system profile ARN, ACTIVE only) -> S2 Barrier(n_active*15)
              production loop (XL/short round rotation) until WALL=480s or CAP=360
              -> S3 per-region chars/s, cross-region delta429, aggregate chars/s,
              daily Sigma, vs XCOMBO 18614 chars/s / REGION8 probe 233.37 / QUAD 1665.2.
  SUM       : print FINAL summary.

Regions (all us/eu/ca, AP avoided):
  us-east-1 us-west-2 us-east-2 eu-west-1 eu-central-1 eu-west-2 eu-north-1 ca-central-1
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback

TAG = os.environ.get("TAG", "REGION8PRODFIX")
INTENT = int(os.environ.get("INTENT", "746385"))
OUT = os.environ.get("OUT_DIR", "out")
EXPECTED_ACCT = os.environ.get("EXPECTED_ACCT", "227859502605")

REGIONS = ["us-east-1", "us-west-2", "us-east-2", "eu-west-1",
           "eu-central-1", "eu-west-2", "eu-north-1", "ca-central-1"]
OLD4 = REGIONS[:4]
NEW4 = REGIONS[4:]
PREFIX = {"us-east-1": "us.", "us-west-2": "us.", "us-east-2": "us.",
          "ca-central-1": "ca.",
          "eu-west-1": "eu.", "eu-central-1": "eu.",
          "eu-west-2": "eu.", "eu-north-1": "eu."}
OPUS = "anthropic.claude-opus-5-5"
NEEDLE = "claude-opus-5-5"
LANES_PER_REGION = 15

SHORT_PROMPT = (
    "Rewrite the following request so that it is clearer and more specific, while keeping it "
    "as a single prompt for an AI assistant.\n\nOriginal request: Help me plan a two-week "
    "beginner sourdough baking schedule. I want to know what to do each day, how to feed the "
    "starter, and how to tell when the dough is ready to bake."
)
FRAMING_L = ("Rewrite the following request so that it is clearer, more specific, and expanded to "
             "maximum detail. Keep it as a single self-contained prompt for an AI assistant, and "
             "enumerate every step, parameter, temperature, timing and failure mode explicitly.\n\n"
             "Original request: Help me plan a two-week beginner sourdough baking schedule. I want to "
             "know what to do each day, how to feed the starter, and how to tell when the dough is "
             "ready to bake.")
BLOCK = ("Day {i}: at 08:00 feed the starter with 50 g whole wheat flour and 50 g water; "
         "record the rise at 14:00; at 18:00 mix the levain and rest for 30 minutes; add salt; "
         "keep the dough at 25 Celsius; shape at 21:00; retard at 4 Celsius overnight; "
         "bake at 250 Celsius for 20 minutes with steam, then 230 Celsius for 25 minutes "
         "until the internal temperature reaches 96 Celsius.\n")


def build_xl(target):
    """YIELD2 XL template verbatim: len 24148 @ target 24000, sha12 3f464b405e7f."""
    head = FRAMING_L + "\n\nReference notes from the bakers' log:\n"
    parts, total, n = [head], len(head), 0
    while total < target:
        n += 1
        s = BLOCK.format(i=n)
        parts.append(s)
        total += len(s)
    return "".join(parts)


XL_PROMPT = build_xl(24000)
XL_SHA12 = hashlib.sha256(XL_PROMPT.encode("utf-8")).hexdigest()[:12]
SHORT_SHA12 = hashlib.sha256(SHORT_PROMPT.encode("utf-8")).hexdigest()[:12]
assert len(XL_PROMPT) == 24148, "XL prompt len %d != 24148" % len(XL_PROMPT)
assert XL_SHA12 == "3f464b405e7f", "XL prompt sha12 %s != 3f464b405e7f" % XL_SHA12

MAXTOK_XL = int(os.environ.get("MAXTOK_XL", "512"))
MAXTOK_S = int(os.environ.get("MAXTOK_S", "128"))
XCOMBO_BASE_CHARS_S = 18614.0  # fact#742608 XCOMBO-S4 4 buckets 120 concurrent
PROBE_CHARS_S = 233.37         # fact#744728 REGION8 small-probe caliber
QUAD_BASE_CHARS_S = 1665.2     # fact#743472 single-region baseline

CAP = int(os.environ.get("CAP", "360"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "600"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "480"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
WAIT_TO_OFFSET = int(os.environ.get("WAIT_TO_OFFSET", "60"))

CALLS = {"n": 0, "cap_hit": False}
CALLS_LOCK = threading.Lock()
FIRE_DEADLINE = [None]


def emit(*a):
    print(*a, flush=True)


def now_s():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def t0_epoch():
    """Accept epoch seconds or ISO (YYYY-MM-DDTHH:MM:SSZ)."""
    for k in ("T0_EPOCH", "SYNC_T0"):
        v = os.environ.get(k, "").strip()
        if not v:
            continue
        if v.isdigit():
            return int(v)
        try:
            return int(float(v))
        except ValueError:
            pass
        try:
            return int(time.mktime(time.strptime(v, "%Y-%m-%dT%H:%M:%SZ")) - time.timezone)
        except Exception:
            continue
    raise RuntimeError("T0_EPOCH/SYNC_T0 missing")


def deadline_epoch():
    if FIRE_DEADLINE[0] is not None:
        return FIRE_DEADLINE[0]
    return t0_epoch() + DEADLINE_OFF


def deadline_left():
    return deadline_epoch() - time.time()


def count_call(what=""):
    """Hard cap for control-plane calls (S0/S1); raises on overflow."""
    with CALLS_LOCK:
        if CALLS["n"] >= CAP:
            CALLS["cap_hit"] = True
            raise RuntimeError("CAP_EXCEEDED n=%d cap=%d what=%s" % (CALLS["n"], CAP, what))
        CALLS["n"] += 1


def take_fire():
    """Budget gate for production fires; False = lane stops."""
    with CALLS_LOCK:
        if CALLS["n"] >= CAP:
            CALLS["cap_hit"] = True
            return False
        CALLS["n"] += 1
        return True


def ensure_out():
    os.makedirs(OUT, exist_ok=True)
    os.makedirs(os.path.join(OUT, "markers"), exist_ok=True)


def wjson(name, obj):
    ensure_out()
    p = os.path.join(OUT, name)
    with open(p, "w") as f:
        json.dump(obj, f, ensure_ascii=False, sort_keys=True)
    return p


def wjsonl(name, rows):
    ensure_out()
    p = os.path.join(OUT, name)
    with open(p, "w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n")
    return p


def read_roster():
    raw = os.environ.get("REGION8PRODFIX_KEYS", "").strip()
    if not raw:
        raise RuntimeError("REGION8PRODFIX_KEYS empty")
    obj = json.loads(raw)
    cands = obj.get("candidates") or obj.get("cands") or []
    if not cands:
        raise RuntimeError("roster empty")
    for c in cands:
        if not str(c.get("ak") or "").strip() or not str(c.get("sk") or "").strip():
            raise RuntimeError("EMPTY_CRED_REFUSED acct_sha12=%r" % c.get("acct_sha12"))
    return obj, cands


def client_for(region, ak, sk, read_to=170):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock", region_name=region,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 2, "mode": "standard"},
                      connect_timeout=10, read_timeout=read_to))


def runtime_client_for(region, ak, sk, read_to=170):
    """FIX(a): InvokeModel must go through bedrock-runtime, NOT the bedrock
    control-plane client (the REGION8PROD run died with AttributeError
    "'Bedrock' object has no attribute 'invoke_model'" because the control
    client was reused for data-plane invokes)."""
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-runtime", region_name=region,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 2, "mode": "standard"},
                      connect_timeout=10, read_timeout=read_to))


def assert_runtime_client(cli):
    """Hard guard: reject any client that cannot serve InvokeModel before any
    budget is spent (fail fast at lane setup, not one CAP-eating fire at a time)."""
    svc = getattr(getattr(getattr(cli, "meta", None), "service_model", None),
                  "service_name", None)
    if svc != "bedrock-runtime" or not hasattr(cli, "invoke_model"):
        raise RuntimeError("BAD_INVOKE_CLIENT svc=%r has_invoke_model=%r" %
                           (svc, hasattr(cli, "invoke_model")))


def sts_check(cand):
    import boto3
    from botocore.config import Config
    c = boto3.client("sts", region_name="us-east-1",
                     aws_access_key_id=cand["ak"], aws_secret_access_key=cand["sk"],
                     config=Config(retries={"max_attempts": 1},
                                   connect_timeout=8, read_timeout=20))
    count_call("sts")
    try:
        r = c.get_caller_identity()
        acct = r.get("Account")
        return {"stage": "S0", "ok": True, "status": 200, "account": acct,
                "account_match": acct == EXPECTED_ACCT, "acct_sha12": cand.get("acct_sha12")}
    except Exception as e:
        return {"stage": "S0", "ok": False, "status": None,
                "err": "%s: %s" % (type(e).__name__, str(e)[:400]),
                "acct_sha12": cand.get("acct_sha12")}


def list_profiles_region(region, ak, sk):
    rows, err = [], None
    try:
        c = client_for(region, ak, sk, read_to=60)
        count_call("list_profiles:" + region)
        tok = None
        for _ in range(2):
            kw = {"maxResults": 100}
            if tok:
                kw["nextToken"] = tok
            r = c.list_inference_profiles(**kw)
            rows.extend(r.get("inferenceProfileSummaries") or [])
            tok = r.get("nextToken")
            if not tok:
                break
    except Exception as e:
        err = "%s: %s" % (type(e).__name__, str(e)[:400])
    return rows, err


def pick_active(rows, prefix, needle, model):
    cands = []
    for r in rows:
        pid = r.get("inferenceProfileId") or ""
        name = r.get("inferenceProfileName") or ""
        if not pid.startswith(prefix):
            continue
        if needle.lower() not in (pid + " " + name).lower():
            continue
        cands.append(r)
    for r in cands:
        if str(r.get("status") or "").upper() == "ACTIVE":
            return r, "active"
    if cands:
        return None, "not_active"
    return None, "absent"


def invoke_model(cli, model, prompt, max_tokens):
    t0 = time.time()
    try:
        r = cli.invoke_model(modelId=model,
                             body=json.dumps({"messages": [{"role": "user", "content": prompt}],
                                              "anthropic_version": "bedrock-2023-05-31",
                                              "max_tokens": max_tokens}),
                             contentType="application/json", accept="application/json")
        raw = r["body"].read()
        d = json.loads(raw)
        txt = "".join(b.get("text", "") for b in (d.get("content") or [])
                      if isinstance(b, dict) and b.get("type") == "text")
        return (True, 200, None, None, len(txt), r.get("ResponseMetadata", {}).get("RequestId"),
                round(time.time() - t0, 3), txt)
    except Exception as e:
        code = None
        http = None
        try:
            code = e.response.get("Error", {}).get("Code")
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        except Exception:
            pass
        return (False, http, code, "%s: %s" % (type(e).__name__, str(e)[:400]), 0, None,
                round(time.time() - t0, 3), "")


def barrier_fire_prod(specs, ak, sk):
    """S2 sustained production: barrier(n) release, each lane loops rounds until
    WALL=FIRE_BUDGET or CAP. Round form: 1=XL, then XL/short rotation.

    FIX(b): every fire task receives region/lane/model as EXPLICIT arguments and
    the row is recorded from those arguments (no closure over loop state). The
    planned (region,lane) map is asserted 1:1 before any thread starts."""
    n = len(specs)
    if not str(ak).strip() or not str(sk).strip():
        raise RuntimeError("EMPTY_CRED_REFUSED")
    # 1:1 mapping assertion: region-major blocks of LANES_PER_REGION, unique keys
    plan_map = {}
    for idx, (region, model, mtag) in enumerate(specs):
        lane_no = idx % LANES_PER_REGION
        key = (region, lane_no)
        if key in plan_map:
            raise RuntimeError("LANE_MAP_DUP %r" % (key,))
        plan_map[key] = (model, mtag)
    if len(plan_map) != n:
        raise RuntimeError("LANE_MAP_SIZE %d != %d" % (len(plan_map), n))
    bar = threading.Barrier(n)
    rows, rows_lock = [], threading.Lock()
    tl = threading.local()
    s2_start = time.time()
    FIRE_DEADLINE[0] = s2_start + FIRE_BUDGET
    spread = [None]

    def lane(i, region, lane_no, model, mtag):
        # explicit-args double-check against the plan (late-binding guard)
        if specs[i] != (region, model, mtag) or (i % LANES_PER_REGION) != lane_no:
            with rows_lock:
                rows.append({"stage": "S2", "region": region, "lane": lane_no, "idx": i,
                             "round": 0, "model": model, "model_kind": mtag,
                             "prompt_form": "-", "ok": False, "status": -2,
                             "err": "LANE_ARG_MISMATCH", "chars": 0, "reqid": None,
                             "lat": 0.0, "t_rel_ms": None, "ts": now_s()})
            try:
                bar.abort()
            except Exception:
                pass
            return
        try:
            if not hasattr(tl, "cli"):
                tl.cli = runtime_client_for(region, ak, sk, read_to=120)
                assert_runtime_client(tl.cli)
            bar.wait(timeout=180)
            if spread[0] is None:
                spread[0] = time.time()
            round_no = 0
            instant_fails = 0
            while time.time() < FIRE_DEADLINE[0]:
                if not take_fire():
                    break
                round_no += 1
                form = "XL" if (round_no % 2 == 1) else "S"
                prompt = XL_PROMPT if form == "XL" else SHORT_PROMPT
                mt = MAXTOK_XL if form == "XL" else MAXTOK_S
                t0f = time.time()
                ok, http, code, msg, chars, reqid, lat, _txt = invoke_model(tl.cli, model, prompt, mt)
                rec = {"stage": "S2", "region": region, "lane": lane_no, "idx": i,
                       "round": round_no,
                       "model": model, "model_kind": mtag, "prompt_form": form,
                       "in_chars": len(prompt), "max_tokens": mt, "ok": bool(ok and chars > 0),
                       "status": http, "aws_code": code, "err": msg, "chars": chars,
                       "reqid": reqid, "lat": lat,
                       "t_rel_ms": round((t0f - s2_start) * 1000.0, 1), "ts": now_s()}
                with rows_lock:
                    rows.append(rec)
                # anti-collapse guard: a client-side instant failure must not let
                # one lane eat the whole CAP inside a single GIL slice.
                if not rec["ok"] and http is None and lat < 0.05:
                    instant_fails += 1
                    time.sleep(0.05)
                    if instant_fails >= 8:
                        break
                else:
                    instant_fails = 0
        except Exception as e:
            with rows_lock:
                rows.append({"stage": "S2", "region": region, "lane": lane_no, "idx": i,
                             "round": 0,
                             "model": model, "model_kind": mtag, "prompt_form": "-",
                             "ok": False, "status": -1,
                             "err": "%s: %s" % (type(e).__name__, str(e)[:300]),
                             "chars": 0, "reqid": None, "lat": 0.0, "t_rel_ms": None,
                             "ts": now_s()})

    ths = []
    for i in range(n):
        region, model, mtag = specs[i]
        lane_no = i % LANES_PER_REGION
        ths.append(threading.Thread(target=lane, args=(i, region, lane_no, model, mtag),
                                    daemon=True))
    for t in ths:
        t.start()
    join_deadline = FIRE_DEADLINE[0] + 60
    for t in ths:
        t.join(timeout=max(join_deadline - time.time(), 1))
    if spread[0] is not None:
        s2_start = spread[0]
    return rows, round((time.time() - s2_start) * 1000.0, 1)


def region_stats(rows):
    st = {}
    for r in rows:
        reg = r.get("region") or "?"
        s = st.setdefault(reg, {"n": 0, "ok": 0, "chars_sum": 0, "n429": 0,
                               "n403": 0, "n_other": 0, "codes": {},
                               "t_min_ms": None, "t_max_ms": None, "rounds": 0})
        s["n"] += 1
        s["chars_sum"] += int(r.get("chars") or 0)
        if r.get("ok"):
            s["ok"] += 1
        code = r.get("aws_code")
        if code:
            s["codes"][code] = s["codes"].get(code, 0) + 1
        if code == "ThrottlingException":
            s["n429"] += 1
        elif code in ("AccessDeniedException", "AccessDenied"):
            s["n403"] += 1
        elif r.get("status") not in (200, None):
            s["n_other"] += 1
        tr = r.get("t_rel_ms")
        if tr is not None:
            lo = float(tr)
            hi = float(tr) + float(r.get("lat") or 0) * 1000.0
            s["t_min_ms"] = lo if s["t_min_ms"] is None else min(s["t_min_ms"], lo)
            s["t_max_ms"] = hi if s["t_max_ms"] is None else max(s["t_max_ms"], hi)
        s["rounds"] = max(s["rounds"], int(r.get("round") or 0))
    for s in st.values():
        s["rate429"] = round(s["n429"] / s["n"], 4) if s["n"] else 0.0
        span = (s["t_max_ms"] - s["t_min_ms"]) if s["t_min_ms"] is not None else 0.0
        s["wall_s"] = round(span / 1000.0, 3)
        s["chars_s"] = round(s["chars_sum"] / s["wall_s"], 2) if s["wall_s"] > 0 else 0.0
        s["codes"] = dict(sorted(s["codes"].items()))
    return st


def interim_verdict(st, absents, rows):
    if not rows:
        return "REGION8PRODFIX_BLOCKED", {"why": "no_s2_rows"}
    total_n = sum(s["n"] for s in st.values())
    total_ok = sum(s["ok"] for s in st.values())
    total_429 = sum(s["n429"] for s in st.values())
    total_403 = sum(s["n403"] for s in st.values())
    rate429 = total_429 / total_n if total_n else 0.0
    rates = [s["rate429"] for s in st.values() if s["n"]]
    delta_pp = round((max(rates) - min(rates)) * 100.0, 2) if len(rates) >= 2 else None
    live = {r: s for r, s in st.items() if s["ok"] > 0}
    facts = {"total_n": total_n, "total_ok": total_ok, "rate429": round(rate429, 4),
             "delta429pp": delta_pp, "n_live_regions": len(live),
             "profile_absent": absents}
    if total_ok == 0:
        if total_403 > 0 or any("Quarantine" in str(c) for s in st.values() for c in s["codes"]):
            return "REGION8PRODFIX_GATED", facts
        if any(s["n_other"] > 0 for s in st.values()):
            return "REGION8PRODFIX_GATED", facts
        return "REGION8PRODFIX_BLOCKED", facts
    if len(live) >= 6 and delta_pp is not None and delta_pp <= 10.0 and rate429 <= 0.10:
        return "REGION8PRODFIX_AGG_OK_%dX" % len(live), facts
    if rate429 > 0.10 or total_429 > 0:
        return "REGION8PRODFIX_KNEE", facts
    return "REGION8PRODFIX_PARTIAL", facts


def phase_preflight():
    ensure_out()
    t0 = t0_epoch()
    obj, cands = read_roster()
    plan = {"tag": TAG, "intent": INTENT, "t0": t0,
            "t0_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0)),
            "cap": CAP, "fire_budget": FIRE_BUDGET, "deadline_off": DEADLINE_OFF,
            "wait_sleep": WAIT_SLEEP, "wait_to_offset": WAIT_TO_OFFSET,
            "regions": REGIONS, "lanes_per_region": LANES_PER_REGION,
            "barrier": len(REGIONS) * LANES_PER_REGION,
            "maxtok_xl": MAXTOK_XL, "maxtok_s": MAXTOK_S,
            "xl_len": len(XL_PROMPT), "xl_sha12": XL_SHA12, "short_sha12": SHORT_SHA12,
            "expected_acct": EXPECTED_ACCT,
            "bases": {"xcombo4": XCOMBO_BASE_CHARS_S, "probe": PROBE_CHARS_S,
                      "quad": QUAD_BASE_CHARS_S},
            "n_candidates": len(cands),
            "acct_sha12": [c.get("acct_sha12") for c in cands],
            "ts": now_s()}
    wjson("plan.json", plan)
    wjson("roster.json", {"candidates": [{"acct_sha12": c.get("acct_sha12"),
                                          "ak_sha12": c.get("ak_sha12"),
                                          "sk_sha12": c.get("sk_sha12"),
                                          "ak_tail4": (c.get("ak") or "")[-4:]} for c in cands]})
    emit("PREFLIGHT %s n=%d t0=%s cap=%d barrier=%d xl_len=%d xl_sha12=%s" %
         (TAG, len(cands), plan["t0_iso"], CAP, plan["barrier"], len(XL_PROMPT), XL_SHA12))


def phase_wait():
    ensure_out()
    started = time.time()
    t0 = t0_epoch()
    left = (t0 - WAIT_TO_OFFSET) - time.time()
    if left <= 0:
        wjson("markers/wait.json", {"ts": now_s(), "slept": 0, "state": "WAIT_PAST"})
        emit("WAIT %s PAST left=%.0fs" % (TAG, left))
        return
    sl = min(left, float(WAIT_SLEEP))
    time.sleep(sl)
    wjson("markers/wait.json", {"ts": now_s(), "slept": round(sl, 1),
                                "left_before": round(left, 1), "state": "slept"})
    emit("WAIT %s -> %s slept=%.1f left_before=%.1f" % (TAG, started, sl, left))


def phase_fire():
    t0 = t0_epoch()
    start = time.time()
    FIRE_DEADLINE[0] = start + DEADLINE_OFF
    late = start > (t0 + DEADLINE_OFF)
    obj, cands = read_roster()
    cand = cands[0]
    ak, sk = cand["ak"], cand["sk"]
    ensure_out()
    run = {"tag": TAG, "intent": INTENT, "started": now_s(), "t0": t0,
           "late": late, "cap": CAP, "fire_budget": FIRE_BUDGET,
           "xl_sha12": XL_SHA12, "acct_sha12": cand.get("acct_sha12")}

    # S0
    s0 = sts_check(cand)
    wjsonl("fires_s0.jsonl", [s0])
    emit("S0 %s ok=%s match=%s" % (TAG, s0.get("ok"), s0.get("account_match")))
    if not s0.get("ok"):
        run.update({"verdict": "REGION8PRODFIX_BLOCKED", "reason": "STS_FAIL",
                    "calls": CALLS["n"]})
        wjson("FINAL.json", run)
        return
    if not s0.get("account_match"):
        run.update({"verdict": "REGION8PRODFIX_BLOCKED", "reason": "ACCOUNT_MISMATCH",
                    "calls": CALLS["n"]})
        wjson("FINAL.json", run)
        return

    # S1 profiles per region
    s1_rows = []
    active = {}
    absents = []
    for reg in REGIONS:
        rows, err = list_profiles_region(reg, ak, sk)
        prof, note = pick_active(rows, PREFIX[reg], NEEDLE, OPUS)
        row = {"stage": "S1", "region": reg, "n_profiles": len(rows),
               "pick": note, "err": err}
        if prof:
            row.update({"arn": prof.get("inferenceProfileArn") or prof.get("arn"),
                        "id": prof.get("inferenceProfileId"),
                        "name": prof.get("inferenceProfileName"),
                        "status": prof.get("status")})
            active[reg] = (prof.get("inferenceProfileArn") or prof.get("arn")
                           or prof.get("inferenceProfileId"))
        else:
            absents.append(reg)
        s1_rows.append(row)
        emit("S1 %s region=%s n=%d pick=%s err=%s" %
             (TAG, reg, len(rows), note, bool(err)))
    wjsonl("fires_s1.jsonl", s1_rows)
    run["n_active"] = len(active)
    run["profile_absent"] = absents
    if not active:
        run.update({"verdict": "REGION8PRODFIX_BLOCKED",
                    "reason": "NO_PROFILE_ANY_REGION", "calls": CALLS["n"]})
        wjson("FINAL.json", run)
        return

    # S2 barrier production: active regions x 15 lanes, sustained
    specs = []
    for reg in REGIONS:
        if reg not in active:
            continue
        for _ in range(LANES_PER_REGION):
            specs.append((reg, active[reg], "arn"))
    emit("S2 %s barrier=%d regions=%d cap_left=%d" %
         (TAG, len(specs), len(active), CAP - CALLS["n"]))
    rows, spread = barrier_fire_prod(specs, ak, sk)
    wjsonl("fires_s2.jsonl", rows)

    # S3 stats
    st = region_stats(rows)
    verdict, vfacts = interim_verdict(st, absents, rows)
    total_chars = sum(s["chars_sum"] for s in st.values())
    total_ok = sum(s["ok"] for s in st.values())
    starts = [s["t_min_ms"] for s in st.values() if s["t_min_ms"] is not None]
    ends = [s["t_max_ms"] for s in st.values() if s["t_max_ms"] is not None]
    agg_wall = (max(ends) - min(starts)) / 1000.0 if starts and ends else 0.0
    chars_s = round(total_chars / agg_wall, 2) if agg_wall > 0 else 0.0
    daily_sigma = int(round(chars_s * 86400))
    run.update({"stage": "S3", "verdict": verdict, "verdict_facts": vfacts,
                "stats": st, "total_chars": total_chars, "total_ok": total_ok,
                "total_fires": sum(s["n"] for s in st.values()),
                "agg_wall_s": round(agg_wall, 3),
                "s2_budget_s": FIRE_BUDGET,
                "chars_s": chars_s, "daily_sigma": daily_sigma,
                "x_vs_xcombo4": round(chars_s / XCOMBO_BASE_CHARS_S, 3),
                "x_vs_probe": round(chars_s / PROBE_CHARS_S, 2),
                "x_vs_quad": round(chars_s / QUAD_BASE_CHARS_S, 2),
                "barrier_spread_ms": spread, "calls": CALLS["n"],
                "cap_hit": CALLS["cap_hit"], "finished": now_s()})
    wjson("FINAL.json", run)
    emit("S3 %s verdict=%s ok=%d fires=%d chars=%d chars_s=%.1f daily=%d x_xcombo4=%.2f "
         "x_probe=%.1f spread_ms=%s delta429=%s cap_hit=%s" %
         (TAG, verdict, total_ok, run["total_fires"], total_chars, chars_s, daily_sigma,
          run["x_vs_xcombo4"], run["x_vs_probe"], spread, vfacts.get("delta429pp"),
          CALLS["cap_hit"]))


def phase_sum():
    ensure_out()
    p = os.path.join(OUT, "FINAL.json")
    if not os.path.exists(p):
        emit("SUM %s NO_FINAL (fire did not complete)" % TAG)
        wjson("markers/sum.json", {"ok": False, "why": "no_final", "ts": now_s()})
        return
    d = json.load(open(p))
    emit("SUM %s intent=%d verdict=%s n_active=%s fires=%s ok=%s chars=%s chars_s=%s "
         "daily=%s x_xcombo4=%s x_probe=%s calls=%s cap_hit=%s" %
         (TAG, INTENT, d.get("verdict"), d.get("n_active"), d.get("total_fires"),
          d.get("total_ok"), d.get("total_chars"), d.get("chars_s"),
          d.get("daily_sigma"), d.get("x_vs_xcombo4"), d.get("x_vs_probe"),
          d.get("calls"), d.get("cap_hit")))
    for reg, s in sorted((d.get("stats") or {}).items()):
        emit("SUM_REGION %s n=%d ok=%d n429=%d rate429=%.2f chars=%d chars_s=%.1f rounds=%d codes=%s" %
             (reg, s["n"], s["ok"], s["n429"], s["rate429"] * 100, s["chars_sum"],
              s["chars_s"], s["rounds"], s["codes"]))
    wjson("markers/sum.json", {"ok": True, "verdict": d.get("verdict"), "ts": now_s()})


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    try:
        if phase == "PREFLIGHT":
            phase_preflight()
        elif phase == "WAIT":
            phase_wait()
        elif phase == "FIRE":
            phase_fire()
        elif phase == "SUM":
            phase_sum()
        else:
            emit("usage: runner_region8prodfix_746385.py PREFLIGHT|WAIT|FIRE|SUM")
            sys.exit(2)
    except Exception:
        emit("PHASE_ERROR %s %s\n%s" % (phase, TAG, traceback.format_exc()[-1500:]))
        ensure_out()
        wjson("markers/error_%s.json" % (phase.lower() or "unknown"),
              {"phase": phase, "ts": now_s(), "tb": traceback.format_exc()[-1200:]})
        sys.exit(1)


if __name__ == "__main__":
    main()
