#!/usr/bin/env python3
"""REGION8-1 runner (intent 744038) - 8-region same-key opus-5-5 fanout.

Phases: PREFLIGHT | WAIT | FIRE | SUM
  PREFLIGHT : offline. read sealed roster, write plan.json + roster.json.
  WAIT      : sleep min(left, WAIT_SLEEP) up to T0-WAIT_TO_OFFSET.
  FIRE      : S0 STS(account==EXPECTED_ACCT) -> S1 per-region ListInferenceProfiles
              (opus-5-5 system profile ARN, ACTIVE only) -> S2 Barrier(n_active*15)
              -> S3 per-region stats + cross-region delta + interim verdict.
  SUM       : print FINAL summary.

Regions (all us/eu/ca, AP avoided):
  us-east-1 us-west-2 us-east-2 eu-west-1 eu-central-1 eu-west-2 eu-north-1 ca-central-1
"""
import json
import os
import sys
import threading
import time
import traceback

TAG = os.environ.get("TAG", "REGION8")
INTENT = int(os.environ.get("INTENT", "744038"))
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
PROMPT = "What is 17*23? Reply with just the number."
MAXTOK = 32
QUAD_BASE_CHARS_S = 1665.2  # fact#743472 single-region baseline

CAP = int(os.environ.get("CAP", "140"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "600"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "480"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
WAIT_TO_OFFSET = int(os.environ.get("WAIT_TO_OFFSET", "60"))

CALLS = {"n": 0, "cap_hit": False}
FIRE_DEADLINE = [None]


def emit(*a):
    print(*a, flush=True)


def now_s():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def t0_epoch():
    for k in ("T0_EPOCH", "SYNC_T0"):
        v = os.environ.get(k, "").strip()
        if v:
            return int(float(v))
    raise RuntimeError("T0_EPOCH/SYNC_T0 missing")


def deadline_epoch():
    if FIRE_DEADLINE[0] is not None:
        return FIRE_DEADLINE[0]
    return t0_epoch() + DEADLINE_OFF


def deadline_left():
    return deadline_epoch() - time.time()


def count_call(what=""):
    CALLS["n"] += 1
    if CALLS["n"] > CAP:
        CALLS["cap_hit"] = True
        raise RuntimeError("CAP_EXCEEDED n=%d cap=%d what=%s" % (CALLS["n"], CAP, what))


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
    raw = os.environ.get("REGION8_KEYS")
    if not raw:
        raise RuntimeError("REGION8_KEYS env missing")
    d = json.loads(raw)
    cands = d.get("cands") if isinstance(d, dict) else None
    if not cands:
        raise RuntimeError("REGION8_KEYS has no cands")
    return d, cands


def import_boto3():
    import boto3
    from botocore.config import Config
    return boto3, Config


def client_for(region, ak, sk, read_to=30):
    boto3, Config = import_boto3()
    cfg = Config(connect_timeout=5, read_timeout=read_to, retries={"max_attempts": 0})
    return boto3.client("bedrock-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)


def _err_of(res):
    """-> (http, code, message) from an invoke_model error response."""
    try:
        http = res.get("ResponseMetadata", {}).get("HTTPStatusCode")
    except Exception:
        http = None
    e = res.get("error") or {}
    code = e.get("Code") or res.get("errorCode")
    msg = e.get("Message") or res.get("errorMessage")
    return http, code, msg


def sts_check(cand):
    """S0: STS get_caller_identity; returns dict."""
    boto3, Config = import_boto3()
    cfg = Config(connect_timeout=5, read_timeout=20, retries={"max_attempts": 0})
    out = {"stage": "S0", "acct": cand.get("acct"),
           "acct_sha12": cand.get("acct_sha12"), "t": now_s()}
    t0 = time.time()
    try:
        count_call("sts")
        sts = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=cand["ak"],
                           aws_secret_access_key=cand["sk"], config=cfg)
        r = sts.get_caller_identity()
        out.update({"ok": True, "account": r.get("Account"),
                    "arn": r.get("Arn"), "user_id": r.get("UserId"),
                    "lat": round(time.time() - t0, 3)})
        out["account_match"] = (str(r.get("Account")) == str(EXPECTED_ACCT))
    except Exception as e:
        out.update({"ok": False, "err_type": type(e).__name__,
                    "err": str(e)[:400], "lat": round(time.time() - t0, 3)})
    return out


def list_profiles_region(region, ak, sk):
    """S1 per-region ListInferenceProfiles (<=2 pages). Returns (rows, err)."""
    boto3, Config = import_boto3()
    cfg = Config(connect_timeout=5, read_timeout=25, retries={"max_attempts": 0})
    rows = []
    err = None
    try:
        cli = boto3.client("bedrock", region_name=region,
                           aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)
        tok = None
        for page in range(2):
            count_call("list_profiles:%s:%d" % (region, page))
            kw = {}
            if tok:
                kw["nextToken"] = tok
            r = cli.list_inference_profiles(**kw)
            for p in (r.get("inferenceProfileSummaries") or []):
                rows.append({"region": region, "id": p.get("inferenceProfileId"),
                             "name": p.get("inferenceProfileName"),
                             "status": p.get("status"),
                             "arn": p.get("inferenceProfileArn"),
                             "type": p.get("type")})
            tok = r.get("nextToken")
            if not tok:
                break
    except Exception as e:
        err = {"err_type": type(e).__name__, "err": str(e)[:400]}
    return rows, err


def _is_active(p):
    s = p.get("status")
    return (s is None) or (str(s).upper() == "ACTIVE")


def pick_active(profs, pref, needle, model_id):
    """Pick system profile: prefer prefixed exact, prefer ACTIVE.
    Returns (profile or None, note)."""
    exact = [p for p in profs if p.get("id") in (pref + model_id, model_id)]
    if exact:
        act = [p for p in exact if _is_active(p)]
        if act:
            return act[0], "exact_active"
        return None, "exact_inactive:" + str(exact[0].get("status"))
    hits = [p for p in profs
            if needle in str(p.get("id") or "") or needle in str(p.get("name") or "")]
    if not hits:
        return None, "absent"
    prefs = [p for p in hits if str(p.get("id") or "").startswith(pref)]
    pool = prefs or hits
    act = [p for p in pool if _is_active(p)]
    if act:
        return act[0], "needle_active"
    return None, "needle_inactive:" + str(pool[0].get("status"))


def invoke_model(cli, model_id, prompt, max_tokens):
    """Single InvokeModel. Returns (ok, http, code, msg, chars, reqid, lat, text)."""
    t0 = time.time()
    try:
        body = json.dumps({
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": int(max_tokens),
            "messages": [{"role": "user", "content": prompt}],
        })
        r = cli.invoke_model(modelId=model_id, body=body,
                             accept="application/json", contentType="application/json")
        raw = r["body"].read()
        lat = round(time.time() - t0, 3)
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId")
        chars = 0
        text = ""
        try:
            d = json.loads(raw)
            parts = d.get("content") or []
            text = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
            chars = len(text)
        except Exception:
            text = raw.decode("utf-8", "replace")[:200]
            chars = 0
        return True, 200, None, None, chars, reqid, lat, text[:120]
    except Exception as e:
        lat = round(time.time() - t0, 3)
        resp = getattr(e, "response", None) or {}
        http, code, msg = _err_of(resp)
        if http is None:
            http = 0
        return False, http, code or type(e).__name__, (msg or str(e))[:400], 0, \
            (resp.get("ResponseMetadata") or {}).get("RequestId"), lat, ""


def barrier_fire(specs, ak, sk, max_tokens):
    """S2: specs = [(region, model, tag)] all lanes same barrier release."""
    n = len(specs)
    bar = threading.Barrier(n)
    rows = [None] * n
    tl = threading.local()

    def lane(i):
        region, model, mtag = specs[i]
        try:
            if not hasattr(tl, "cli"):
                tl.cli = client_for(region, ak, sk)
            bar.wait(timeout=60)
            t_rel = time.time() - T_REL[0]
            if time.time() > deadline_epoch():
                rows[i] = {"region": region, "lane": i, "model": model,
                           "model_kind": mtag, "status": 0, "err": "DEADLINE",
                           "chars": 0, "reqid": None, "lat": 0.0,
                           "t_rel_ms": round(t_rel * 1000, 1)}
                return
            count_call("invoke:%s:%d" % (region, i))
            ok, http, code, msg, chars, reqid, lat, text = invoke_model(
                tl.cli, model, PROMPT, max_tokens)
            rows[i] = {"region": region, "lane": i, "model": model,
                       "model_kind": mtag, "ok": ok, "status": http,
                       "aws_code": code, "err": msg, "chars": chars,
                       "reqid": reqid, "lat": lat,
                       "t_rel_ms": round(t_rel * 1000, 1),
                       "text_head": text}
        except Exception as e:
            rows[i] = {"region": region, "lane": i, "model": model,
                       "model_kind": mtag, "ok": False, "status": -1,
                       "err": "%s: %s" % (type(e).__name__, str(e)[:300]),
                       "chars": 0, "reqid": None, "lat": 0.0,
                       "t_rel_ms": None}

    T_REL = [time.time()]
    ths = []
    for i in range(n):
        th = threading.Thread(target=lane, args=(i,), daemon=True)
        ths.append(th)
        th.start()
    for th in ths:
        th.join(timeout=deadline_epoch() - time.time() + 5 if deadline_epoch() > time.time() else 5)
    for i in range(n):
        if rows[i] is None:
            rows[i] = {"region": specs[i][0], "lane": i, "model": specs[i][1],
                       "model_kind": specs[i][2], "ok": False, "status": 0,
                       "err": "THREAD_TIMEOUT", "chars": 0, "reqid": None,
                       "lat": 0.0, "t_rel_ms": None}
    rel = [r["t_rel_ms"] for r in rows if r.get("t_rel_ms") is not None]
    spread = round(max(rel) - min(rel), 1) if rel else None
    return rows, spread


def region_stats(rows):
    st = {}
    for r in rows:
        reg = r.get("region")
        s = st.setdefault(reg, {"n": 0, "ok": 0, "ok200": 0, "throttle": 0, "n429": 0,
                                "err400": 0, "err403": 0, "other_err": 0,
                                "chars_sum": 0, "codes": {}, "t_min_ms": None,
                                "t_max_ms": None, "lat_sum": 0.0})
        s["n"] += 1
        code = r.get("aws_code") or ""
        s["codes"][str(code)] = s["codes"].get(str(code), 0) + 1
        status = r.get("status")
        if status == 200:
            s["ok200"] += 1
        if r.get("ok") and status == 200 and int(r.get("chars") or 0) > 0:
            s["ok"] += 1
        if str(code).lower() == "throttlingexception" or status == 429:
            s["throttle"] += 1
            s["n429"] += 1
        elif status == 400:
            s["err400"] += 1
        elif status == 403:
            s["err403"] += 1
        elif not r.get("ok"):
            s["other_err"] += 1
        s["chars_sum"] += int(r.get("chars") or 0)
        s["lat_sum"] += float(r.get("lat") or 0.0)
        tr = r.get("t_rel_ms")
        if tr is not None:
            s["t_min_ms"] = tr if s["t_min_ms"] is None else min(s["t_min_ms"], tr)
            s["t_max_ms"] = tr if s["t_max_ms"] is None else max(s["t_max_ms"], tr)
    for reg, s in st.items():
        # wall per region = max(t_rel+lat) - min(t_rel)
        span_s = 0.0
        if s["t_min_ms"] is not None and s["t_max_ms"] is not None:
            span_s = (s["t_max_ms"] - s["t_min_ms"]) / 1000.0 + max(s["lat_sum"] / max(1, s["n"]), 0.001)
        s["wall_s"] = round(span_s, 3)
        s["chars_s"] = round(s["chars_sum"] / span_s, 2) if span_s > 0 else 0.0
        s["rate429"] = round(s["n429"] / s["n"], 4) if s["n"] else 0.0
        s.pop("t_min_ms", None)
        s.pop("t_max_ms", None)
    return st


def interim_verdict(st, absents, rows_total):
    if not rows_total:
        return "PARTIAL", {"reason": "no rows"}
    total_ok = sum(s["ok"] for s in st.values())
    rates = {r: s["rate429"] for r, s in st.items()}
    delta = round((max(rates.values()) - min(rates.values())) * 100.0, 2) if rates else None
    n_active = len(st)
    gated = any((s["err403"] > 0 or "AccessDenied" in str(c)
                 or "Quarantine" in str(c)) for s in st.values()
                for c in s["codes"])
    facts = {"n_active": n_active, "total_ok": total_ok,
             "delta429pp": delta, "absent": absents}
    if gated:
        return "REGION8_GATED", facts
    full = (total_ok == LANES_PER_REGION * n_active)
    if n_active >= 6 and full and delta is not None and delta <= 10.0:
        return "REGION8_INDEPENDENT_%dX" % n_active, facts
    old_ok = all(st.get(r, {}).get("ok", 0) == LANES_PER_REGION for r in OLD4 if r in st)
    old_r = [st[r]["rate429"] for r in OLD4 if r in st]
    new_r = [st[r]["rate429"] for r in NEW4 if r in st]
    if old_ok and new_r and old_r and (min(new_r) - max(old_r)) > 0.15:
        return "REGION8_SHARED_4", facts
    if delta is not None and delta > 15.0:
        return "REGION8_SHARED", facts
    if absents:
        return "REGION8_N_REGIONS_%d" % n_active, facts
    return "PARTIAL", facts


def phase_preflight():
    obj, cands = read_roster()
    ensure_out()
    wjson("roster.json", {"tag": TAG, "intent": INTENT, "n": len(cands),
                          "roster": [{"acct": c.get("acct"),
                                      "acct_sha12": c.get("acct_sha12"),
                                      "ak_sha12": c.get("ak_sha12"),
                                      "sk_sha12": c.get("sk_sha12"),
                                      "pool_id": c.get("pool_id"),
                                      "group": c.get("group")} for c in cands],
                          "plan_obj": obj.get("plan")})
    plan = {"tag": TAG, "intent": INTENT, "t0": t0_epoch(),
            "t0_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0_epoch())),
            "deadline_off": DEADLINE_OFF, "fire_budget": FIRE_BUDGET,
            "cap": CAP, "regions": REGIONS, "lanes_per_region": LANES_PER_REGION,
            "barrier_lanes": None, "model": OPUS, "prompt": PROMPT,
            "max_tokens": MAXTOK, "quad_base_chars_s": QUAD_BASE_CHARS_S,
            "n": len(cands)}
    wjson("plan.json", plan)
    # no AWS call here; print only sha12 identifiers
    emit("PREFLIGHT %s intent=%d n=%d acct_sha12=%s pool_id=%s t0=%s cap=%d regions=%d lanes=%d" %
         (TAG, INTENT, len(cands), cands[0].get("acct_sha12"),
          cands[0].get("pool_id"), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0_epoch())),
          CAP, len(REGIONS), LANES_PER_REGION))
    wjson("markers/preflight.json", {"ok": True, "ts": now_s(), "n": len(cands),
                                     "cap": CAP})


def phase_wait():
    t0 = t0_epoch()
    left = t0 - WAIT_TO_OFFSET - time.time()
    sl = max(0.0, min(float(WAIT_SLEEP), left))
    ensure_out()
    started = now_s()
    if sl > 0:
        time.sleep(sl)
        wjson("markers/wait.json", {"ts": now_s(), "slept": round(sl, 1),
                                    "left_before": round(left, 1), "state": "slept"})
    else:
        wjson("markers/wait.json", {"ts": now_s(), "slept": 0, "state": "WAIT_PAST"})
    emit("WAIT %s -> %s slept=%.1f left_before=%.1f" %
         (TAG, started, sl, left))


def phase_fire():
    t0 = t0_epoch()
    start = time.time()
    FIRE_DEADLINE[0] = start + FIRE_BUDGET
    late = start > (t0 + DEADLINE_OFF)
    obj, cands = read_roster()
    cand = cands[0]
    ak, sk = cand["ak"], cand["sk"]
    ensure_out()
    run = {"tag": TAG, "intent": INTENT, "started": now_s(), "t0": t0,
           "late": late, "cap": CAP, "fire_budget": FIRE_BUDGET,
           "deadline": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                     time.gmtime(FIRE_DEADLINE[0])),
           "acct_sha12": cand.get("acct_sha12")}

    # S0
    s0 = sts_check(cand)
    wjsonl("fires_s0.jsonl", [s0])
    emit("S0 %s ok=%s match=%s" % (TAG, s0.get("ok"), s0.get("account_match")))
    if not s0.get("ok"):
        run["verdict"] = "BLOCKED"
        run["reason"] = "STS_FAIL"
        run["calls"] = CALLS["n"]
        wjson("FINAL.json", run)
        return
    if not s0.get("account_match"):
        run["verdict"] = "BLOCKED"
        run["reason"] = "ACCOUNT_MISMATCH"
        run["calls"] = CALLS["n"]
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
            row.update({"arn": prof.get("arn"), "id": prof.get("id"),
                        "name": prof.get("name"), "status": prof.get("status")})
            active[reg] = prof.get("arn") or prof.get("id")
        else:
            absents.append(reg)
        s1_rows.append(row)
        emit("S1 %s region=%s n=%d pick=%s err=%s" %
             (TAG, reg, len(rows), note, bool(err)))
    wjsonl("fires_s1.jsonl", s1_rows)
    run["n_active"] = len(active)
    run["profile_absent"] = absents
    if not active:
        run["verdict"] = "BLOCKED"
        run["reason"] = "NO_PROFILE_ANY_REGION"
        run["calls"] = CALLS["n"]
        wjson("FINAL.json", run)
        return

    # S2 barrier: active regions x 15 lanes
    specs = []
    for reg in REGIONS:
        if reg not in active:
            continue
        for _ in range(LANES_PER_REGION):
            specs.append((reg, active[reg], "arn"))
    emit("S2 %s barrier=%d regions=%d" % (TAG, len(specs), len(active)))
    rows, spread = barrier_fire(specs, ak, sk, MAXTOK)
    wjsonl("fires_s2.jsonl", rows)

    # S3 stats + verdict
    st = region_stats(rows)
    verdict, vfacts = interim_verdict(st, absents, rows)
    total_chars = sum(s["chars_sum"] for s in st.values())
    total_ok = sum(s["ok"] for s in st.values())
    walls = [s["wall_s"] for s in st.values() if s.get("wall_s")]
    wall = max(walls) if walls else 0.0
    chars_s = round(total_chars / wall, 2) if wall > 0 else 0.0
    run.update({"stage": "S3", "verdict": verdict, "verdict_facts": vfacts,
                "stats": st, "total_chars": total_chars, "total_ok": total_ok,
                "wall_s": wall, "chars_s": chars_s,
                "x_vs_quad": round(chars_s / QUAD_BASE_CHARS_S, 2) if QUAD_BASE_CHARS_S else None,
                "barrier_spread_ms": spread, "calls": CALLS["n"],
                "cap_hit": CALLS["cap_hit"], "finished": now_s()})
    wjson("FINAL.json", run)
    emit("S3 %s verdict=%s ok=%d/%d chars=%d chars_s=%.1f x_quad=%s spread=%sms delta429=%s" %
         (TAG, verdict, total_ok, len(rows), total_chars, chars_s,
          run.get("x_vs_quad"), spread, vfacts.get("delta429pp")))


def phase_sum():
    ensure_out()
    p = os.path.join(OUT, "FINAL.json")
    if not os.path.exists(p):
        emit("SUM %s NO_FINAL (fire did not complete)" % TAG)
        wjson("markers/sum.json", {"ok": False, "why": "no_final", "ts": now_s()})
        return
    d = json.load(open(p))
    emit("SUM %s intent=%d verdict=%s n_active=%s ok=%s/%s chars=%s chars_s=%s x_quad=%s calls=%s cap_hit=%s" %
         (TAG, INTENT, d.get("verdict"), d.get("n_active"), d.get("total_ok"),
          sum(s["n"] for s in (d.get("stats") or {}).values()),
          d.get("total_chars"), d.get("chars_s"), d.get("x_vs_quad"),
          d.get("calls"), d.get("cap_hit")))
    for reg, s in sorted((d.get("stats") or {}).items()):
        emit("SUM_REGION %s n=%d ok=%d n429=%d rate429=%.2f chars=%d chars_s=%.1f codes=%s" %
             (reg, s["n"], s["ok"], s["n429"], s["rate429"] * 100, s["chars_sum"],
              s["chars_s"], s["codes"]))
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
            emit("usage: runner_region8_744038.py PREFLIGHT|WAIT|FIRE|SUM")
            sys.exit(2)
    except Exception:
        emit("PHASE_ERROR %s %s\n%s" % (phase, TAG, traceback.format_exc()[-1500:]))
        ensure_out()
        wjson("markers/error_%s.json" % (phase.lower() or "unknown"),
              {"phase": phase, "ts": now_s(), "tb": traceback.format_exc()[-1200:]})
        sys.exit(1)


if __name__ == "__main__":
    main()
