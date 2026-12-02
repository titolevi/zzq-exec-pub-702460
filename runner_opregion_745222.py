#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPREGION-1 runner (intent 745222).

OP (bedrock-agent-runtime OptimizePrompt) plane x cross-region multiplier.
Question: is the OP plane region-bucketed like IM (REGION8 8x independent)?
Runs ONLY inside the GitHub Actions runner. No plaintext creds in logs.

Phases: PREFLIGHT | WAIT | FIRE | SUM | DRYRUN
FIRE:
  S0 STS get_caller_identity (account check)
  S1 per-region form ladder (8 regions, parallel): bare modelId ->
     global.<model> -> <regional-prefix>.<model> -> ListInferenceProfiles ARN.
     Records per-region available form + verbatim error. Early-stop a region
     only when the denial is region-level allowlist (history: allowlist is
     checked before model-id, i692675).
  S2 barrier(n_active*10 lanes) XL prompt rounds inside S2 window 240s,
     per region 200/429/chars; CAP bound.
  S3 aggregate per-region chars/s, cross-region delta-429, aggregate chars/s
     and daily Sigma.
Interim verdict classes:
  OPREGION_INDEPENDENT_<n>X | OPREGION_SHARED | OPREGION_GATED | BLOCKED | PARTIAL
"""
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

INTENT = 745222
TAG = "OPREGION"
SYNC_T0 = int(os.environ.get("SYNC_T0") or 0)
CAP = int(os.environ.get("AWS_FIRE_CAP") or 180)
WALL_S = float(os.environ.get("FIRE_BUDGET_S") or 480)
S2_WINDOW = float(os.environ.get("S2_WINDOW_S") or 240)
OUT_DIR = os.environ.get("OUT_DIR", "out_opregion")
SHARD_TAG = os.environ.get("SHARD_TAG", "opregion-745222")
EXPECTED_ACCT = "227859502605"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_OPUS = "anthropic.claude-opus-5-5"
LANES = 10
REGIONS = ["us-east-1", "us-east-2", "us-west-2", "ca-central-1",
           "eu-west-1", "eu-west-2", "eu-central-1", "eu-north-1"]
REG_PREFIX = {"us-east-1": "us", "us-east-2": "us", "us-west-2": "us",
              "ca-central-1": "ca", "eu-west-1": "eu", "eu-west-2": "eu",
              "eu-central-1": "eu", "eu-north-1": "eu"}
SHORT_PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = ("Optimize the following prompt for a careful assistant. User wants a "
             "production-grade answer with a short summary first, then a numbered "
             "explanation of each step, then a final one-line result. Question: "
             "What is 17*23? Keep the answer under 120 words.")

_fire_lock = threading.Lock()
_fire_no = 0


def now():
    return time.time()


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else now()))


def sha12(s):
    import hashlib
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def take_fire():
    global _fire_no
    with _fire_lock:
        if _fire_no >= CAP:
            return False
        _fire_no += 1
        return True


def fire_used():
    with _fire_lock:
        return _fire_no


def emit(fname, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, fname), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def load_sealed():
    raw = os.environ.get("OPREGION_KEYS") or ""
    if not raw:
        raise RuntimeError("OPREGION_KEYS secret missing")
    d = json.loads(raw)
    cands = d.get("cands") or []
    if len(cands) != 1:
        raise RuntimeError("sealed cands count != 1: %d" % len(cands))
    c = cands[0]
    ak, sk = c.get("ak", ""), c.get("sk", "")
    if len(ak) != 20 or len(sk) != 40:
        raise RuntimeError("bad ak/sk shape")
    if c.get("acct") != EXPECTED_ACCT:
        raise RuntimeError("acct mismatch in sealed payload")
    if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
        raise RuntimeError("sha12 mismatch in sealed payload")
    return d, c


# ---------------- AWS helpers ----------------
def client_ar(region, ak, sk, read_to=90):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime",
        aws_access_key_id=ak, aws_secret_access_key=sk,
        region_name=region,
        config=Config(connect_timeout=10, read_timeout=read_to, retries={"max_attempts": 0}),
    )


def client_ctl(region, ak, sk, read_to=30):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock",
        aws_access_key_id=ak, aws_secret_access_key=sk,
        region_name=region,
        config=Config(connect_timeout=10, read_timeout=read_to, retries={"max_attempts": 0}),
    )


def err4(e):
    try:
        r = getattr(e, "response", None) or {}
        code = (r.get("Error") or {}).get("Code") or type(e).__name__
        msg = (r.get("Error") or {}).get("Message") or str(e)
        http = (r.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId") or ""
        return int(http or 0), str(code)[:80], str(msg)[:400], str(reqid)
    except Exception:
        return 0, type(e).__name__, str(e)[:400], ""


def parse_op_stream(resp):
    """OptimizePrompt response: optimizedPrompt = [ {optimizedPromptEvent:
    {optimizedPrompt: {textPrompt: {text: ...}}}} ] (see fact#742985 corpus)."""
    texts = []
    for ev in resp.get("optimizedPrompt", []) or []:
        try:
            t = ev["optimizedPromptEvent"]["optimizedPrompt"]["textPrompt"]["text"]
            texts.append(t)
        except Exception:
            continue
    return "".join(texts)


def sts_check(cand):
    row = {"stage": "S0", "action": "sts:GetCallerIdentity", "ts": iso()}
    try:
        from botocore.config import Config
        import boto3
        c = boto3.client("sts", aws_access_key_id=cand["ak"], aws_secret_access_key=cand["sk"],
                         region_name="us-east-1",
                         config=Config(connect_timeout=10, read_timeout=20, retries={"max_attempts": 0}))
        resp = c.get_caller_identity()
        acct = str(resp.get("Account") or "")
        row.update({"status": 200, "acct_sha12": sha12(acct),
                    "account_match": acct == EXPECTED_ACCT, "reqid": resp.get("ResponseMetadata", {}).get("RequestId", "")})
    except Exception as e:
        http, code, msg, reqid = err4(e)
        row.update({"status": http, "code": code, "err": msg, "reqid": reqid, "account_match": False})
    return row


def op_call(cli, model, text):
    t0 = now()
    resp = cli.optimize_prompt(
        input={"textPrompt": {"text": text}},
        targetModelId=model,
    )
    lat = now() - t0
    out = parse_op_stream(resp)
    reqid = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
    return out, reqid, lat


def list_profiles(region, cand):
    """1 call: list system inference profiles, pick fable-5-2 ACTIVE. -> (row, pick)"""
    row = {"stage": "S1", "region": region, "form": "list_profiles", "ts": iso()}
    if not take_fire():
        row.update({"status": None, "err": "CAP"})
        return row, None
    try:
        ctl = client_ctl(region, cand["ak"], cand["sk"], read_to=30)
        resp = ctl.list_inference_profiles(maxResults=100)
        infs = resp.get("inferenceProfileSummaries") or []
        pick = None
        for p in infs:
            pid = str(p.get("inferenceProfileId") or "")
            if "fable-5-2" in pid and str(p.get("status") or "") == "ACTIVE":
                pick = {"arn": p.get("inferenceProfileArn"), "id": pid}
                break
        row.update({"status": 200, "n_profiles": len(infs), "pick": (pick or {}).get("id", ""),
                    "reqid": resp.get("ResponseMetadata", {}).get("RequestId", "")})
        return row, pick
    except Exception as e:
        http, code, msg, reqid = err4(e)
        row.update({"status": http, "code": code, "err": msg, "reqid": reqid})
        return row, None


# ---------------- S1 ----------------
def s1_region(cand, region):
    """Per-region form ladder. Returns (region, rows, chosen|None)."""
    rows = []
    chosen = None
    pref = REG_PREFIX[region]
    ladder = [("bare", MODEL_FABLE),
              ("global", "global." + MODEL_FABLE),
              ("prefix", pref + "." + MODEL_FABLE),
              ("arn", None)]
    stop = None
    for form, mid in ladder:
        if stop is not None:
            rows.append({"stage": "S1", "region": region, "form": form, "ts": iso(),
                         "status": None, "err": "SKIP_" + stop})
            continue
        if form == "arn":
            prow, pick = list_profiles(region, cand)
            rows.append(prow)
            if not pick:
                rows.append({"stage": "S1", "region": region, "form": "arn", "ts": iso(),
                             "status": None, "err": "NO_PROFILE"})
                continue
            mid = pick["arn"]
        if not take_fire():
            rows.append({"stage": "S1", "region": region, "form": form, "ts": iso(),
                         "status": None, "err": "CAP"})
            continue
        row = {"stage": "S1", "region": region, "form": form, "model": mid, "ts": iso()}
        try:
            cli = client_ar(region, cand["ak"], cand["sk"], read_to=90)
            out, reqid, lat = op_call(cli, mid, SHORT_PROMPT)
            row.update({"status": 200, "chars": len(out), "reqid": reqid, "lat": round(lat, 2)})
            if chosen is None and len(out) > 0:
                chosen = {"form": form, "model": mid}
        except Exception as e:
            http, code, msg, reqid = err4(e)
            row.update({"status": http, "code": code, "err": msg, "reqid": reqid})
            low = msg.lower()
            if form == "bare" and ("allowlist" in low or "not on allowlist" in low):
                stop = "ALLOWLIST"
        rows.append(row)
    return region, rows, chosen


# ---------------- S2 ----------------
def barrier_round(specs, cand, region_models, deadline):
    """One simultaneous round; specs = [(region, lane_idx)]."""
    n = len(specs)
    bar = threading.Barrier(n)
    rows = [None] * n
    t_ref = [now()]

    def lane(i):
        region, lane_idx = specs[i]
        model = region_models[region]["model"]
        form = region_models[region]["form"]
        row = {"stage": "S2", "region": region, "lane": lane_idx, "form": form,
               "model": model, "prompt_form": "XL"}
        try:
            cli = client_ar(region, cand["ak"], cand["sk"], read_to=120)
        except Exception as e:
            http, code, msg, reqid = err4(e)
            row.update({"status": http, "code": code, "err": "CLIENT_" + msg, "reqid": reqid})
            rows[i] = row
            try:
                bar.wait(timeout=60)
            except Exception:
                pass
            return
        try:
            bar.wait(timeout=60)
        except Exception:
            row.update({"status": None, "err": "BARRIER_BROKEN"})
            rows[i] = row
            return
        if now() > deadline:
            row.update({"status": None, "err": "DEADLINE"})
            rows[i] = row
            return
        if not take_fire():
            row.update({"status": None, "err": "CAP"})
            rows[i] = row
            return
        t0 = now()
        row["t_rel_ms"] = round((t0 - t_ref[0]) * 1000, 1)
        try:
            out, reqid, lat = op_call(cli, model, XL_PROMPT)
            row.update({"status": 200, "chars": len(out), "reqid": reqid, "lat": round(lat, 2)})
        except Exception as e:
            http, code, msg, reqid = err4(e)
            row.update({"status": http, "code": code, "err": msg,
                        "reqid": reqid, "lat": round(now() - t0, 2)})
        rows[i] = row

    threads = [threading.Thread(target=lane, args=(i,), daemon=True) for i in range(n)]
    for t in threads:
        t.start()
    join_deadline = deadline + 40
    for t in threads:
        t.join(max(1.0, join_deadline - now()))
    for i in range(n):
        if rows[i] is None:
            rows[i] = {"stage": "S2", "region": specs[i][0], "lane": specs[i][1],
                       "status": None, "err": "THREAD_TIMEOUT"}
    rel = [r["t_rel_ms"] for r in rows if isinstance(r.get("t_rel_ms"), (int, float))]
    spread = round(max(rel) - min(rel), 1) if rel else None
    for r in rows:
        r["spread_ms"] = spread
    return rows, spread


# ---------------- judging ----------------
def region_stats(rows):
    st = {}
    for r in rows:
        reg = r.get("region")
        if not reg:
            continue
        if reg not in st:
            st[reg] = {"n": 0, "ok": 0, "n429": 0, "other": 0, "chars": 0,
                       "lat": [], "codes": {}, "t_min": None, "t_max": 0.0, "reqids_sample": []}
        s = st[reg]
        if r.get("status") is None:
            s["other"] += 1
            continue
        s["n"] += 1
        code = str(r.get("code") or "")
        s["codes"][code] = s["codes"].get(code, 0) + 1
        if r.get("status") == 200:
            s["ok"] += 1
            s["chars"] += int(r.get("chars") or 0)
            if len(s["reqids_sample"]) < 3 and r.get("reqid"):
                s["reqids_sample"].append(r["reqid"])
        elif r.get("status") == 429:
            s["n429"] += 1
        else:
            s["other"] += 1
        if isinstance(r.get("lat"), (int, float)):
            s["lat"].append(r["lat"])
        if isinstance(r.get("t_rel_ms"), (int, float)):
            if s["t_min"] is None or r["t_rel_ms"] < s["t_min"]:
                s["t_min"] = r["t_rel_ms"]
            if r["t_rel_ms"] > s["t_max"]:
                s["t_max"] = r["t_rel_ms"]
    for reg, s in st.items():
        s["rate429"] = round(s["n429"] / s["n"], 4) if s["n"] else None
        s["chars_s"] = (round(s["chars"] / max(0.001, (s["t_max"] - (s["t_min"] or 0)) / 1000.0), 2)
                        if s["n"] and s["t_max"] else None)
        s["lat_avg"] = round(sum(s["lat"]) / len(s["lat"]), 2) if s["lat"] else None
        s.pop("lat", None)
    return st


def judge_from_rows(s0, s1, s2):
    """Interim authoritative judge on collected rows -> (verdict, detail)."""
    st = region_stats([r for r in s2 if r.get("stage") == "S2"])
    active_regions = sorted(st.keys())
    n_active = len(active_regions)
    detail = {"n_s1": len(s1), "n_s2": len(s2), "n_active": n_active,
              "regions_active": active_regions}
    # BLOCKED: STS failed or zero S1 calls actually executed
    if not s0 or s0.get("status") != 200 or not s0.get("account_match"):
        return "BLOCKED", dict(detail, why="sts")
    executed_s1 = [r for r in s1 if r.get("status") is not None]
    if not executed_s1:
        return "BLOCKED", dict(detail, why="no_s1_calls")
    # S1 per-region success
    s1_ok = sorted({r["region"] for r in s1 if r.get("status") == 200 and "region" in r})
    detail["s1_ok_regions"] = s1_ok
    detail["n_s1_ok_regions"] = len(s1_ok)
    # GATED: no region had any 200 and dominant deny codes present
    if not s1_ok:
        deny = 0
        for r in s1:
            code = str(r.get("code") or "")
            msg = str(r.get("err") or "").lower()
            if r.get("status") in (401, 403) or "accessdened" in code.lower() or "accessdenied" in code.lower() \
                    or "allowlist" in msg or "not allowed" in msg or "quarantine" in msg or "operation not allowed" in msg:
                deny += 1
        if deny >= max(2, len(executed_s1) // 2):
            return "OPREGION_GATED", dict(detail, deny_rows=deny)
        return "PARTIAL", dict(detail, why="no_200_no_deny_pattern")
    if n_active < 2:
        return "PARTIAL", dict(detail, why="active_lt2")
    rates = [st[r]["rate429"] for r in active_regions]
    delta_pp = round((max(rates) - min(rates)) * 100.0, 1)
    total_ok = sum(st[r]["ok"] for r in active_regions)
    total_n = sum(st[r]["n"] for r in active_regions)
    total_chars = sum(st[r]["chars"] for r in active_regions)
    try:
        t_lo = min(st[r]["t_min"] for r in active_regions if st[r]["t_min"] is not None)
        t_hi = max(st[r]["t_max"] for r in active_regions)
        wall_ms = max(1.0, t_hi - t_lo)
    except Exception:
        wall_ms = 1.0
    agg_chars_s = round(total_chars / (wall_ms / 1000.0), 2)
    detail.update({"delta429_pp": delta_pp, "total_ok": total_ok, "total_n": total_n,
                   "total_chars": total_chars, "agg_chars_s": agg_chars_s,
                   "daily_sigma": int(agg_chars_s * 86400),
                   "per_region": {r: {k: st[r][k] for k in ("n", "ok", "n429", "chars", "chars_s", "rate429")} for r in active_regions}})
    if total_ok == total_n and total_n >= 2 and delta_pp <= 10.0:
        return "OPREGION_INDEPENDENT_%dX" % n_active, detail
    if delta_pp > 15.0:
        return "OPREGION_SHARED", detail
    return "PARTIAL", detail


def write_final(verdict, detail, s0=None, s1=None, s2=None):
    fin = {"tag": TAG, "intent": INTENT, "verdict": verdict, "detail": detail,
           "ts": iso(), "cap": CAP, "fire_used": fire_used(),
           "sync_t0": SYNC_T0, "regions": REGIONS, "lanes_per_region": LANES}
    with open(os.path.join(OUT_DIR, "JUDGE.json"), "w") as f:
        json.dump(fin, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(fin, f, ensure_ascii=False, indent=1)
    print("FINAL verdict=%s detail=%s" % (verdict, json.dumps(detail, ensure_ascii=False)[:1200]))
    return fin


# ---------------- phases ----------------
def phase_preflight():
    os.makedirs(OUT_DIR, exist_ok=True)
    d, c = load_sealed()
    plan = {"tag": TAG, "intent": INTENT, "ts": iso(), "sync_t0": SYNC_T0,
            "t0_iso": iso(SYNC_T0) if SYNC_T0 else None, "cap": CAP, "wall_s": WALL_S,
            "s2_window_s": S2_WINDOW, "regions": REGIONS, "lanes_per_region": LANES,
            "model_fable": MODEL_FABLE, "form_ladder": ["bare", "global", "prefix", "arn"],
            "acct_sha12": c["acct_sha12"], "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"],
            "shard_tag": SHARD_TAG}
    if SYNC_T0:
        plan["t0_epoch"] = SYNC_T0
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump(plan, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT_DIR, "roster.json"), "w") as f:
        json.dump({"n": 1, "cands": [{"acct": c["acct"], "acct_sha12": c["acct_sha12"],
                                      "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"],
                                      "group": c.get("group", "GOLD_IM")}]}, f, indent=1)
    print("PREFLIGHT ok t0=%s (epoch %s) cap=%d wall=%.0f s2_window=%.0f regions=%d lanes=%d" %
          (iso(SYNC_T0) if SYNC_T0 else None, SYNC_T0, CAP, WALL_S, S2_WINDOW, len(REGIONS), LANES))


def phase_wait():
    if not SYNC_T0:
        print("WAIT no SYNC_T0")
        return
    left = SYNC_T0 - now()
    slp = max(0.0, min(535.0, left))
    print("WAIT left=%.0fs sleep=%.0fs -> T0 %s" % (left, slp, iso(SYNC_T0)))
    if slp > 0:
        time.sleep(slp)


def phase_fire():
    os.makedirs(OUT_DIR, exist_ok=True)
    d, cand = load_sealed()
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump({"tag": TAG, "intent": INTENT, "ts": iso(), "sync_t0": SYNC_T0,
                   "t0_iso": iso(SYNC_T0) if SYNC_T0 else None, "cap": CAP,
                   "wall_s": WALL_S, "s2_window_s": S2_WINDOW, "regions": REGIONS,
                   "lanes_per_region": LANES, "acct_sha12": cand["acct_sha12"],
                   "ak_sha12": cand["ak_sha12"], "sk_sha12": cand["sk_sha12"],
                   "shard_tag": SHARD_TAG}, f, ensure_ascii=False, indent=1)
    fire_start = now()
    deadline = fire_start + WALL_S
    # S0
    s0 = sts_check(cand)
    emit("fires_s0.jsonl", s0)
    print("S0 status=%s account_match=%s" % (s0.get("status"), s0.get("account_match")))
    if s0.get("status") != 200 or not s0.get("account_match"):
        write_final("BLOCKED", {"why": "sts", "s0_status": s0.get("status")})
        return
    # S1 ladder, regions in parallel
    s1_rows = []
    region_pick = {}
    with ThreadPoolExecutor(max_workers=len(REGIONS)) as ex:
        futs = [ex.submit(s1_region, cand, r) for r in REGIONS]
        for fu in as_completed(futs):
            try:
                region, rows, ch = fu.result()
            except Exception as e:
                print("S1 worker crashed: %s" % type(e).__name__)
                continue
            s1_rows.extend(rows)
            if ch:
                region_pick[region] = ch
    s1_rows.sort(key=lambda r: (REGIONS.index(r["region"]) if r.get("region") in REGIONS else 99,
                                str(r.get("form"))))
    for r in s1_rows:
        emit("fires_s1.jsonl", r)
    print("S1 rows=%d ok_regions=%d used=%d" %
          (len(s1_rows), len(region_pick), fire_used()))
    # S2 barrier rounds
    s2_rows = []
    spreads = []
    active = [r for r in REGIONS if r in region_pick]
    if active:
        specs = [(reg, i) for reg in active for i in range(LANES)]
        s2t = now()
        rounds = 0
        while True:
            if rounds > 0 and now() - s2t >= S2_WINDOW:
                break
            if now() - s2t >= S2_WINDOW:
                break
            if fire_used() + len(specs) > CAP - 2:
                break
            rows, spread = barrier_round(specs, cand, region_pick, s2t + S2_WINDOW)
            for r in rows:
                r["round"] = rounds
                emit("fires_s2.jsonl", r)
            s2_rows.extend(rows)
            spreads.append(spread)
            rounds += 1
            print("S2 round=%d n=%d ok=%d used=%d spread_ms=%s" %
                  (rounds - 1, len(rows), sum(1 for r in rows if r.get("status") == 200),
                   fire_used(), spread))
        if rounds == 0:
            print("S2 skipped (cap exhausted before first round)")
    # S3 judge
    s1_all = [json.loads(l) for l in open(os.path.join(OUT_DIR, "fires_s1.jsonl"))] if os.path.exists(os.path.join(OUT_DIR, "fires_s1.jsonl")) else s1_rows
    verdict, detail = judge_from_rows(s0, s1_all, s2_rows)
    detail["spreads_ms"] = spreads
    detail["fire_start"] = iso(fire_start)
    detail["fire_end"] = iso()
    detail["fire_used"] = fire_used()
    write_final(verdict, detail)


def phase_sum():
    os.makedirs(OUT_DIR, exist_ok=True)
    def load(fn):
        p = os.path.join(OUT_DIR, fn)
        if not os.path.exists(p):
            return []
        out = []
        for line in open(p):
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
        return out
    s0 = (load("fires_s0.jsonl") or [{}])[0]
    s1 = load("fires_s1.jsonl")
    s2 = load("fires_s2.jsonl")
    verdict, detail = judge_from_rows(s0, s1, s2)
    detail["fire_used"] = fire_used()
    detail["n_rows_s2"] = len(s2)
    write_final(verdict, detail, s0, s1, s2)
    summary = {"tag": TAG, "intent": INTENT, "verdict": verdict, "detail": detail,
               "ts": iso(), "shard_tag": SHARD_TAG}
    with open(os.path.join(OUT_DIR, "summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print("SUM verdict=%s" % verdict)


def phase_dryrun():
    """Offline judge self-test: synthetic row sets for all five classes."""
    s0ok = {"stage": "S0", "status": 200, "account_match": True}
    def mk_s1(regions, code=None, status=200):
        out = []
        for r in regions:
            if status == 200:
                out.append({"stage": "S1", "region": r, "form": "bare", "status": 200, "chars": 2100})
            else:
                out.append({"stage": "S1", "region": r, "form": "bare", "status": status,
                            "code": code, "err": "denied " + (code or "")})
        return out
    def mk_s2(regions, per_reg_429=0):
        out = []
        for j, r in enumerate(regions):
            for i in range(LANES):
                st = 429 if i < per_reg_429 else 200
                out.append({"stage": "S2", "region": r, "lane": i, "status": st,
                            "chars": 2000 if st == 200 else 0, "lat": 12.0,
                            "t_rel_ms": 5.0 * i, "reqid": "dry"})
        return out
    cases = []
    regions6 = REGIONS[:6]
    v, _ = judge_from_rows(s0ok, mk_s1(regions6), mk_s2(regions6))
    cases.append(("INDEP", v, "OPREGION_INDEPENDENT_6X"))
    v, _ = judge_from_rows(s0ok, mk_s1(regions6), mk_s2(regions6))
    # SHARED: region 0 gets 5x429 (50pp) while others 0
    shared_rows = []
    for j, r in enumerate(regions6):
        for i in range(LANES):
            st = 429 if (j == 0 and i < 5) else 200
            shared_rows.append({"stage": "S2", "region": r, "lane": i, "status": st,
                                "chars": 2000 if st == 200 else 0, "lat": 12.0,
                                "t_rel_ms": 5.0 * i, "reqid": "dry"})
    v, _ = judge_from_rows(s0ok, mk_s1(regions6), shared_rows)
    cases.append(("SHARED", v, "OPREGION_SHARED"))
    v, _ = judge_from_rows(s0ok, mk_s1(REGIONS, status=403, code="AccessDeniedException"), [])
    cases.append(("GATED", v, "OPREGION_GATED"))
    v, _ = judge_from_rows({"stage": "S0", "status": 403, "account_match": False}, [], [])
    cases.append(("BLOCKED", v, "BLOCKED"))
    v, _ = judge_from_rows(s0ok, mk_s1(REGIONS[:3]), mk_s2(REGIONS[:3], per_reg_429=0))
    # force partial: 3 regions all-ok but with an injected non-200/429 row in one region
    part_rows = mk_s2(REGIONS[:3])
    part_rows[0]["status"] = 400
    part_rows[0]["chars"] = 0
    part_rows[0]["code"] = "ValidationException"
    v, _ = judge_from_rows(s0ok, mk_s1(REGIONS[:3]), part_rows)
    cases.append(("PARTIAL", v, "PARTIAL"))
    ok = True
    for name, got, want in cases:
        good = got == want
        ok = ok and good
        print("DRYRUN %-8s got=%-28s want=%-28s %s" % (name, got, want, "OK" if good else "FAIL"))
    if not ok:
        sys.exit(2)
    print("DRYRUN all 5 classes OK")


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if phase == "PREFLIGHT":
        phase_preflight()
    elif phase == "WAIT":
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    elif phase == "DRYRUN":
        phase_dryrun()
    else:
        raise SystemExit("unknown phase " + phase)


if __name__ == "__main__":
    main()
