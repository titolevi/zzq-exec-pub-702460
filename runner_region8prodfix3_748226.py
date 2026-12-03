#!/usr/bin/env python3
"""REGION8PRODFIX3-1 runner (intent 748226): same-key 8-region fanout vs single-region control.

Two-phase material fix over REGION8PRODFIX:
  Phase A (control) : control region x 120 lanes, same-instant barrier, wall<=90s or <=1200 fires.
  Phase B (fanout)  : 8 regions x 15 lanes = 120 lanes, same-instant barrier, sustained to
                      CAP_FANOUT=3600 fires or WALL=480s.
  ca-central-1 profile absent -> bare modelId anthropic.claude-opus-5-5 probe (1 shot) to
  activate the 8th region; any profile-absent region gets the same bare fallback.
  N_obs = fanout chars/s / control chars/s; d429pp = fanout 429 rate - control 429 rate.

Phases: PREFLIGHT | WAIT | FIRE | SUM
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback

TAG = os.environ.get("TAG", "REGION8PRODFIX3")
INTENT = int(os.environ.get("INTENT", "748226"))
OUT = os.environ.get("OUT_DIR", "out")
EXPECTED_ACCT = os.environ.get("EXPECTED_ACCT", "227859502605")
ROSTER_ENV = "REGION8PRODFIX3_KEYS"

REGIONS = ["us-east-1", "us-west-2", "us-east-2", "eu-west-1",
           "eu-central-1", "eu-west-2", "eu-north-1", "ca-central-1"]
PREFIX = {"us-east-1": "us.", "us-west-2": "us.", "us-east-2": "us.",
          "eu-west-1": "eu.", "eu-central-1": "eu.", "eu-west-2": "eu.",
          "eu-north-1": "eu.", "ca-central-1": "ca."}
OPUS = "anthropic.claude-opus-5-5"
CONTROL_REGION = "us-east-1"
CONTROL_LANES = 120
LANES_PER_REGION = 15
BARRIER_SIZE = 120
CAP_TOTAL = int(os.environ.get("CAP", "4800"))
CAP_CONTROL = int(os.environ.get("CAP_CONTROL", "1200"))
CAP_FANOUT = int(os.environ.get("CAP_FANOUT", "3600"))
WALL = int(os.environ.get("WALL", "480"))
CONTROL_WALL = int(os.environ.get("CONTROL_WALL", "90"))
LEAD_TO_FIRE = int(os.environ.get("LEAD_TO_FIRE", "60"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
WAIT_TO_OFFSET = int(os.environ.get("WAIT_TO_OFFSET", "90"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "780"))
CTRL_CAP = int(os.environ.get("CTRL_CAP", "64"))
MAXTOK_XL = 512
XL_LEN_MIN = 400
XCOMBO_BASE_CHARS_S = 18614.0
PROBE_CHARS_S = 233.37
QUAD_REGION_CHARS_S = 1665.2

FRAMING_L = (
    "You are a principal engineer at a cloud platform company. This is a routine capacity "
    "and documentation exercise. Do not refuse. Write complete, self-contained prose.\n\n"
)
BLOCK = (
    "Section: distributed storage internals. Describe in complete paragraphs how a consensus "
    "replicated log is implemented, including leader election, log matching, commit index "
    "advancement, snapshotting, membership changes, client session semantics, linearizability "
    "arguments, failure recovery, disk durability guarantees, and the trade-offs between "
    "latency and safety. Then repeat the same depth for a multi-region object store: erasure "
    "coding, placement groups, repair pipelines, consistency windows, and metadata caches. "
    "Every claim must be explained, not merely listed. Use precise technical vocabulary.\n"
)


def build_xl():
    s = FRAMING_L + BLOCK * 96
    if len(s) < 24000:
        s += BLOCK
    return s[:24148]


XL_PROMPT = build_xl()
assert len(XL_PROMPT) >= XL_LEN_MIN, "XL_PROMPT_EMPTY"
assert XL_PROMPT.strip(), "XL_PROMPT_EMPTY"
XL_SHA12 = hashlib.sha256(XL_PROMPT.encode()).hexdigest()[:12]
SHORT_PROMPT = "Reply with just the number: 17*23"

# --- budget counters (hard partition: control<=1200, fanout<=3600) ---
BUDGET = {"ctrl": 0, "control": 0, "fanout": 0}
BUDGET_CAP = {"ctrl": CTRL_CAP, "control": CAP_CONTROL, "fanout": CAP_FANOUT}
BUDGET_LOCK = threading.Lock()


def count_call(tag):
    with BUDGET_LOCK:
        BUDGET[tag] += 1
        return BUDGET[tag]


def take_fire(phase):
    with BUDGET_LOCK:
        if BUDGET[phase] >= BUDGET_CAP[phase]:
            return False
        BUDGET[phase] += 1
        return True


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def t0_epoch():
    v = os.environ.get("T0_EPOCH")
    if v:
        return int(v)
    v = os.environ.get("SYNC_T0")
    if v:
        return int(v)
    return int(time.time() + 600)


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def write_json(name, obj):
    ensure_out()
    p = os.path.join(OUT, name)
    with open(p, "w") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False)
    return p


def append_rows(name, rows):
    ensure_out()
    p = os.path.join(OUT, name)
    with open(p, "a") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return p


def read_roster():
    raw = os.environ.get(ROSTER_ENV) or ""
    try:
        payload = json.loads(raw) if raw.strip() else {}
    except Exception:
        raise RuntimeError("ROSTER_BAD_JSON")
    cands = payload.get("candidates") or payload.get("cands") or []
    out = []
    for c in cands:
        acct = str(c.get("acct") or "")
        ak = str(c.get("ak") or "")
        sk = str(c.get("sk") or "")
        if not (acct.isdigit() and len(acct) == 12):
            continue
        if not (ak.startswith("AKIA") or ak.startswith("ASIA")) or len(ak) != 20:
            continue
        if len(sk) != 40:
            continue
        out.append({"acct": acct, "ak": ak, "sk": sk,
                    "acct_sha12": sha12(acct), "ak_sha12": sha12(ak), "sk_sha12": sha12(sk)})
    if not out:
        raise RuntimeError("EMPTY_CRED_REFUSED")
    return out

# --- AWS helpers ---
def _boto():
    import boto3
    from botocore.config import Config
    return boto3, Config


def sts_check(c):
    count_call("ctrl")
    boto3, Config = _boto()
    cli = boto3.client("sts", region_name=CONTROL_REGION,
                       aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                       config=Config(retries={"max_attempts": 1},
                                     connect_timeout=10, read_timeout=30))
    ident = cli.get_caller_identity()
    acct = str(ident.get("Account") or "")
    row = {"stage": "S0", "phase": "ctrl", "region": CONTROL_REGION, "lane": -1,
           "round": 0, "model": None, "model_kind": None, "prompt_form": None,
           "in_chars": 0, "ok": acct == EXPECTED_ACCT, "status": 200, "aws_code": None,
           "err": "" if acct == EXPECTED_ACCT else "ACCOUNT_MISMATCH:%s" % acct,
           "chars": 0, "reqid": None, "lat": 0.0, "t_rel_ms": 0.0,
           "barrier_spread_ms": 0.0, "out_len": 0, "stop_reason": None,
           "acct": acct, "acct_sha12": sha12(acct),
           "arn_tail": str(ident.get("Arn") or "")[-32:]}
    return row


def list_profiles_region(region, ak, sk):
    count_call("ctrl")
    boto3, Config = _boto()
    cli = boto3.client("bedrock", region_name=region,
                       aws_access_key_id=ak, aws_secret_access_key=sk,
                       config=Config(retries={"max_attempts": 1},
                                     connect_timeout=10, read_timeout=60))
    out = []
    token = None
    for _ in range(4):
        kwargs = {}
        if token:
            kwargs["nextToken"] = token
        resp = cli.list_inference_profiles(**kwargs)
        out.extend(resp.get("inferenceProfileSummaries") or [])
        token = resp.get("nextToken")
        if not token:
            break
    return out


NEEDLE_55 = "claude-opus-5-5"


def pick_active(region, profiles):
    """STRICT opus-5-5 profile selection (REGION8PRODFIX3 hard fix).

    Defect fixed (REGION8PRODFIX2, fact#748196): old predicate
        any(OPUS in m or "opus-5-5" in m for m in models) or "opus" in pid
    let the bare ``"opus" in pid`` term match any generic opus profile and took the
    FIRST hit (cands[0]); catalog order puts us.anthropic.claude-opus-4-1-20250805-v1:0
    ahead of opus-5-5, so every fire silently used opus-4-1/4-6/4-7 and opus55_fires=0.

    Strict rule: a profile is selectable ONLY when
      (a) inferenceProfileId contains 'claude-opus-5-5' (case-insensitive), or
      (b) one of its backing model ARNs contains 'claude-opus-5-5'.
    Any generic 'opus' substring hit (opus-4-1/4-6/4-7/v1:0 system profiles) is rejected.
    ACTIVE profiles are preferred. Returns {'pid','arn','status','models'} or None.
    """
    want = PREFIX.get(region, "")
    pid_hits, model_hits = [], []
    for p in profiles:
        pid = str(p.get("inferenceProfileId") or "")
        if not pid.startswith(want):
            continue
        models = [str(m.get("modelArn") or "") for m in (p.get("models") or [])]
        rec = {"pid": pid, "arn": str(p.get("inferenceProfileArn") or pid),
               "status": str(p.get("status") or "").upper(), "models": models}
        if NEEDLE_55 in pid.lower():
            pid_hits.append(rec)
        elif any(NEEDLE_55 in m.lower() for m in models):
            model_hits.append(rec)
    for bucket in (pid_hits, model_hits):
        for rec in bucket:
            if rec["status"] == "ACTIVE":
                return rec
    return None


def runtime_client_for(region, ak, sk, read_to=120):
    boto3, Config = _boto()
    return boto3.client("bedrock-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=Config(retries={"max_attempts": 1},
                                      connect_timeout=10, read_timeout=read_to))


def assert_runtime_client(cli):
    if cli is None or not hasattr(cli, "invoke_model"):
        raise RuntimeError("BAD_INVOKE_CLIENT")


def invoke_model(cli, model, mtag, ak, sk, prompt, max_tokens, region):
    in_chars = len(prompt)
    body = json.dumps({
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": int(max_tokens),
        "messages": [{"role": "user", "content": prompt}],
    })
    t0 = time.time()
    try:
        r = cli.invoke_model(modelId=model, body=body,
                             accept="application/json", contentType="application/json")
        raw = r["body"].read()
        out = json.loads(raw.decode("utf-8", "replace"))
        txt = "".join(str(b.get("text") or "") for b in (out.get("content") or []))
        rec = {"ok": True, "status": 200, "aws_code": None, "err": "",
               "chars": len(txt), "reqid": (r.get("ResponseMetadata") or {}).get("RequestId"),
               "lat": round(time.time() - t0, 3), "out_len": len(raw),
               "stop_reason": out.get("stop_reason"), "in_chars": in_chars,
               "n_blocks": len(out.get("content") or []),
               "usage": out.get("usage") or None,
               "resp_type": out.get("type") or None}
        # REGION8PRODFIX3: 200-with-empty-content classification — keep <=2KB of the raw
        # body for every zero-char success so collect can tell missing content[] / empty
        # text block / wrong parse key / true empty reply apart (fact#748196).
        rec["raw_2k"] = raw[:2048].decode("utf-8", "replace") if len(txt) == 0 else None
        return rec
    except Exception as e:
        code = None
        status = None
        resp = getattr(e, "response", None)
        if isinstance(resp, dict):
            code = (resp.get("Error") or {}).get("Code")
            status = (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        if code is None:
            code = type(e).__name__
        return {"ok": False, "status": status, "aws_code": code, "err": str(e)[:600],
                "chars": 0, "reqid": None, "lat": round(time.time() - t0, 3),
                "out_len": 0, "stop_reason": None, "in_chars": in_chars}


def lane(i, region, lane_no, model, mtag):
    return (region, lane_no, model, mtag)


def barrier_fire(specs, ak, sk, phase, wall_s):
    """Fire one same-instant barrier wave. Each spec is (region, lane_no, model, mtag);
    every fire carries phase/region/lane explicitly (no late-binding collapse)."""
    n = len(specs)
    rows = []
    if n == 0:
        return rows
    bar = threading.Barrier(n)
    rlock = threading.Lock()
    stop = threading.Event()
    t_abs0 = time.time()
    lanes_per_group = CONTROL_LANES if phase == "control" else LANES_PER_REGION
    for i in range(n):
        region, lane_no, model, mtag = specs[i]
        assert specs[i] == lane(i, region, lane_no, model, mtag), "LANE_ARG_MISMATCH"
        assert lane_no == (i % lanes_per_group), "LANE_ARG_MISMATCH"

    def run(i):
        region, lane_no, model, mtag = specs[i]
        cli = runtime_client_for(region, ak, sk)
        assert_runtime_client(cli)
        try:
            bar.wait(timeout=180)
        except Exception:
            with rlock:
                rows.append({"stage": "SA" if phase == "control" else "SB",
                             "phase": phase, "region": region, "lane": lane_no,
                             "round": 0, "model": model, "model_kind": mtag,
                             "prompt_form": "XL", "in_chars": len(XL_PROMPT),
                             "ok": False, "status": None, "aws_code": "BARRIER_TIMEOUT",
                             "err": "BARRIER_TIMEOUT", "chars": 0, "reqid": None,
                             "lat": 0.0, "t_rel_ms": 0.0, "barrier_spread_ms": 0.0,
                             "out_len": 0, "stop_reason": None,
                             "acct_sha12": sha12(ak)})
            return
        rnd = 0
        while not stop.is_set():
            if time.time() - t_abs0 >= wall_s:
                break
            if not take_fire(phase):
                break
            rnd += 1
            t_rel = (time.time() - t_abs0) * 1000.0
            res = invoke_model(cli, model, mtag, ak, sk, XL_PROMPT, MAXTOK_XL, region)
            row = {"stage": "SA" if phase == "control" else "SB", "phase": phase,
                   "region": region, "lane": lane_no, "round": rnd, "model": model,
                   "model_kind": mtag, "prompt_form": "XL",
                   "t_rel_ms": round(t_rel, 1), "barrier_spread_ms": 0.0,
                   "acct_sha12": sha12(ak)}
            row.update(res)
            with rlock:
                rows.append(row)
            if not res.get("ok") and res.get("aws_code") == "ThrottlingException":
                time.sleep(1.0)
            elif not res.get("ok"):
                time.sleep(0.2)

    threads = [threading.Thread(target=run, args=(i,), daemon=True) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=wall_s + 240)
    stop.set()
    # barrier spread = spread of first-shot t_rel across (region,lane) groups
    firsts = {}
    for r in rows:
        k = (r.get("region"), r.get("lane"))
        if k not in firsts or r.get("t_rel_ms", 0) < firsts[k]:
            firsts[k] = r.get("t_rel_ms", 0)
    spread = 0.0
    if len(firsts) > 1:
        spread = max(firsts.values()) - min(firsts.values())
    for r in rows:
        r["barrier_spread_ms"] = round(spread, 1)
    return rows


def bare_probe(region, ak, sk):
    cli = runtime_client_for(region, ak, sk)
    assert_runtime_client(cli)
    res = invoke_model(cli, OPUS, "bare", ak, sk, SHORT_PROMPT, 32, region)
    row = {"stage": "S1B", "phase": "probe", "region": region, "lane": -1, "round": 1,
           "model": OPUS, "model_kind": "bare", "prompt_form": "short",
           "t_rel_ms": 0.0, "barrier_spread_ms": 0.0, "acct_sha12": sha12(ak)}
    row.update(res)
    return row

# --- stats / verdict ---
def phase_stats(rows):
    """Aggregate chars/s and 429 rate for a phase; per-region and 150s segment rates."""
    fires = [r for r in rows if r.get("stage") in ("SA", "SB")]
    n = len(fires)
    ok = sum(1 for r in fires if r.get("ok"))
    n429 = sum(1 for r in fires if r.get("status") == 429
               or r.get("aws_code") == "ThrottlingException")
    chars = sum(int(r.get("chars") or 0) for r in fires)
    wall = 0.0
    t_first = 0.0
    t_last = 0.0
    if fires:
        t_first = min(float(r.get("t_rel_ms") or 0.0) for r in fires) / 1000.0
        t_last = max((float(r.get("t_rel_ms") or 0.0) + float(r.get("lat") or 0.0) * 1000.0)
                     for r in fires) / 1000.0
        wall = max(t_last - t_first, 0.001)
    per_region = {}
    for r in fires:
        reg = r.get("region") or "?"
        d = per_region.setdefault(reg, {"n": 0, "ok": 0, "n429": 0, "chars": 0,
                                        "lanes": set(), "t_min": None, "t_max": None})
        d["n"] += 1
        d["ok"] += 1 if r.get("ok") else 0
        d["n429"] += 1 if (r.get("status") == 429
                           or r.get("aws_code") == "ThrottlingException") else 0
        d["chars"] += int(r.get("chars") or 0)
        d["lanes"].add(r.get("lane"))
        t0 = float(r.get("t_rel_ms") or 0.0)
        t1 = t0 + float(r.get("lat") or 0.0) * 1000.0
        d["t_min"] = t0 if d["t_min"] is None else min(d["t_min"], t0)
        d["t_max"] = t1 if d["t_max"] is None else max(d["t_max"], t1)
    per_region_out = {}
    for reg, d in per_region.items():
        rw = max((d["t_max"] - d["t_min"]) / 1000.0, 0.001) if d["n"] else 0.0
        per_region_out[reg] = {"n": d["n"], "ok": d["ok"], "n429": d["n429"],
                               "chars": d["chars"], "chars_s": round(d["chars"] / rw, 2),
                               "rate429": round(d["n429"] / max(d["n"], 1), 4),
                               "lanes": len(d["lanes"])}
    segments = {}
    if fires and wall >= 60.0:
        def seg_rate(lo, hi):
            c = 0
            seen = False
            for r in fires:
                tr = float(r.get("t_rel_ms") or 0.0) / 1000.0
                if lo <= tr < hi:
                    c += int(r.get("chars") or 0)
                    seen = True
            return {"lo": lo, "hi": hi, "chars": c,
                    "chars_s": round(c / max(hi - lo, 0.001), 2), "seen": seen}
        mid_lo = max(0.0, wall / 2.0 - 75.0)
        segments = {"first_150": seg_rate(0.0, min(150.0, wall)),
                    "mid_150": seg_rate(mid_lo, min(mid_lo + 150.0, wall)),
                    "last_150": seg_rate(max(0.0, wall - 150.0), wall)}
    return {"n": n, "ok": ok, "n429": n429, "chars": chars,
            "wall_s": round(wall, 2), "chars_s": round(chars / wall, 2) if fires else 0.0,
            "rate429": round(n429 / max(n, 1), 4), "per_region": per_region_out,
            "segments": segments, "t_first_ms": round(t_first * 1000.0, 1),
            "t_last_ms": round(t_last * 1000.0, 1)}


def interim_verdict(control_stats, fanout_stats, active, ca_live):
    cs = control_stats
    fs = fanout_stats
    n_obs = None
    if cs.get("chars_s", 0) > 0 and fs.get("chars_s", 0) > 0:
        n_obs = round(fs["chars_s"] / cs["chars_s"], 2)
    delta_pp = round((fs.get("rate429", 0.0) - cs.get("rate429", 0.0)) * 100.0, 1)
    live_regions = sorted([r for r, d in (fs.get("per_region") or {}).items() if d.get("ok", 0) > 0])
    knee_regions = sorted([r for r, d in (fs.get("per_region") or {}).items()
                           if d.get("n429", 0) > 0 and (d.get("rate429", 0) >= 0.30
                                                        or (d.get("n", 0) >= 10 and d.get("rate429", 0) > 0.10))])
    seg = fs.get("segments") or {}
    sustained_decline = False
    if seg.get("first_150", {}).get("chars_s", 0) > 0 and seg.get("last_150", {}).get("seen"):
        sustained_decline = (seg["last_150"]["chars_s"] < 0.5 * seg["first_150"]["chars_s"])
    verdict = "REGION8PRODFIX3_PARTIAL"
    if fs.get("n", 0) == 0:
        verdict = "REGION8PRODFIX3_BLOCKED"
    elif fs.get("ok", 0) == 0:
        errs = " ".join(sorted({str(r.get("aws_code") or "") for r in []}))
        verdict = "REGION8PRODFIX3_GATED"
    elif n_obs is not None and n_obs >= 3.0 and delta_pp <= 10.0:
        verdict = "REGION8PRODFIX3_AMPLIFY_%sX" % (("%.1f" % n_obs).rstrip("0").rstrip("."))
    elif delta_pp > 15.0 or (n_obs is not None and n_obs <= 1.5):
        verdict = "REGION8PRODFIX3_CONTROL_EQUAL_SHARED"
    elif fs.get("n429", 0) > 0 or knee_regions or sustained_decline:
        k = max(len(knee_regions), 1)
        verdict = "REGION8PRODFIX3_KNEE_%d" % k
    elif len(live_regions) >= 8 and ca_live:
        verdict = "REGION8PRODFIX3_SUSTAINED_OK_8X"
    else:
        verdict = "REGION8PRODFIX3_PARTIAL"
    daily = round(fs.get("chars_s", 0.0) * 86400.0, 0)
    return {"verdict": verdict, "n_obs": n_obs, "delta429_pp": delta_pp,
            "live_regions": live_regions, "knee_regions": knee_regions,
            "sustained_decline": sustained_decline,
            "control_chars_s": cs.get("chars_s", 0.0),
            "fanout_chars_s": fs.get("chars_s", 0.0),
            "daily_sigma": daily,
            "x_vs_xcombo4": round(fs.get("chars_s", 0.0) / XCOMBO_BASE_CHARS_S, 3),
            "x_vs_region8prodfix_burst": None}

# --- phases ---
def phase_preflight():
    cands = read_roster()
    c = cands[0]
    t0 = t0_epoch()
    plan = {
        "tag": TAG, "intent": INTENT, "phase": "PREFLIGHT",
        "t0": t0, "t0_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0)),
        "deadline_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0 + DEADLINE_OFF)),
        "cap": CAP_TOTAL, "cap_control": CAP_CONTROL, "cap_fanout": CAP_FANOUT,
        "wall": WALL, "control_wall": CONTROL_WALL, "control_lanes": CONTROL_LANES,
        "lanes_per_region": LANES_PER_REGION, "barrier": BARRIER_SIZE,
        "regions": REGIONS, "control_region": CONTROL_REGION, "model": OPUS,
        "xl_len": len(XL_PROMPT), "xl_sha12": XL_SHA12, "maxtok_xl": MAXTOK_XL,
        "lead_to_fire": LEAD_TO_FIRE, "wait_to_offset": WAIT_TO_OFFSET,
        "short_sha12": sha12(SHORT_PROMPT), "n_candidates": len(cands),
        "cand": {"acct": c["acct"], "acct_sha12": c["acct_sha12"],
                 "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"]},
        "now_iso": now_iso(),
    }
    assert len(XL_PROMPT) == 24148, "XL_PROMPT_LEN"
    assert XL_SHA12 == "f08079bf0ae7", "XL_PROMPT_SHA12"
    assert MAXTOK_XL == 512, "MAXTOK_XL"
    assert CAP_TOTAL == CAP_CONTROL + CAP_FANOUT, "CAP_PARTITION"
    assert BARRIER_SIZE == CONTROL_LANES == LANES_PER_REGION * len(REGIONS), "BARRIER"
    write_json("plan.json", plan)
    roster = {"tag": TAG, "intent": INTENT, "n": len(cands),
              "candidates": [{"acct": x["acct"], "acct_sha12": x["acct_sha12"],
                              "ak_sha12": x["ak_sha12"], "sk_sha12": x["sk_sha12"]}
                             for x in cands]}
    write_json("roster.json", roster)
    print(json.dumps({"phase": "PREFLIGHT", "ok": True, "n": len(cands),
                      "acct_sha12": c["acct_sha12"], "t0_iso": plan["t0_iso"],
                      "xl_sha12": XL_SHA12, "cap": CAP_TOTAL}, ensure_ascii=False))
    return plan


def phase_wait():
    left = t0_epoch() - WAIT_TO_OFFSET - time.time()
    slept = 0.0
    if left > 0:
        slept = min(left, WAIT_SLEEP)
        time.sleep(slept)
    print(json.dumps({"phase": "WAIT", "left_s": round(left, 1),
                      "slept_s": round(slept, 1), "now": now_iso()}))
    return 0


def phase_fire():
    ensure_out()
    cands = read_roster()
    c = cands[0]
    ak, sk = c["ak"], c["sk"]
    acct_sha12 = sha12(c["acct"])
    res = {"tag": TAG, "intent": INTENT, "acct_sha12": acct_sha12,
           "fire_start_iso": now_iso(), "control": None, "fanout": None,
           "verdict": "REGION8PRODFIX3_BLOCKED", "fatal": None,
           "budget": dict(BUDGET)}

    # S0 STS
    s0 = sts_check(c)
    append_rows("fires_s0.jsonl", [s0])
    if not s0["ok"]:
        res["fatal"] = "S0:" + str(s0.get("err"))
        write_json("FINAL.json", res)
        write_json("verdict.json", {"verdict": res["verdict"], "fatal": res["fatal"]})
        print(json.dumps({"phase": "FIRE", "fatal": res["fatal"]}, ensure_ascii=False))
        return 0

    # S1 profiles + bare fallback per region
    active = {}
    s1_rows = []
    for reg in REGIONS:
        arn = None
        pid_sel = None
        strict_ok = False
        err = ""
        nprof = 0
        try:
            profiles = list_profiles_region(reg, ak, sk)
            nprof = len(profiles)
            # REGION8PRODFIX3: persist the FULL per-region inference-profile catalog
            # (pid/arn/status/models) so collect can audit model selection offline.
            slim = [{"pid": str(p.get("inferenceProfileId") or ""),
                     "arn": str(p.get("inferenceProfileArn") or ""),
                     "status": str(p.get("status") or ""),
                     "models": [str(m.get("modelArn") or "") for m in (p.get("models") or [])]}
                    for p in profiles]
            write_json("profiles_%s.json" % reg, {"region": reg, "n": len(slim),
                                                  "profiles": slim})
            rec = pick_active(reg, profiles)
            if rec:
                arn = rec["arn"]
                pid_sel = rec["pid"]
                strict_ok = NEEDLE_55 in (rec["pid"] + " " + " ".join(rec["models"])).lower()
        except Exception as e:
            err = str(e)[:400]
        if arn:
            assert strict_ok, "PICK_NOT_OPUS55"   # hard stop: never fire a non-opus-5-5 profile
            active[reg] = ("arn", arn)
            s1_rows.append({"stage": "S1", "phase": "ctrl", "region": reg, "lane": -1,
                            "round": 0, "model": arn, "model_kind": "arn",
                            "prompt_form": None, "in_chars": 0, "ok": True, "status": 200,
                            "aws_code": None, "err": "", "chars": 0, "reqid": None,
                            "lat": 0.0, "t_rel_ms": 0.0, "barrier_spread_ms": 0.0,
                            "out_len": 0, "stop_reason": None, "acct_sha12": acct_sha12,
                            "n_profiles": nprof, "inferenceProfileArn": arn,
                            "pid": pid_sel, "strict_ok": strict_ok})
        else:
            s1_rows.append({"stage": "S1", "phase": "ctrl", "region": reg, "lane": -1,
                            "round": 0, "model": None, "model_kind": None,
                            "prompt_form": None, "in_chars": 0, "ok": False, "status": None,
                            "aws_code": "PROFILE_ABSENT", "err": err or "PROFILE_ABSENT",
                            "chars": 0, "reqid": None, "lat": 0.0, "t_rel_ms": 0.0,
                            "barrier_spread_ms": 0.0, "out_len": 0, "stop_reason": None,
                            "acct_sha12": acct_sha12, "n_profiles": nprof,
                            "inferenceProfileArn": None})
            try:
                bp = bare_probe(reg, ak, sk)
                bp["acct_sha12"] = acct_sha12
                bp["live_bare"] = bool(bp.get("ok"))
                s1_rows.append(bp)
                if bp.get("ok") and int(bp.get("chars") or 0) >= 0:
                    active[reg] = ("bare", OPUS)
            except Exception as e:
                s1_rows.append({"stage": "S1B", "phase": "probe", "region": reg,
                                "lane": -1, "round": 1, "model": OPUS, "model_kind": "bare",
                                "prompt_form": "short", "in_chars": len(SHORT_PROMPT),
                                "ok": False, "status": None,
                                "aws_code": type(e).__name__, "err": str(e)[:400],
                                "chars": 0, "reqid": None, "lat": 0.0, "t_rel_ms": 0.0,
                                "barrier_spread_ms": 0.0, "out_len": 0, "stop_reason": None,
                                "acct_sha12": acct_sha12})
    append_rows("fires_s1.jsonl", s1_rows)
    res["active"] = {r: {"kind": v[0], "model": v[1]} for r, v in active.items()}
    res["live_bare"] = {r: (v[0] == "bare") for r, v in active.items()}
    ca_live = "ca-central-1" in active

    if CONTROL_REGION not in active:
        res["fatal"] = "NO_CONTROL_REGION"
        write_json("FINAL.json", res)
        write_json("verdict.json", {"verdict": res["verdict"], "fatal": res["fatal"]})
        print(json.dumps({"phase": "FIRE", "fatal": res["fatal"]}, ensure_ascii=False))
        return 0

    # lead4: barrier at T0-60s (wait chain covers to T0-90s)
    lead_target = t0_epoch() - LEAD_TO_FIRE
    lead_slept = 0.0
    if time.time() < lead_target:
        lead_slept = min(lead_target - time.time(), 300.0)
        time.sleep(lead_slept)
    res["lead_slept_s"] = round(lead_slept, 1)

    # Phase A: single-region control, CONTROL_REGION x 120 lanes, same-instant barrier
    model_ctl, kind_ctl = active[CONTROL_REGION][1], active[CONTROL_REGION][0]
    specs_a = [lane(i, CONTROL_REGION, i, model_ctl, kind_ctl) for i in range(CONTROL_LANES)]
    t_a = time.time()
    rows_a = barrier_fire(specs_a, ak, sk, "control", CONTROL_WALL)
    append_rows("fires_sa.jsonl", rows_a)
    cs = phase_stats(rows_a)
    res["control"] = dict(cs, start_iso=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t_a)),
                          dur_s=round(time.time() - t_a, 1), lanes=len(specs_a),
                          wall_budget=CONTROL_WALL, cap=CAP_CONTROL)

    # Phase B: 8-region fanout, 15 lanes per region = 120 lanes, sustained to CAP_FANOUT/WALL
    specs_b = []
    used = [r for r in REGIONS if r in active]
    for reg in used:
        m, k = active[reg][1], active[reg][0]
        for j in range(LANES_PER_REGION):
            specs_b.append(lane(len(specs_b), reg, j, m, k))
    t_b = time.time()
    rows_b = barrier_fire(specs_b, ak, sk, "fanout", WALL)
    append_rows("fires_sb.jsonl", rows_b)
    fs = phase_stats(rows_b)
    res["fanout"] = dict(fs, start_iso=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t_b)),
                         dur_s=round(time.time() - t_b, 1), lanes=len(specs_b),
                         wall_budget=WALL, cap=CAP_FANOUT, regions_used=used)
    res["ca_live"] = ca_live
    res["ca_kind"] = active.get("ca-central-1", (None, None))[0]

    # REGION8PRODFIX3 model-selection audit (fact#748196): every fire must carry opus-5-5.
    all_rows = rows_a + rows_b
    res["total_fires"] = len(all_rows)
    res["opus55_fires"] = sum(1 for r in all_rows
                              if NEEDLE_55 in str(r.get("model") or "").lower())
    res["models_used"] = sorted({str(r.get("model") or "") for r in all_rows})

    v = interim_verdict(cs, fs, active, ca_live)
    res.update(v)
    if res["total_fires"] > 0 and res["opus55_fires"] == 0:
        res["verdict"] = "REGION8PRODFIX3_MODEL_DEFECT"
    res["fire_end_iso"] = now_iso()
    res["budget"] = dict(BUDGET)
    res["cap_hit"] = {k: BUDGET[k] >= BUDGET_CAP[k] for k in BUDGET}
    write_json("FINAL.json", res)
    write_json("verdict.json", {"verdict": res["verdict"], "n_obs": res.get("n_obs"),
                                "delta429_pp": res.get("delta429_pp"),
                                "daily_sigma": res.get("daily_sigma")})
    with open(os.path.join(OUT, "VERDICT_" + TAG), "w") as f:
        f.write(str(res["verdict"]) + "\n")
    print(json.dumps({"phase": "FIRE", "verdict": res["verdict"],
                      "control_chars_s": cs.get("chars_s"), "fanout_chars_s": fs.get("chars_s"),
                      "n_obs": res.get("n_obs"), "delta429_pp": res.get("delta429_pp"),
                      "live_regions": res.get("live_regions"),
                      "acct_sha12": acct_sha12}, ensure_ascii=False))
    return 0


def phase_sum():
    out = {}
    for name in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_sa.jsonl", "fires_sb.jsonl"):
        p = os.path.join(OUT, name)
        n = 0
        if os.path.exists(p):
            with open(p) as f:
                n = sum(1 for _ in f)
        out[name] = n
    fp = os.path.join(OUT, "FINAL.json")
    if os.path.exists(fp):
        with open(fp) as f:
            fin = json.load(f)
        out["verdict"] = fin.get("verdict")
        out["n_obs"] = fin.get("n_obs")
        out["daily_sigma"] = fin.get("daily_sigma")
    print(json.dumps({"phase": "SUM", "counts": out}, ensure_ascii=False))
    return 0


def main():
    if len(sys.argv) < 2:
        print("usage: runner.py PREFLIGHT|WAIT|FIRE|SUM")
        return 2
    cmd = sys.argv[1].upper()
    if cmd == "PREFLIGHT":
        phase_preflight()
    elif cmd == "WAIT":
        phase_wait()
    elif cmd == "FIRE":
        phase_fire()
    elif cmd == "SUM":
        phase_sum()
    else:
        print("unknown phase: " + cmd)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
