#!/usr/bin/env python3
"""XCOMBOS4 runner — intent 741831 (4-bucket x30=120 cartesian barrier on acct 227859502605).

Stages (all in-runner, no platform-side AWS):
  S0 STS self-check (<=1)
  S1 ListInferenceProfiles per region (us-east-1 <=2 pages, us-west-2 <=2 pages),
     read-only: collect each region's own us.anthropic.claude-opus-5-5 ARN verbatim
  S2 4 buckets x 1 fire serial acceptance, 2s spacing:
     IM@E (invoke_model east local ARN), IM@W (invoke_model west local ARN),
     CV@E (converse east local ARN), CV@W (converse west local ARN)
  S3 4 buckets x 10 lanes = 40 concurrent, ALL released by one threading.Barrier (t=0)
  S4 conditional (S3 40/40 HTTP200, 0x429, elapsed<380s, remaining>=120 [patched from 130]):
     4 buckets x 30 lanes = 120 concurrent, one threading.Barrier (t=0)
No retries anywhere (botocore max_attempts=0). CAP=175 (plan max 169).
Logs carry acct_sha12 only, never plaintext.
"""
import hashlib
import json
import os
import sys
import threading
import time

os.environ.setdefault("AWS_EC2_METADATA_DISABLED", "true")
import boto3
from botocore.config import Config

INTENT = os.environ.get("INTENT", "741831")
TAG = os.environ.get("TAG", "XCOMBOS4")
CAP = int(os.environ.get("CAP", "175"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "540"))
MARGIN = int(os.environ.get("MARGIN", "60"))
SPACING = float(os.environ.get("TRIAL_SPACING", "15"))
S2_GAP = float(os.environ.get("S2_GAP", "2"))
REGION_E = "us-east-1"
REGION_W = "us-west-2"
PROFILE_ID = "us.anthropic.claude-opus-5-5"
FABLE_ID = "us.anthropic.claude-fable-5-2"
IM_MAXTOK = 4096
QUAD_BASE_CHARS_S = 1665.2  # IMCAP single-bucket 10-lane baseline (T-A, fact#739476 artifacts)
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, os.environ.get("OUT_DIR", "out"))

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


def log(*a):
    print(*a, flush=True)


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() if t is None else t))


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def outdir():
    os.makedirs(OUT, exist_ok=True)
    return OUT


def write_fire(fname, rec):
    with LOCK:
        with open(os.path.join(outdir(), fname), "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def read_fires(fname):
    p = os.path.join(outdir(), fname)
    if not os.path.exists(p):
        return []
    rows = []
    for line in open(p):
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


def count_call():
    with LOCK:
        BUDGET[0] += 1
        return BUDGET[0]


def t0_epoch():
    return float(os.environ.get("SYNC_T0", "0"))


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF


def read_roster():
    raw = os.environ.get("XCOMBOS4_KEYS") or ""
    if not raw:
        raise SystemExit("XCOMBOS4_KEYS missing")
    d = json.loads(raw)
    cs = d.get("cands") or []
    if not cs:
        raise SystemExit("no cands")
    out = []
    for x in cs:
        x = dict(x)
        x.setdefault("ak_sha12", sha12(x["ak"]))
        out.append(x)
    return out


CL = {}


def client(c, service="bedrock-runtime", region=REGION_E):
    k = (c["acct"], service, region)
    if k not in CL:
        CL[k] = boto3.client(
            service, region_name=region,
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 0, "mode": "standard"},
                          connect_timeout=8, read_timeout=150,
                          max_pool_connections=160))
    return CL[k]


def _err_of(exc):
    try:
        r = exc.response
        e = r.get("Error", {}) or {}
        return (e.get("Code") or "", (e.get("Message") or "")[:900],
                (r.get("ResponseMetadata", {}) or {}).get("HTTPStatusCode"))
    except Exception:
        return (type(exc).__name__, str(exc)[:900], None)


def fire_im(c, model_id, stage, lane=0, trial="-", target=None, region=REGION_E, extra=None):
    n = count_call()
    rec = {"tag": TAG, "stage": stage, "trial": trial, "lane": lane, "region": region,
           "api": "invoke_model", "model": model_id,
           "acct_sha12": c.get("ak_sha12"), "fire_n": n, "t": iso()}
    if extra:
        rec.update(extra)
    if n > CAP:
        rec.update({"http": None, "err_code": "CAP_SKIP", "chars": 0})
        write_fire("fires_%s.jsonl" % stage.lower(), rec)
        return rec
    if target is not None:
        d = target - time.time()
        if d > 0:
            time.sleep(d)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": IM_MAXTOK,
                       "messages": [{"role": "user", "content": PROMPT}]})
    t = time.time()
    rec["t_epoch"] = t
    try:
        resp = client(c, "bedrock-runtime", region).invoke_model(
            modelId=model_id, body=body, accept="application/json", contentType="application/json")
        raw = resp["body"].read()
        rec["http"] = 200
        rec["reqid"] = (resp.get("ResponseMetadata", {}) or {}).get("RequestId")
        try:
            j = json.loads(raw)
            txt = ""
            for blk in j.get("content") or []:
                if isinstance(blk, dict) and blk.get("type") == "text":
                    txt += blk.get("text") or ""
            rec["chars"] = len(txt)
            rec["in_tok"] = (j.get("usage") or {}).get("input_tokens")
            rec["out_tok"] = (j.get("usage") or {}).get("output_tokens")
            rec["stop"] = j.get("stop_reason")
            rec["head"] = txt[:48]
        except Exception:
            rec["chars"] = len(raw)
            rec["head"] = raw[:48].decode("utf-8", "replace")
    except Exception as exc:
        code, msg, http = _err_of(exc)
        rec.update({"http": http, "err_code": code, "err_msg": msg, "chars": 0})
    rec["lat"] = round(time.time() - t, 3)
    write_fire("fires_%s.jsonl" % stage.lower(), rec)
    log("FIRE %s/%s lane=%02d %s %s http=%s chars=%s lat=%ss err=%s" % (
        stage, trial, lane, region, (rec.get("bucket") or "-"), rec.get("http"),
        rec.get("chars"), rec.get("lat"), (rec.get("err_code") or "")[:40]))
    return rec


def fire_converse(c, model_id, stage, lane=0, trial="-", target=None, region=REGION_E,
                  content=None, max_tokens=None, extra=None):
    n = count_call()
    rec = {"tag": TAG, "stage": stage, "trial": trial, "lane": lane, "region": region,
           "api": "converse", "model": model_id, "acct_sha12": c.get("ak_sha12"),
           "fire_n": n, "t": iso()}
    if extra:
        rec.update(extra)
    if n > CAP:
        rec.update({"http": None, "err_code": "CAP_SKIP", "chars": 0})
        write_fire("fires_%s.jsonl" % stage.lower(), rec)
        return rec
    if target is not None:
        d = target - time.time()
        if d > 0:
            time.sleep(d)
    txt = content if content is not None else PROMPT
    mt = max_tokens if max_tokens is not None else IM_MAXTOK
    t = time.time()
    rec["t_epoch"] = t
    rec["content_chars"] = len(txt)
    try:
        resp = client(c, "bedrock-runtime", region).converse(
            modelId=model_id,
            messages=[{"role": "user", "content": [{"text": txt}]}],
            inferenceConfig={"maxTokens": mt})
        rec["http"] = 200
        rec["reqid"] = (resp.get("ResponseMetadata", {}) or {}).get("RequestId")
        out = ""
        try:
            for blk in ((resp.get("output") or {}).get("message") or {}).get("content") or []:
                if isinstance(blk, dict):
                    out += blk.get("text") or ""
        except Exception:
            pass
        rec["chars"] = len(out)
        rec["in_tok"] = (resp.get("usage") or {}).get("inputTokens")
        rec["out_tok"] = (resp.get("usage") or {}).get("outputTokens")
        rec["stop"] = resp.get("stopReason")
        rec["head"] = out[:48]
    except Exception as exc:
        code, msg, http = _err_of(exc)
        rec.update({"http": http, "err_code": code, "err_msg": msg, "chars": 0})
    rec["lat"] = round(time.time() - t, 3)
    write_fire("fires_%s.jsonl" % stage.lower(), rec)
    log("FIRE %s/%s lane=%02d %s %s converse http=%s chars=%s lat=%ss err=%s" % (
        stage, trial, lane, region, (rec.get("bucket") or "-"), rec.get("http"),
        rec.get("chars"), rec.get("lat"), (rec.get("err_code") or "")[:40]))
    return rec


def list_profiles_region(c, region, max_pages):
    pages, profs = [], []
    tok = None
    for i in range(1, max_pages + 1):
        n = count_call()
        rec = {"tag": TAG, "stage": "S1", "trial": "list_%s_p%d" % (region, i),
               "region": region, "api": "list_inference_profiles", "acct_sha12": c.get("ak_sha12"),
               "fire_n": n, "t": iso()}
        if n > CAP:
            rec.update({"http": None, "err_code": "CAP_SKIP"})
            write_fire("fires_s1.jsonl", rec)
            break
        t = time.time()
        try:
            kw = {"maxResults": 100}
            if tok:
                kw["nextToken"] = tok
            resp = client(c, "bedrock", region).list_inference_profiles(**kw)
            ps = []
            for p in resp.get("inferenceProfileSummaries") or []:
                m = ""
                if p.get("models"):
                    m = ((p["models"][0] or {}).get("modelArn") or "")
                ps.append({"id": p.get("inferenceProfileId"), "arn": p.get("inferenceProfileArn"),
                           "name": p.get("inferenceProfileName"), "type": p.get("type"),
                           "status": p.get("status"), "model": m[-70:]})
            tok = resp.get("nextToken")
            rec.update({"http": 200, "n_profiles": len(ps), "next": bool(tok),
                        "first_ids": [x.get("id") for x in ps[:10]], "lat": round(time.time() - t, 3)})
            profs.extend(ps)
            pages.append(rec)
        except Exception as exc:
            code, msg, http = _err_of(exc)
            rec.update({"http": http, "err_code": code, "err_msg": msg,
                        "lat": round(time.time() - t, 3)})
            pages.append(rec)
            write_fire("fires_s1.jsonl", rec)
            log("LIST %s p%d http=%s err=%s" % (region, i, rec.get("http"), (code or "")[:40]))
            break
        write_fire("fires_s1.jsonl", rec)
        log("LIST %s p%d http=%s n=%s next=%s lat=%ss" % (
            region, i, rec.get("http"), rec.get("n_profiles"), rec.get("next"), rec.get("lat")))
        if not tok:
            break
    return pages, profs


def pick(profs, needle):
    exact = "us.anthropic.%s" % needle
    for p in profs:
        if p.get("id") == exact:
            return p
    for p in profs:
        if (p.get("id") or "").lower() == needle.lower():
            return p
    for p in profs:
        if needle.lower() in json.dumps(p, ensure_ascii=False).lower():
            return p
    return None


def sts_check(c):
    n = count_call()
    rec = {"tag": TAG, "stage": "S0", "trial": "sts", "api": "sts", "acct_sha12": c.get("ak_sha12"),
           "fire_n": n, "t": iso()}
    t = time.time()
    try:
        r = client(c, "sts", "us-east-1").get_caller_identity()
        rec.update({"http": 200, "acct_out_sha12": sha12(r.get("Account", "")),
                    "arn_tail": (r.get("Arn") or "")[-40:]})
    except Exception as exc:
        code, msg, http = _err_of(exc)
        rec.update({"http": http, "err_code": code, "err_msg": msg})
    rec["lat"] = round(time.time() - t, 3)
    write_fire("fires_s0.jsonl", rec)
    log("STS acct_sha12=%s http=%s arn_tail=%s" % (rec.get("acct_out_sha12"), rec.get("http"),
                                                  rec.get("arn_tail")))
    return rec


def barrier_fire(c, specs, stage, trial):
    """specs: list of (kind, region, model, bucket). One threading.Barrier, true t=0."""
    n = len(specs)
    bar = threading.Barrier(n)
    threads = []

    def run_lane(spec, j):
        kind, reg, model, bucket = spec
        cl = client(c, "bedrock-runtime", reg)  # warm connection pool before the line
        try:
            bar.wait(timeout=180)
        except threading.BrokenBarrierError:
            write_fire("fires_%s.jsonl" % stage.lower(),
                       {"tag": TAG, "stage": stage, "trial": trial, "lane": j, "region": reg,
                        "bucket": bucket, "acct_sha12": c.get("ak_sha12"),
                        "http": None, "err_code": "BARRIER_BROKEN", "chars": 0, "t": iso()})
            return
        extra = {"bucket": bucket, "action": "invoke_model" if kind == "im" else "converse"}
        if kind == "im":
            fire_im(c, model, stage, lane=j, trial=trial, target=None, region=reg, extra=extra)
        else:
            fire_converse(c, model, stage, lane=j, trial=trial, target=None, region=reg,
                          content=PROMPT, max_tokens=IM_MAXTOK, extra=extra)

    for j, spec in enumerate(specs):
        th = threading.Thread(target=run_lane, args=(spec, j))
        th.start()
        threads.append(th)
    hot = max(5.0, min(300.0, deadline_epoch() - time.time()))
    for th in threads:
        th.join(timeout=hot)
    return threads


def stats(rows):
    n = len(rows)
    ok = sum(1 for r in rows if r.get("http") == 200)
    th = sum(1 for r in rows if r.get("http") == 429)
    other = n - ok - th
    chars = sum(r.get("chars") or 0 for r in rows)
    lats = [r.get("lat") for r in rows if isinstance(r.get("lat"), (int, float))]
    starts = [r.get("t_epoch") for r in rows if isinstance(r.get("t_epoch"), (int, float))]
    ends = [r.get("t_epoch") + (r.get("lat") or 0) for r in rows
            if isinstance(r.get("t_epoch"), (int, float))]
    wall = round(max(ends) - min(starts), 3) if starts and ends else 0.0
    return {"n": n, "ok": ok, "throttle": th, "other": other,
            "rate200": round(ok / n, 4) if n else None,
            "rate429": round(th / n, 4) if n else None,
            "chars": chars, "wall": wall,
            "chars_s": round(chars / wall, 1) if wall else None,
            "lat_mean": round(sum(lats) / len(lats), 3) if lats else None,
            "lat_max": round(max(lats), 3) if lats else None,
            "errs": sorted({(r.get("err_code") or "") for r in rows if r.get("http") not in (200, 429)})[:6]}


BUCKETS = [("IM@E", "im", REGION_E), ("IM@W", "im", REGION_W),
           ("CV@E", "cv", REGION_E), ("CV@W", "cv", REGION_W)]


def bucket_stats(rows, bucket):
    return stats([r for r in rows if r.get("bucket") == bucket])


def phase_preflight():
    cs = read_roster()
    plan = {"intent": INTENT, "tag": TAG, "t0": int(t0_epoch()), "t0_iso": iso(t0_epoch()),
            "deadline_off": DEADLINE_OFF, "cap": CAP, "regions": [REGION_E, REGION_W],
            "framing_len": FRAMING_LEN, "framing_sha12": FRAMING_SHA12,
            "quad_base_chars_s": QUAD_BASE_CHARS_S, "now": iso()}
    json.dump(plan, open(os.path.join(outdir(), "plan.json"), "w"), indent=1)
    json.dump({"n": len(cs), "roster": [{"acct": x["acct"], "ak_sha12": x.get("ak_sha12")} for x in cs]},
              open(os.path.join(outdir(), "roster.json"), "w"), indent=1)
    log("PREFLIGHT_OK n=%d t0=%s cap=%d framing=%d/%s" % (
        len(cs), plan["t0_iso"], CAP, FRAMING_LEN, FRAMING_SHA12))
    return 0


def phase_wait():
    t0 = t0_epoch()
    target = t0 - MARGIN
    d = target - time.time()
    log("WAIT now=%s target=%s remain=%.0fs" % (iso(), iso(target), d))
    if d <= 0:
        return 0
    time.sleep(min(d, 540.0))
    log("WAIT_DONE now=%s" % iso())
    return 0


def phase_fire():
    cs = read_roster()
    main = cs[0]
    t0 = t0_epoch()
    DEADLINE[0] = deadline_epoch()
    t_start = time.time()
    log("FIRE_START now=%s t0=%s budget_cap=%d" % (iso(t_start), iso(t0), CAP))
    res = {"tag": TAG, "intent": INTENT, "fire_start": iso(t_start),
           "t0": iso(t0), "t0_epoch": int(t0), "budget_cap": CAP}
    # S0
    res["s0"] = {k: v for k, v in sts_check(main).items()
                 if k in ("http", "acct_out_sha12", "arn_tail", "err_code", "err_msg", "lat")}
    # S1
    east_pages, east_profs = list_profiles_region(main, REGION_E, 2)
    west_pages, west_profs = list_profiles_region(main, REGION_W, 2)
    east_opus = pick(east_profs, "claude-opus-5-5")
    west_opus = pick(west_profs, "claude-opus-5-5")
    census = {"east": {"region": REGION_E, "n": len(east_profs), "pages": len(east_pages),
                       "opus": east_opus, "ids": [p.get("id") for p in east_profs]},
              "west": {"region": REGION_W, "n": len(west_profs), "pages": len(west_pages),
                       "opus": west_opus, "ids": [p.get("id") for p in west_profs]}}
    json.dump(census, open(os.path.join(outdir(), "census.json"), "w"), indent=1, ensure_ascii=False)
    sel = {"east_arn": (east_opus or {}).get("arn"), "west_arn": (west_opus or {}).get("arn"),
           "east_id": (east_opus or {}).get("id"), "west_id": (west_opus or {}).get("id"),
           "east_source": "arn" if east_opus and east_opus.get("arn") else "plainid_default",
           "west_source": "arn" if west_opus and west_opus.get("arn") else "plainid_default",
           "east_model": (east_opus or {}).get("arn") or PROFILE_ID,
           "west_model": (west_opus or {}).get("arn") or PROFILE_ID,
           "east_n_profiles": len(east_profs), "west_n_profiles": len(west_profs)}
    json.dump(sel, open(os.path.join(outdir(), "selection.json"), "w"), indent=1, ensure_ascii=False)
    log("SEL east=%s west=%s" % ((sel["east_arn"] or "-")[-70:], (sel["west_arn"] or "-")[-70:]))
    res["s1"] = {"east_pages": len(east_pages), "east_n": len(east_profs),
                 "west_pages": len(west_pages), "west_n": len(west_profs),
                 "east_has_opus": bool(east_opus), "west_has_opus": bool(west_opus),
                 "east_opus_arn": sel["east_arn"], "west_opus_arn": sel["west_arn"],
                 "east_opus_id": sel["east_id"], "west_opus_id": sel["west_id"]}
    # S2: 4 buckets x 1 serial acceptance
    model_of = {"IM@E": sel["east_model"], "IM@W": sel["west_model"],
                "CV@E": sel["east_model"], "CV@W": sel["west_model"]}
    s2 = {}
    first = True
    for bucket, kind, reg in BUCKETS:
        if not first:
            time.sleep(S2_GAP)
        first = False
        extra = {"bucket": bucket, "action": "invoke_model" if kind == "im" else "converse"}
        if kind == "im":
            r = fire_im(main, model_of[bucket], "S2", lane=0, trial=bucket, region=reg, extra=extra)
        else:
            r = fire_converse(main, model_of[bucket], "S2", lane=0, trial=bucket, region=reg,
                              content=PROMPT, max_tokens=IM_MAXTOK, extra=extra)
        s2[bucket] = {k: r.get(k) for k in ("bucket", "http", "chars", "err_code", "err_msg",
                                           "reqid", "lat", "region", "model", "action")}
    json.dump(s2, open(os.path.join(outdir(), "s2_result.json"), "w"), indent=1, ensure_ascii=False)
    res["s2"] = s2
    # S3: 4 buckets x 10 lanes, one barrier (40 concurrent)
    specs3 = []
    for bucket, kind, reg in BUCKETS:
        for _ in range(10):
            specs3.append((kind, reg, model_of[bucket], bucket))
    barrier_fire(main, specs3, "S3", "QUAD10")
    rows3 = read_fires("fires_s3.jsonl")
    st3 = {b: bucket_stats(rows3, b) for b, _, _ in BUCKETS}
    st3_total = stats(rows3)
    # per-bucket cells unsupported (400/403 verbatim) -> grid closed for that cell
    bad = {}
    for b in [x[0] for x in BUCKETS]:
        errs = [{"http": r.get("http"), "code": r.get("err_code"), "msg": (r.get("err_msg") or "")[:200]}
                for r in rows3 if r.get("bucket") == b and r.get("http") in (400, 403)]
        if errs:
            bad[b] = errs[:2]
    max_rate429 = max([(st3[b].get("rate429") or 0.0) for b in st3] or [0.0])
    if bad:
        quad = "XCOMBOS4_CROSS_UNSUPPORTED"
    elif st3_total["n"] == 40 and st3_total["ok"] == 40 and st3_total["throttle"] == 0 and \
            (st3_total.get("chars_s") or 0) >= 3.5 * QUAD_BASE_CHARS_S:
        quad = "XCOMBOS4_QUAD_INDEPENDENT"
    elif max_rate429 > 0.15:
        quad = "XCOMBOS4_QUAD_SHARED"
    else:
        quad = "XCOMBOS4_PARTIAL"
    s3_res = {"status": "DONE", "stats": st3, "total": st3_total,
              "bad_cells": bad, "max_bucket_rate429": round(max_rate429, 4),
              "quad_chars_s_ratio_vs_single": round((st3_total.get("chars_s") or 0) / QUAD_BASE_CHARS_S, 2),
              "quad_verdict_interim": quad}
    json.dump(s3_res, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
    res["s3"] = s3_res
    # S4: conditional 4x30=120, one barrier
    elapsed = time.time() - t_start
    remaining = CAP - BUDGET[0]
    s4ok = (st3_total["n"] == 40 and st3_total["ok"] == 40 and st3_total["throttle"] == 0
            and elapsed < 380 and remaining >= 120)
    if s4ok:
        specs4 = []
        for bucket, kind, reg in BUCKETS:
            for _ in range(30):
                specs4.append((kind, reg, model_of[bucket], bucket))
        barrier_fire(main, specs4, "S4", "QUAD30")
        rows4 = read_fires("fires_s4.jsonl")
        st4 = {b: bucket_stats(rows4, b) for b, _, _ in BUCKETS}
        st4_total = stats(rows4)
        cap120 = st4_total["n"] == 120 and st4_total["ok"] == 120 and st4_total["throttle"] == 0
        s4_res = {"status": "DONE", "stats": st4, "total": st4_total,
                  "capacity_ge_120": cap120,
                  "knee": ">120" if cap120 else "<=120 (report knee band + throttling verbatim)"}
    else:
        s4_res = {"status": "SKIPPED", "reason": "gate not met",
                  "s3_ok": st3_total["ok"], "s3_n": st3_total["n"],
                  "s3_throttle": st3_total["throttle"],
                  "elapsed": round(elapsed, 1), "remaining": remaining}
    json.dump(s4_res, open(os.path.join(outdir(), "s4_result.json"), "w"), indent=1)
    res["s4"] = s4_res
    # FINAL
    res["fire_end"] = iso()
    res["elapsed_s"] = round(time.time() - t_start, 1)
    res["budget_used"] = BUDGET[0]
    res["verdicts_interim"] = {"quad": quad,
                              "s4_capacity_ge_120": (res["s4"].get("capacity_ge_120") if s4ok else None)}
    json.dump(res, open(os.path.join(outdir(), "final_run.json"), "w"), indent=1)
    log("FINAL verdicts=%s budget=%d elapsed=%.1fs s4=%s" % (
        json.dumps(res["verdicts_interim"]), BUDGET[0], res["elapsed_s"], s4_res.get("status")))
    return 0


def phase_sum():
    files = sorted(os.listdir(outdir()))
    sumry = {"tag": TAG, "intent": INTENT, "now": iso(), "budget_used": BUDGET[0],
             "files": files}
    for f in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl", "fires_s4.jsonl"):
        p = os.path.join(outdir(), f)
        if os.path.exists(p):
            rows = [json.loads(l) for l in open(p) if l.strip()]
            sumry[f] = {"n": len(rows),
                        "http_200": sum(1 for r in rows if r.get("http") == 200),
                        "http_429": sum(1 for r in rows if r.get("http") == 429),
                        "chars": sum(r.get("chars") or 0 for r in rows)}
    json.dump(sumry, open(os.path.join(outdir(), "SUMMARY.json"), "w"), indent=1)
    log("SUM %s" % json.dumps({k: v for k, v in sumry.items() if k.startswith("fires_")}))
    return 0


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    if phase == "PREFLIGHT":
        return phase_preflight()
    if phase == "WAIT":
        return phase_wait()
    if phase == "FIRE":
        return phase_fire()
    if phase == "SUM":
        return phase_sum()
    raise SystemExit("unknown phase %r" % phase)


if __name__ == "__main__":
    sys.exit(main())
