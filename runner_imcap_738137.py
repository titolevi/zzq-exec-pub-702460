#!/usr/bin/env python3
"""IMCAP runner — intent 738137 (IM cross-region local-ARN + Converse action axis + 60-lane knee).

Stages (all in-runner, no platform-side AWS):
  S0 STS self-check (<=1)
  S1 ListInferenceProfiles per region (us-east-1 <=2 pages, us-west-2 <=3 pages) — read-only,
     collect each region's own us.anthropic.claude-opus-5-5 ARN verbatim
  S2 1 fire opus via bedrock-runtime.us-west-2 + us-west-2 local ARN (T-A body template)
  S3 only if S2 200: W1 T-A 10 lanes us-east-1 local ARN; >=75s; W2 T-B 10 lanes us-west-2
     local ARN; >=75s; W3 T-C 10+10 all t=0 -> delta429 east/west
  S4 always: W4 10 Converse + 10 InvokeModel all t=0 (us-east-1 local ARN); plus 1 fable Converse
  S5 conditional (elapsed<420s and remaining>=65): W5 60 lanes us-east-1 InvokeModel
No retries anywhere. Logs carry acct_sha12 only, never plaintext.
"""
import hashlib
import json
import os
import sys
import threading
import time

import boto3
from botocore.config import Config

INTENT = os.environ.get("INTENT", "738137")
TAG = os.environ.get("TAG", "IMCAP")
CAP = int(os.environ.get("CAP", "180"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = int(os.environ.get("MARGIN", "60"))
SPACING = float(os.environ.get("TRIAL_SPACING", "75"))
REGION_E = "us-east-1"
REGION_W = "us-west-2"
PROFILE_ID = "us.anthropic.claude-opus-5-5"
FABLE_ID = "us.anthropic.claude-fable-5-2"
IM_MAXTOK = 4096
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, os.environ.get("OUT_DIR", "out"))
FILES = os.path.join(HERE, "files")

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


def roster():
    raw = os.environ.get("IMCAP_KEYS") or ""
    if not raw:
        raise SystemExit("IMCAP_KEYS missing")
    d = json.loads(raw)
    return d


def read_roster():
    d = roster()
    c = d.get("cands") or []
    if not c:
        raise SystemExit("no cands")
    return c


CL = {}


def client(c, service="bedrock-runtime", region=REGION_E):
    k = (c["acct"], service, region)
    if k not in CL:
        CL[k] = boto3.client(
            service, region_name=region,
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 0, "mode": "standard"},
                          connect_timeout=8, read_timeout=150,
                          max_pool_connections=96))
    return CL[k]


def _err_of(exc):
    try:
        r = exc.response
        e = r.get("Error", {}) or {}
        return (e.get("Code") or "", (e.get("Message") or "")[:900],
                (r.get("ResponseMetadata", {}) or {}).get("HTTPStatusCode"))
    except Exception:
        return (type(exc).__name__, str(exc)[:900], None)


def fire_im(c, model_id, kind, stage, lane=0, trial="-", target=None, region=REGION_E, extra=None):
    n = count_call()
    rec = {"tag": TAG, "stage": stage, "trial": trial, "lane": lane, "region": region,
           "api": "invoke_model", "kind": kind, "model": model_id,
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
    log("FIRE %s/%s lane=%02d %s model=%s.. http=%s chars=%s lat=%ss err=%s" % (
        stage, trial, lane, region, model_id[-46:], rec.get("http"), rec.get("chars"),
        rec.get("lat"), (rec.get("err_code") or "")[:40]))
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
    log("FIRE %s/%s lane=%02d %s converse model=%s.. http=%s chars=%s lat=%ss err=%s" % (
        stage, trial, lane, region, model_id[-46:], rec.get("http"), rec.get("chars"),
        rec.get("lat"), (rec.get("err_code") or "")[:40]))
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
        blob = json.dumps(p, ensure_ascii=False).lower()
        if needle.lower() in blob:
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
    write_fire("fires_sts.jsonl", rec)
    log("STS acct_sha12=%s http=%s arn_tail=%s" % (rec.get("acct_out_sha12"), rec.get("http"),
                                                  rec.get("arn_tail")))
    return rec


def barrier(c, lane_specs, stage, trial, target):
    threads = []
    for j, (reg, model) in enumerate(lane_specs):
        th = threading.Thread(target=fire_im, args=(c, model, "big", stage),
                              kwargs={"lane": j, "trial": trial, "target": target, "region": reg})
        th.start()
        threads.append(th)
    hot = max(5.0, min(250.0, deadline_epoch() - time.time()))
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
            "errs": sorted({(r.get("err_code") or "") for r in rows if r.get("http") not in (200, 429)})[:6]}


def phase_preflight():
    cs = read_roster()
    main = cs[0]
    plan = {"intent": INTENT, "tag": TAG, "t0": int(t0_epoch()), "t0_iso": iso(t0_epoch()),
            "deadline_off": DEADLINE_OFF, "cap": CAP, "spacing": SPACING,
            "regions": [REGION_E, REGION_W], "framing_len": FRAMING_LEN,
            "framing_sha12": FRAMING_SHA12, "now": iso()}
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
    west_pages, west_profs = list_profiles_region(main, REGION_W, 3)
    east_opus = pick(east_profs, "claude-opus-5-5")
    west_opus = pick(west_profs, "claude-opus-5-5")
    east_fable = pick(east_profs, "claude-fable-5-2") or pick(east_profs, "claude-fable")
    census = {"east": {"region": REGION_E, "n": len(east_profs), "pages": len(east_pages),
                       "opus": east_opus, "fable": east_fable,
                       "ids": [p.get("id") for p in east_profs]},
              "west": {"region": REGION_W, "n": len(west_profs), "pages": len(west_pages),
                       "opus": west_opus, "ids": [p.get("id") for p in west_profs]}}
    json.dump(census, open(os.path.join(outdir(), "census.json"), "w"), indent=1, ensure_ascii=False)
    sel = {"east_arn": (east_opus or {}).get("arn"), "west_arn": (west_opus or {}).get("arn"),
           "east_id": (east_opus or {}).get("id"), "west_id": (west_opus or {}).get("id"),
           "east_source": "arn" if east_opus and east_opus.get("arn") else "plainid_default",
           "west_source": "arn" if west_opus and west_opus.get("arn") else "plainid_fallback",
           "east_model": (east_opus or {}).get("arn") or PROFILE_ID,
           "west_model": (west_opus or {}).get("arn") or PROFILE_ID,
           "fable_model": (east_fable or {}).get("arn") or FABLE_ID,
           "east_n_profiles": len(east_profs), "west_n_profiles": len(west_profs)}
    json.dump(sel, open(os.path.join(outdir(), "selection.json"), "w"), indent=1, ensure_ascii=False)
    log("SEL east=%s west=%s fable=%s" % ((sel["east_arn"] or "-")[-70:],
                                         (sel["west_arn"] or "-")[-70:],
                                         (sel["fable_model"] or "-")[-50:]))
    res["s1"] = {"east_pages": len(east_pages), "east_n": len(east_profs),
                 "west_pages": len(west_pages), "west_n": len(west_profs),
                 "east_has_opus": bool(east_opus), "west_has_opus": bool(west_opus),
                 "east_opus_arn": sel["east_arn"], "west_opus_arn": sel["west_arn"],
                 "east_opus_id": sel["east_id"], "west_opus_id": sel["west_id"]}
    # S2
    s2 = fire_im(main, sel["west_model"], "big", "S2", trial="west_accept", region=REGION_W,
                 extra={"model_source": sel["west_source"]})
    s2_res = {k: s2.get(k) for k in ("http", "chars", "err_code", "err_msg", "reqid", "lat",
                                     "region", "model", "model_source", "in_tok", "out_tok")}
    json.dump(s2_res, open(os.path.join(outdir(), "s2_result.json"), "w"), indent=1,
              ensure_ascii=False)
    res["s2"] = s2_res
    # S3 (only if S2 200)
    start3 = None
    if s2.get("http") == 200:
        start1 = time.time() + 2
        barrier(main, [(REGION_E, sel["east_model"])] * 10, "S3", "T-A", start1)
        start2 = max(start1 + SPACING, time.time() + 5)
        barrier(main, [(REGION_W, sel["west_model"])] * 10, "S3", "T-B", start2)
        start3 = max(start2 + SPACING, time.time() + 5)
        lanes = [(REGION_E, sel["east_model"])] * 10 + [(REGION_W, sel["west_model"])] * 10
        barrier(main, lanes, "S3", "T-C", start3)
        rows = read_fires("fires_s3.jsonl")
        ta = [r for r in rows if r.get("trial") == "T-A"]
        tb = [r for r in rows if r.get("trial") == "T-B"]
        tc = [r for r in rows if r.get("trial") == "T-C"]
        st = {"T-A": stats(ta), "T-B": stats(tb), "T-C": stats(tc),
              "T-C-east": stats([r for r in tc if r.get("region") == REGION_E]),
              "T-C-west": stats([r for r in tc if r.get("region") == REGION_W])}
        de = round(((st["T-C-east"].get("rate429") or 0) - (st["T-A"].get("rate429") or 0)) * 100, 2)
        dw = round(((st["T-C-west"].get("rate429") or 0) - (st["T-B"].get("rate429") or 0)) * 100, 2)
        mx = max(de, dw)
        if mx <= 10:
            wv = "IMCAP_WEST_INDEPENDENT"
        elif mx > 15:
            wv = "IMCAP_WEST_SHARED"
        else:
            wv = "IMCAP_WEST_AMBIGUOUS"
        s3_res = {"status": "DONE", "stats": st, "delta429_east_pp": de, "delta429_west_pp": dw,
                  "west_verdict": wv,
                  "caveat": "delta criterion informative only if any 429 appears; raw stats recorded"}
    else:
        s3_res = {"status": "SKIPPED_S2_NOT_200", "s2_http": s2.get("http"),
                  "west_verdict": "IMCAP_WEST_UNSUPPORTED",
                  "reason": "west local ARN did not accept; region axis closed on ARN binding"}
    json.dump(s3_res, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
    res["s3"] = s3_res
    # S4 (always): action axis — 10 Converse + 10 InvokeModel all t=0 on us-east-1 local ARN
    start4 = max((start3 + SPACING) if start3 else 0, time.time() + 5)
    threads = []
    for j in range(20):
        if j < 10:
            th = threading.Thread(target=fire_converse,
                                  args=(main, sel["east_model"], "S4"),
                                  kwargs={"lane": j, "trial": "W4-conv", "target": start4,
                                          "region": REGION_E, "content": PROMPT,
                                          "max_tokens": IM_MAXTOK})
        else:
            th = threading.Thread(target=fire_im, args=(main, sel["east_model"], "big", "S4"),
                                  kwargs={"lane": j, "trial": "W4-im", "target": start4,
                                          "region": REGION_E})
        th.start()
        threads.append(th)
    hot = max(5.0, min(250.0, deadline_epoch() - time.time()))
    for th in threads:
        th.join(timeout=hot)
    # fable Converse (single, after W4) — record data-retention-mode verbatim, no retry
    fb = fire_converse(main, sel["fable_model"], "S4", lane=99, trial="fable-conv",
                       region=REGION_E, content="Compute 17*23 and reply with just the number.",
                       max_tokens=32)
    rows4 = read_fires("fires_s4.jsonl")
    conv = [r for r in rows4 if r.get("trial") == "W4-conv"]
    im4 = [r for r in rows4 if r.get("trial") == "W4-im"]
    st_conv, st_im4 = stats(conv), stats(im4)
    ta_rows = [r for r in read_fires("fires_s3.jsonl") if r.get("trial") == "T-A"]
    ta_base = (stats(ta_rows).get("rate429") or 0) if ta_rows else 0
    dim = round(((st_im4.get("rate429") or 0) - ta_base) * 100, 2)
    if s2.get("http") != 200:
        cv = "IMCAP_CONV_UNCALIBRATED"
    elif dim <= 10:
        cv = "IMCAP_CONV_INDEPENDENT"
    elif dim > 15:
        cv = "IMCAP_CONV_SHARED"
    else:
        cv = "IMCAP_CONV_AMBIGUOUS"
    s4_res = {"status": "DONE", "W4": {"conv": st_conv, "im": st_im4},
              "ta429_baseline": ta_base, "delta_im429_pp": dim, "conv_verdict": cv,
              "fable_converse": {k: fb.get(k) for k in ("http", "chars", "err_code", "err_msg",
                                                        "lat", "model", "reqid")},
              "caveat": "converse and invoke_model both use XL framing (24148 chars) for symmetric load"}
    json.dump(s4_res, open(os.path.join(outdir(), "s4_result.json"), "w"), indent=1,
              ensure_ascii=False)
    res["s4"] = s4_res
    # interim FINAL (safety: keep west/conv verdicts even if S5 overruns the 540s step)
    res["fire_end"] = iso()
    res["elapsed"] = round(time.time() - t_start, 1)
    res["budget_used"] = BUDGET[0]
    res["verdicts"] = {"west": (res.get("s3") or {}).get("west_verdict"),
                       "conv": (res.get("s4") or {}).get("conv_verdict"),
                       "s5_knee": None}
    res["interim"] = True
    json.dump(res, open(os.path.join(outdir(), "FINAL.json"), "w"), indent=1, ensure_ascii=False)
    # S5 conditional: 60 lanes us-east-1 InvokeModel
    elapsed = time.time() - t_start
    remaining = CAP - BUDGET[0]
    if elapsed < 420 and remaining >= 65:
        start5 = time.time() + 2
        barrier(main, [(REGION_E, sel["east_model"])] * 60, "S5", "W5-knee60", start5)
        rows5 = read_fires("fires_s5.jsonl")
        st5 = stats([r for r in rows5 if r.get("trial") == "W5-knee60"])
        s5_res = {"status": "DONE", "stats": st5,
                  "profmax_40lane_chars_s_baseline": 6448.7,
                  "knee_touched": bool(st5.get("throttle")),
                  "ratio_vs_40lane": (round(st5["chars_s"] / 6448.7, 2)
                                      if st5.get("chars_s") else None)}
    else:
        s5_res = {"status": "SKIP", "elapsed": round(elapsed, 1), "remaining": remaining,
                  "rule": "elapsed<420s and remaining>=65"}
    json.dump(s5_res, open(os.path.join(outdir(), "s5_result.json"), "w"), indent=1)
    res["s5"] = s5_res
    res["fire_end"] = iso()
    res["elapsed"] = round(time.time() - t_start, 1)
    res["budget_used"] = BUDGET[0]
    res["verdicts"] = {"west": (res.get("s3") or {}).get("west_verdict"),
                       "conv": (res.get("s4") or {}).get("conv_verdict"),
                       "s5_knee": (res.get("s5") or {}).get("status") == "DONE" and
                                   bool((res.get("s5") or {}).get("knee_touched"))}
    res["interim"] = False
    json.dump(res, open(os.path.join(outdir(), "FINAL.json"), "w"), indent=1, ensure_ascii=False)
    log("FIRE_DONE elapsed=%.1fs budget=%d/%d verdicts=%s" % (
        res["elapsed"], BUDGET[0], CAP, json.dumps(res["verdicts"], ensure_ascii=False)))
    return 0


def phase_sum():
    summary = {"tag": TAG, "intent": INTENT, "at": iso()}
    for f in sorted(os.listdir(outdir())) if os.path.isdir(outdir()) else []:
        if f.startswith("fires_") and f.endswith(".jsonl"):
            rows = read_fires(f)
            from collections import Counter
            summary.setdefault("files", {})[f] = {
                "n": len(rows),
                "http": dict(Counter(str(r.get("http")) for r in rows)),
                "trials": sorted({str(r.get("trial")) for r in rows})[:10]}
    jp = os.path.join(outdir(), "FINAL.json")
    if os.path.exists(jp):
        fd = json.load(open(jp))
        summary.update({"elapsed": fd.get("elapsed"), "budget_used": fd.get("budget_used"),
                        "verdicts": fd.get("verdicts")})
    else:
        summary["FINAL_missing"] = True
    json.dump(summary, open(os.path.join(outdir(), "SUMMARY.json"), "w"), indent=1,
              ensure_ascii=False)
    log("SUM", json.dumps({k: summary.get(k) for k in ("elapsed", "budget_used", "verdicts",
                                                       "FINAL_missing")}, ensure_ascii=False))
    for f, v in (summary.get("files") or {}).items():
        log("  %s n=%d http=%s" % (f, v["n"], v["http"]))
    return 0


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "FIRE").upper()
    if phase == "PREFLIGHT":
        return phase_preflight()
    if phase == "WAIT":
        return phase_wait()
    if phase == "FIRE":
        return phase_fire()
    if phase == "SUM":
        return phase_sum()
    raise SystemExit("unknown phase %s" % phase)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SystemExit:
        raise
    except Exception as exc:
        import traceback
        traceback.print_exc()
        print("FATAL", type(exc).__name__, str(exc)[:300], flush=True)
        sys.exit(1)
