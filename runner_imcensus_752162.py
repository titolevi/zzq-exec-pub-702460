#!/usr/bin/env python3
"""IMCENSUS-1 (intent 752162): full-fleet IM (bedrock-runtime InvokeModel) census on
opus-5-5 / fable-5-2 + historical IM-capable recheck. GH-runner only; platform side
zero AWS / zero relay. Stages: S0 STS -> S1 bare IM us-east-1 x2 models -> S2 any IM200
account 8-region x2 expansion + same-moment OP control -> S3 gold 8-region x2 IM re-probe
+ gmas/B/C us-west-2/eu-west-1 supplement. Judge left to P00-IMCENSUS-COLLECT."""
import json, os, sys, time, threading, hashlib, datetime, traceback
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor

OUT_DIR = os.environ.get("OUT_DIR", "out_imcensus")
TAG = "IMCENSUS"
INTENT = 752162
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
REGIONS8 = ["us-east-1", "us-west-2", "us-east-2", "eu-west-1", "eu-central-1",
            "eu-west-2", "eu-north-1", "ca-central-1"]
S1_REGION = "us-east-1"
OP_MODELS = ["anthropic.claude-fable-5-2", "anthropic.claude-opus-5-5"]
CAP = int(os.environ.get("CAP", "160"))
WALL_S = float(os.environ.get("WALL_S", "180"))
S2_MAX_S = float(os.environ.get("S2_MAX_S", "120"))
FIRE_HARD_S = float(os.environ.get("FIRE_HARD_S", "600"))
MAX_THREADS = int(os.environ.get("MAX_THREADS", "24"))
WAIT_SLEEP = float(os.environ.get("WAIT_SLEEP", "540"))
SYNC_T0 = int(os.environ.get("SYNC_T0") or 0)
SECRET_ENV = "IMCENSUS_KEYS"
TIMEOUT = float(os.environ.get("AWS_TIMEOUT", "25"))

SHORT_PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = ("Write a detailed technical explanation of how a B-tree index works in a "
             "relational database, covering node layout, page splits, and range scans. "
             "Be thorough and use full sentences.")

_IO_LOCK = threading.Lock()
_WRITE_LOCK = threading.Lock()
_CREDS = {}
_ROSTER = []
_FIRE_START = 0.0
_S2_START = 0.0
PROGRESS = {"fires": 0, "skipped_cap": 0}
PARSE_DIAG = {}


def now():
    return time.time()


def iso(ts=None):
    return datetime.datetime.utcfromtimestamp(ts if ts is not None else now()).strftime("%Y-%m-%dT%H:%M:%SZ")


def d12(x):
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def ensure_out():
    os.makedirs(OUT_DIR, exist_ok=True)


def wjsonl(rec, name=None):
    name = name or rec.get("file") or "fires.jsonl"
    rec = dict(rec)
    rec.pop("file", None)
    path = os.path.join(OUT_DIR, name)
    with _IO_LOCK:
        with open(path, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def read_rows(name):
    path = os.path.join(OUT_DIR, name)
    if not os.path.exists(path):
        return []
    out = []
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                pass
    return out


PUBLIC_KEYS = ("acct", "acct_sha12", "ak_sha12", "sk_sha12", "fleet", "pool_id", "role")


def load_roster():
    """Roster metadata only (sha12 of AK/SK; no plaintext key material).
    Prefer the sha12-only file written by preflight; fall back to sealed creds fields."""
    global _ROSTER
    if _ROSTER:
        return _ROSTER
    path = os.path.join(OUT_DIR, "roster_public.json")
    if os.path.exists(path):
        _ROSTER = json.load(open(path))
        return _ROSTER
    payload = _load_creds()
    _ROSTER = [{k: c.get(k) for k in PUBLIC_KEYS} for c in payload["creds"]]
    return _ROSTER


def _load_creds():
    global _CREDS
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise SystemExit("missing env " + SECRET_ENV)
    payload = json.loads(raw)
    _CREDS = {}
    for c in payload["creds"]:
        _CREDS[c["acct"]] = c
    return payload


def cred_for(c):
    return _CREDS[str(c["acct"])]


def take_fire(exempt=False):
    with _WRITE_LOCK:
        if exempt:
            PROGRESS["fires"] += 1
            return True
        if PROGRESS["fires"] >= CAP:
            PROGRESS["skipped_cap"] += 1
            return False
        PROGRESS["fires"] += 1
        return True


def fire_budget():
    return {"fires": PROGRESS["fires"], "cap": CAP, "skipped_cap": PROGRESS["skipped_cap"],
            "elapsed": round(now() - _FIRE_START, 1) if _FIRE_START else None}


def _mk_client(service, region, cred, timeout=TIMEOUT):
    import boto3
    from botocore.config import Config
    return boto3.client(service, region_name=region,
                        aws_access_key_id=cred["ak"], aws_secret_access_key=cred["sk"],
                        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                                      read_timeout=timeout, connect_timeout=10,
                                      user_agent_extra="imcensus/752162"))


def sts_check(c):
    import boto3
    from botocore.config import Config
    cr = cred_for(c)
    cli = boto3.client("sts", region_name="us-east-1", aws_access_key_id=cr["ak"],
                       aws_secret_access_key=cr["sk"],
                       config=Config(retries={"max_attempts": 1}, read_timeout=15, connect_timeout=8))
    t0 = now()
    rec = {"stage": "S0", "acct": str(c["acct"]), "acct_sha12": c["acct_sha12"],
           "fleet": c.get("fleet"), "ts": iso()}
    try:
        r = cli.get_caller_identity()
        acct = str(r.get("Account") or "")
        rec.update({"status": 200, "account": acct, "account_match": acct == str(c["acct"]),
                    "arn_user": (r.get("Arn") or "")[-60:], "lat": round(now() - t0, 3)})
    except Exception as e:
        rec.update(err4(e))
        rec["lat"] = round(now() - t0, 3)
    wjsonl(rec, "fires_s0.jsonl")
    return rec


def im_call(cli, model, prompt, max_tokens=64):
    resp = cli.invoke_model(
        modelId=model, contentType="application/json", accept="application/json",
        body=json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                         "messages": [{"role": "user", "content": prompt}]}).encode())
    raw = resp["body"].read()
    reqid = (resp.get("ResponseMetadata") or {}).get("RequestId") or ""
    txt = ""
    n_events = 0
    head = ""
    try:
        data = json.loads(raw)
        if isinstance(data.get("content"), list):
            parts = []
            for b in data["content"]:
                if isinstance(b, dict) and isinstance(b.get("text"), str):
                    parts.append(b["text"])
            txt = "".join(parts)
            n_events = len(data["content"])
        if not txt and isinstance(data.get("completion"), str):
            txt = data["completion"]; n_events = 1
        if not txt and isinstance(data.get("outputText"), str):
            txt = data["outputText"]; n_events = 1
        head = json.dumps(data, ensure_ascii=False)[:160]
    except Exception:
        txt = ""
        head = raw[:160].decode("utf-8", "replace")
    return txt, max(n_events, 1), reqid, len(raw), head


def _iter_stream(stream):
    """Yield event dicts from a botocore EventStream; tolerate dict/list shapes."""
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    return best


def parse_op_stream(resp):
    """OptimizePromptResponse.optimizedPrompt is an EventStream; event
    optimizedPromptEvent carries OptimizedPrompt.textPrompt.text (verbatim i750311)."""
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}
    parts = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__)
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 6:
                diag["event_keys"].append("/".join(keys)[:100])
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:180]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    if diag["via"] != "model_chain":
                        diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    PARSE_DIAG.clear()
    PARSE_DIAG.update(diag)
    return "".join(parts)


def op_call(cli, model, prompt, max_tokens=384):
    resp = cli.optimize_prompt(
        input={"textPrompt": {"text": prompt}},
        targetModelId=model)
    reqid = (resp.get("ResponseMetadata") or {}).get("RequestId") or ""
    txt = parse_op_stream(resp)
    return txt, PARSE_DIAG.get("n_events") or 0, reqid, len(txt), ""


def err4(e):
    rec = {}
    try:
        em = getattr(e, "response", {}) or {}
        er = em.get("Error") or {}
        rec["err"] = str(er.get("Message") or str(e))[:220]
        rec["code"] = str(er.get("Code") or "")
        rec["status"] = int((em.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0)
        rec["reqid"] = ((em.get("ResponseMetadata") or {}).get("RequestId") or "")[-16:]
    except Exception:
        rec.update({"err": str(e)[:220], "code": "", "status": 0})
    return rec


def _fire_one(cell, stage, barrier, barrier_to):
    c = cell["c"]; region = cell["region"]; model = cell["model"]; plane = cell.get("plane", "IM")
    prompt = cell.get("prompt") or (SHORT_PROMPT if plane == "IM" else XL_PROMPT)
    base = {"stage": stage, "plane": plane, "acct": str(c["acct"]), "acct_sha12": c["acct_sha12"],
            "fleet": c.get("fleet"), "region": region, "model": model, "ts": iso()}
    idx = cell.get("idx")
    if barrier is not None:
        try:
            barrier.wait(timeout=barrier_to)
        except Exception:
            base["barrier_timeout"] = True
    base["barrier_rel_ms"] = int((now() - barrier_start[0]) * 1000) if barrier_start[0] else None
    if not take_fire(exempt=(stage == "S3")):
        return None
    rec = dict(base)
    rec["retry_n"] = 0
    t0 = now()
    cr = cred_for(c)
    try:
        if plane == "OP":
            cli = _mk_client("bedrock-agent-runtime", region, cr)
            txt, nev, reqid, _blen, _head = op_call(cli, model, prompt)
            rec.update({"status": 200, "chars": len(txt), "events": nev, "via": PARSE_DIAG.get("via"),
                        "reqid": reqid[-16:], "sample": txt[:120], "body_len": None})
        else:
            cli = _mk_client("bedrock-runtime", region, cr)
            txt, nev, reqid, blen, head = im_call(cli, model, prompt)
            rec.update({"status": 200, "chars": len(txt), "events": nev, "via": "im_json",
                        "reqid": reqid[-16:], "sample": txt[:120], "body_len": blen,
                        "body_head": head})
    except Exception as e:
        rec.update(err4(e))
        if "status" not in rec:
            rec["status"] = 0
    rec["lat"] = round(now() - t0, 3)
    return rec


barrier_start = [0.0]


def wave_fire(cells, stage, barrier_to=45.0):
    global _FIRE_START
    if not cells:
        return []
    n = len(cells)
    if n > 1:
        barrier = threading.Barrier(n)
    else:
        barrier = None
    barrier_start[0] = now()
    results = [None] * n

    def run(i, cell):
        try:
            results[i] = _fire_one(cell, stage, barrier, barrier_to)
        except Exception as e:
            results[i] = {"stage": stage, "acct_sha12": cell["c"]["acct_sha12"],
                          "region": cell["region"], "model": cell["model"],
                          "status": 0, "err": "thread:" + str(e)[:160], "plane": cell.get("plane", "IM")}

    with ThreadPoolExecutor(max_workers=min(MAX_THREADS, n)) as ex:
        futs = [ex.submit(run, i, c) for i, c in enumerate(cells)]
        for f in futs:
            f.result()
    out = [r for r in results if r]
    for r in out:
        fn = {"S1": "fires_s1.jsonl", "S2": "fires_s2.jsonl", "S3": "fires_s3.jsonl"}.get(stage, "fires_misc.jsonl")
        wjsonl(r, fn)
    return out


def balanced(chunks, k):
    out = []
    n = len(chunks)
    if n == 0:
        return out
    size = (n + k - 1) // k
    for i in range(0, n, size):
        out.append(chunks[i:i + size])
    return out


def phase_s1(roster, alive):
    cells = []
    alive_set = {c["acct_sha12"] for c in alive}
    for c in roster:
        if c["acct_sha12"] not in alive_set:
            continue
        for m in MODELS:
            cells.append({"c": c, "region": S1_REGION, "model": m, "plane": "IM"})
    waves = balanced(cells, max(1, len(cells) // MAX_THREADS + (1 if len(cells) % MAX_THREADS else 0)))
    rows = []
    for wi, wv in enumerate(waves):
        if now() - _FIRE_START > WALL_S:
            wjsonl({"marker": "S1_WALL_STOP", "wave": wi, "fires": fire_budget()}, "markers_s1.jsonl")
            break
        rows.extend(wave_fire(wv, "S1", barrier_to=max(45.0, 8.0 * len(wv))))
    wjsonl({"marker": "S1_DONE", "waves": len(waves), "rows": len(rows), "budget": fire_budget()},
           "markers_s1.jsonl")
    return rows


def phase_s2(roster, alive):
    s1 = [r for r in read_rows("fires_s1.jsonl") if r.get("stage") == "S1" and r.get("plane", "IM") == "IM"]
    im200 = {r["acct_sha12"] for r in s1 if r.get("status") == 200}
    alive_map = {c["acct_sha12"]: c for c in alive}
    targets = [c for c in roster if c["acct_sha12"] in im200 and c["acct_sha12"] in alive_map]
    wjsonl({"marker": "S2_PLAN", "im200_accounts": sorted(im200), "targets": [c["acct_sha12"] for c in targets],
            "budget": fire_budget()}, "markers_s2.jsonl")
    rows = []
    for c in targets:
        if now() - _FIRE_START > FIRE_HARD_S:
            break
        if fire_budget()["fires"] + 18 > CAP:
            wjsonl({"marker": "S2_CAP_STOP", "acct_sha12": c["acct_sha12"], "budget": fire_budget()},
                   "markers_s2.jsonl")
            break
        if _S2_START and now() - _S2_START > S2_MAX_S:
            wjsonl({"marker": "S2_WALL_STOP", "budget": fire_budget()}, "markers_s2.jsonl")
            break
        cells = [{"c": c, "region": r, "model": m, "plane": "IM"} for r in REGIONS8 for m in MODELS]
        cells += [{"c": c, "region": S1_REGION, "model": m, "plane": "OP"} for m in OP_MODELS]
        rows.extend(wave_fire(cells, "S2", barrier_to=60.0))
    wjsonl({"marker": "S2_DONE", "rows": len(rows), "budget": fire_budget()}, "markers_s2.jsonl")
    return rows


def phase_s3(roster, alive):
    alive_map = {c["acct_sha12"]: c for c in alive}
    by_fleet = {}
    for c in roster:
        by_fleet.setdefault(c.get("fleet"), []).append(c)
    cells = []
    golds = by_fleet.get("gold") or []
    for c in golds:
        if c["acct_sha12"] in alive_map:
            cells += [{"c": c, "region": r, "model": m, "plane": "IM"} for r in REGIONS8 for m in MODELS]
    special = [c for c in roster if c.get("fleet") in ("gmas", "quarV3", "op200prev") and c["acct_sha12"] in alive_map]
    for c in special:
        cells += [{"c": c, "region": r, "model": m, "plane": "IM"}
                  for r in ("us-west-2", "eu-west-1") for m in MODELS]
    wjsonl({"marker": "S3_PLAN", "cells": len(cells), "specials": [c["acct_sha12"] for c in special],
            "gold": [c["acct_sha12"] for c in golds], "budget": fire_budget()}, "markers_s3.jsonl")
    rows = []
    for wv in balanced(cells, max(1, (len(cells) + 7) // 8)):
        if now() - _FIRE_START > FIRE_HARD_S:
            wjsonl({"marker": "S3_HARD_STOP", "budget": fire_budget()}, "markers_s3.jsonl")
            break
        rows.extend(wave_fire(wv, "S3", barrier_to=60.0))
    wjsonl({"marker": "S3_DONE", "rows": len(rows), "budget": fire_budget()}, "markers_s3.jsonl")
    return rows


def _acct_matrix(rows):
    mat = {}
    for r in rows:
        if r.get("plane", "IM") != "IM":
            continue
        a = r.get("acct_sha12"); rg = r.get("region"); m = r.get("model")
        if not a or not rg or not m:
            continue
        mat.setdefault(a, {}).setdefault(rg, {})[m] = {"status": r.get("status"), "chars": r.get("chars"),
                                                       "code": r.get("code"), "err": (r.get("err") or "")[:120]}
    return mat


def judge_from_rows(rows):
    s0 = [r for r in rows if r.get("stage") == "S0"]
    s0_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    s0_bad = [r for r in s0 if r not in s0_ok]
    p1 = [r for r in rows if r.get("stage") == "S1" and r.get("plane", "IM") == "IM" and int(r.get("retry_n") or 0) == 0]
    s2im = [r for r in rows if r.get("stage") == "S2" and r.get("plane", "IM") == "IM"]
    s3 = [r for r in rows if r.get("stage") == "S3" and r.get("plane", "IM") == "IM"]
    s2op = [r for r in rows if r.get("stage") == "S2" and r.get("plane") == "OP"]
    imrows = p1 + s2im + s3
    im200 = sorted({r["acct_sha12"] for r in imrows if r.get("status") == 200})
    im200_s1 = sorted({r["acct_sha12"] for r in p1 if r.get("status") == 200})
    zero_char_200 = sum(1 for r in imrows if r.get("status") == 200 and int(r.get("chars") or 0) == 0)
    netfail = sum(1 for r in p1 if not isinstance(r.get("status"), int) or r.get("status") <= 0)
    err_cnt = Counter()
    for r in p1:
        err_cnt[(r.get("status"), r.get("code") or "", (r.get("err") or "")[:70])] += 1
    model_stats = {m: dict(Counter(str(r.get("status")) for r in p1 if r.get("model") == m)) for m in MODELS}
    mat = _acct_matrix(imrows)
    op_by_acct = {}
    for r in s2op:
        op_by_acct.setdefault(r["acct_sha12"], []).append({"model": r.get("model"), "status": r.get("status"),
                                                           "chars": r.get("chars"), "err": (r.get("err") or "")[:100]})
    region_ok = {}
    for a, regs in mat.items():
        okr = [rg for rg, mm in regs.items() if any(v.get("status") == 200 for v in mm.values())]
        region_ok[a] = okr
    full, partial = [], []
    for a in im200:
        ok = region_ok.get(a) or []
        if len(ok) >= 6:
            full.append(a)
        else:
            partial.append(a)
    n = len(im200)
    if not s0 or not s0_ok:
        verdict = "BLOCKED"
    elif netfail > max(3, int(0.5 * len(p1))):
        verdict = "PARTIAL"
    elif not im200:
        verdict = "IM_CENSUS_ZERO"
    elif full and not partial:
        verdict = "P00_LIVE_%d" % n
    elif partial and not full:
        verdict = "P00_REGION_PARTIAL_%d" % n
    else:
        verdict = "MIXED_%d" % n
    return {"tag": TAG, "intent": INTENT, "judged_at": iso(), "verdict": verdict,
            "s0": {"rows": len(s0), "ok": len(s0_ok), "bad": len(s0_bad),
                   "bad_sha12": [r.get("acct_sha12") for r in s0_bad]},
            "s1": {"rows": len(p1), "netfail": netfail, "model_stats": model_stats,
                   "im200_s1": im200_s1, "zero_char_200": zero_char_200,
                   "top_errors": [{"status": k[0], "code": k[1], "err": k[2], "n": v}
                                  for k, v in err_cnt.most_common(10)]},
            "im200_accounts": im200, "full_region_ok": full, "partial_region_ok": partial,
            "op_control": op_by_acct, "region_matrix": mat, "region_ok": region_ok,
            "budget": fire_budget(), "rows_total": len(rows)}


def phase_sum():
    rows = []
    for fn in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl"):
        rows.extend(read_rows(fn))
    judge = judge_from_rows(rows)
    try:
        roster = load_roster()
    except Exception:
        roster = []
    final = {"judge": judge, "rows": rows, "roster": roster}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False)
    summary = {"verdict": judge["verdict"], "judged_at": judge["judged_at"],
               "s0_ok": judge["s0"]["ok"], "s1_rows": judge["s1"]["rows"],
               "im200": judge["im200_accounts"], "full": judge["full_region_ok"],
               "partial": judge["partial_region_ok"], "budget": judge["budget"]}
    with open(os.path.join(OUT_DIR, "SUMMARY.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False))
    return judge


def phase_preflight():
    ensure_out()
    payload = _load_creds()
    roster = load_roster()
    with open(os.path.join(OUT_DIR, "roster_public.json"), "w") as f:
        json.dump(roster, f, ensure_ascii=False)
    checks = []

    def ck(name, ok, info=None):
        checks.append({"check": name, "ok": bool(ok), "info": info})
        wjsonl({"marker": "CHECK", "name": name, "ok": bool(ok), "info": info}, "markers_preflight.jsonl")

    n = len(roster)
    ck("roster_size", 30 <= n <= 50, {"n": n})
    ck("roster_unique_acct", len({c["acct"] for c in roster}) == n)
    ck("roster_unique_pool", len({c.get("pool_id") for c in roster}) == n)
    bad_tail = []
    for c in roster:
        cr = _CREDS.get(str(c["acct"]))
        if not cr:
            bad_tail.append(c["acct_sha12"] + ":missing_cred")
            continue
        if not cr["ak"].startswith("AKIA") or len(cr["sk"]) != 40:
            bad_tail.append(c["acct_sha12"] + ":form")
        if cr["ak"].endswith(("PN6P", "P9NY")) or cr["sk"].startswith("YUSR") or cr["ak"].endswith("YUSR"):
            bad_tail.append(c["acct_sha12"] + ":honeypot_tail")
        if d12(cr["ak"]) != c.get("ak_sha12") or d12(cr["sk"]) != c.get("sk_sha12"):
            bad_tail.append(c["acct_sha12"] + ":sha12_mismatch")
        if d12(c["acct"]) != c["acct_sha12"]:
            bad_tail.append(c["acct_sha12"] + ":acct_sha_mismatch")
    ck("cred_form_and_sha12", not bad_tail, bad_tail[:6])
    t0env = int(payload.get("t0") or 0)
    ck("t0_match", SYNC_T0 and t0env == SYNC_T0, {"env": SYNC_T0, "payload": t0env})
    ck("t0_iso", iso(SYNC_T0) == os.environ.get("T0_UTC", ""), {"t0_iso": iso(SYNC_T0),
                                                                 "env_iso": os.environ.get("T0_UTC", "")})
    ck("fleet_mix", len({c.get("fleet") for c in roster}) >= 3,
       dict(Counter(c.get("fleet") for c in roster)))
    ok = all(c["ok"] for c in checks)
    print(json.dumps({"preflight": "PASS" if ok else "FAIL", "n": n,
                      "checks": [(c["check"], c["ok"]) for c in checks]}, ensure_ascii=False))
    if not ok:
        raise SystemExit(2)
    return True


def phase_wait():
    t0 = SYNC_T0
    left = t0 - now()
    if left is None or left <= 3:
        print(json.dumps({"wait": "already", "t0": iso(t0), "now": iso()}))
        return
    nap = min(left - 2, WAIT_SLEEP)
    print(json.dumps({"wait": "sleep", "seconds": round(nap, 1), "t0": iso(t0), "now": iso()}))
    time.sleep(max(0.0, nap))
    print(json.dumps({"wait": "done", "now": iso()}))


def phase_fire():
    global _FIRE_START, _S2_START
    ensure_out()
    _load_creds()
    roster = load_roster()
    t0 = SYNC_T0
    if t0 and now() < t0 - 120:
        time.sleep(min(t0 - now() - 120, 300))
    early = bool(t0 and now() < t0 - 120)
    wjsonl({"marker": "FIRE_START", "t0": iso(t0) if t0 else None, "now": iso(), "early": early,
            "roster_n": len(roster), "cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S},
           "markers_fire.jsonl")
    s0 = []
    for c in roster:
        s0.append(sts_check(c))
    alive_c = [c for c in roster if any(r.get("acct_sha12") == c["acct_sha12"] and r.get("status") == 200
                                       and r.get("account_match") for r in s0)]
    wjsonl({"marker": "S0_DONE", "s0_rows": len(s0), "alive": len(alive_c),
            "alive_sha12": [c["acct_sha12"] for c in alive_c]}, "markers_fire.jsonl")
    _FIRE_START = now()
    phase_s1(roster, alive_c)
    _S2_START = now()
    phase_s2(roster, alive_c)
    phase_s3(roster, alive_c)
    wjsonl({"marker": "FIRE_DONE", "budget": fire_budget()}, "markers_fire.jsonl")
    phase_sum()
    return True


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "fire"
    if cmd == "preflight":
        phase_preflight()
    elif cmd == "wait":
        phase_wait()
    elif cmd == "fire":
        phase_fire()
    elif cmd == "sum":
        ensure_out(); load_roster(); phase_sum()
    else:
        print("unknown cmd", cmd); raise SystemExit(2)


if __name__ == "__main__":
    main()
