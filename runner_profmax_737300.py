#!/usr/bin/env python3
"""PROFMAX runner — intent 737300 (IM profile multiply / knee / dual-region probe).

Runs ONLY inside the GitHub Actions runner (zero platform-side AWS).
Stages:
  S0  STS self-check (<=2 calls)
  S1  profile census over opna46 + ext10: ListInferenceProfiles 1 call/account;
      if a real opus-5-5 profile (id/arn) is present -> InvokeModel 1 fire (XL big body)
  S2  knee on main 227859502605: IM profile 10/20/40 lanes, >=95s spacing
  S3  dual-region barrier 10(us-east-1)+10(us-west-2) t=0, + fable profile 1,
      + Converse(profile) 1, + cross-account ARN borrow 1
No retries (botocore max_attempts=1). Logs carry acct_sha12 only (never AK/SK).
"""
import hashlib
import json
import os
import sys
import threading
import time

import boto3
from botocore.config import Config

INTENT = os.environ.get("INTENT", "737300")
TAG = os.environ.get("TAG", "PROFMAX")
CAP = int(os.environ.get("CAP", "300"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "540"))
MARGIN = int(os.environ.get("MARGIN", "120"))
S1_WORKERS = int(os.environ.get("S1_WORKERS", "8"))
TIER_SPACING = int(os.environ.get("TIER_SPACING", "95"))
REGION = "us-east-1"
REGION2 = "us-west-2"
MODEL_OPUS_DEFAULT = "us.anthropic.claude-opus-5-5"
MODEL_FABLE_DEFAULT = "us.anthropic.claude-fable-5-2"
HERE = os.path.dirname(os.path.abspath(__file__))

# ---- XL framing (verbatim from i736614 runner; fact#727078) len=24148 sha12=3f464b405e7f --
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


def sha12(s):
    return hashlib.sha256(s.encode("utf-8", "replace")).hexdigest()[:12]


PROMPT = _build_xl()
assert len(PROMPT) == 24148, "XL prompt len=%d" % len(PROMPT)
assert sha12(PROMPT) == "3f464b405e7f", "XL prompt sha12=%s" % sha12(PROMPT)
PROBE_IM_TEXT = "Reply with exactly: PROFMAX-IM"
CONV_TEXT = "Reply with exactly: PROFMAX-CONVERSE"

_LOCK = threading.Lock()
BUDGET = {"n": 0}
DEADLINE = [0.0]


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t else time.time()))


def log(msg):
    print(msg[:400], flush=True)


def outdir():
    p = os.environ.get("OUT_DIR") or os.path.join(HERE, "out")
    os.makedirs(p, exist_ok=True)
    return p


def read_roster():
    raw = os.environ.get("PROFMAX_KEYS") or ""
    if not raw:
        p = os.path.join(HERE, "accounts_profmax_737300.json")
        if os.path.exists(p):
            raw = open(p).read()
    d = json.loads(raw)
    cs = d["cands"] if isinstance(d, dict) else d
    return cs


def t0_epoch():
    return float(os.environ["SYNC_T0"])


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF


def count_call():
    with _LOCK:
        BUDGET["n"] += 1
        return BUDGET["n"]


def write_fire(rel, rec):
    with _LOCK:
        with open(os.path.join(outdir(), rel), "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


_clients = {}
_clients_lock = threading.Lock()


def client(c, service="bedrock-runtime", region=REGION):
    k = (service, c["acct"], region)
    cl = _clients.get(k)
    if cl is not None:
        return cl
    with _clients_lock:
        cl = _clients.get(k)
        if cl is not None:
            return cl
        ro = 150 if service == "bedrock-runtime" else 95
        cl = boto3.client(
            service, region_name=region,
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 1, "mode": "standard"},
                          connect_timeout=15, read_timeout=ro,
                          max_pool_connections=120))
        _clients[k] = cl
        return cl


def _err_of(exc):
    err = str(exc)
    code = ""
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        code = ((resp.get("Error") or {}).get("Code") or "")
        msg = ((resp.get("Error") or {}).get("Message") or "")
        if msg:
            err = msg
        status = ((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode"))
        if status:
            code = code or ("HTTP%d" % status)
    return code, err[:600]


def _http_of(exc):
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        return ((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode"))
    return None


def fire_im(c, model_id, kind, stage, lane=0, trial=None, target=None,
            region=REGION, max_tokens=None, content=None, extra=None):
    """IM fire. kind: big | small. Returns record (never raises)."""
    n = count_call()
    rec = {"tag": TAG, "stage": stage, "trial": trial, "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group"), "region": region,
           "lane": lane, "kind": kind, "model": model_id, "fire_n": n}
    if extra:
        rec.update(extra)
    if n > CAP:
        rec.update({"http": None, "err": "CAP_SKIP"})
        write_fire("fires_%s.jsonl" % stage.lower(), rec)
        return rec
    if time.time() > deadline_epoch():
        rec.update({"http": None, "err": "DEADLINE_SKIP"})
        write_fire("fires_%s.jsonl" % stage.lower(), rec)
        return rec
    t_start = time.time()
    try:
        cl = client(c, region=region)
        if target is not None:
            d = target - time.time()
            if d > 0:
                time.sleep(d)
        t_start = time.time()
        rec.update({"t_start": iso(t_start), "t_epoch": round(t_start, 3)})
        if target is not None:
            rec["t0_off"] = round(t_start - target, 3)
        if content is None:
            content = PROMPT if kind == "big" else PROBE_IM_TEXT
        mt = max_tokens if max_tokens is not None else (4096 if kind == "big" else 64)
        rec["max_tokens"] = mt
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                           "max_tokens": mt,
                           "messages": [{"role": "user", "content": content}]})
        resp = cl.invoke_model(modelId=model_id, body=body,
                               contentType="application/json", accept="application/json")
        raw = resp["body"].read()
        j = json.loads(raw)
        text = "".join(b.get("text", "") for b in (j.get("content") or []))
        usage = j.get("usage") or {}
        rid = ((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
        rec.update({"http": 200, "chars": len(text), "reqid": rid,
                    "in_tok": usage.get("input_tokens"), "out_tok": usage.get("output_tokens"),
                    "text_sha12": sha12(text), "lat": round(time.time() - t_start, 3)})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        rec.update({"http": _http_of(exc), "err_code": code, "err": err,
                    "lat": round(time.time() - t_start, 3)})
    write_fire("fires_%s.jsonl" % stage.lower(), rec)
    log("IM  %-3s %-12s %-8s %-34s http=%s chars=%s err=%s" % (
        stage, c.get("acct_sha12"), kind, (model_id or "")[:34],
        rec.get("http"), rec.get("chars"), (rec.get("err") or "")[:80]))
    return rec


def fire_converse(c, model_id, stage, region=REGION):
    n = count_call()
    rec = {"tag": TAG, "stage": stage, "trial": "converse", "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "region": region, "kind": "converse",
           "model": model_id, "fire_n": n}
    if n > CAP or time.time() > deadline_epoch():
        rec.update({"http": None, "err": "CAP_SKIP" if n > CAP else "DEADLINE_SKIP"})
        write_fire("fires_%s.jsonl" % stage.lower(), rec)
        return rec
    t_start = time.time()
    try:
        cl = client(c, region=region)
        resp = cl.converse(modelId=model_id,
                           messages=[{"role": "user",
                                      "content": [{"text": CONV_TEXT}]}],
                           inferenceConfig={"maxTokens": 64})
        blocks = ((resp.get("output") or {}).get("message") or {}).get("content") or []
        text = "".join(b.get("text", "") for b in blocks if isinstance(b, dict))
        rid = ((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
        rec.update({"http": 200, "chars": len(text), "reqid": rid,
                    "text_sha12": sha12(text), "lat": round(time.time() - t_start, 3)})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        rec.update({"http": _http_of(exc), "err_code": code, "err": err,
                    "lat": round(time.time() - t_start, 3)})
    write_fire("fires_%s.jsonl" % stage.lower(), rec)
    log("CV  %-3s %-12s http=%s chars=%s err=%s" % (
        stage, c.get("acct_sha12"), rec.get("http"), rec.get("chars"),
        (rec.get("err") or "")[:80]))
    return rec


def ctl_call(c, stage, region=REGION):
    """ListInferenceProfiles (1 call). Returns (http, profiles[])."""
    n = count_call()
    rec = {"tag": TAG, "stage": "CTL", "trial": stage, "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group"),
           "region": region, "api": "list_inference_profiles", "fire_n": n}
    profs = []
    if n > CAP or time.time() > deadline_epoch():
        rec.update({"http": None, "err": "CAP_SKIP" if n > CAP else "DEADLINE_SKIP"})
        write_fire("fires_ctl.jsonl", rec)
        return None, []
    t_start = time.time()
    try:
        cl = client(c, service="bedrock", region=region)
        resp = cl.list_inference_profiles(maxResults=100)
        for p in (resp.get("inferenceProfileSummaries") or []):
            models = ""
            if p.get("models"):
                models = ((p["models"][0] or {}).get("modelArn") or "")
            profs.append({"id": p.get("inferenceProfileId", ""),
                          "arn": p.get("inferenceProfileArn", ""),
                          "name": p.get("inferenceProfileName"),
                          "type": p.get("type"),
                          "status": p.get("status"),
                          "model": models[-70:] if models else ""})
        rec.update({"http": 200, "n_profiles": len(profs),
                    "next": bool(resp.get("nextToken")),
                    "profiles": profs[:100],
                    "lat": round(time.time() - t_start, 3)})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        rec.update({"http": _http_of(exc), "err_code": code, "err": err,
                    "lat": round(time.time() - t_start, 3)})
    write_fire("fires_ctl.jsonl", rec)
    log("CTL %-3s %-12s http=%s n=%s err=%s" % (
        stage, c.get("acct_sha12"), rec.get("http"), rec.get("n_profiles"),
        (rec.get("err") or "")[:80]))
    return rec.get("http"), profs


def pick_profile(profs, needle):
    """Prefer exact id == us.anthropic.<needle>; else any match on id/name/model."""
    exact = "us.anthropic.%s" % needle
    for p in profs:
        if (p.get("id") or "") == exact:
            return p
    for p in profs:
        blob = " ".join([str(p.get("id") or ""), str(p.get("name") or ""),
                         str(p.get("model") or "")]).lower()
        if needle.lower() in blob:
            return p
    return None


def sts_check(c, stage="S0"):
    rec = {"tag": TAG, "stage": "STS", "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group")}
    try:
        cl = client(c, service="sts")
        ident = cl.get_caller_identity()
        rec.update({"http": 200, "ok": True, "account": ident.get("Account")})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        rec.update({"http": _http_of(exc), "ok": False, "err_code": code, "err": err})
    write_fire("fires_sts.jsonl", rec)
    log("STS %s ok=%s %s" % (c.get("acct_sha12"), rec.get("ok"), (rec.get("err") or "")[:80]))
    return rec


# ---------------------------- phases ----------------------------

def phase_preflight():
    cs = read_roster()
    assert 1 <= len(cs) <= 60, "roster size %d" % len(cs)
    ak12 = set()
    for c in cs:
        assert c.get("ak", "").startswith("AKIA"), "bad ak prefix"
        assert len(c.get("sk", "")) == 40, "bad sk len"
        assert len(c.get("ak_sha12") or "") == 12, "missing ak_sha12"
        assert c["ak_sha12"] not in ak12, "dup ak_sha12"
        ak12.add(c["ak_sha12"])
    main = [c for c in cs if c.get("group") == "main"]
    assert len(main) == 1, "need exactly 1 main"
    plan = {"tag": TAG, "intent": INTENT, "region": REGION, "region2": REGION2,
            "model_opus": MODEL_OPUS_DEFAULT, "model_fable": MODEL_FABLE_DEFAULT,
            "t0": iso(t0_epoch()), "t0_epoch": t0_epoch(),
            "deadline_off": DEADLINE_OFF, "cap": CAP, "s1_workers": S1_WORKERS,
            "tier_spacing": TIER_SPACING, "framing_len": len(PROMPT),
            "framing_sha12": sha12(PROMPT),
            "n_accounts": len(cs),
            "groups": {g: sum(1 for c in cs if c.get("group") == g)
                       for g in ("main", "opna46", "ext")}}
    json.dump(plan, open(os.path.join(outdir(), "plan.json"), "w"), indent=1)
    json.dump([{"acct": c["acct"], "acct_sha12": c["ak_sha12"],
                "group": c.get("group")} for c in cs],
              open(os.path.join(outdir(), "roster.json"), "w"), indent=1)
    with open(os.path.join(outdir(), "markers.json"), "a") as f:
        f.write(json.dumps({"ev": "preflight", "ts": iso(), "n": len(cs)}) + "\n")
    log("PREFLIGHT ok n=%d groups=%s" % (len(cs), plan["groups"]))


def phase_wait():
    target = t0_epoch() - MARGIN
    now = time.time()
    d = target - now
    log("WAIT now=%s target=%s d=%.0fs" % (iso(now), iso(target), d))
    if d > 0:
        time.sleep(min(d, 540))
    with open(os.path.join(outdir(), "markers.json"), "a") as f:
        f.write(json.dumps({"ev": "wait", "ts": iso(), "d": round(d)}) + "\n")


def s1_one(c):
    """S1 census for one non-main account: ctl 1 -> IM 1 (if opus profile)."""
    if time.time() > deadline_epoch():
        write_fire("fires_s1.jsonl", {"tag": TAG, "stage": "S1", "acct": c["acct"],
                                      "acct_sha12": c.get("ak_sha12"),
                                      "group": c.get("group"), "http": None,
                                      "err": "DEADLINE_SKIP", "trial": "census"})
        return
    http, profs = ctl_call(c, "S1")
    if http != 200:
        return
    p = pick_profile(profs, "claude-opus-5-5")
    if not p:
        write_fire("fires_s1.jsonl", {"tag": TAG, "stage": "S1", "trial": "census",
                                      "acct": c["acct"], "acct_sha12": c.get("ak_sha12"),
                                      "group": c.get("group"), "http": None,
                                      "err": "NO_OPUS_PROFILE",
                                      "n_profiles": len(profs)})
        return
    model = p.get("arn") or p.get("id")
    fire_im(c, model, "big", "S1", trial="census", region=REGION,
            extra={"ctl_id": p.get("id"), "ctl_type": p.get("type")})


def run_s1(accounts):
    """Daemon worker pool (never blocks interpreter exit past the deadline)."""
    import queue
    q = queue.Queue()
    for c in accounts:
        q.put(c)

    def worker():
        while True:
            try:
                c = q.get_nowait()
            except queue.Empty:
                return
            if time.time() > deadline_epoch():
                return
            _safe(s1_one, c)

    ths = [threading.Thread(target=worker, daemon=True) for _ in range(S1_WORKERS)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=max(0.0, deadline_epoch() - time.time()))
    with open(os.path.join(outdir(), "markers.json"), "a") as f:
        f.write(json.dumps({"ev": "s1_done", "ts": iso(),
                            "budget": BUDGET["n"]}) + "\n")


def _safe(fn, c):
    try:
        fn(c)
    except Exception as exc:  # noqa: BLE001
        write_fire("fires_s1.jsonl", {"tag": TAG, "stage": "S1",
                                      "acct": c.get("acct"),
                                      "acct_sha12": c.get("ak_sha12"),
                                      "http": None,
                                      "err": "THREAD_EXC:" + repr(exc)[:200]})


def barrier_fire(c, lanes, model, stage, trial, regions=None):
    """lanes concurrent IM big fires at one t=0 barrier; regions = list per lane or None."""
    barrier = time.time() + 3
    threads = []
    for j in range(lanes):
        reg = regions[j] if regions else REGION

        def one(j=j, reg=reg):
            fire_im(c, model, "big", stage, lane=j, trial=trial,
                    target=barrier, region=reg)

        t = threading.Thread(target=one, daemon=True)
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=max(5.0, min(220.0, deadline_epoch() - time.time())))
    return barrier


def phase_fire():
    cs = read_roster()
    main = [c for c in cs if c.get("group") == "main"][0]
    others = [c for c in cs if c.get("group") != "main"]
    t0 = t0_epoch()
    DEADLINE[0] = deadline_epoch()
    log("FIRE start now=%s t0=%s deadline=%s accounts=%d" % (
        iso(), iso(t0), iso(DEADLINE[0]), len(cs)))
    # fill deadline marker
    with open(os.path.join(outdir(), "markers.json"), "a") as f:
        f.write(json.dumps({"ev": "fire_start", "ts": iso()}) + "\n")

    # S0: STS <=2
    sts_check(main, "S0")
    if others:
        sts_check(others[0], "S0")

    # S2 prep: main ctl (needed for its profile ARN + fable id)
    main_http, main_profs = ctl_call(main, "S2")
    opus_p = pick_profile(main_profs, "claude-opus-5-5") if main_http == 200 else None
    fable_p = pick_profile(main_profs, "claude-fable-5-2") if main_http == 200 else None
    if fable_p is None and main_http == 200:
        fable_p = pick_profile(main_profs, "claude-fable")
    opus_model = (opus_p or {}).get("arn") or (opus_p or {}).get("id") or MODEL_OPUS_DEFAULT
    fable_model = (fable_p or {}).get("arn") or (fable_p or {}).get("id") or MODEL_FABLE_DEFAULT
    log("S2 main profile id=%s arn_present=%s fable=%s" % (
        (opus_p or {}).get("id"), bool((opus_p or {}).get("arn")),
        (fable_p or {}).get("id") if fable_p else "default"))

    # S1 in background (other accounts), S2 in main thread
    s1_thread = threading.Thread(target=run_s1, args=(others,), daemon=True)
    s1_thread.start()

    # S2 knee: 10/20/40 lanes; next tier starts >=95s after previous tier END
    tiers = [10, 20, 40]
    for N in tiers:
        now = time.time()
        start = now + (2 if N == tiers[0] else TIER_SPACING)
        if start > DEADLINE[0]:
            write_fire("fires_s2.jsonl", {"tag": TAG, "stage": "S2", "trial": "tier%d" % N,
                                          "lanes": N, "http": None, "err": "DEADLINE_SKIP",
                                          "acct": main["acct"],
                                          "acct_sha12": main.get("ak_sha12")})
            continue
        while time.time() < start - 1:
            time.sleep(0.5)
        barrier = time.time() + 1
        with open(os.path.join(outdir(), "markers.json"), "a") as f:
            f.write(json.dumps({"ev": "s2_tier", "trial": "tier%d" % N,
                                "ts": iso(), "barrier": round(barrier, 3)}) + "\n")
        barrier_fire(main, N, opus_model, "S2", "tier%d" % N)
        # record tier end
        with open(os.path.join(outdir(), "markers.json"), "a") as f:
            f.write(json.dumps({"ev": "s2_tier_end", "trial": "tier%d" % N,
                                "ts": iso()}) + "\n")

    # join S1 (bounded)
    s1_thread.join(timeout=max(1.0, DEADLINE[0] - time.time()))

    # S3
    if time.time() < DEADLINE[0] - 20:
        regions = [REGION] * 10 + [REGION2] * 10
        barrier_fire(main, 20, opus_model, "S3", "dual_region", regions=regions)
        fire_im(main, fable_model, "small", "S3", trial="fable", region=REGION)
        fire_converse(main, opus_model, "S3", region=REGION)
        # cross-account ARN borrow: main's profile id/arn fired from 1 other account
        target = None
        for c in others:
            if c.get("group") == "ext":
                target = c
                break
        if target is None:
            target = others[0]
        fire_im(target, opus_model, "small", "S3", trial="xacct_arn", region=REGION,
                extra={"borrowed_from": main.get("ak_sha12")})
    else:
        write_fire("fires_s3.jsonl", {"tag": TAG, "stage": "S3", "http": None,
                                      "err": "DEADLINE_SKIP", "acct": main["acct"],
                                      "acct_sha12": main.get("ak_sha12")})

    with open(os.path.join(outdir(), "markers.json"), "a") as f:
        f.write(json.dumps({"ev": "fire_done", "ts": iso(),
                            "budget": BUDGET["n"]}) + "\n")
    log("FIRE done budget=%d/%d" % (BUDGET["n"], CAP))


def _read_rows():
    rows = []
    for fn in ("fires_sts.jsonl", "fires_ctl.jsonl", "fires_s1.jsonl",
               "fires_s2.jsonl", "fires_s3.jsonl"):
        p = os.path.join(outdir(), fn)
        if not os.path.exists(p):
            continue
        for line in open(p):
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:  # noqa: BLE001
                pass
    return rows


def _is_im(r):
    return r.get("kind") in ("big", "small")


def phase_sum():
    rows = _read_rows()
    im = [r for r in rows if _is_im(r)]
    s1 = [r for r in im if r.get("stage") == "S1"]
    s1_200 = [r for r in s1 if r.get("http") == 200]
    s1_accts = sorted({r.get("acct_sha12") for r in s1_200})
    s2 = [r for r in im if r.get("stage") == "S2"]
    s3 = [r for r in im if r.get("stage") == "S3"]
    conv = [r for r in rows if r.get("kind") == "converse"]

    def agg(rs):
        out = {}
        for r in rs:
            k = str(r.get("trial"))
            d = out.setdefault(k, {"n": 0, "http200": 0, "http429": 0,
                                   "other": 0, "chars": 0, "regions": {}})
            d["n"] += 1
            if r.get("http") == 200:
                d["http200"] += 1
                d["chars"] += int(r.get("chars") or 0)
            elif r.get("http") == 429 or "Throttling" in str(r.get("err_code") or ""):
                d["http429"] += 1
            else:
                d["other"] += 1
            reg = r.get("region")
            rd = d["regions"].setdefault(reg, {"n": 0, "http200": 0, "http429": 0})
            rd["n"] += 1
            if r.get("http") == 200:
                rd["http200"] += 1
            elif r.get("http") == 429 or "Throttling" in str(r.get("err_code") or ""):
                rd["http429"] += 1
        return out

    s3_dual = [r for r in s3 if r.get("trial") == "dual_region"]
    s3_single = [r for r in s3 if r.get("trial") in ("fable", "xacct_arn")]
    summary = {"tag": TAG, "intent": INTENT, "budget": BUDGET["n"], "cap": CAP,
               "n_rows": len(rows), "n_im": len(im),
               "s1": {"n": len(s1), "im200": len(s1_200), "accts_200": s1_accts,
                      "acct_200_n": len(s1_accts),
                      "reject_categories": {}},
               "s2": agg(s2), "s3_dual": agg(s3_dual), "s3_single": agg(s3_single),
               "converse": [{"http": r.get("http"), "chars": r.get("chars"),
                             "err": (r.get("err") or "")[:120]} for r in conv],
               "t0": iso(t0_epoch()), "ts": iso()}
    # reject categories
    from collections import Counter
    cats = Counter()
    for r in s1:
        e = r.get("err") or ""
        if r.get("http") == 200:
            continue
        if "Operation not allowed" in e:
            cats["Operation-not-allowed"] += 1
        elif "inference profile" in e:
            cats["needs-inference-profile"] += 1
        elif "Quarantine" in e or "explicit deny" in e:
            cats["QuarantineV2-deny"] += 1
        elif r.get("err") in ("NO_OPUS_PROFILE", "CAP_SKIP", "DEADLINE_SKIP"):
            cats[r["err"]] += 1
        else:
            cats["other:" + (r.get("err_code") or "?")] += 1
    summary["s1"]["reject_categories"] = dict(cats)

    # pre-verdict (the COLLECT arm does the formal 5-way)
    def rate429(d):
        n = d.get("n") or 0
        return (d.get("http429", 0) / n) if n else None
    pv = "PARTIAL"
    if not im:
        pv = "BLOCKED"
    elif len(s1_accts) >= 2:
        pv = "PROFMAX_MULTI"
    else:
        t40 = summary["s2"].get("tier40") or {}
        t10 = summary["s2"].get("tier10") or {}
        dual = summary["s3_dual"].get("dual_region") or {}
        if t40.get("n") and (rate429(t40) or 0) >= 0.9:
            pv = "PROFMAX_SHARED"
        elif (t10.get("http200") or 0) > 0 and dual.get("n"):
            pv = "PROFMAX_KNEE"
        elif s1 and all(r.get("http") != 200 for r in s1):
            pv = "PROFMAX_PROFILE_ONLY"
    summary["pre_verdict"] = pv
    json.dump(summary, open(os.path.join(outdir(), "FINAL.json"), "w"), indent=1)
    log("SUM budget=%d s1_200=%d pre=%s" % (BUDGET["n"], len(s1_200), pv))


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    if phase == "PREFLIGHT":
        phase_preflight()
    elif phase == "WAIT":
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    else:
        raise SystemExit("usage: runner_profmax_737300.py PREFLIGHT|WAIT|FIRE|SUM")


if __name__ == "__main__":
    main()
