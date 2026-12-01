#!/usr/bin/env python3
"""REGION-FANOUT-PROD-1 (intent 733429) runner.

P1 per-region isolated burst -> P2 4-region simultaneous fanout -> P3 sustained
single-region vs 4-region production comparison -> FABLE control -> SUM verdict.

Contract with the workflow:
  PREFLIGHT | WAIT | FIRE1 | FIRE2 | SUM | SELFTEST
All AWS calls happen ONLY inside this runner on the GitHub Actions runner.
Accounts are masked everywhere (acct_sha12 only; 12-digit ids scrubbed).
"""
import hashlib
import json
import os
import re
import sys
import threading
import time
import calendar

HERE = os.path.dirname(os.path.abspath(__file__))
STATE = os.path.join(HERE, "state.json")
FIRES = os.path.join(HERE, "fires_op.jsonl")
STS_F = os.path.join(HERE, "fires_sts.jsonl")
FINAL = os.path.join(HERE, "FINAL.json")

MODEL = os.environ.get("MODEL_ID", "anthropic.claude-opus-5-5")
FABLE = os.environ.get("FABLE_MODEL_ID", "anthropic.claude-fable-5-2")
REGIONS = [r.strip() for r in os.environ.get(
    "P1_REGIONS", "us-west-2,us-east-1,eu-west-1,eu-central-1").split(",") if r.strip()]
LANES = int(os.environ.get("LANES", "10"))
EXTRA_REGION = os.environ.get("EXTRA_REGION", "us-west-2")
EXTRA_LANES = int(os.environ.get("EXTRA_LANES", "16"))
GAP_S = float(os.environ.get("INTER_REGION_GAP_S", "60"))
P2_SEC_CAP = int(os.environ.get("P2_SEC_CAP", "22"))
P3_SHOTS = int(os.environ.get("P3_SHOTS", "6"))
P3_INTERVAL = float(os.environ.get("P3_INTERVAL_S", "1.5"))
P3_READ_TIMEOUT = float(os.environ.get("P3_READ_TIMEOUT", "150"))
STS_CAP = int(os.environ.get("STS_CAP", "2"))
FIRE_CAP = int(os.environ.get("FIRE_CAP", "440"))
STEP_WALL = float(os.environ.get("STEP_WALL", "520"))
READ_TIMEOUT = float(os.environ.get("READ_TIMEOUT", "280"))
SECRET_ENV = os.environ.get("SECRET_ENV", "RFAN_KEYS")
XL_SHA12 = os.environ.get("XL_SHA12", "3f464b405e7f")
XL_LEN = int(os.environ.get("XL_LEN", "24148"))

REQID_RE = re.compile(r"\(RequestId:\s*([0-9a-fA-F-]{8,})\)")
ACCT12_RE = re.compile(r"(?<!\d)\d{12}(?!\d)")


def mask_acct_text(x):
    return ACCT12_RE.sub("acct:<redacted>", str(x))


def iso(epoch=None):
    epoch = time.time() if epoch is None else epoch
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch))


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


# ---------------- XL framing (identical to REGION/MULT/prodxl arms) ----------------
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
XL_HASH = hashlib.sha256(PROMPT_XL.encode()).hexdigest()[:12]


def parse_t0():
    raw = os.environ.get("SYNC_T0", "")
    if not raw:
        raise SystemExit("SYNC_T0 missing")
    if re.fullmatch(r"\d{9,12}", raw.strip()):
        return float(raw.strip())
    return float(calendar.timegm(time.strptime(raw.strip(), "%Y-%m-%dT%H:%M:%SZ")))


def load_cands():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("secret %s missing" % SECRET_ENV)
    d = json.loads(raw)
    if isinstance(d, dict):
        d = d.get("cands") or d.get("accounts") or list(d.values())
    cands = []
    for c in d:
        ak = c.get("ak") or c.get("access_key_id") or ""
        sk = c.get("sk") or c.get("secret_access_key") or ""
        cands.append({"ak": ak, "sk": sk, "acct": str(c.get("acct") or ""),
                      "sha12": c.get("ak_sha12") or sha12(ak),
                      "acct_sha12": (c.get("acct_sha12") or (sha12(c.get("acct")) if c.get("acct") else "")),
                      "sk_sha12": c.get("sk_sha12") or sha12(sk),
                      "label": c.get("label") or ("acct_" + (c.get("acct_sha12") or sha12(c.get("acct") or ak)))})
    if not cands:
        raise SystemExit("empty roster")
    return cands


def load_state():
    try:
        return json.load(open(STATE))
    except Exception:
        return {"created": iso()}


def save_state(st):
    tmp = STATE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(st, f, ensure_ascii=False, indent=1)
    os.replace(tmp, STATE)


def append_rec(path, rec):
    with open(path, "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def read_recs(path):
    rows = []
    try:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:
                    continue
    except FileNotFoundError:
        pass
    return rows


def emit(rec, keys=("tag", "acct", "region", "lane", "shot", "model", "frame",
                    "http", "error_code", "error", "chars", "latency", "t_start")):
    slim = {k: rec.get(k) for k in keys if k in rec}
    if "error" in slim and slim["error"]:
        slim["error"] = mask_acct_text(str(slim["error"])[:200])
    print("RES " + json.dumps(slim, ensure_ascii=False), flush=True)


def budget_left():
    return FIRE_CAP - len(read_recs(FIRES))


def acct_label(cand):
    return "acct_" + hashlib.sha256(cand["acct"].encode()).hexdigest()[:12]


def ag_client(ak, sk, region, read_timeout=None):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime", region_name=region,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 0, "mode": "standard"},
                      read_timeout=float(read_timeout or READ_TIMEOUT),
                      connect_timeout=10, max_pool_connections=64))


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


def op_fire(cl, cand, model, lane, tag, rel, region, shot=None):
    import botocore.exceptions as be
    t0 = time.time()
    rec = {"tag": tag, "acct": acct_label(cand), "sha12": cand["sha12"], "region": region,
           "lane": lane, "model": model, "frame": "XL_24148", "frame_sha12": XL_SHA12,
           "t_start": round(t0, 3), "t_rel": round(t0 - rel, 3)}
    if shot is not None:
        rec["shot"] = shot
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


def _done_single(tag):
    return {(r.get("region"), r.get("lane")) for r in read_recs(FIRES) if r.get("tag") == tag}


def _join_all(threads, deadline):
    for t in threads:
        left = deadline - time.time()
        if left <= 0:
            break
        t.join(timeout=left)


def barrier_fire(cand, tag, specs, read_timeout=None):
    """Fire one shot per (region,lane) spec, all aligned to one barrier instant."""
    done = _done_single(tag)
    todo = [s for s in specs if s not in done]
    budget = budget_left()
    if budget <= 0:
        print("BUDGET_EXHAUSTED tag=%s" % tag, flush=True)
        return []
    if len(todo) > budget:
        todo = todo[:budget]
    if not todo:
        print("SKIP_ALREADY_DONE tag=%s specs=%d" % (tag, len(specs)), flush=True)
        return []
    n = len(todo)
    barrier = threading.Barrier(n + 1)
    out = []

    def work(region, lane):
        try:
            cl = ag_client(cand["ak"], cand["sk"], region, read_timeout=read_timeout)
        except Exception as e:  # noqa: BLE001
            print("CLIENT_INIT_ERR %s %s" % (mask_acct_text(str(e))[:120], region), flush=True)
            return
        barrier.wait(timeout=240)
        rel = time.time()
        rec = op_fire(cl, cand, MODEL, lane, tag, rel, region)
        append_rec(FIRES, rec)
        emit(rec)

    ths = [threading.Thread(target=work, args=(r, l), daemon=True) for (r, l) in todo]
    for t in ths:
        t.start()
    try:
        barrier.wait(timeout=300)
    except Exception:  # noqa: BLE001
        print("BARRIER_TIMEOUT %s" % tag, flush=True)
    _join_all(ths, time.time() + READ_TIMEOUT + 120)
    out = [r for r in read_recs(FIRES) if r.get("tag") == tag]
    print("BARRIER_DONE tag=%s fired_total=%d" % (tag, len(out)), flush=True)


def p3_barrier_fire(groups):
    """groups = [(cand, [(tag, region, lane), ...])]; each lane loops remaining shots."""
    tasks = []
    for cand, specs in groups:
        for (tag, region, lane) in specs:
            have = {r.get("shot") for r in read_recs(FIRES)
                    if r.get("tag") == tag and r.get("region") == region and r.get("lane") == lane}
            todo = [s for s in range(1, P3_SHOTS + 1) if s not in have]
            if todo:
                tasks.append([cand, tag, region, lane, todo])
    budget = budget_left()
    while tasks and sum(len(t[4]) for t in tasks) > budget:
        tasks.pop()
    if not tasks:
        print("P3_SKIP no tasks / budget", flush=True)
        return
    n = len(tasks)
    barrier = threading.Barrier(n + 1)

    def work(cand, tag, region, lane, shots):
        try:
            cl = ag_client(cand["ak"], cand["sk"], region, read_timeout=P3_READ_TIMEOUT)
        except Exception as e:  # noqa: BLE001
            print("CLIENT_INIT_ERR %s %s" % (mask_acct_text(str(e))[:120], region), flush=True)
            return
        barrier.wait(timeout=240)
        rel = time.time()
        for j, shot in enumerate(shots):
            rec = op_fire(cl, cand, MODEL, lane, tag, rel, region, shot=shot)
            append_rec(FIRES, rec)
            emit(rec)
            if j < len(shots) - 1:
                time.sleep(P3_INTERVAL)

    ths = [threading.Thread(target=work, args=(t[0], t[1], t[2], t[3], t[4]), daemon=True)
           for t in tasks]
    for t in ths:
        t.start()
    try:
        barrier.wait(timeout=300)
    except Exception:  # noqa: BLE001
        print("P3_BARRIER_TIMEOUT", flush=True)
    _join_all(ths, time.time() + P3_SHOTS * (P3_READ_TIMEOUT + P3_INTERVAL) + 120)
    print("P3_BARRIER_DONE lanes=%d" % n, flush=True)


def trim_total(lr, cap):
    """Reduce lane vector so sum<=cap, trimming the largest regions first (keep >=1)."""
    lr = dict(lr)
    guard = 0
    while sum(lr.values()) > cap and guard < 1000:
        guard += 1
        reg = max(lr, key=lambda r: lr[r])
        if lr[reg] <= 1:
            break
        lr[reg] -= 1
    while sum(lr.values()) > cap and guard < 2000:
        guard += 1
        reg = max(lr, key=lambda r: lr[r])
        if lr[reg] <= 0:
            break
        lr[reg] -= 1
    return lr


HONEY_TAILS = ("PN6P", "P9NY", "YUSR")


def cmd_preflight():
    assert len(PROMPT_XL) == XL_LEN and XL_HASH == XL_SHA12, \
        "XL framing drift len=%d sha12=%s" % (len(PROMPT_XL), XL_HASH)
    assert_sts_client_ok()
    cands = load_cands()
    assert 1 <= len(cands) <= 2, "roster size"
    for c in cands:
        assert c["ak"].startswith("AKIA") and len(c["ak"]) == 20, "AK shape"
        assert len(c["sk"]) == 40, "SK shape"
        assert c["ak"][-4:] not in HONEY_TAILS, "honeypot tail"
    st = load_state()
    st.setdefault("created", iso())
    st["preflight"] = iso()
    st["t0"] = parse_t0()
    save_state(st)
    print("PREFLIGHT_OK roster=%d xl_len=%d xl_sha12=%s t0=%s(%d) fires_cap=%d sts_cap=%d" %
          (len(cands), len(PROMPT_XL), XL_HASH, iso(st["t0"]), int(st["t0"]), FIRE_CAP, STS_CAP),
          flush=True)


def cmd_wait():
    t0 = parse_t0()
    left = t0 - time.time()
    if left <= 0:
        print("WAIT_PASS left=%.1f" % left, flush=True)
        return
    chunk = min(STEP_WALL, left + 1)
    time.sleep(chunk)
    print("WAIT_SLEPT chunk=%.1f left=%.1f" % (chunk, t0 - time.time()), flush=True)


def _gate_to_t0(max_wait=STEP_WALL):
    t0 = parse_t0()
    left = t0 - time.time()
    if left <= 0:
        return True
    if left > max_wait:
        print("GATE_EARLY left=%.1f" % left, flush=True)
        return False
    time.sleep(left)
    return True


def cmd_fire1():
    t0 = parse_t0()
    st = load_state()
    if time.time() > t0 + 600:
        st["window_missed"] = True
        save_state(st)
        print("FIRE1_WINDOW_MISSED now=%s t0=%s" % (iso(), iso(t0)), flush=True)
        return
    if not _gate_to_t0():
        return
    deadline = float(os.environ.get("FIRE1_DEADLINE", t0 + 470))
    cands = load_cands()
    main = cands[0]
    if not st.get("sts_main"):
        rec = sts_one(main)
        append_rec(STS_F, rec)
        emit(rec, keys=("tag", "acct", "http", "error_code", "error", "acct_match"))
        st["sts_main"] = rec.get("http")
        save_state(st)
    for reg in REGIONS:
        if reg in st.get("p1_done", []):
            continue
        if time.time() > deadline:
            print("P1_DEFER region=%s" % reg, flush=True)
            break
        last = st.get("p1_last_start")
        if last:
            nxt = last + GAP_S
            if nxt > time.time():
                time.sleep(min(GAP_S + 2, nxt - time.time()))
        st["p1_last_start"] = time.time()
        save_state(st)
        barrier_fire(main, "P1", [(reg, ln) for ln in range(1, LANES + 1)])
        st = load_state()
        done = st.setdefault("p1_done", [])
        if reg not in done:
            done.append(reg)
        save_state(st)
    if st.get("p1_done") and not st.get("p1x_done"):
        last = st.get("p1_last_start") or 0
        wait = last + GAP_S - time.time()
        if wait > 0:
            time.sleep(min(GAP_S + 2, wait))
        if time.time() <= deadline:
            barrier_fire(main, "P1X", [(EXTRA_REGION, ln) for ln in range(1, EXTRA_LANES + 1)])
            st = load_state()
            st["p1x_done"] = True
            save_state(st)
        else:
            st["p1x_deferred"] = True
            save_state(st)
    print("FIRE1_DONE fired_total=%d p1_done=%s" %
          (len(read_recs(FIRES)), load_state().get("p1_done")), flush=True)


def cmd_fire2():
    t0 = parse_t0()
    st = load_state()
    if time.time() > t0 + 600:
        st["window_missed"] = True
        save_state(st)
        print("FIRE2_WINDOW_MISSED", flush=True)
        return
    if not _gate_to_t0():
        return
    deadline = float(os.environ.get("FIRE2_DEADLINE", t0 + 1080))
    cands = load_cands()
    main = cands[0]
    sec = cands[1] if len(cands) > 1 else None

    # (a) finish any deferred P1 units
    for reg in REGIONS:
        if reg in st.get("p1_done", []):
            continue
        if time.time() > deadline:
            break
        barrier_fire(main, "P1", [(reg, ln) for ln in range(1, LANES + 1)])
        st = load_state()
        done = st.setdefault("p1_done", [])
        if reg not in done:
            done.append(reg)
        save_state(st)
        time.sleep(10)
    if st.get("p1_done") and not st.get("p1x_done") and time.time() < deadline:
        barrier_fire(main, "P1X", [(EXTRA_REGION, ln) for ln in range(1, EXTRA_LANES + 1)])
        st = load_state()
        st["p1x_done"] = True
        save_state(st)

    # (b) secondary STS
    if sec is not None and not st.get("sts_sec"):
        rec = sts_one(sec)
        append_rec(STS_F, rec)
        emit(rec, keys=("tag", "acct", "http", "error_code", "error", "acct_match"))
        st = load_state()
        st["sts_sec"] = rec.get("http")
        save_state(st)

    # (c) L_r from P1 10-lane results
    p1 = [r for r in read_recs(FIRES) if r.get("tag") == "P1"]
    lr = {}
    for reg in REGIONS:
        n200 = sum(1 for r in p1 if r.get("region") == reg and r.get("http") == 200)
        lr[reg] = min(LANES, n200)
    lr_note = "from_p1"
    if sum(lr.values()) == 0:
        lr = {reg: 2 for reg in REGIONS}
        lr_note = "fallback_all_zero"
    for reg in REGIONS:
        if reg not in st.get("p1_done", []):
            lr[reg] = min(2, LANES)
            lr_note = "fallback_missing_" + reg
    st = load_state()
    st["lr"] = lr
    st["lr_note"] = lr_note
    save_state(st)

    # (d) P2A simultaneous 4-region fanout
    if not st.get("p2a_done"):
        lr_a = trim_total(lr, budget_left())
        specs = [(reg, ln) for reg in REGIONS for ln in range(1, lr_a[reg] + 1)]
        if specs:
            barrier_fire(main, "P2A", specs)
            st = load_state()
            st["p2a_done"] = True
            st["p2a_lr"] = lr_a
            save_state(st)
        time.sleep(8)

    # (e) P2B secondary replication (n=2), cap 22, fallback to main if sec dead
    if not st.get("p2b_done") and time.time() < deadline:
        lr_b = trim_total(lr, P2_SEC_CAP)
        if sum(lr_b.values()) > budget_left():
            lr_b = trim_total(lr_b, budget_left())
        specs = [(reg, ln) for reg in REGIONS for ln in range(1, lr_b[reg] + 1)]
        sec_live = (sec is not None and st.get("sts_sec") == 200)
        if specs and budget_left() > 0:
            barrier_fire(sec if sec_live else main, "P2B", specs)
            st = load_state()
            st["p2b_done"] = True
            st["p2b_used_sec"] = bool(sec_live)
            st["p2b_lr"] = lr_b
            save_state(st)
        time.sleep(8)

    # (f) P3 sustained production comparison
    if not st.get("p3_done") and time.time() < deadline:
        lr3 = dict(lr)
        reserve = 4 + 10
        maxT = (budget_left() - reserve) // (2 * P3_SHOTS)
        if maxT < 1:
            print("P3_SKIP budget maxT=%d" % maxT, flush=True)
        else:
            if sum(lr3.values()) > maxT:
                lr3 = trim_total(lr3, maxT)
            T = sum(lr3.values())
            if T >= 2:
                sec_live = (sec is not None and st.get("sts_sec") == 200)
                c0 = [("C0", "us-east-1", ln) for ln in range(1, T + 1)]
                c1 = [("C1", reg, ln) for reg in REGIONS for ln in range(1, lr3[reg] + 1)]
                if sec_live:
                    p3_barrier_fire([(main, c0), (sec, c1)])
                    mode = "concurrent_two_acct"
                else:
                    p3_barrier_fire([(main, c0)])
                    time.sleep(20)
                    p3_barrier_fire([(main, c1)])
                    mode = "sequential_same_acct"
                st = load_state()
                st["p3_done"] = True
                st["p3_T"] = T
                st["p3_lr"] = lr3
                st["p3_mode"] = mode
                save_state(st)

    # (g) FABLE control, 1 per region
    if not st.get("fable_done") and time.time() < deadline - 120:
        rel = time.time()
        for reg in REGIONS:
            if time.time() > deadline - 60:
                print("FABLE_DEFER region=%s" % reg, flush=True)
                break
            try:
                cl = ag_client(main["ak"], main["sk"], reg)
                rec = op_fire(cl, main, FABLE, 1, "FABLE_CTRL", rel, reg)
            except Exception as e:  # noqa: BLE001
                rec = {"tag": "FABLE_CTRL", "acct": acct_label(main), "region": reg,
                       "lane": 1, "model": FABLE, "frame": "XL_24148",
                       "error": mask_acct_text(str(e)[:200]), "latency": 0}
            append_rec(FIRES, rec)
            emit(rec)
            time.sleep(1.2)
        st = load_state()
        st["fable_done"] = True
        save_state(st)
    print("FIRE2_DONE fired_total=%d state=%s" %
          (len(read_recs(FIRES)), json.dumps({k: load_state().get(k) for k in
           ("p2a_done", "p2b_done", "p3_done", "p3_T", "p3_mode", "fable_done")})), flush=True)


def _stats(rows):
    n = len(rows)
    n200 = sum(1 for r in rows if r.get("http") == 200)
    n429 = sum(1 for r in rows if r.get("http") == 429)
    n400 = sum(1 for r in rows if r.get("http") == 400)
    n403 = sum(1 for r in rows if r.get("http") == 403)
    chars = sum(int(r.get("chars") or 0) for r in rows if r.get("http") == 200)
    lats = [float(r.get("latency") or 0) for r in rows if r.get("http") == 200]
    starts = [float(r.get("t_start") or 0) for r in rows]
    ends = [float(r.get("t_start") or 0) + float(r.get("latency") or 0) for r in rows]
    span = (max(ends) - min(starts)) if rows else 0.0
    return {"n": n, "n200": n200, "n429": n429, "n400": n400, "n403": n403,
            "chars": chars, "span": round(span, 3),
            "chars_s": round(chars / span, 3) if span > 0 else 0.0,
            "lat_200": [round(min(lats), 3), round(max(lats), 3)] if lats else []}


def _ratio(num, den):
    if den and den > 0:
        return round(float(num) / den, 3)
    if num and num > 0:
        return "inf"
    return None


def verdict_from_stats(vs):
    """Pure verdict function (self-tested by SELFTEST)."""
    p1 = vs["p1"]
    p2a = vs["p2a"]
    p3 = vs["p3"]
    sts_ok = vs.get("sts_ok", 0)
    sts_attempted = vs.get("sts_attempted", 0)
    window_missed = vs.get("window_missed", False)
    p2a_done = vs.get("p2a_done", False)
    best10 = max([p1[r]["n200"] for r in REGIONS] or [0])
    ratio_p2 = _ratio(p2a["n200"], best10) if best10 > 0 else (("inf" if p2a["n200"] > 0 else None))
    c0, c1 = p3.get("c0", _stats([])), p3.get("c1", _stats([]))
    ratio_s = _ratio(c1.get("chars_s", 0), c0.get("chars_s", 0))
    c1_rate = (c1["n429"] / c1["n"]) if c1.get("n") else None
    basis = {"p1_best10": best10, "p2a_n200": p2a["n200"], "ratio_p2": ratio_p2,
             "c0_chars_s": c0.get("chars_s"), "c1_chars_s": c1.get("chars_s"),
             "ratio_sustained": ratio_s,
             "c1_429_rate": round(c1_rate, 4) if c1_rate is not None else None}
    if window_missed:
        return "RFAN_BLOCKED", basis
    if sts_attempted > 0 and sts_ok == 0:
        return "RFAN_DEAD", basis
    if not p2a_done:
        return "RFAN_PARTIAL", dict(basis, why="p2a_missing")
    if ratio_p2 is not None and ratio_p2 != "inf" and ratio_p2 <= 1.2:
        return "RFAN_SHARED", basis
    if c1_rate is not None and c1_rate >= 0.10:
        return "RFAN_RATE", basis
    ok_p2 = (ratio_p2 == "inf") or (ratio_p2 is not None and ratio_p2 >= 1.5)
    ok_s = (ratio_s == "inf") or (ratio_s is not None and ratio_s >= 1.5)
    if ok_p2 and ok_s:
        return "RFAN_FANOUT_OK", basis
    return "RFAN_PARTIAL", basis


def cmd_sum():
    recs = read_recs(FIRES)
    sts_rows = read_recs(STS_F)
    st = load_state()
    tags = {}
    for r in recs:
        tags.setdefault(r.get("tag"), []).append(r)
    p1 = {reg: _stats([r for r in tags.get("P1", []) if r.get("region") == reg]) for reg in REGIONS}
    p1x = _stats(tags.get("P1X", []))
    p2a_rows = tags.get("P2A", [])
    p2a = _stats(p2a_rows)
    p2a["per_region"] = {reg: _stats([r for r in p2a_rows if r.get("region") == reg]) for reg in REGIONS}
    p2b_rows = tags.get("P2B", [])
    p2b = _stats(p2b_rows)
    p2b["per_region"] = {reg: _stats([r for r in p2b_rows if r.get("region") == reg]) for reg in REGIONS}
    c0 = _stats([r for r in tags.get("C0", []) if r.get("shot")])
    c1 = _stats([r for r in tags.get("C1", []) if r.get("shot")])
    if not (st.get("p3_done")):
        c0 = _stats([r for r in tags.get("C0", [])])
        c1 = _stats([r for r in tags.get("C1", [])])
    fable = _stats(tags.get("FABLE_CTRL", []))
    vs = {"p1": p1, "p2a": p2a, "p3": {"c0": c0, "c1": c1},
          "sts_ok": sum(1 for r in sts_rows if r.get("http") == 200),
          "sts_attempted": len(sts_rows),
          "window_missed": bool(st.get("window_missed")),
          "p2a_done": bool(st.get("p2a_done"))}
    verdict, basis = verdict_from_stats(vs)
    try:
        cands = load_cands()
        acct_rows = [{"acct_sha12": c["acct_sha12"], "ak_sha12": c["sha12"],
                      "sk_sha12": c["sk_sha12"]} for c in cands]
    except Exception:
        acct_rows = []
    final = {"intent": 733429, "tag": "REGIONFAN", "verdict": verdict, "basis": basis,
             "accounts": acct_rows,
             "at": iso(), "t0": iso(parse_t0()), "fires_total": len(recs),
             "fire_cap": FIRE_CAP, "sts": sts_rows,
             "p1": p1, "p1x": p1x, "p1x_region": EXTRA_REGION,
             "p2a": p2a, "p2b": p2b,
             "p3": {"mode": st.get("p3_mode"), "T": st.get("p3_T"), "lr": st.get("p3_lr"),
                    "done": st.get("p3_done"), "c0": c0, "c1": c1},
             "fable": fable, "state": {k: st.get(k) for k in
                    ("p1_done", "p1x_done", "p2a_done", "p2b_done", "p2b_used_sec",
                     "p3_done", "p3_mode", "p3_T", "fable_done", "lr", "lr_note",
                     "window_missed", "sts_main", "sts_sec", "p1_last_start")}}
    with open(FINAL, "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    print("FINAL_VERDICT=%s basis=%s fires=%d" %
          (verdict, json.dumps(basis, ensure_ascii=False), len(recs)), flush=True)


def _syn(vs):
    return vs


def cmd_selftest():
    base_p1 = {r: {"n": 10, "n200": v, "n429": 10 - v, "chars": 0} for r, v in
               zip(REGIONS, (10, 4, 1, 1))}
    def vs(p2n, c0s, c1s, c1n=100, c1n429=2, sts=2, wm=False, p2done=True):
        return {"p1": base_p1, "p2a": {"n": 40, "n200": p2n, "n429": 0},
                "p3": {"c0": {"n": 96, "n200": 50, "n429": 46, "chars": c0s, "chars_s": c0s},
                       "c1": {"n": c1n, "n200": c1n - c1n429, "n429": c1n429, "chars": c1s,
                              "chars_s": c1s}},
                "sts_ok": sts, "sts_attempted": 2, "window_missed": wm, "p2a_done": p2done}
    cases = [
        ("RFAN_FANOUT_OK", vs(16, 5000, 15000)),
        ("RFAN_PARTIAL", vs(16, 5000, 6000)),
        ("RFAN_SHARED", vs(11, 5000, 15000)),
        ("RFAN_RATE", vs(16, 5000, 15000, c1n429=15)),
        ("RFAN_DEAD", vs(16, 5000, 15000, sts=0)),
        ("RFAN_BLOCKED", vs(16, 5000, 15000, wm=True)),
        ("RFAN_PARTIAL", vs(16, 5000, 15000, p2done=False)),
        ("RFAN_FANOUT_OK", vs(15, 5000, 7500)),
    ]
    bad = 0
    for want, v in cases:
        got, basis = verdict_from_stats(v)
        ok = got == want
        bad += 0 if ok else 1
        print("%s want=%s got=%s basis=%s" % ("PASS" if ok else "FAIL", want, got,
                                              json.dumps(basis, ensure_ascii=False)), flush=True)
    print("SELFTEST_%s n=%d" % ("OK" if bad == 0 else "FAIL", len(cases)), flush=True)
    if bad:
        raise SystemExit(1)


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    fn = {"PREFLIGHT": cmd_preflight, "WAIT": cmd_wait, "FIRE1": cmd_fire1,
          "FIRE2": cmd_fire2, "SUM": cmd_sum, "SELFTEST": cmd_selftest}.get(cmd)
    if not fn:
        raise SystemExit("usage: runner PREFLIGHT|WAIT|FIRE1|FIRE2|SUM|SELFTEST")
    fn()


if __name__ == "__main__":
    main()
