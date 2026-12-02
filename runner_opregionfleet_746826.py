#!/usr/bin/env python3
"""OPREGIONFLEET-1 runner (intent 746826).

Population x region cross product on the OptimizePrompt (OP) plane:
  S0 STS per account
  S1 allowlist census: alive accounts x 6 regions x 1 bare fable-5-2, one global barrier
  S2 per-account region count (offline) + S3 selection (m>=4, fleet round-robin)
  S3 amplification endgame: one barrier per account with FAN 6x5 vs CTRL30 vs CTRL5
  S4 aggregate chars/s + daily Sigma.

Runs ONLY inside the GitHub Actions runner (platform side has zero AWS calls).
Logs only acct/acct_sha12/ak_sha12/sk_sha12, never plaintext AK/SK.
"""
import json, os, sys, time, threading, hashlib, calendar
from datetime import datetime, timezone

INTENT = 746826
TAG = "OPREGIONFLEET"
SECRET_ENV = "OPREGIONFLEET_KEYS"
T0_UTC = "2026-12-03T04:05:00Z"
REGIONS = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1", "eu-west-2", "eu-central-1"]
MODEL = "anthropic.claude-fable-5-2"
OUT_DIR = os.environ.get("OUT_DIR", "out_opregionfleet")
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
CAP = int(os.environ.get("CAP", "900"))
WALL_S = int(os.environ.get("WALL_S", "480"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "560"))
GATE_HARD_S = int(os.environ.get("GATE_HARD_S", "900"))
S1_BARRIER_TO = int(os.environ.get("S1_BARRIER_TO", "180"))
S3_BARRIER_TO = int(os.environ.get("S3_BARRIER_TO", "120"))
S3_MAX_ACCTS = int(os.environ.get("S3_MAX_ACCTS", "6"))
S3_FAN_LANES = 5
S3_CTRL_LANES = 30
S3_CTRL5_LANES = 5
READ_TO_S1 = int(os.environ.get("READ_TO_S1", "45"))
READ_TO_S3 = int(os.environ.get("READ_TO_S3", "90"))

SHORT_PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = ("You are a long-form technical writer. Write an exhaustive, detailed chapter about "
             "distributed systems observability. Cover metrics, logs, traces, sampling, cardinality, "
             "SLOs, alerting, incident response and cost trade-offs. Use headings and bullet points. "
             "Produce as much useful text as you can within the token budget.")
XL_PROMPT2 = ("You are a senior SRE writing an internal runbook. Produce a very long, detailed section on "
              "multi-region failover drills: prerequisites, traffic shifting, data replication checks, "
              "rollback criteria, verification steps, and postmortem templates. Use numbered steps and "
              "tables where helpful. Maximize output length within the token budget.")

os.makedirs(OUT_DIR, exist_ok=True)
_state_lock = threading.Lock()
_write_lock = threading.Lock()
_fire_no = 0
_s2_start = None
_fire_start = None
_chars_total = 0
_ok_total = 0
_n429 = 0


def now():
    return time.time()


def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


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
    texts = []
    for ev in resp.get("optimizedPrompt", []) or []:
        try:
            texts.append(ev["optimizedPromptEvent"]["optimizedPrompt"]["textPrompt"]["text"])
        except Exception:
            continue
    return "".join(texts)


def emit(fname, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with _write_lock:
        with open(os.path.join(OUT_DIR, fname), "a") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_rows(fname):
    p = os.path.join(OUT_DIR, fname)
    if not os.path.exists(p):
        return []
    rows = []
    for line in open(p):
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except Exception:
            pass
    return rows


def load_sealed():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise RuntimeError("%s secret missing" % SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if not (1 <= len(creds) <= 120):
        raise RuntimeError("sealed creds count out of range: %d" % len(creds))
    seen = set()
    for c in creds:
        ak, sk = c.get("ak", ""), c.get("sk", "")
        if len(ak) != 20 or len(sk) != 40:
            raise RuntimeError("bad ak/sk shape for %s" % c.get("acct_sha12"))
        if ak[-4:] in ("PN6P", "P9NY", "YUSR"):
            raise RuntimeError("honeypot tail in sealed payload")
        if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
            raise RuntimeError("sha12 mismatch in sealed payload")
        if c["acct"] in seen:
            raise RuntimeError("dup acct in sealed payload")
        seen.add(c["acct"])
    return d, creds


def client_ar(region, ak, sk, read_to):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=read_to)
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)


def op_call(cli, model, text):
    t0 = now()
    resp = cli.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=model)
    lat = now() - t0
    return parse_op_stream(resp), str((resp.get("ResponseMetadata") or {}).get("RequestId") or ""), lat


def sts_check(c):
    row = {"stage": "S0", "action": "sts:GetCallerIdentity", "ts": iso(),
           "acct": c["acct"], "acct_sha12": sha12(c["acct"]), "fleet": c.get("fleet", "")}
    try:
        import boto3
        from botocore.config import Config
        cli = boto3.client("sts", aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                           region_name="us-east-1",
                           config=Config(connect_timeout=10, read_timeout=20, retries={"max_attempts": 0}))
        resp = cli.get_caller_identity()
        acct = str(resp.get("Account") or "")
        row.update({"status": 200, "account_match": acct == c["acct"], "sts_acct_sha12": sha12(acct),
                    "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")})
    except Exception as e:
        http, code, msg, reqid = err4(e)
        row.update({"status": http, "code": code, "err": msg, "reqid": reqid, "account_match": False})
    return row


def take_fire():
    global _fire_no
    with _state_lock:
        if _fire_no >= CAP:
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            return False
        if _s2_start is not None and (now() - _s2_start) >= WALL_S:
            return False
        _fire_no += 1
        return True


def progress():
    with _state_lock:
        return {"fire_no": _fire_no, "chars": _chars_total, "ok": _ok_total, "n429": _n429}


def acc_stats(ok=False, chars=0, r429=False):
    global _chars_total, _ok_total, _n429
    with _state_lock:
        if ok:
            _ok_total += 1
        if chars:
            _chars_total += chars
        if r429:
            _n429 += 1


def phase_preflight():
    d, creds = load_sealed()
    assert int(d.get("t0", 0)) == SYNC_T0, "t0 mismatch sealed vs env"
    assert int(calendar.timegm(datetime.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ").timetuple())) == SYNC_T0
    fleet_counts = {"opresid": sum(1 for c in creds if c.get("fleet") == "opresid"),
                    "opfleet4": sum(1 for c in creds if c.get("fleet") == "opfleet4")}
    print(json.dumps({"phase": "PREFLIGHT", "intent": INTENT, "n": len(creds), "fleet": fleet_counts,
                      "acct_sha12_head": [sha12(c["acct"]) for c in creds][:5],
                      "regions": REGIONS, "model": MODEL, "cap": CAP, "wall": WALL_S,
                      "t0_utc": T0_UTC, "sync_t0": SYNC_T0,
                      "read_to_s1": READ_TO_S1, "read_to_s3": READ_TO_S3, "s3_max_accts": S3_MAX_ACCTS},
                     ensure_ascii=False))
    for c in creds:
        print("PREFLIGHT_ROW acct_sha12=%s ak_sha12=%s sk_sha12=%s fleet=%s" %
              (sha12(c["acct"]), c["ak_sha12"], c["sk_sha12"], c.get("fleet", "")))


def phase_wait():
    left = SYNC_T0 - now()
    slp = max(0.0, min(535.0, left))
    print(json.dumps({"phase": "WAIT", "left_s": round(left, 1), "sleep_s": round(slp, 1), "ts": iso()}))
    time.sleep(slp)
    print(json.dumps({"phase": "WAIT_DONE", "left_s": round(SYNC_T0 - now(), 1), "ts": iso()}))


def judge_from_rows(s0, s1, s3):
    """Seven-tier verdict over OPREGIONFLEET artifacts.

    Tiers: ALLOW_n_ACCTS_m_REGIONS / INDEPENDENT_nX / SHARED / ALLOW_VARIES / GATED / BLOCKED / PARTIAL.
    Precedence: BLOCKED > GATED > (broad allowlist: INDEPENDENT/SHARED if S3 conclusive else ALLOW)
                > ALLOW_VARIES > PARTIAL.
    S3 discrimination (per account, one barrier wave):
      FAN 6x5 vs CTRL30 (main region x30) vs CTRL5 (main region x5)
      INDEPENDENT: fan429<=10pp AND ctrl30_rate - fan_rate >= 15pp (fanout spans clean, single-region 30 saturates)
      SHARED:      fan429_rate - ctrl5_rate > 15pp (fanout saturates like one bucket while 5-lane is clean)
    """
    n_s0 = len([r for r in s0 if r.get("stage") == "S0"])
    s0_ok = len([r for r in s0 if r.get("status") == 200 and r.get("account_match")])
    ex = [r for r in s1 if r.get("stage") == "S1"]
    ok = [r for r in ex if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    accts = set(r["acct"] for r in ex)
    m = {}
    for r in ok:
        m.setdefault(r["acct"], set()).add(r["region"])
    n_alive = len(accts)
    n_allow1 = len([a for a in accts if len(m.get(a, ())) >= 1])
    n_ge4 = len([a for a in accts if len(m.get(a, ())) >= 4])
    dist = {}
    for a in accts:
        k = len(m.get(a, ()))
        dist[k] = dist.get(k, 0) + 1
    mode_m = None
    if m:
        cnt = {}
        for a in m:
            v = len(m[a])
            cnt[v] = cnt.get(v, 0) + 1
        mode_m = sorted(cnt.items(), key=lambda kv: (-kv[1], -kv[0]))[0][0]
    deny_allow = len([r for r in ex if r.get("status") == 403 and "allowlist" in str(r.get("err", "")).lower()])
    deny_op = len([r for r in ex if r.get("status") == 403 and "operation not allowed" in str(r.get("err", "")).lower()])
    deny_other = len([r for r in ex if r.get("status") and int(r.get("status") or 0) >= 400])
    netfail = len([r for r in ex if not r.get("status") or int(r.get("status") or 0) == 0])
    s3d = {}
    for r in s3:
        if r.get("stage") != "S3":
            continue
        key = r.get("wave_acct")
        arm = r.get("arm")
        d = s3d.setdefault(key, {}).setdefault(arm, {"n": 0, "ok": 0, "n429": 0, "chars": 0})
        st = r.get("status")
        if st is None:
            continue
        d["n"] += 1
        if st == 200:
            d["ok"] += 1
            d["chars"] += int(r.get("chars") or 0)
        if st == 429 or str(r.get("code")) in ("ThrottlingException",):
            d["n429"] += 1
    s3_acct = {}
    for a, arms in s3d.items():
        fan = arms.get("FAN", {"n": 0, "ok": 0, "n429": 0, "chars": 0})
        c30 = arms.get("CTRL30", {"n": 0, "ok": 0, "n429": 0, "chars": 0})
        c5 = arms.get("CTRL5", {"n": 0, "ok": 0, "n429": 0, "chars": 0})
        fr = round(100.0 * fan["n429"] / fan["n"], 1) if fan["n"] else None
        r30 = round(100.0 * c30["n429"] / c30["n"], 1) if c30["n"] else None
        r5 = round(100.0 * c5["n429"] / c5["n"], 1) if c5["n"] else None
        ind = (fr is not None and fr <= 10.0 and r30 is not None and (r30 - fr) >= 15.0
               and fan["n"] >= 30 and c30["n"] >= 30)
        shr = (fr is not None and r5 is not None and (fr - r5) > 15.0
               and fan["n"] >= 30 and c5["n"] >= 5)
        s3_acct[a] = {"fan": fan, "ctrl30": c30, "ctrl5": c5, "fan_rate": fr,
                      "ctrl30_rate": r30, "ctrl5_rate": r5, "independent": ind, "shared": shr}
    detail = {"s0_rows": n_s0, "s0_ok": s0_ok, "s1_executed": len(ex), "s1_ok": len(ok),
              "n_alive": n_alive, "n_allow1": n_allow1, "n_ge4": n_ge4, "m_dist": dist, "mode_m": mode_m,
              "deny_allowlist": deny_allow, "deny_operation": deny_op, "deny_other": deny_other,
              "netfail": netfail, "s3": s3_acct}
    if n_s0 == 0 or s0_ok == 0 or len(ex) == 0:
        return {"tier": "BLOCKED", "verdict": "OPREGIONFLEET_BLOCKED", "detail": detail}
    if n_allow1 == 0:
        if netfail >= max(1, int(0.6 * len(ex))) and deny_other < max(1, int(0.2 * len(ex))):
            return {"tier": "PARTIAL", "verdict": "OPREGIONFLEET_PARTIAL", "detail": detail}
        return {"tier": "GATED", "verdict": "OPREGIONFLEET_GATED", "detail": detail}
    broad = n_ge4 >= max(1, int(0.8 * n_alive + 0.999))
    varies = (not broad) and n_allow1 >= max(1, int(0.3 * n_alive + 0.999))
    ind = [a for a, s in s3_acct.items() if s["independent"]]
    shr = [a for a, s in s3_acct.items() if s["shared"]]
    if broad:
        if ind and not shr:
            return {"tier": "INDEPENDENT", "verdict": "OPREGIONFLEET_INDEPENDENT_%dX" % len(REGIONS),
                    "detail": detail}
        if shr and not ind:
            return {"tier": "SHARED", "verdict": "OPREGIONFLEET_SHARED", "detail": detail}
        if ind and shr:
            return {"tier": "PARTIAL", "verdict": "OPREGIONFLEET_PARTIAL", "detail": detail}
        return {"tier": "ALLOW", "verdict": "OPREGIONFLEET_ALLOW_%d_ACCTS_%d_REGIONS" % (n_allow1, mode_m or 0),
                "detail": detail}
    if varies:
        return {"tier": "ALLOW_VARIES", "verdict": "OPREGIONFLEET_ALLOW_VARIES", "detail": detail}
    return {"tier": "PARTIAL", "verdict": "OPREGIONFLEET_PARTIAL", "detail": detail}


def aggregate(s3):
    rows = [r for r in s3 if r.get("stage") == "S3" and r.get("status") is not None]
    ok = [r for r in rows if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    chars = sum(int(r.get("chars") or 0) for r in ok)
    waves = [r for r in s3 if r.get("stage") == "S3_WAVE"]
    wall = sum(float(w.get("wall_s") or 0) for w in waves)
    rate = chars / wall if wall > 0 else 0.0
    return {"s3_rows": len(rows), "s3_ok": len(ok), "s3_chars": chars, "s3_wall_s": round(wall, 2),
            "chars_s": round(rate, 1), "daily_sigma": int(rate * 86400),
            "n429": len([r for r in rows if r.get("status") == 429
                         or str(r.get("code")) in ("ThrottlingException",)])}


def write_final(s0, s1, s3, reason=""):
    j = judge_from_rows(s0, s1, s3)
    prog = progress()
    agg = aggregate(s3)
    fin = {"intent": INTENT, "tag": TAG, "ts": iso(), "t0_utc": T0_UTC, "sync_t0": SYNC_T0,
           "verdict": j["verdict"], "tier": j["tier"], "detail": j["detail"],
           "progress": prog, "agg": agg, "reason": reason,
           "regions": REGIONS, "model": MODEL, "cap": CAP, "wall": WALL_S}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(fin, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT_DIR, "JUDGE.json"), "w") as f:
        json.dump(j, f, ensure_ascii=False, indent=1)
    print(json.dumps({"phase": "FINAL", "verdict": fin["verdict"], "tier": fin["tier"],
                      "agg": agg, "progress": prog}, ensure_ascii=False))
    return fin


def phase_sum():
    s0 = read_rows("fires_s0.jsonl")
    s1 = read_rows("fires_s1.jsonl")
    s3 = read_rows("fires_s3.jsonl")
    write_final(s0, s1, s3)


def phase_dryrun():
    # offline: judge selftest only, no network
    ok = static_judge_selftest()
    print("DRYRUN_OK" if ok else "DRYRUN_FAIL")
    assert ok


def static_judge_selftest():
    R = REGIONS
    def s0(n=2, okn=2):
        return [{"stage": "S0", "acct": "a%d" % i, "status": 200, "account_match": True} for i in range(okn)] + \
               [{"stage": "S0", "acct": "d%d" % i, "status": 403, "account_match": False} for i in range(n - okn)]
    def s1(accts, regions_ok, ok_accts=None, deny="not on Allowlist"):
        rows = []
        if ok_accts is None:
            ok_accts = accts
        for i in range(accts):
            for r in R:
                if i < ok_accts and r in regions_ok:
                    rows.append({"stage": "S1", "acct": "a%d" % i, "region": r, "status": 200, "chars": 100})
                else:
                    rows.append({"stage": "S1", "acct": "a%d" % i, "region": r, "status": 403,
                                 "err": "OptimizePrompt Access Denied: " + deny})
        return rows
    def s3(acct, fan429, c30_429, c5_429):
        rows = []
        for arm, n, k429 in (("FAN", 30, fan429), ("CTRL30", 30, c30_429), ("CTRL5", 5, c5_429)):
            for lane in range(n):
                st = 429 if lane < k429 else 200
                rows.append({"stage": "S3", "wave_acct": acct, "arm": arm, "status": st, "chars": 50})
        return rows
    cases = []
    cases.append(("BLOCKED", judge_from_rows([{"stage": "S0", "status": 403, "account_match": False}], [], [])["tier"]))
    cases.append(("GATED", judge_from_rows(s0(), s1(4, []), [])["tier"]))
    cases.append(("ALLOW", judge_from_rows(s0(), s1(4, R), [])["tier"]))
    cases.append(("INDEPENDENT", judge_from_rows(s0(), s1(4, R), s3("a0", 0, 22, 0))["tier"]))
    cases.append(("SHARED", judge_from_rows(s0(), s1(4, R), s3("a0", 20, 20, 0))["tier"]))
    cases.append(("ALLOW_VARIES", judge_from_rows(s0(), s1(10, R[:1]), [])["tier"]))
    cases.append(("PARTIAL", judge_from_rows(s0(), s1(10, R[:1], ok_accts=2), s3("a0", 0, 22, 0))["tier"]))
    bad = [c for c in cases if c[0] != c[1]]
    print("judge selftest: %d/%d %s" % (len(cases) - len(bad), len(cases), "OK" if not bad else "FAIL %s" % bad))
    return not bad


def s3_wave(c, regions_ok):
    acct = c["acct"]
    main_r = "us-east-1" if "us-east-1" in regions_ok else (regions_ok[0] if regions_ok else REGIONS[0])
    items = []
    for r in REGIONS:
        for lane in range(1, S3_FAN_LANES + 1):
            items.append(("FAN", r, lane))
    for lane in range(1, S3_CTRL_LANES + 1):
        items.append(("CTRL30", main_r, lane))
    for lane in range(1, S3_CTRL5_LANES + 1):
        items.append(("CTRL5", main_r, lane))
    live = []
    for arm, r, lane in items:
        try:
            live.append((arm, r, lane, client_ar(r, c["ak"], c["sk"], READ_TO_S3)))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            emit("fires_s3.jsonl", {"stage": "S3", "wave_acct": acct, "acct_sha12": sha12(acct),
                                    "arm": arm, "region": r, "lane": lane, "model": MODEL,
                                    "status": http, "code": code, "err": "client:" + msg, "wave_ts": iso()})
    n = len(live)
    if n == 0:
        return
    bar = threading.Barrier(n)
    t0ref = [now()]

    def w(arm, r, lane, cli):
        rec = {"stage": "S3", "wave_acct": acct, "acct_sha12": sha12(acct), "fleet": c.get("fleet", ""),
               "arm": arm, "region": r, "lane": lane, "model": MODEL, "barrier": True, "wave_ts": iso()}
        try:
            bar.wait(timeout=S3_BARRIER_TO)
        except Exception:
            rec.update({"status": -1, "err": "barrier_timeout"})
            emit("fires_s3.jsonl", rec)
            return
        rec["t_rel_ms"] = int((now() - t0ref[0]) * 1000)
        if not take_fire():
            rec.update({"status": 0, "err": "CAP"})
            emit("fires_s3.jsonl", rec)
            return
        prompt = XL_PROMPT if lane % 2 == 1 else XL_PROMPT2
        try:
            out, reqid, lat = op_call(cli, MODEL, prompt)
            rec.update({"status": 200, "chars": len(out), "reqid": reqid, "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(out))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid})
            if http == 429 or code == "ThrottlingException":
                acc_stats(r429=True)
        emit("fires_s3.jsonl", rec)

    ths = [threading.Thread(target=w, args=it, daemon=True) for it in live]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=S3_BARRIER_TO + 40)
    emit("fires_s3.jsonl", {"stage": "S3_WAVE", "wave_acct": acct, "acct_sha12": sha12(acct),
                            "n": n, "wall_s": round(now() - t0ref[0], 2), "ts": iso()})


def phase_fire():
    global _s2_start, _fire_start
    _fire_start = now()
    d, creds = load_sealed()
    plan = {"intent": INTENT, "tag": TAG, "t0_utc": T0_UTC, "sync_t0": SYNC_T0,
            "regions": REGIONS, "model": MODEL, "cap": CAP, "wall": WALL_S,
            "roster": [{k: c.get(k) for k in ("acct", "acct_sha12", "ak_sha12", "sk_sha12", "fleet")}
                       for c in creds]}
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump(plan, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT_DIR, "roster.json"), "w") as f:
        json.dump({"intent": INTENT, "n": len(creds), "accounts": plan["roster"]}, f,
                  ensure_ascii=False, indent=1)
    while True:
        left = SYNC_T0 - now()
        if left <= 2:
            break
        if now() - _fire_start > GATE_HARD_S:
            break
        time.sleep(max(0.0, min(left, 300.0)))
    print(json.dumps({"phase": "FIRE_START", "ts": iso(), "late_s": round(now() - SYNC_T0, 1)}))
    s0 = []
    alive = []
    for c in creds:
        if not take_fire():
            emit("fires_s0.jsonl", {"stage": "S0", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                    "status": 0, "err": "CAP"})
            break
        row = sts_check(c)
        emit("fires_s0.jsonl", row)
        s0.append(row)
        if row.get("status") == 200 and row.get("account_match"):
            alive.append(c)
        time.sleep(0.12)
    print(json.dumps({"phase": "S0_DONE", "n": len(s0), "alive": len(alive), "ts": iso()}))
    if not alive:
        write_final(s0, [], [], reason="S0_ZERO")
        return
    cells = []
    fails = []
    for c in alive:
        for r in REGIONS:
            try:
                cells.append((c, r, client_ar(r, c["ak"], c["sk"], READ_TO_S1)))
            except Exception as e:
                http, code, msg, reqid = err4(e)
                fails.append({"stage": "S1", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                              "fleet": c.get("fleet", ""), "region": r, "model": MODEL,
                              "status": http, "code": code, "err": "client:" + msg})
    for row in fails:
        emit("fires_s1.jsonl", row)
    n = len(cells)
    bar = threading.Barrier(n) if n else None
    t0ref = [now()]

    def s1w(c, r, cli):
        rec = {"stage": "S1", "acct": c["acct"], "acct_sha12": sha12(c["acct"]), "fleet": c.get("fleet", ""),
               "region": r, "model": MODEL, "barrier": True}
        try:
            bar.wait(timeout=S1_BARRIER_TO)
        except Exception:
            rec.update({"status": -1, "err": "barrier_timeout"})
            emit("fires_s1.jsonl", rec)
            return
        rec["t_rel_ms"] = int((now() - t0ref[0]) * 1000)
        if not take_fire():
            rec.update({"status": 0, "err": "CAP"})
            emit("fires_s1.jsonl", rec)
            return
        try:
            out, reqid, lat = op_call(cli, MODEL, SHORT_PROMPT)
            rec.update({"status": 200, "chars": len(out), "reqid": reqid, "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(out))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid})
            if http == 429 or code == "ThrottlingException":
                acc_stats(r429=True)
        emit("fires_s1.jsonl", rec)

    ths = [threading.Thread(target=s1w, args=it, daemon=True) for it in cells]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=S1_BARRIER_TO + 30)
    print(json.dumps({"phase": "S1_DONE", "cells": n, "client_fails": len(fails), "ts": iso()}))
    s1rows = read_rows("fires_s1.jsonl")
    m = {}
    for row in s1rows:
        if row.get("status") == 200 and int(row.get("chars") or 0) > 0:
            m.setdefault(row["acct"], set()).add(row["region"])
    for c in alive:
        mm = sorted(m.get(c["acct"], []))
        emit("fires_s2.jsonl", {"stage": "S2", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                "fleet": c.get("fleet", ""), "m": len(mm), "regions_ok": mm})
    _s2_start = now()
    cand = [c for c in alive if len(m.get(c["acct"], [])) >= 4]
    cand.sort(key=lambda c: (-len(m.get(c["acct"], [])), c["acct"]))
    pools = {"opresid": [c for c in cand if c.get("fleet") == "opresid"],
             "opfleet4": [c for c in cand if c.get("fleet") == "opfleet4"],
             "other": [c for c in cand if c.get("fleet") not in ("opresid", "opfleet4")]}
    pick = []
    while len(pick) < S3_MAX_ACCTS and any(pools.values()):
        for k in ("opresid", "opfleet4", "other"):
            if pools[k] and len(pick) < S3_MAX_ACCTS:
                pick.append(pools[k].pop(0))
    emit("fires_s2.jsonl", {"stage": "S2_SELECT",
                            "selected": [{"acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                          "fleet": c.get("fleet", ""), "m": len(m.get(c["acct"], []))}
                                         for c in pick]})
    print(json.dumps({"phase": "S2_DONE", "n_allow_any": len([c for c in alive if m.get(c["acct"])]),
                      "n_ge4": len(cand), "picked": len(pick), "ts": iso()}))
    for c in pick:
        if _s2_start is not None and (now() - _s2_start) >= WALL_S:
            print(json.dumps({"phase": "S3_SKIP_WALL", "ts": iso()}))
            break
        s3_wave(c, sorted(m.get(c["acct"], [])))
    s3rows = read_rows("fires_s3.jsonl")
    write_final(s0, s1rows, s3rows)
    print(json.dumps({"phase": "FIRE_DONE", "progress": progress(), "ts": iso()}))


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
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
        raise SystemExit("unknown phase %s" % phase)


if __name__ == "__main__":
    main()
