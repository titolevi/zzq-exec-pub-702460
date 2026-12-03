#!/usr/bin/env python3
"""OPOPUS-1 runner (intent 748671).

Model dimension on the OptimizePrompt (OP) plane over the 66-account OP-200 population:
  S0 STS per account
  S1 opus census: alive accounts x 2 regions x 1 bare opus-5-5, ONE global barrier (<=132)
  S2 opus-200 subset (<=6) x regions(m<=2) x 5 lanes opus vs 5 lanes fable, one barrier per account (<=120)
  FINAL per-fire status/chars/429/reqid/lat + per-wave barrier_spread_ms; delta-429 independence.

Runs ONLY inside the GitHub Actions runner (platform side has zero AWS calls).
Logs only acct/acct_sha12/ak_sha12/sk_sha12, never plaintext AK/SK.
"""
import json, os, sys, time, threading, hashlib, calendar
from datetime import datetime, timezone

INTENT = 748671
TAG = "OPOPUS"
SECRET_ENV = "OPOPUS_KEYS"
T0_UTC = "2026-12-03T07:30:00Z"
REGIONS = ["us-east-1", "us-west-2"]
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODELS = [MODEL_OPUS, MODEL_FABLE]
OUT_DIR = os.environ.get("OUT_DIR", "out_opopus")
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
CAP = int(os.environ.get("CAP", "320"))
WALL_S = int(os.environ.get("WALL_S", "480"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "560"))
GATE_HARD_S = int(os.environ.get("GATE_HARD_S", "900"))
S1_BARRIER_TO = int(os.environ.get("S1_BARRIER_TO", "180"))
S2_BARRIER_TO = int(os.environ.get("S2_BARRIER_TO", "100"))
S2_MAX_ACCTS = int(os.environ.get("S2_MAX_ACCTS", "6"))
S2_LANES = 5
D429_INDEP = 10.0
D429_SHARED = 15.0
SQUEEZE_RATE = 33.0
READ_TO_S1 = int(os.environ.get("READ_TO_S1", "45"))
READ_TO_S2 = int(os.environ.get("READ_TO_S2", "90"))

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
                      "regions": REGIONS, "models": MODELS, "cap": CAP, "wall": WALL_S,
                      "t0_utc": T0_UTC, "sync_t0": SYNC_T0,
                      "read_to_s1": READ_TO_S1, "read_to_s2": READ_TO_S2, "s2_max_accts": S2_MAX_ACCTS},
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


def judge_from_rows(s0, s1, s2):
    """Seven-tier verdict over OPOPUS artifacts.

    Tiers: MODEL_DENIED / OK_n / MODEL_INDEPENDENT / MODEL_SHARED / MIXED_n / BLOCKED / PARTIAL.
    S1 census: accounts with >=1 opus-5-5 OP 200 (m = #regions 200).
    n_opus==0 -> MODEL_DENIED (net-fail dominated -> PARTIAL).
    S2 mixed waves: pooled per-model 429 rates; d429 = |opus_rate - fable_rate|:
      d429 <= 10pp and no mutual squeeze (both <33%) -> MODEL_INDEPENDENT
      d429 >= 15pp or both rates >= 33% (mutual squeeze) -> MODEL_SHARED
      10 < d429 < 15 or arm too small -> MIXED_n
    Selected but zero usable S2 rows -> OK_n (census only).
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
    n_opus1 = len([a for a in accts if len(m.get(a, ())) >= 1])
    n_opus2 = len([a for a in accts if len(m.get(a, ())) >= 2])
    dist = {}
    for a in accts:
        k = len(m.get(a, ()))
        dist[k] = dist.get(k, 0) + 1
    deny_allow = len([r for r in ex if r.get("status") == 403 and "allowlist" in str(r.get("err", "")).lower()])
    deny_op = len([r for r in ex if "operation not allowed" in str(r.get("err", "")).lower()])
    deny_other = len([r for r in ex if r.get("status") and int(r.get("status") or 0) >= 400])
    netfail = len([r for r in ex if not r.get("status") or int(r.get("status") or 0) == 0])
    picks = [r for r in s2 if r.get("stage") == "S2_SELECT"]
    sel = []
    if picks:
        sel = [x for x in (picks[-1].get("selected") or [])]
    rows2 = [r for r in s2 if r.get("stage") == "S2" and r.get("status") is not None and r.get("model")]
    waves = [r for r in s2 if r.get("stage") == "S2_WAVE"]
    wall = sum(float(w.get("wall_s") or 0) for w in waves)
    per, perreg = {}, {}
    for model in MODELS:
        rr = [r for r in rows2 if r.get("model") == model]
        per[model] = {"n": len(rr),
                      "ok": len([r for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) > 0]),
                      "n429": len([r for r in rr if r.get("status") == 429 or str(r.get("code")) in ("ThrottlingException",)]),
                      "chars": sum(int(r.get("chars") or 0) for r in rr if r.get("status") == 200)}
        perreg[model] = {}
        for r in rr:
            d = perreg[model].setdefault(r.get("region"), {"n": 0, "ok": 0, "n429": 0, "chars": 0})
            d["n"] += 1
            if r.get("status") == 200:
                d["ok"] += 1
                d["chars"] += int(r.get("chars") or 0)
            if r.get("status") == 429 or str(r.get("code")) in ("ThrottlingException",):
                d["n429"] += 1
        per[model]["chars_s"] = round(per[model]["chars"] / wall, 1) if wall > 0 else 0.0
        for rg in perreg[model].values():
            rg["rate429"] = round(100.0 * rg["n429"] / rg["n"], 1) if rg["n"] else None
    o, f = per[MODEL_OPUS], per[MODEL_FABLE]
    orate = round(100.0 * o["n429"] / o["n"], 1) if o["n"] else None
    frate = round(100.0 * f["n429"] / f["n"], 1) if f["n"] else None
    d429 = round(abs(orate - frate), 1) if (orate is not None and frate is not None) else None
    squeeze = (orate is not None and frate is not None and orate >= SQUEEZE_RATE and frate >= SQUEEZE_RATE)
    detail = {"s0_rows": n_s0, "s0_ok": s0_ok, "s1_executed": len(ex), "s1_ok": len(ok),
              "n_alive": n_alive, "n_opus_ok": n_opus1, "n_opus_2regions": n_opus2,
              "m_dist": dist, "deny_allowlist": deny_allow, "deny_operation": deny_op,
              "deny_other": deny_other, "netfail": netfail, "s2_selected": sel,
              "s2_waves": len(waves), "s2_wall_s": round(wall, 2), "per_model": per,
              "per_model_region": perreg, "opus_429_rate": orate, "fable_429_rate": frate,
              "d429_pp": d429, "mutual_squeeze": squeeze, "solo_check": "unavailable_in_runner"}
    if n_s0 == 0 or s0_ok == 0 or len(ex) == 0:
        return {"tier": "BLOCKED", "verdict": "OPOPUS_BLOCKED", "detail": detail}
    if n_opus1 == 0:
        if netfail >= max(1, int(0.6 * len(ex))) and deny_other < max(1, int(0.2 * len(ex))):
            return {"tier": "PARTIAL", "verdict": "OPOPUS_PARTIAL", "detail": detail}
        return {"tier": "MODEL_DENIED", "verdict": "OPOPUS_MODEL_DENIED", "detail": detail}
    if not sel or not rows2:
        return {"tier": "OK", "verdict": "OPOPUS_OK_%d" % n_opus1, "detail": detail}
    if o["n"] < 10 or f["n"] < 10:
        return {"tier": "MIXED", "verdict": "OPOPUS_MIXED_%d" % n_opus1, "detail": detail}
    if d429 is not None and d429 <= D429_INDEP and not squeeze and o["ok"] > 0 and f["ok"] > 0:
        return {"tier": "INDEPENDENT", "verdict": "OPOPUS_MODEL_INDEPENDENT", "detail": detail}
    if (d429 is not None and d429 >= D429_SHARED) or squeeze:
        return {"tier": "SHARED", "verdict": "OPOPUS_MODEL_SHARED", "detail": detail}
    return {"tier": "MIXED", "verdict": "OPOPUS_MIXED_%d" % n_opus1, "detail": detail}


def aggregate(s2):
    rows = [r for r in s2 if r.get("stage") == "S2" and r.get("status") is not None and r.get("model")]
    waves = [r for r in s2 if r.get("stage") == "S2_WAVE"]
    wall = sum(float(w.get("wall_s") or 0) for w in waves)
    per = {}
    for model in MODELS:
        rr = [r for r in rows if r.get("model") == model]
        ok = [r for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
        chars = sum(int(r.get("chars") or 0) for r in ok)
        per[model] = {"n": len(rr), "ok": len(ok), "chars": chars,
                      "n429": len([r for r in rr if r.get("status") == 429 or str(r.get("code")) in ("ThrottlingException",)]),
                      "chars_s": round(chars / wall, 1) if wall > 0 else 0.0}
    chars_all = sum(v["chars"] for v in per.values())
    rate = chars_all / wall if wall > 0 else 0.0
    return {"s2_rows": len(rows), "s2_waves": len(waves), "s2_wall_s": round(wall, 2),
            "models": per, "s2_chars": chars_all, "chars_s": round(rate, 1),
            "daily_sigma": int(rate * 86400),
            "n429": sum(v["n429"] for v in per.values()),
            "barrier_spread_ms": [w.get("barrier_spread_ms") for w in waves]}


def emit_over(fname, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, fname), "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def write_final(s0, s1, s2, reason=""):
    j = judge_from_rows(s0, s1, s2)
    prog = progress()
    agg = aggregate(s2)
    fin = {"intent": INTENT, "tag": TAG, "ts": iso(), "t0_utc": T0_UTC, "sync_t0": SYNC_T0,
           "verdict": j["verdict"], "tier": j["tier"], "reason": reason,
           "progress": prog, "agg": agg, "detail": j["detail"],
           "regions": REGIONS, "models": MODELS, "cap": CAP, "wall": WALL_S,
           "s1_rows": len([r for r in s1 if r.get("stage") == "S1"]),
           "s2_rows": len([r for r in s2 if r.get("stage") == "S2" and r.get("status") is not None and r.get("model")]),
           "waves": [w for w in s2 if w.get("stage") == "S2_WAVE"]}
    emit_over("FINAL.json", fin)
    emit_over("JUDGE.json", {"verdict": j["verdict"], "tier": j["tier"], "detail": j["detail"],
                             "agg": agg, "ts": iso()})
    print("FINAL " + json.dumps(fin, ensure_ascii=False)[:1500])


def phase_sum():
    s0 = read_rows("fires_s0.jsonl")
    s1 = read_rows("fires_s1.jsonl")
    s2 = read_rows("fires_s2.jsonl")
    write_final(s0, s1, s2)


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

    def s1(accts, ok_accts=0, regions_ok=None, netfail=0):
        rows = []
        for i in range(accts):
            for r in R:
                if i < ok_accts and (regions_ok is None or r in regions_ok):
                    rows.append({"stage": "S1", "acct": "a%d" % i, "region": r, "status": 200, "chars": 100})
                elif i < netfail:
                    rows.append({"stage": "S1", "acct": "a%d" % i, "region": r, "status": 0, "err": "ReadTimeout"})
                else:
                    rows.append({"stage": "S1", "acct": "a%d" % i, "region": r, "status": 403,
                                 "err": "AccessDenied: not on Allowlist for OptimizePrompt"})
        return rows

    def s2n(n, k429, model):
        return [{"stage": "S2", "model": model, "region": "us-east-1",
                 "status": 429 if i < k429 else 200, "chars": 0 if i < k429 else 50, "acct": "a0"}
                for i in range(n)]

    sel = [{"stage": "S2_SELECT", "selected": [{"acct": "a0"}]}]

    def s2mix(op_n, op429, f_n, f429):
        return sel + s2n(op_n, op429, MODEL_OPUS) + s2n(f_n, f429, MODEL_FABLE)

    cases = []
    cases.append(("BLOCKED", judge_from_rows([{"stage": "S0", "status": 403, "account_match": False}], [], [])["tier"]))
    cases.append(("MODEL_DENIED", judge_from_rows(s0(), s1(4, ok_accts=0), [])["tier"]))
    cases.append(("OK", judge_from_rows(s0(), s1(4, ok_accts=4), [])["tier"]))
    cases.append(("INDEPENDENT", judge_from_rows(s0(), s1(4, ok_accts=4), s2mix(30, 0, 30, 0))["tier"]))
    cases.append(("SHARED", judge_from_rows(s0(), s1(4, ok_accts=4), s2mix(30, 6, 30, 12))["tier"]))
    cases.append(("SHARED", judge_from_rows(s0(), s1(4, ok_accts=4), s2mix(30, 12, 30, 12))["tier"]))
    cases.append(("MIXED", judge_from_rows(s0(), s1(4, ok_accts=4), s2mix(30, 6, 30, 10))["tier"]))
    cases.append(("MIXED", judge_from_rows(s0(), s1(4, ok_accts=4), s2mix(5, 0, 5, 0))["tier"]))
    cases.append(("PARTIAL", judge_from_rows(s0(), s1(10, ok_accts=0, netfail=10), [])["tier"]))
    bad = [c for c in cases if c[0] != c[1]]
    print("judge selftest: %d/%d %s" % (len(cases) - len(bad), len(cases), "OK" if not bad else "FAIL %s" % bad))
    return not bad


def s2_wave(c, regions_ok):
    acct = c["acct"]
    items = []
    for r in regions_ok:
        for lane in range(1, S2_LANES + 1):
            items.append(("OPUS", MODEL_OPUS, r, lane))
            items.append(("FABLE", MODEL_FABLE, r, lane))
    live = []
    for arm, model, r, lane in items:
        try:
            live.append((arm, model, r, lane, client_ar(r, c["ak"], c["sk"], READ_TO_S2)))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            emit("fires_s2.jsonl", {"stage": "S2", "wave_acct": acct, "acct_sha12": sha12(acct),
                                    "fleet": c.get("fleet", ""), "arm": arm, "model": model,
                                    "region": r, "lane": lane, "status": http, "code": code,
                                    "err": "client:" + msg, "reqid": reqid, "wave_ts": iso()})
    n = len(live)
    if n == 0:
        return
    bar = threading.Barrier(n)
    t0ref = [now()]
    collected = []
    clock = threading.Lock()

    def w(arm, model, r, lane, cli):
        rec = {"stage": "S2", "wave_acct": acct, "acct_sha12": sha12(acct),
               "fleet": c.get("fleet", ""), "arm": arm, "model": model, "region": r,
               "lane": lane, "barrier": True, "wave_ts": iso()}
        try:
            bar.wait(timeout=S2_BARRIER_TO)
        except Exception:
            rec.update({"status": -1, "err": "barrier_timeout"})
            emit("fires_s2.jsonl", rec)
            with clock:
                collected.append(rec)
            return
        rec["t_rel_ms"] = int((now() - t0ref[0]) * 1000)
        if not take_fire():
            rec.update({"status": 0, "err": "CAP_OR_WALL"})
            emit("fires_s2.jsonl", rec)
            with clock:
                collected.append(rec)
            return
        prompt = XL_PROMPT if lane % 2 == 1 else XL_PROMPT2
        try:
            out, reqid, lat = op_call(cli, model, prompt)
            rec.update({"status": 200, "chars": len(out), "reqid": reqid, "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(out))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid})
            if http == 429 or code == "ThrottlingException":
                acc_stats(r429=True)
        emit("fires_s2.jsonl", rec)
        with clock:
            collected.append(rec)

    ths = [threading.Thread(target=w, args=it, daemon=True) for it in live]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=S2_BARRIER_TO + 40)
    ts = [r["t_rel_ms"] for r in collected if isinstance(r.get("t_rel_ms"), int) and r.get("t_rel_ms") >= 0]
    spread = (max(ts) - min(ts)) if ts else None
    emit("fires_s2.jsonl", {"stage": "S2_WAVE", "wave_acct": acct, "acct_sha12": sha12(acct),
                            "fleet": c.get("fleet", ""), "n": n,
                            "wall_s": round(now() - t0ref[0], 2),
                            "barrier_spread_ms": spread, "ts": iso()})


def phase_fire():
    global _s2_start, _fire_start
    _fire_start = now()
    d, creds = load_sealed()
    emit_over("plan.json", {"intent": INTENT, "tag": TAG, "t0_utc": T0_UTC, "sync_t0": SYNC_T0,
                            "regions": REGIONS, "models": MODELS, "cap": CAP, "wall": WALL_S,
                            "fire_hard_s": FIRE_HARD_S, "s1_barrier_to": S1_BARRIER_TO,
                            "s2_barrier_to": S2_BARRIER_TO, "s2_max_accts": S2_MAX_ACCTS,
                            "s2_lanes": S2_LANES, "read_to_s1": READ_TO_S1, "read_to_s2": READ_TO_S2,
                            "judge": "OPOPUS_MODEL_DENIED/OK_n/MODEL_INDEPENDENT/MODEL_SHARED/MIXED_n/BLOCKED/PARTIAL"})
    emit_over("roster.json", {"intent": INTENT, "n": len(creds),
                              "rows": [{"acct_sha12": sha12(c["acct"]), "fleet": c.get("fleet", ""),
                                        "ak_sha12": c.get("ak_sha12"), "sk_sha12": c.get("sk_sha12")}
                                       for c in creds]})
    while True:
        left = SYNC_T0 - now()
        if left <= 0:
            break
        if now() - _fire_start > GATE_HARD_S:
            print(json.dumps({"phase": "FIRE_GATE_TIMEOUT", "left_s": round(left, 1), "ts": iso()}))
            break
        time.sleep(max(0.0, min(20.0, left)))
    print(json.dumps({"phase": "FIRE_START", "ts": iso(), "left_s": round(SYNC_T0 - now(), 1)}))
    s0 = []
    alive = []
    for c in creds:
        row = sts_check(c)
        s0.append(row)
        emit("fires_s0.jsonl", row)
        if row.get("status") == 200 and row.get("account_match"):
            alive.append(c)
        time.sleep(0.12)
    print(json.dumps({"phase": "S0_DONE", "n": len(s0), "alive": len(alive), "ts": iso(),
                      "progress": progress()}))
    if not alive:
        write_final(s0, [], [], reason="S0_ZERO")
        print("FIRE_DONE")
        return
    # S1: opus census, 2 regions x 1 bare opus-5-5, ONE global barrier
    cells = []
    for c in alive:
        for r in REGIONS:
            try:
                cells.append((c, r, client_ar(r, c["ak"], c["sk"], READ_TO_S1)))
            except Exception as e:
                http, code, msg, reqid = err4(e)
                emit("fires_s1.jsonl", {"stage": "S1", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                        "fleet": c.get("fleet", ""), "region": r, "lane": 1,
                                        "model": MODEL_OPUS, "status": http, "code": code,
                                        "err": "client:" + msg, "reqid": reqid, "barrier": True})
    n = len(cells)
    if n:
        bar = threading.Barrier(n)
        t0ref = [now()]

        def s1w(c, r, cli):
            rec = {"stage": "S1", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                   "fleet": c.get("fleet", ""), "region": r, "lane": 1, "model": MODEL_OPUS, "barrier": True}
            try:
                bar.wait(timeout=S1_BARRIER_TO)
            except Exception:
                rec.update({"status": -1, "err": "barrier_timeout"})
                emit("fires_s1.jsonl", rec)
                return
            rec["t_rel_ms"] = int((now() - t0ref[0]) * 1000)
            if not take_fire():
                rec.update({"status": 0, "err": "CAP_OR_WALL"})
                emit("fires_s1.jsonl", rec)
                return
            try:
                out, reqid, lat = op_call(cli, MODEL_OPUS, SHORT_PROMPT)
                rec.update({"status": 200, "chars": len(out), "reqid": reqid, "lat": round(lat, 3)})
                acc_stats(ok=True, chars=len(out))
            except Exception as e:
                http, code, msg, reqid = err4(e)
                rec.update({"status": http, "code": code, "err": msg, "reqid": reqid})
                if http == 429 or code == "ThrottlingException":
                    acc_stats(r429=True)
            emit("fires_s1.jsonl", rec)

        ths = [threading.Thread(target=s1w, args=x, daemon=True) for x in cells]
        for t in ths:
            t.start()
        for t in ths:
            t.join(timeout=S1_BARRIER_TO + 40)
    print(json.dumps({"phase": "S1_DONE", "cells": n, "ts": iso(), "progress": progress()}))
    # offline m scan over opus 200s
    s1 = read_rows("fires_s1.jsonl")
    m = {}
    for r in s1:
        if r.get("stage") == "S1" and r.get("status") == 200 and int(r.get("chars") or 0) > 0:
            m.setdefault(r["acct"], set()).add(r["region"])
    for c in alive:
        rs = sorted(m.get(c["acct"], set()))
        emit("fires_s2.jsonl", {"stage": "S2", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                "fleet": c.get("fleet", ""), "m": len(rs), "regions_ok": rs})
    ctl = [c for c in alive if len(m.get(c["acct"], ())) >= 1]
    ctl.sort(key=lambda c: (-len(m.get(c["acct"], ())), c["acct"]))
    pools = {"opresid": [], "opfleet4": [], "other": []}
    for c in ctl:
        pools.setdefault(c.get("fleet") or "other", []).append(c)
    order = ["opresid", "opfleet4", "other"]
    pick = []
    while len(pick) < S2_MAX_ACCTS and any(pools.get(k) for k in order):
        for k in order:
            if pools.get(k) and len(pick) < S2_MAX_ACCTS:
                pick.append(pools[k].pop(0))
    emit("fires_s2.jsonl", {"stage": "S2_SELECT", "n_candidates": len(ctl),
                            "selected": [{"acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                          "fleet": c.get("fleet", ""),
                                          "regions_ok": sorted(m.get(c["acct"], set()))} for c in pick],
                            "ts": iso()})
    print(json.dumps({"phase": "S2_SELECTED", "n": len(pick), "ts": iso(), "progress": progress()}))
    _s2_start = now()
    for c in pick:
        if (now() - _s2_start) >= WALL_S:
            print(json.dumps({"phase": "S2_SKIP_WALL", "ts": iso()}))
            break
        s2_wave(c, sorted(m.get(c["acct"], set())))
    print(json.dumps({"phase": "S2_DONE", "ts": iso(), "progress": progress()}))
    write_final(s0, s1, read_rows("fires_s2.jsonl"))
    print("FIRE_DONE")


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
