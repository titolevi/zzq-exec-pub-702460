#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPINFLATE-1 runner (GH Actions only): does the OptimizePrompt output-inflation matrix.
Phases: preflight | wait | fire | sum.  Platform never calls AWS.
"""
import hashlib, json, os, random, sys, threading, time, traceback
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from opinflate_lib import (TAG, VERSION, STRATEGIES, SIZES, TICK, SHOTS,
                           build_prompt, build_plan, parse_op_stream, parse_selftest,
                           judge_from_rows, median, plan_selftest, judge_selftest)

# ---------------- constants ----------------
def _norm_t0(v):
    v = str(v).strip()
    if v.isdigit():
        return datetime.fromtimestamp(int(v), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return v


T0_UTC = _norm_t0(os.environ.get("SYNC_T0_ISO") or "2026-12-04T02:50:00Z")
REGION = os.environ.get("MAIN_REGION") or "us-east-1"
MODELS = ["anthropic.claude-fable-5-2", "anthropic.claude-opus-5-5"]
CAP = int(os.environ.get("CAP") or "120")
WALL_TOTAL = int(os.environ.get("WALL_SECONDS") or "600")
FIRE_HARD = int(os.environ.get("FIRE_HARD") or "600")
SECRET_NAME = "OPINFLATE_KEYS"
OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
FIRES = os.path.join(OUT_DIR, "fires_all.jsonl")
MAXTOK = 32

LOCK = threading.Lock()
BUDGET = {"n": 0}


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts or now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def num0(v):
    try:
        return int(v or 0)
    except Exception:
        return 0


def emit(obj):
    with LOCK:
        os.makedirs(OUT_DIR, exist_ok=True)
        with open(FIRES, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")
            f.flush()


def err4(e):
    code = str(getattr(e, "response", {}).get("Error", {}).get("Code", "") or "")
    msg = str(getattr(e, "response", {}).get("Error", {}).get("Message", "") or "")
    if not (code or msg):
        return "CLIENT", str(e)[:600]
    return code, msg[:600]


def get_client(acct, region="us-east-1", service="bedrock-agent-runtime"):
    import boto3
    from botocore.config import Config
    return boto3.client(
        service, region_name=region,
        aws_access_key_id=acct["ak"], aws_secret_access_key=acct["sk"],
        config=Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=60,
                      user_agent_extra="zzq-opinflate/20261204"))


def client_sts(acct):
    import boto3
    from botocore.config import Config
    c = boto3.client("sts", region_name="us-east-1",
                     aws_access_key_id=acct["ak"], aws_secret_access_key=acct["sk"],
                     config=Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=20,
                                   user_agent_extra="zzq-opinflate/20261204"))
    return c.get_caller_identity()


def load_creds():
    raw = os.environ.get(SECRET_NAME) or ""
    if raw.strip():
        d = json.loads(raw)
    else:
        p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sealed_opinflate_keys.json")
        d = json.load(open(p, encoding="utf-8"))
    if isinstance(d, dict) and d.get("t0"):
        assert _norm_t0(d["t0"]) == T0_UTC, ("payload t0 mismatch", d["t0"], T0_UTC)
    cands = d["cands"] if isinstance(d, dict) else d
    accts = []
    for c in cands:
        ak, sk = str(c["ak"]).strip(), str(c["sk"]).strip()
        assert len(ak) == 20 and ak.startswith("AKIA"), "bad AK shape"
        assert len(sk) == 40, "bad SK len"
        assert not any(ak.endswith(t) for t in ("PN6P", "P9NY", "YUSR")), "honeypot tail"
        assert c.get("ak_sha12") == sha12(ak), "ak_sha12 mismatch"
        assert c.get("sk_sha12") == sha12(sk), "sk_sha12 mismatch"
        accts.append({"acct": str(c.get("acct") or sha12(ak)), "ak": ak, "sk": sk,
                      "ak_sha12": sha12(ak), "sk_sha12": sha12(sk)})
    assert 2 <= len(accts) <= 3, len(accts)
    return accts


# ---------------- fire ----------------
def fire_one(acct, model, region, stage, strategy, size, round_i, shot, deadline, extra=None):
    if time.time() > deadline:
        return None
    with LOCK:
        if BUDGET["n"] >= CAP:
            return None
        BUDGET["n"] += 1
        n = BUDGET["n"]
    prompt = build_prompt(strategy, size)
    pmd5 = hashlib.md5(prompt.encode("ascii")).hexdigest()[:12]
    t0 = time.time()
    row = {"ts": iso(), "stage": stage, "strategy": strategy, "input_chars": len(prompt),
           "model": model, "region": region, "acct_sha12": acct["ak_sha12"],
           "acct4": acct["acct"][-4:], "round": round_i, "shot": shot,
           "prompt_md5": pmd5, "fire_idx": n}
    try:
        cli = get_client(acct, region)
        resp = cli.optimize_prompt(input={"textPrompt": {"text": prompt}},
                                   targetModelId=model)
        text, ev = parse_op_stream(resp)
        meta = resp.get("ResponseMetadata", {}) or {}
        rid = str(meta.get("RequestId", "") or meta.get("HTTPHeaders", {}).get("x-amzn-requestid", ""))
        row.update({"status": 200, "chars": len(text), "events": ev, "reqid": rid,
                    "output_chars": len(text), "ratio": round(len(text) / float(size), 4),
                    "code": "", "msg": "", "latency_ms": int((time.time() - t0) * 1000)})
    except Exception as e:
        code, msg = err4(e)
        row.update({"status": 0, "chars": 0, "events": 0, "reqid": "",
                    "output_chars": 0, "ratio": 0.0, "code": code, "msg": msg,
                    "latency_ms": int((time.time() - t0) * 1000)})
    if extra:
        row.update(extra)
    emit(row)
    print("FIRE %s %s %s %s size=%d status=%s chars=%s ratio=%s %s" % (
        stage, acct["acct"][-4:], model.split(".")[-1], strategy, size,
        row["status"], row["chars"], row["ratio"], (row["code"] or "")[:60]), flush=True)
    return row


def _run_jobs(jobs, deadline):
    """jobs: list of dicts with acct/model/stage/strategy/size/round/shot/offset."""
    ths = []

    def one(j):
        try:
            if j.get("offset"):
                time.sleep(j["offset"])
            fire_one(j["acct"], j["model"], j["region"], j["stage"], j["strategy"],
                     j["size"], j["round"], j["shot"], deadline)
        except Exception:
            traceback.print_exc()

    for j in jobs:
        t = threading.Thread(target=one, args=(j,), daemon=True)
        t.start()
        ths.append(t)
    for t in ths:
        t.join(timeout=max(1, int(timeout_left(deadline)) + 20))
    return sum(1 for t in ths if t.is_alive())


def timeout_left(deadline):
    return max(0.0, deadline - time.time())


# ---------------- phases ----------------
def phase_preflight():
    accts = load_creds()
    os.makedirs(OUT_DIR, exist_ok=True)
    nosts = os.environ.get("PREFLIGHT_NOSTS") == "1"
    ok = 0
    rows = []
    if nosts:
        rows = [{"acct": a["acct"], "ak_sha12": a["ak_sha12"], "sk_sha12": a["sk_sha12"],
                 "mode": "nosts"} for a in accts]
    for a in ([] if nosts else accts):
        try:
            ident = client_sts(a)
            good = ident["Account"] == a["acct"]
            ok += 1 if good else 0
            rows.append({"acct": a["acct"], "ak_sha12": a["ak_sha12"], "sk_sha12": a["sk_sha12"],
                         "identity_account": ident.get("Account"), "account_match": good,
                         "arn_tail": str(ident.get("Arn", ""))[-32:]})
        except Exception as e:
            rows.append({"acct": a["acct"], "ak_sha12": a["ak_sha12"], "sk_sha12": a["sk_sha12"],
                         "error": err4(e)[0] + ":" + err4(e)[1][:120], "account_match": False})
    prompts = []
    for strat in STRATEGIES:
        for size in SIZES:
            p = build_prompt(strat, size)
            prompts.append({"strategy": strat, "size": size, "bytes": len(p.encode("ascii")),
                            "md5": hashlib.md5(p.encode("ascii")).hexdigest()[:12]})
    pf = {"version": VERSION, "t0": T0_UTC, "region": REGION, "models": MODELS,
          "strategies": list(STRATEGIES), "sizes": list(SIZES), "shots": SHOTS,
          "tick": TICK, "cap": CAP, "wall": WALL_TOTAL, "fire_hard": FIRE_HARD,
          "roster": rows, "prompts": prompts,
          "budget_plan": {"primary": 72, "resample": 6}}
    json.dump(pf, open(os.path.join(OUT_DIR, "preflight.json"), "w"), ensure_ascii=False, indent=1)
    print("ROSTER " + json.dumps([{"acct": r["acct"], "ak12": r["ak_sha12"]} for r in rows]),
          flush=True)
    print("PROMPTS " + json.dumps(prompts), flush=True)
    if nosts:
        print("PREFLIGHT_OK sts=SKIP nosts=1 n=%d" % len(accts), flush=True)
        return 0
    print("PREFLIGHT_OK sts=%d/%d" % (ok, len(accts)), flush=True)
    if ok < 2:
        print("PREFLIGHT_FAIL", flush=True)
        return 1
    return 0


def _target_ts():
    return datetime.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()


def phase_wait(seconds):
    """Sleep <= requested seconds but never overshoot T0 (the +2 buffer waits
    collapse to 0, then fire handles the final remainder precisely)."""
    s = max(0, int(seconds))
    rem = _target_ts() - now()
    if rem > 0:
        s = min(s, max(1, int(rem) - 3))
    else:
        s = 0
    time.sleep(s)
    print("WAIT_DONE %s slept=%ds rem=%ds" % (iso(), s, int(_target_ts() - now())), flush=True)
    return 0


def pick_resample(rows):
    """Pick the cell to re-sample: best instruction cell >=1.5, else best cell >=1.5."""
    s1 = [r for r in rows if r.get("stage") == "S1" and num0(r.get("status")) == 200
          and num0(r.get("output_chars")) > 0]
    cells = {}
    for r in s1:
        cells.setdefault((r["strategy"], int(r["input_chars"]), r["model"]), []).append(
            r["output_chars"] / float(r["input_chars"]))
    cand = [(k, median(v)) for k, v in cells.items() if len(v) >= 2]
    instr = [x for x in cand if x[0][0] != "baseline"]
    if instr:
        k, m = max(instr, key=lambda kv: kv[1])
        if m >= 1.5:
            return (k[0], k[1], k[2], m)
    if cand:
        k, m = max(cand, key=lambda kv: kv[1])
        if m >= 1.5:
            return (k[0], k[1], k[2], m)
    return None


def phase_fire():
    accts = load_creds()
    target = datetime.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()
    nowt = now()
    if nowt < target:
        print("WAITING_FOR_T0 %s" % T0_UTC, flush=True)
        while now() < target - 1:
            time.sleep(min(30, max(1, target - now())))
    deadline = now() + FIRE_HARD

    # S0: STS identity
    for a in accts:
        row = {"ts": iso(), "stage": "S0", "model": "", "region": "", "strategy": "",
               "input_chars": 0, "output_chars": 0, "chars": 0, "ratio": 0.0,
               "acct_sha12": a["ak_sha12"], "acct4": a["acct"][-4:]}
        try:
            ident = client_sts(a)
            row.update({"status": 200, "account_match": ident.get("Account") == a["acct"],
                        "identity_account": ident.get("Account")})
        except Exception as e:
            code, msg = err4(e)
            row.update({"status": 0, "account_match": False, "code": code, "msg": msg})
        emit(row)
        print("S0 %s status=%s match=%s" % (a["acct"][-4:], row["status"], row.get("account_match")),
              flush=True)

    lanes = build_plan()
    # round 0 / round 1: full matrix, per-lane offset, 30s tick
    for rnd in range(SHOTS):
        jobs = []
        for l in lanes:
            jobs.append({"acct": accts[l["acct_idx"]], "model": l["model"], "region": REGION,
                         "stage": "S1", "strategy": l["strategy"], "size": l["size"],
                         "round": rnd, "shot": rnd, "offset": l["offset"]})
        alive = _run_jobs(jobs, deadline)
        print("ROUND %d done at %s alive=%d budget=%d" % (rnd, iso(), alive, BUDGET["n"]), flush=True)

    # select best cell for resample (instruction cells first, then any)
    rows = [json.loads(l) for l in open(FIRES, encoding="utf-8") if l.strip()]
    pick = pick_resample(rows)
    if pick is None:
        print("S2_SKIPPED no_cell_ge_1.5", flush=True)
    else:
        (strat, size, model), m = pick
        print("S2_PICK %s size=%d model=%s median=%.3f" % (strat, size, model, m), flush=True)
        base = now() + 1.0
        for shot in range(2):
            t_at = base + shot * TICK
            wait = t_at - now()
            if wait > 0:
                time.sleep(wait)
            jobs = [{"acct": accts[ai], "model": model, "region": REGION, "stage": "S2",
                     "strategy": strat, "size": size, "round": 2 + shot, "shot": shot,
                     "offset": 0} for ai in range(len(accts))]
            _run_jobs(jobs, deadline)
            print("S2_SHOT %d at %s" % (shot, iso()), flush=True)
    print("FIRE_DONE budget=%d at %s" % (BUDGET["n"], iso()), flush=True)
    return 0


def phase_sum():
    rows = []
    if os.path.exists(FIRES):
        rows = [json.loads(l) for l in open(FIRES, encoding="utf-8-sig") if l.strip()]
    markers = [r for r in rows if r.get("marker")]
    budget_stop = any(m.get("marker") == "BUDGET_STOP" for m in markers)
    res = judge_from_rows(rows, markers=markers, budget_stop=budget_stop)
    res["version"] = VERSION
    res["t0"] = T0_UTC
    res["generated_at"] = iso()
    res["n_rows"] = len([r for r in rows if not r.get("marker")])
    json.dump(res, open(os.path.join(OUT_DIR, "RESULTS.json"), "w"), ensure_ascii=False, indent=1)
    json.dump({"verdict": res["verdict"], "reason": res.get("reason"), "n_rows": res["n_rows"]},
              open(os.path.join(OUT_DIR, "FINAL.json"), "w"), ensure_ascii=False, indent=1)
    print("FINAL_VERDICT %s n_rows=%d reason=%s" % (res["verdict"], res["n_rows"], res.get("reason")),
          flush=True)
    return 0


def main():
    try:
        if len(sys.argv) < 2:
            print("usage: runner <preflight|wait|fire|sum> [seconds]")
            return 2
        ph = (sys.argv[1] or "").strip().lower()
        if ph == "preflight":
            return phase_preflight()
        if ph == "wait":
            return phase_wait(int(sys.argv[2]) if len(sys.argv) > 2 else 540)
        if ph == "fire":
            return phase_fire()
        if ph == "sum":
            return phase_sum()
        print("unknown phase")
        return 2
    except Exception:
        traceback.print_exc()
        try:
            emit({"stage": "FATAL", "marker": "FIRE_ABORT", "ts": iso(),
                  "error": traceback.format_exc()[-800:]})
        except Exception:
            pass
        return 1


if __name__ == "__main__":
    sys.exit(main())
