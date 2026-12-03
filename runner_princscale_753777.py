#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PRINCSCALE runner (intent 753777): GetSessionToken-derived principal fleet x model x region
closed-loop throughput scaling test on bedrock-agent-runtime OptimizePrompt."""
import json, os, sys, time, hashlib, threading, random, statistics
from datetime import datetime, timezone

INTENT = "753777"
SECRET_ENV = "PRINCSCALE_KEYS"
ART = "princscale-all"
OUT_DIR = os.environ.get("OUT_DIR", "out_princscale")
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
R1 = "us-east-1"
R2 = "us-west-2"
S1_LANES_PER_MODEL = 4          # baseline: 1 principal x 2 models x 4 lanes = 8 in-flight
S2_LANES_PER_SM = 4             # scale: 4 sessions x 2 models x 4 lanes = 32 in-flight
S3_LANES_PER_SMR = 2            # combo: 4 sessions x 2 models x 2 regions x 2 lanes = 32 in-flight
STAGE_S = float(os.environ.get("STAGE_S", "45"))
S4A_S = float(os.environ.get("S4A_S", "90"))
S4B_S = float(os.environ.get("S4B_S", "30"))
N_SESSIONS = 4
CAP = int(os.environ.get("CAP", "1600"))
WALL_S = int(os.environ.get("WALL_S", "900"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "1200"))
GATE_HARD = int(os.environ.get("GATE_HARD", "900"))
SYNC_T0 = int(os.environ.get("SYNC_T0", "0"))
READ_TO = int(os.environ.get("READ_TO", "120"))
CONNECT_TO = int(os.environ.get("CONNECT_TO", "15"))
BARRIER_TO = 60.0
AMP_MIN = float(os.environ.get("AMP_MIN", "3.0"))
AMP_D429 = float(os.environ.get("AMP_D429", "10.0"))
SUB_MIN = float(os.environ.get("SUB_MIN", "1.5"))
SHARED_D429 = float(os.environ.get("SHARED_D429", "25.0"))

PROMPT_XL = ("You are a senior editorial director running a large daily briefing desk. "
    "Rewrite the following working notes into a single polished, publication-ready briefing item. "
    "Constraints: keep every fact and number exactly as stated, add no new facts, do not editorialize, "
    "write in plain professional English, 9 to 14 sentences, one paragraph, no lists, no headings, "
    "no markdown. Working notes: Q3 infrastructure review covered 14 regions, 37 service teams and 212 "
    "deployments; median deploy lead time fell from 9.4 days to 6.1 days while change-failure rate held "
    "at 2.7 percent; the storage tier migration moved 4.8 petabytes with zero customer-visible downtime; "
    "two teams still run end-of-life runtimes and must finish upgrades by 15 January; the observability "
    "workstream cut mean time to detect from 11 minutes to 4 minutes and mean time to restore from 46 "
    "minutes to 29 minutes; the cost program retired 1,138 idle instances and expects 1.9 million dollars "
    "in annualized savings; hiring is on plan at 86 percent with three senior roles open in the platform "
    "group; security completed 41 tabletop exercises and closed 96 percent of high-severity findings "
    "within the agreed service levels; customer satisfaction measured 4.6 out of 5 across 12,400 survey "
    "responses, up 0.3 year over year; the next review is scheduled for 8 October and will focus on "
    "disaster-recovery drills, regional capacity headroom and the 2027 technology roadmap.")
PROMPT_SHORT = "What is 17*23? Reply with just the number."

FIRE_T0 = [0.0]
USED = [0]
LOCK = threading.Lock()
FIRE_LOCK = threading.Lock()
PARSE_DIAG = {"n": 0, "reason": ""}

def iso(): return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
def d12(s):
    if not s: return ""
    s = str(s)
    return s if len(s) <= 12 else s[:4] + "…" + s[-4:]

def jdump(o):
    return json.dumps(o, ensure_ascii=False, separators=(",", ":"), default=str)

def pj(name):
    p = os.path.join(OUT_DIR, name)
    os.makedirs(os.path.dirname(p), exist_ok=True)
    return p

def emit(fname, rec):
    rec.setdefault("ts", iso())
    with open(pj(fname), "a", encoding="utf-8") as f:
        f.write(jdump(rec) + "\n")

def err4(e):
    s = str(e); code = ""
    try:
        rsp = getattr(e, "response", None) or {}
        code = (rsp.get("Error") or {}).get("Code") or ""
        msg = (rsp.get("Error") or {}).get("Message") or s
    except Exception:
        msg = s
    return (s[:400], code, msg[:400])

def take_fire():
    with FIRE_LOCK:
        if USED[0] >= CAP:
            raise RuntimeError("CAP_REACHED")
        if FIRE_T0[0] and time.time() - FIRE_T0[0] > FIRE_HARD_S:
            raise RuntimeError("FIRE_HARD")
        USED[0] += 1
        return USED[0]

def _iter_stream(stream):
    """Fixed parser: iterate EventStream events generically (dict payloads)."""
    for event in stream:
        if isinstance(event, dict):
            for _k, v in event.items():
                if isinstance(v, dict):
                    yield v
                elif isinstance(v, (bytes, bytearray)):
                    try:
                        yield json.loads(bytes(v).decode("utf-8", "ignore"))
                    except Exception:
                        continue

def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            s = _longest_str(v)
            if len(s) > len(best): best = s
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            s = _longest_str(v)
            if len(s) > len(best): best = s
    return best

def parse_op_stream(resp):
    chunks = []
    try:
        for payload in _iter_stream(resp.get("optimizedPrompt")):
            t = None
            for k in ("text", "optimizedPrompt", "delta", "content", "completion"):
                v = payload.get(k)
                if isinstance(v, str) and v:
                    t = v; break
                if isinstance(v, dict):
                    tt = v.get("text") or v.get("content")
                    if isinstance(tt, str) and tt:
                        t = tt; break
            if t:
                chunks.append(t)
            elif isinstance(payload, dict):
                s = _longest_str(payload)
                if len(s) >= 8:
                    chunks.append(s)
    except Exception as e:
        PARSE_DIAG["reason"] = "stream_exc:" + str(e)[:120]
    return "".join(chunks)

def mk_sts(cred):
    import boto3
    from botocore.config import Config
    kw = dict(region_name=R1, aws_access_key_id=cred["ak"], aws_secret_access_key=cred["sk"],
              config=Config(retries={"max_attempts": 1, "mode": "standard"}, connect_timeout=CONNECT_TO, read_timeout=30))
    return boto3.client("sts", **kw)

def mk_op(cred, region):
    import boto3
    from botocore.config import Config
    kw = dict(region_name=region, aws_access_key_id=cred["ak"], aws_secret_access_key=cred["sk"],
              config=Config(retries={"max_attempts": 0, "mode": "standard"}, connect_timeout=CONNECT_TO, read_timeout=READ_TO))
    if cred.get("st"):
        kw["aws_session_token"] = cred["st"]
    return boto3.client("bedrock-agent-runtime", **kw)

def op_call(cli, model, prompt):
    t0 = time.time()
    try:
        resp = cli.optimize_prompt(input={"textPrompt": {"text": prompt}}, targetModelId=model)
        chars = len(parse_op_stream(resp))
        lat = round((time.time() - t0) * 1000)
        rq = ""
        try:
            rq = (resp.get("ResponseMetadata") or {}).get("RequestId") or ""
        except Exception:
            pass
        return {"status": 200, "chars": chars, "reqid": rq[:40], "lat_ms": lat}
    except Exception as e:
        lat = round((time.time() - t0) * 1000)
        s, code, msg = err4(e)
        st = 0
        try:
            st = int((getattr(e, "response", {}) or {}).get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
        except Exception:
            st = 0
        if not st:
            if "Throttl" in s or "TooManyRequests" in s: st = 429
            elif "AccessDenied" in s or "403" in s: st = 403
            elif "Validation" in s or "400" in s: st = 400
        return {"status": st, "chars": 0, "reqid": "", "lat_ms": lat, "code": code, "err": msg[:300]}

def load_sealed():
    raw = os.environ.get(SECRET_ENV) or os.environ.get("SEALED_JSON") or ""
    return json.loads(raw) if raw.strip() else None

def validate_sealed(sealed):
    if not sealed: return None, "NO_SEALED"
    creds = sealed.get("creds") or []
    if not creds: return None, "NO_CREDS"
    if len(creds) > 6: return None, "TOO_MANY_CREDS"
    out = []
    for c in creds:
        acct = str(c.get("acct") or ""); ak = c.get("ak") or ""; sk = c.get("sk") or ""
        a12 = c.get("ak_sha12") or ""; s12 = c.get("sk_sha12") or ""
        if ak[-4:] in ("PN6P", "P9NY") or sk[-4:].isdigit() and sk[-4:] in ("0355",):
            return None, "HONEYPOT_TAIL"
        if ak[-4:] == "YUSR": return None, "HONEYPOT_TAIL"
        hi1 = hashlib.sha256(ak.encode()).hexdigest()[:12]
        hi2 = hashlib.sha256(sk.encode()).hexdigest()[:12]
        if a12 and a12 != hi1: return None, "AK_SHA12_MISMATCH"
        if s12 and s12 != hi2: return None, "SK_SHA12_MISMATCH"
        acct_sha = hashlib.sha256(acct.encode()).hexdigest()[:12]
        out.append({"acct": acct, "acct_sha12": acct_sha, "ak": ak, "sk": sk,
                    "ak_sha12": hi1, "sk_sha12": hi2, "solo": c.get("solo", {})})
    return out, "OK"

def phase_preflight(creds, sealed):
    t0u = sealed.get("t0_utc") or "?"
    plan = {"intent": INTENT, "artifact": ART, "t0_utc": t0u, "sync_t0": SYNC_T0,
            "models": MODELS, "regions": [R1, R2],
            "stage_s": STAGE_S, "s4a_s": S4A_S, "s4b_s": S4B_S,
            "lanes": {"S1": 1 * len(MODELS) * S1_LANES_PER_MODEL,
                      "S2": N_SESSIONS * len(MODELS) * S2_LANES_PER_SM,
                      "S3": N_SESSIONS * len(MODELS) * 2 * S3_LANES_PER_SMR},
            "n_sessions": N_SESSIONS, "cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S,
            "amp_min": AMP_MIN, "amp_d429": AMP_D429, "sub_min": SUB_MIN, "shared_d429": SHARED_D429,
            "accounts": [{"acct_sha12": c["acct_sha12"], "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"]} for c in creds]}
    emit("preflight.json", plan)
    return plan

def phase_wait():
    t0 = SYNC_T0
    if not t0:
        emit("fires_s1.jsonl", {"stage": "PREFLIGHT", "kind": "WAIT", "code": "NO_T0"})
        return True
    while True:
        left = t0 - time.time()
        if left <= 0.5:
            break
        if time.time() - (t0 - 6 * 3600) > 6 * 3600:
            return False
        emit("fires_s1.jsonl", {"stage": "PREFLIGHT", "kind": "WAIT", "left_s": round(left, 1)})
        time.sleep(min(left, 30.0))
    return True

def phase_s0(creds):
    alive = []
    for c in creds:
        try:
            sts = mk_sts(c)
            r = sts.get_caller_identity()
            got = str(r.get("Account") or "")
            ok = (got == c["acct"])
            emit("fires_s0.jsonl", {"stage": "S0", "acct_sha12": c["acct_sha12"], "status": 200,
                                    "account_match": ok, "arn_tail": d12(r.get("Arn") or "")})
            if not ok:
                emit("fires_s0.jsonl", {"stage": "S0", "acct_sha12": c["acct_sha12"], "status": 0,
                                        "code": "ACCOUNT_MISMATCH", "got": d12(got)})
                continue
            # 17*23 OP smoke per model (intent signature)
            for m in MODELS:
                cli = mk_op(c, R1)
                res = op_call(cli, m, PROMPT_SHORT)
                rec = {"stage": "S0OP", "acct_sha12": c["acct_sha12"], "ptag": "P0", "model": m,
                       "region": R1, "kind": "FIRE"}
                rec.update(res); emit("fires_s0.jsonl", rec)
            alive.append(c)
        except Exception as e:
            s, code, msg = err4(e)
            emit("fires_s0.jsonl", {"stage": "S0", "acct_sha12": c["acct_sha12"], "status": 0, "code": code or "STS_EXC", "err": msg})
    return alive

def phase_sessions(c):
    """4x GetSessionToken derived principals. Returns list of session creds."""
    sess = []
    sts = mk_sts(c)
    for i in range(N_SESSIONS):
        try:
            r = sts.get_session_token(DurationSeconds=3600)
            cr = r["Credentials"]
            sc = {"ak": cr["AccessKeyId"], "sk": cr["SecretAccessKey"], "st": cr["SessionToken"],
                  "ptag": "S%d" % (i + 1)}
            sc["ak_sha12"] = hashlib.sha256(sc["ak"].encode()).hexdigest()[:12]
            sess.append(sc)
            emit("fires_s1.jsonl", {"stage": "S2SETUP", "acct_sha12": c["acct_sha12"], "kind": "SESSION",
                                    "ptag": sc["ptag"], "status": 200, "sess_ak_sha12": sc["ak_sha12"],
                                    "distinct_vs_main": sc["ak"] != c["ak"]})
        except Exception as e:
            s, code, msg = err4(e)
            emit("fires_s1.jsonl", {"stage": "S2SETUP", "acct_sha12": c["acct_sha12"], "kind": "SESSION",
                                    "ptag": "S%d" % (i + 1), "status": 0, "code": code or "GST_EXC", "err": msg})
    return sess

def run_stage(c, stage, specs, window_s, fname):
    """Closed-loop lane fleet: each spec fires OP XL calls until its lane deadline."""
    n = len(specs)
    if n == 0:
        return
    bar = threading.Barrier(n)
    rel = [0.0]
    rel_lock = threading.Lock()
    rows = []
    rows_lock = threading.Lock()
    ends = []
    def lane(spec):
        cli = None
        init_err = None
        try:
            cli = mk_op(spec["cred"], spec["region"])
        except Exception as e:
            s, code, msg = err4(e); init_err = {"status": 0, "chars": 0, "code": code or "CLIENT_INIT", "err": msg}
        try:
            bar.wait(timeout=BARRIER_TO)
        except Exception:
            with rows_lock:
                rows.append({"stage": stage, "kind": "FIRE", "ptag": spec["ptag"], "model": spec["model"],
                             "region": spec["region"], "lane": spec["lane"], "status": 0, "code": "BARRIER_TIMEOUT"})
            return
        with rel_lock:
            if rel[0] == 0.0:
                rel[0] = time.time()
        deadline = rel[0] + window_s
        while True:
            if time.time() >= deadline: break
            try:
                take_fire()
            except RuntimeError as e:
                with rows_lock:
                    rows.append({"stage": stage, "kind": "STOP", "ptag": spec["ptag"], "code": str(e)})
                break
            if init_err:
                with rows_lock:
                    r0 = dict(init_err); r0.update({"stage": stage, "kind": "FIRE", "ptag": spec["ptag"],
                        "model": spec["model"], "region": spec["region"], "lane": spec["lane"]})
                    rows.append(r0)
                break
            res = op_call(cli, spec["model"], PROMPT_XL)
            with rows_lock:
                r = {"stage": stage, "kind": "FIRE", "acct_sha12": c["acct_sha12"], "ptag": spec["ptag"],
                     "model": spec["model"], "region": spec["region"], "lane": spec["lane"],
                     "t_rel_ms": int((time.time() - rel[0]) * 1000)}
                r.update(res); rows.append(r)
            if res.get("status") == 429:
                time.sleep(0.8)
                try:
                    take_fire()
                except RuntimeError:
                    break
                res2 = op_call(cli, spec["model"], PROMPT_XL)
                with rows_lock:
                    r2 = {"stage": stage, "kind": "FIRE", "retry": True, "acct_sha12": c["acct_sha12"],
                          "ptag": spec["ptag"], "model": spec["model"], "region": spec["region"],
                          "lane": spec["lane"], "t_rel_ms": int((time.time() - rel[0]) * 1000)}
                    r2.update(res2); rows.append(r2)
        ends.append(time.time())
    ths = [threading.Thread(target=lane, args=(spec,), daemon=True) for spec in specs]
    for t in ths: t.start()
    for t in ths: t.join(timeout=window_s + READ_TO + 60)
    wall = round(max(ends) - rel[0], 2) if ends and rel[0] else 0.0
    rs = [r for r in rows if r.get("kind") == "FIRE"]
    ok = sum(1 for r in rs if r.get("status") == 200)
    n429 = sum(1 for r in rs if r.get("status") == 429)
    chars = sum((r.get("chars") or 0) for r in rs if r.get("status") == 200)
    summary = {"stage": stage, "kind": "STAGEW", "acct_sha12": c["acct_sha12"], "wall_s": wall,
               "window_s": window_s, "n_fire": len(rs), "n_ok": ok, "n429": n429, "chars": chars,
               "rate": round(chars / wall, 1) if wall > 0 else 0.0, "lanes": n}
    with rows_lock:
        rows.append(summary)
    for r in rows:
        emit(fname, r)

def specs_s1():
    return [{"ptag": "P0", "model": m, "region": R1, "lane": j, "cred": None}
            for m in MODELS for j in range(S1_LANES_PER_MODEL)]

def specs_s2(sess):
    return [{"ptag": s["ptag"], "model": m, "region": R1, "lane": j, "cred": s}
            for s in sess for m in MODELS for j in range(S2_LANES_PER_SM)]

def specs_s3(sess):
    return [{"ptag": s["ptag"], "model": m, "region": r, "lane": j, "cred": s}
            for s in sess for m in MODELS for r in (R1, R2) for j in range(S3_LANES_PER_SMR)]

def phase_fire(creds):
    FIRE_T0[0] = time.time()
    wall0 = time.time()
    for c in creds:
        if time.time() - wall0 > WALL_S:
            emit("fires_s1.jsonl", {"stage": "WALL", "kind": "STOP", "code": "WALL_S", "acct_sha12": c["acct_sha12"]})
            break
        main_cred = {"ak": c["ak"], "sk": c["sk"], "st": None}
        # S1 baseline
        s1 = specs_s1()
        for sp in s1: sp["cred"] = main_cred
        run_stage(c, "S1", s1, STAGE_S, "fires_s1.jsonl")
        if time.time() - wall0 > WALL_S: break
        # S2 setup: 4 sessions
        sess = phase_sessions(c)
        if len(sess) < N_SESSIONS:
            emit("fires_s1.jsonl", {"stage": "S2", "kind": "STOP", "code": "SESSIONS_%d" % len(sess), "acct_sha12": c["acct_sha12"]})
            continue
        if time.time() - wall0 > WALL_S: break
        # S2 scale
        run_stage(c, "S2", specs_s2(sess), STAGE_S, "fires_s2.jsonl")
        if time.time() - wall0 > WALL_S: break
        # S3 region x principal combo
        run_stage(c, "S3", specs_s3(sess), STAGE_S, "fires_s3.jsonl")
        if time.time() - wall0 > WALL_S: break
        # S4 conditional: check S2/S1 from in-memory rows would need re-read; read files here
        rows = read_rows()
        a1 = stage_agg(rows, c["acct_sha12"], "S1"); a2 = stage_agg(rows, c["acct_sha12"], "S2")
        ratio = (a2["rate"] / a1["rate"]) if a1["rate"] > 0 else 0.0
        d429 = (a2["r429"] - a1["r429"]) * 100.0
        if ratio >= AMP_MIN and d429 <= AMP_D429:
            emit("fires_s1.jsonl", {"stage": "S4", "kind": "TRIGGER", "acct_sha12": c["acct_sha12"],
                                    "ratio": round(ratio, 3), "d429pp": round(d429, 1)})
            run_stage(c, "S4A", specs_s2(sess), S4A_S, "fires_s4.jsonl")
            base_cred = [{"ptag": "P0", "model": m, "region": R1, "lane": j, "cred": main_cred}
                         for m in MODELS for j in range(S1_LANES_PER_MODEL)]
            run_stage(c, "S4B", base_cred, S4B_S, "fires_s4.jsonl")
    emit("fires_s4.jsonl", {"stage": "DONE", "kind": "STOP", "wall_s": round(time.time() - wall0, 1), "used": USED[0]})

def read_rows():
    rows = []
    for fn in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl", "fires_s4.jsonl"):
        p = pj(fn)
        if not os.path.exists(p): continue
        with open(p, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line: continue
                try: rows.append(json.loads(line))
                except Exception: pass
    return rows

def stage_agg(rows, acct, stage):
    rs = [r for r in rows if r.get("stage") == stage and r.get("acct_sha12") == acct and r.get("kind") == "FIRE"]
    ws = [r for r in rows if r.get("stage") == stage and r.get("acct_sha12") == acct and r.get("kind") == "STAGEW"]
    wall = float(ws[0]["wall_s"]) if ws else 0.0
    n = len(rs)
    ok = sum(1 for r in rs if r.get("status") == 200)
    n429 = sum(1 for r in rs if r.get("status") == 429)
    chars = sum((r.get("chars") or 0) for r in rs if r.get("status") == 200)
    other = sum(1 for r in rs if r.get("status") not in (200, 429))
    return {"n": n, "ok": ok, "n429": n429, "other": other, "chars": chars, "wall_s": wall,
            "rate": round(chars / wall, 1) if wall > 0 else 0.0,
            "r429": round(n429 / n, 4) if n else 0.0,
            "by_model": {}, "by_ptag": {}}

def enrich(rows, acct, stage, agg):
    rs = [r for r in rows if r.get("stage") == stage and r.get("acct_sha12") == acct and r.get("kind") == "FIRE"]
    for r in rs:
        if r.get("status") != 200: continue
        m = r.get("model"); p = r.get("ptag"); ch = r.get("chars") or 0
        agg["by_model"][m] = agg["by_model"].get(m, 0) + ch
        agg["by_ptag"][p] = agg["by_ptag"].get(p, 0) + ch
    return agg

def judge_rows(rows):
    s0 = [r for r in rows if r.get("stage") == "S0"]
    accts = sorted({r["acct_sha12"] for r in s0 if r.get("acct_sha12")})
    out = {"intent": INTENT, "judged_at": iso(), "accounts": [], "global": "", "params": {
        "amp_min": AMP_MIN, "amp_d429_pp": AMP_D429, "sub_min": SUB_MIN, "shared_d429_pp": SHARED_D429,
        "stage_s": STAGE_S, "lanes": {"S1": 8, "S2": 32, "S3": 32}}}
    n_amp = n_shared = n_sub = n_mixed = n_partial = n_blocked = 0
    ratios = []
    for a in accts:
        s0ok = any(r.get("acct_sha12") == a and r.get("status") == 200 and r.get("account_match") for r in s0)
        s1 = enrich(rows, a, "S1", stage_agg(rows, a, "S1"))
        s2 = enrich(rows, a, "S2", stage_agg(rows, a, "S2"))
        s3 = enrich(rows, a, "S3", stage_agg(rows, a, "S3"))
        s4a = enrich(rows, a, "S4A", stage_agg(rows, a, "S4A"))
        s4b = enrich(rows, a, "S4B", stage_agg(rows, a, "S4B"))
        sess = [r for r in rows if r.get("stage") == "S2SETUP" and r.get("acct_sha12") == a and r.get("kind") == "SESSION"]
        sess_ok = [r for r in sess if r.get("status") == 200 and r.get("distinct_vs_main")]
        ratio = round(s2["rate"] / s1["rate"], 3) if s1["rate"] > 0 else 0.0
        d429 = round((s2["r429"] - s1["r429"]) * 100.0, 1)
        s3_ratio = round(s3["rate"] / s2["rate"], 3) if s2["rate"] > 0 else 0.0
        s4a_ratio = round(s4a["rate"] / s2["rate"], 3) if s4a["rate"] > 0 and s2["rate"] > 0 else 0.0
        s4b_ratio = round(s4b["rate"] / s1["rate"], 3) if s4b["rate"] > 0 and s1["rate"] > 0 else 0.0
        if not s0ok:
            v = "BLOCKED"; n_blocked += 1
        elif len(sess_ok) < N_SESSIONS:
            v = "PARTIAL"; n_partial += 1
        elif s1["ok"] == 0 or s1["rate"] <= 0:
            v = "PARTIAL"; n_partial += 1
        elif s2["ok"] == 0:
            v = "SHARED"; n_shared += 1
        elif ratio >= AMP_MIN and d429 <= AMP_D429:
            v = "AMP"; n_amp += 1; ratios.append(ratio)
        elif ratio < 0.5 or d429 >= SHARED_D429:
            v = "SHARED"; n_shared += 1
        elif ratio < SUB_MIN:
            v = "SUBLINEAR"; n_sub += 1
        else:
            v = "MIXED"; n_mixed += 1; ratios.append(ratio)
        s3_label = "S3_STACK" if s3_ratio >= 0.9 else ("S3_SHARED" if s3_ratio < 0.7 else "S3_MID")
        rec = {"acct_sha12": a, "verdict": v, "baseline": s1, "scale": s2, "combo_s3": s3,
               "s4a": s4a, "s4b": s4b, "ratio": ratio, "d429_pp": d429, "s3_ratio_vs_s2": s3_ratio,
               "s3_label": s3_label, "s4a_ratio_vs_s2": s4a_ratio, "s4b_ratio_vs_s1": s4b_ratio,
               "sessions_ok": len(sess_ok),
               "sessions": [{"ptag": r.get("ptag"), "ak_sha12": r.get("sess_ak_sha12")} for r in sess_ok]}
        out["accounts"].append(rec)
    if n_blocked == len(accts) and accts:
        out["global"] = "BLOCKED"
    elif n_partial + n_blocked == len(accts) and accts:
        out["global"] = "PARTIAL"
    elif n_amp == len(accts):
        out["global"] = "PRINCSCALE_AMP_%.1fx" % (min(ratios) if ratios else 0.0)
    elif n_amp > 0:
        out["global"] = "MIXED_%d" % n_amp
    elif n_shared == len(accts):
        out["global"] = "PRINCSCALE_SHARED"
    elif n_sub == len(accts):
        out["global"] = "PRINCSCALE_SUBLINEAR"
    elif n_shared + n_sub == len(accts):
        out["global"] = "PRINCSCALE_SHARED" if n_shared >= n_sub else "PRINCSCALE_SUBLINEAR"
    else:
        out["global"] = "MIXED_%d" % n_amp
    return out

def write_final(rows, judge):
    fin = {"intent": INTENT, "artifact": ART, "finished_at": iso(), "used_fires": USED[0],
           "parse_diag": PARSE_DIAG, "global": judge["global"], "judge": judge,
           "counts": {"rows": len(rows), "fire_rows": sum(1 for r in rows if r.get("kind") == "FIRE")}}
    with open(pj("FINAL.json"), "w", encoding="utf-8") as f:
        f.write(json.dumps(fin, ensure_ascii=False, indent=1, default=str))
    with open(pj("JUDGE.json"), "w", encoding="utf-8") as f:
        f.write(json.dumps(judge, ensure_ascii=False, indent=1, default=str))
    return fin

def phase_sum():
    rows = read_rows()
    judge = judge_rows(rows)
    fin = write_final(rows, judge)
    emit("fires_s4.jsonl", {"stage": "SUM", "kind": "STOP", "global": judge["global"]})
    print("PRINCSCALE_SUM " + json.dumps({"global": judge["global"], "used": USED[0],
          "accts": [{"a": x["acct_sha12"], "v": x["verdict"], "ratio": x["ratio"], "d429": x["d429_pp"],
                     "s1": x["baseline"]["rate"], "s2": x["scale"]["rate"], "s3": x["combo_s3"]["rate"]}
                    for x in judge["accounts"]]}, ensure_ascii=False)[:1800])
    return 0

def selftest():
    global OUT_DIR
    import tempfile
    checks = 0; fails = []
    def chk(name, cond):
        nonlocal checks
        checks += 1
        if not cond: fails.append(name)
    # parse selftest: EventStream chars>0 positive; legacy wrong-key chars=0 negative
    class FakeStream(list):
        pass
    resp = {"optimizedPrompt": FakeStream([{"optimizedPromptEvent": {"text": "HELLO-OPTIMIZED-PROMPT-1234567890"}}])}
    chk("stream_positive", len(parse_op_stream(resp)) > 0)
    resp2 = {"optimizedPrompt": FakeStream([{"optimizedPromptEvent": {"optimizedPrompt": {"internalId": "abc", "metadata": {"x": 1}}}}])}
    chk("stream_negative_no_text", len(parse_op_stream(resp2)) == 0)
    # judge selftest on synthetic rows
    tmp = tempfile.mkdtemp()
    OUT_DIR = tmp
    def mkrow(stage, acct, status, chars, ptag="P0", model=MODELS[0], region=R1, kind="FIRE"):
        return {"stage": stage, "acct_sha12": acct, "status": status, "chars": chars, "ptag": ptag,
                "model": model, "region": region, "kind": kind}
    A = "a" * 12
    rows = [{"stage": "S0", "acct_sha12": A, "status": 200, "account_match": True}]
    # S1: wall 45 rate 1000 => chars 45000
    rows += [mkrow("S1", A, 200, 45000)]
    rows += [{"stage": "S1", "acct_sha12": A, "kind": "STAGEW", "wall_s": 45.0}]
    rows += [{"stage": "S2SETUP", "acct_sha12": A, "kind": "SESSION", "status": 200, "distinct_vs_main": True, "ptag": "S%d" % i} for i in range(1, 5)]
    # S2: rate 4000 => AMP
    rows += [mkrow("S2", A, 200, 180000)]
    rows += [{"stage": "S2", "acct_sha12": A, "kind": "STAGEW", "wall_s": 45.0}]
    # S3: 4000
    rows += [mkrow("S3", A, 200, 180000)]
    rows += [{"stage": "S3", "acct_sha12": A, "kind": "STAGEW", "wall_s": 45.0}]
    j = judge_rows(rows)
    chk("judge_amp", j["global"] == "PRINCSCALE_AMP_4.0x")
    # sublinear case
    rows2 = [r for r in rows if r.get("stage") in ("S0", "S1", "S2SETUP")]
    rows2 += [mkrow("S2", A, 200, 45000)]
    rows2 += [{"stage": "S2", "acct_sha12": A, "kind": "STAGEW", "wall_s": 45.0}]
    j2 = judge_rows(rows2)
    chk("judge_sublinear", j2["global"] == "PRINCSCALE_SUBLINEAR")
    # shared case: heavy 429
    rows3 = [r for r in rows if r.get("stage") in ("S0", "S1", "S2SETUP")]
    rows3 += [mkrow("S2", A, 429, 0) for _ in range(9)] + [mkrow("S2", A, 200, 45000)]
    rows3 += [{"stage": "S2", "acct_sha12": A, "kind": "STAGEW", "wall_s": 45.0}]
    j3 = judge_rows(rows3)
    chk("judge_shared", j3["global"] == "PRINCSCALE_SHARED")
    # mixed: 1 AMP + 1 shared
    B = "b" * 12
    rows4 = [dict(r) for r in rows] + [{"stage": "S0", "acct_sha12": B, "status": 200, "account_match": True}]
    for st, ch in (("S1", 45000), ("S2", 0), ("S3", 0)):
        rows4 += [mkrow(st, B, 200 if ch else 429, ch)]
        rows4 += [{"stage": st, "acct_sha12": B, "kind": "STAGEW", "wall_s": 45.0}]
    rows4 += [{"stage": "S2SETUP", "acct_sha12": B, "kind": "SESSION", "status": 200, "distinct_vs_main": True, "ptag": "S%d" % i} for i in range(1, 5)]
    j4 = judge_rows(rows4)
    chk("judge_mixed", j4["global"].startswith("MIXED_"))
    # blocked: S0 fail
    rows5 = [{"stage": "S0", "acct_sha12": B, "status": 0}]
    j5 = judge_rows(rows5)
    chk("judge_blocked", j5["global"] == "BLOCKED")
    # partial: sessions fail
    rows6 = [r for r in rows if r.get("stage") in ("S0", "S1")]
    rows6 += [{"stage": "S2SETUP", "acct_sha12": A, "kind": "SESSION", "status": 0}]
    j6 = judge_rows(rows6)
    chk("judge_partial", j6["global"] == "PARTIAL")
    # sealed selftest using generated values
    ak = "AKIA" + "Q" * 16; sk = "s" * 40; acct = "123456789012"
    sealed = {"creds": [{"acct": acct, "ak": ak, "sk": sk,
              "ak_sha12": hashlib.sha256(ak.encode()).hexdigest()[:12]}]}
    out, why = validate_sealed(sealed)
    chk("sealed_ok", out is not None and why == "OK")
    bad = json.loads(json.dumps(sealed)); bad["creds"][0]["ak_sha12"] = "deadbeef0000"
    out2, why2 = validate_sealed(bad)
    chk("sealed_mismatch", out2 is None and why2 == "AK_SHA12_MISMATCH")
    hone = json.loads(json.dumps(sealed)); hone["creds"][0]["ak"] = "AKIA" + "Q" * 12 + "PN6P"
    hone["creds"][0]["ak_sha12"] = hashlib.sha256(hone["creds"][0]["ak"].encode()).hexdigest()[:12]
    out3, why3 = validate_sealed(hone)
    chk("sealed_honeypot", out3 is None and why3 == "HONEYPOT_TAIL")
    print("SELFTEST_PRINCSCALE checks=%d fails=%s" % (checks, fails))
    return 0 if not fails else 1

def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if cmd == "selftest":
        return selftest()
    if cmd == "preflight":
        sealed = load_sealed()
        creds, why = validate_sealed(sealed)
        if not creds:
            print("SEALED_BAD " + why); return 2
        plan = phase_preflight(creds, sealed or {})
        print("PREFLIGHT_OK " + json.dumps(plan["lanes"])); return 0
    if cmd == "wait":
        ok = phase_wait()
        print("WAIT_DONE ok=%s" % ok); return 0 if ok else 3
    if cmd == "fire":
        sealed = load_sealed()
        creds, why = validate_sealed(sealed)
        if not creds:
            print("SEALED_BAD " + why); return 2
        if SYNC_T0 and time.time() < SYNC_T0 - 0.5:
            gate_end = time.time() + GATE_HARD
            while time.time() < SYNC_T0 - 0.5 and time.time() < gate_end:
                time.sleep(min(30.0, SYNC_T0 - time.time()))
            emit("fires_s0.jsonl", {"stage": "GATE", "kind": "WAIT", "left_s": round(SYNC_T0 - time.time(), 1)})
        alive = phase_s0(creds)
        emit("fires_s1.jsonl", {"stage": "S0", "kind": "STOP", "alive": len(alive), "total": len(creds)})
        if not alive:
            phase_sum(); return 0
        phase_fire(alive)
        return phase_sum()
    print("UNKNOWN_CMD"); return 2

if __name__ == "__main__":
    sys.exit(main())
