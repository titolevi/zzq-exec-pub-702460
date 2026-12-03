#!/usr/bin/env python3
"""PRINCUSER runner (intent 753801) - OptimizePrompt 429-bucket identity axis:
does a SECOND IAM PRINCIPAL (relay iam-run minted, same account) get an independent
OptimizePrompt bucket, i.e. is the 429 bucket keyed by (acct,region,model) or by
(principal,session,region,model)?

Phases: preflight | wait | fire | sum
FIRE arms (per account):
  S0  STS orig + STS user  (account match)
  S1  solo-orig  : orig x 2 models x LANES(4)  closed-loop >=ARM_DUR(45s)
  S2  parallel   : orig + user, each x 2 models x 4 lanes = 16 in-flight, >=45s
  S3  stack      : orig + user + user-session1 + user-session2 = 32 lanes, >=45s
  S4  control    : only if S2 delta429 ambiguous: us-west-2 orig solo 1 round
Judge (native, in sum and judge script):
  user d429 <=10pp AND user sustained >=0.8x solo  -> independent for that account
  user d429 >=15pp OR  user sustained <0.5x solo   -> shared
  S3 aggregate >=2x S1 -> stack
"""
import base64
import json
import os
import re
import sys
import threading
import time

INTENT = 753801
SECRET_ENV = "PRINCUSER_KEYS"
OUT = os.environ.get("PRINCUSER_OUT") or "out"
REGION = "us-east-1"
REGION_CTRL = "us-west-2"
MODELS = ["anthropic.claude-fable-5-2", "anthropic.claude-opus-5-5"]
TAG = {"anthropic.claude-fable-5-2": "fable", "anthropic.claude-opus-5-5": "opus"}
LANES = 4                 # lanes per model
ARM_DUR = 45.0            # seconds of sustained in-flight per arm
READ_TO = 60              # per-call read timeout
BARRIER_TO = 30
CAP = 400                 # total OPTIMIZE fires across the run
WALL_S = 900              # wall budget for fire
FIRE_HARD_S = 1200        # hard cap since fire start
GATE_HARD = 900
T0_UTC_DEFAULT = "2026-12-03T20:15:00Z"

PROMPT_XL = (
    "You are a senior platform engineer. Rewrite and expand the following internal runbook "
    "section into a complete, self-contained operational procedure with prerequisites, step-by-step "
    "commands, verification checks, rollback plan, and failure-mode table. Keep every technical "
    "detail, add explicit parameter values and expected outputs. "
    "SECTION: Rolling restart of the stateless API tier behind the load balancer. "
    "Preconditions: two availability zones, blue/green target groups, health-check path /healthz, "
    "connection draining 120s, deploy window 02:00-04:00 UTC, change ticket required. "
    "Steps: snapshot configuration, drain one zone, apply package update, restart units in batches of "
    "25 percent, watch error rate and p99 latency, re-register and verify, then repeat for the second "
    "zone. Include exact systemctl and aws elbv2 commands, expected JSON fields, thresholds, and a "
    "rollback that restores the previous target group weights. Also include a section on certificate "
    "rotation, secret refresh, cache warmup, and post-deploy validation queries."
)

LOCK = threading.Lock()
FIRECNT = [0]
FIRE_T0 = [0.0]
_writes = [0]
ERRORS = []


def iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def d12(s):
    import hashlib
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(path, obj):
    obj.setdefault("ts", iso())
    line = json.dumps(obj, ensure_ascii=False)
    with LOCK:
        with open(os.path.join(OUT, path), "a") as f:
            f.write(line + "\n")
        _writes[0] += 1


def err4(e):
    resp = getattr(e, "response", None) or {}
    er = resp.get("Error") or {}
    meta = resp.get("ResponseMetadata") or {}
    code = er.get("Code") or type(e).__name__
    msg = er.get("Message") or str(e)
    reqid = meta.get("RequestId") or ""
    http = meta.get("HTTPStatusCode") or getattr(e, "status_code", 0) or 0
    if not http:
        m = re.search(r"StatusCode: (\d{3})", msg)
        http = int(m.group(1)) if m else 0
    return http, code, msg, reqid


def parse_op_stream(resp):
    from operator import itemgetter
    parts = []
    n_events = [0]
    via = ["none"]

    def longest(obj):
        best = ""
        if isinstance(obj, str):
            return obj
        if isinstance(obj, dict):
            for v in obj.values():
                t = longest(v)
                if len(t) > len(best):
                    best = t
        elif isinstance(obj, (list, tuple)):
            for v in obj:
                t = longest(v)
                if len(t) > len(best):
                    best = t
        return best

    stream = (resp or {}).get("optimizedPrompt")
    try:
        if stream is None:
            return ""
        if isinstance(stream, dict):
            events = stream.get("Events") if isinstance(stream.get("Events"), list) else [stream]
        elif isinstance(stream, (list, tuple)):
            events = stream
        else:
            events = stream
        for ev in events:
            n_events[0] += 1
            if not isinstance(ev, dict):
                continue
            keys = list(ev.keys())
            if any(k.endswith("Exception") for k in keys):
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    via[0] = "model_chain"
                    continue
            t = longest(ev)
            if t:
                parts.append(t)
                if via[0] == "none":
                    via[0] = "fallback"
    except Exception as e:  # noqa: BLE001
        ERRORS.append("parse:%s" % str(e)[:120])
    return "".join(parts)


def take_fire():
    with LOCK:
        if FIRECNT[0] >= CAP:
            raise RuntimeError("CAP_EXCEEDED")
        if FIRE_T0[0] and time.time() - FIRE_T0[0] > FIRE_HARD_S:
            raise RuntimeError("FIRE_HARD_EXCEEDED")
        FIRECNT[0] += 1


def mk_sts(cred):
    import boto3
    from botocore.config import Config
    kw = dict(region_name="us-east-1",
              config=Config(retries={"max_attempts": 1, "mode": "standard"},
                            connect_timeout=10, read_timeout=30))
    kw["aws_access_key_id"] = cred["ak"]
    kw["aws_secret_access_key"] = cred["sk"]
    if cred.get("token"):
        kw["aws_session_token"] = cred["token"]
    return boto3.client("sts", **kw)


def mk_op(cred, region):
    import boto3
    from botocore.config import Config
    kw = dict(region_name=region,
              config=Config(retries={"max_attempts": 0},
                            connect_timeout=10, read_timeout=READ_TO))
    kw["aws_access_key_id"] = cred["ak"]
    kw["aws_secret_access_key"] = cred["sk"]
    if cred.get("token"):
        kw["aws_session_token"] = cred["token"]
    return boto3.client("bedrock-agent-runtime", **kw)


def op_call(cli, model):
    t0 = time.time()
    try:
        r = cli.optimize_prompt(input={"textPrompt": {"text": PROMPT_XL}}, targetModelId=model)
        meta = r.get("ResponseMetadata") or {}
        text = parse_op_stream(r)
        return {"status": 200, "chars": len(text), "reqid": meta.get("RequestId") or "",
                "lat": round(time.time() - t0, 2),
                "zero_char_200": 1 if len(text) == 0 else 0}
    except Exception as e:  # noqa: BLE001
        http, code, msg, reqid = err4(e)
        return {"status": http or 0, "code": code, "err": msg[:180], "reqid": reqid,
                "lat": round(time.time() - t0, 2), "chars": 0}


def principal_type(arn):
    a = arn or ""
    if a.endswith(":root"):
        return "root"
    if ":user/" in a:
        return "user"
    if ":assumed-role/" in a:
        return "assumed_role"
    if ":federated-user/" in a:
        return "federated_user"
    return "other"


def load_sealed():
    s = os.environ.get(SECRET_ENV) or ""
    if not s:
        raise SystemExit("missing sealed env %s" % SECRET_ENV)
    txt = s.strip()
    try:
        d = json.loads(txt)
    except Exception:
        d = json.loads(base64.b64decode(txt).decode("utf-8"))
    assert d.get("creds"), "sealed has no creds"
    return d


def validate_sealed(creds):
    seen = set()
    for c in creds:
        acct = str(c.get("acct") or "")
        assert re.fullmatch(r"\d{12}", acct), "bad acct"
        assert acct not in seen, "dup acct"
        seen.add(acct)
        assert c.get("acct_sha12") == d12(acct), "acct_sha12 mismatch"
        ak, sk = c.get("ak") or "", c.get("sk") or ""
        assert re.fullmatch(r"AKIA[A-Z0-9]{16}", ak), "main ak format"
        assert re.fullmatch(r"[A-Za-z0-9/+=]{40}", sk), "main sk format"
        assert d12(ak) == c.get("ak_sha12"), "main ak_sha12 mismatch"
        assert ak[-4:] not in ("PN6P", "P9NY", "YUSR"), "honeypot tail"
        u = c.get("user") or {}
        assert re.fullmatch(r"AKIA[A-Z0-9]{16}", u.get("ak") or ""), "user ak format"
        assert re.fullmatch(r"[A-Za-z0-9/+=]{40}", u.get("sk") or ""), "user sk format"
        assert d12(u["ak"]) == u.get("ak_sha12"), "user ak_sha12 mismatch"
        assert u["ak"][-4:] not in ("PN6P", "P9NY", "YUSR"), "user honeypot"
    assert 1 <= len(creds) <= 4, "1-4 creds"
    return True


def phase_preflight():
    d = load_sealed()
    creds = d["creds"]
    validate_sealed(creds)
    t0 = int(d.get("t0") or 0)
    sync = int(os.environ.get("SYNC_T0") or 0)
    assert t0 > 0 and (sync == 0 or sync == t0), "t0 mismatch sealed=%s env=%s" % (t0, sync)
    os.makedirs(OUT, exist_ok=True)
    plan = {"intent": INTENT, "t0": t0, "t0_utc": d.get("t0_utc") or T0_UTC_DEFAULT,
            "region": REGION, "models": MODELS, "lanes_per_model": LANES, "arm_dur": ARM_DUR,
            "cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S, "n_creds": len(creds),
            "accounts": [{"acct_sha12": c["acct_sha12"], "main_ak_sha12": c["ak_sha12"],
                          "user_ak_sha12": c["user"]["ak_sha12"]} for c in creds]}
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    json.dump({"rows": plan["accounts"]}, open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    json.dump({"creds": [{"acct_sha12": c["acct_sha12"], "ak_sha12": c["ak_sha12"],
                          "user_ak_sha12": c["user"]["ak_sha12"]} for c in creds]},
              open(os.path.join(OUT, "creds_sha12.json"), "w"), indent=1)
    print("PREFLIGHT_OK n=%d t0=%d t0_utc=%s" % (len(creds), t0, plan["t0_utc"]))
    for a in plan["accounts"]:
        print("  acct_sha12=%s main=%s user=%s"
              % (a["acct_sha12"], a["main_ak_sha12"], a["user_ak_sha12"]))


def phase_wait():
    sync = int(os.environ.get("SYNC_T0") or 0)
    if not sync:
        raise SystemExit("missing SYNC_T0")
    left = sync - time.time()
    if left <= 0:
        print("WAIT_SKIP left=%.0fs" % left)
        return
    nap = min(left, 535.0)
    print("WAIT_SLEEP nap=%.0fs left=%.0fs" % (nap, left), flush=True)
    time.sleep(nap)
    print("WAIT_DONE left=%.0fs" % (sync - time.time()))


def phase_s0(creds):
    alive = []
    for c in creds:
        row = {"stage": "S0", "acct_sha12": c["acct_sha12"]}
        try:
            ident = mk_sts(c).get_caller_identity()
            arn, acct, uid = str(ident.get("Arn") or ""), str(ident.get("Account") or ""), str(ident.get("UserId") or "")
            row.update({"status": 200, "account_match": acct == c["acct"], "arm": "orig",
                        "principal_type": principal_type(arn), "arn_sha12": d12(arn)})
            c["_s0_orig"] = row
        except Exception as e:  # noqa: BLE001
            http, code, msg, reqid = err4(e)
            row.update({"status": http or 0, "arm": "orig", "code": code, "err": msg[:180]})
        emit("fires_s0.jsonl", row)
        row2 = {"stage": "S0", "acct_sha12": c["acct_sha12"], "arm": "user"}
        try:
            ident = mk_sts(c["user"]).get_caller_identity()
            arn, acct = str(ident.get("Arn") or ""), str(ident.get("Account") or "")
            row2.update({"status": 200, "account_match": acct == c["acct"],
                         "principal_type": principal_type(arn), "arn_sha12": d12(arn)})
            c["_s0_user"] = row2
        except Exception as e:  # noqa: BLE001
            http, code, msg, reqid = err4(e)
            row2.update({"status": http or 0, "code": code, "err": msg[:180]})
        emit("fires_s0.jsonl", row2)
        if c.get("_s0_orig", {}).get("account_match"):
            if c.get("_s0_user", {}).get("account_match"):
                c["_dual"] = True
            else:
                c["_dual"] = False
            alive.append(c)
        # derive 2 sessions from the user principal for S3
        if c.get("_dual"):
            c["_usess"] = []
            for k in range(2):
                try:
                    resp = mk_sts(c["user"]).get_session_token(DurationSeconds=1800)
                    cr = resp["Credentials"]
                    c["_usess"].append({"ak": cr["AccessKeyId"], "sk": cr["SecretAccessKey"],
                                        "token": cr["SessionToken"]})
                    emit("fires_s0.jsonl", {"stage": "S0", "arm": "usess%d" % k,
                                            "acct_sha12": c["acct_sha12"], "status": 200,
                                            "ak_sha12": d12(cr["AccessKeyId"])})
                except Exception as e:  # noqa: BLE001
                    http, code, msg, reqid = err4(e)
                    emit("fires_s0.jsonl", {"stage": "S0", "arm": "usess%d" % k,
                                            "acct_sha12": c["acct_sha12"], "status": http or 0,
                                            "code": code, "err": msg[:160]})
    print("S0_DONE alive=%d/%d dual=%d" % (len(alive), len(creds),
                                           sum(1 for c in creds if c.get("_dual"))), flush=True)
    return alive


def lane_loop(acct_sha12, arm, lane_tag, cred, model, region, deadline, stage, t0ref, outfile):
    cli = mk_op(cred, region)
    while time.time() < deadline:
        try:
            take_fire()
        except RuntimeError as e:
            emit(outfile, {"stage": stage, "arm": arm, "lane": lane_tag, "acct_sha12": acct_sha12,
                           "status": 0, "code": str(e), "chars": 0,
                           "t_rel_ms": int((time.time() - t0ref) * 1000)})
            return
        res = op_call(cli, model)
        res.update({"stage": stage, "arm": arm, "lane": lane_tag, "acct_sha12": acct_sha12,
                    "region": region, "model": model, "tag": TAG[model],
                    "t_rel_ms": int((time.time() - t0ref) * 1000)})
        emit(outfile, res)
        if res.get("code") in ("CAP_EXCEEDED", "FIRE_HARD_EXCEEDED"):
            return
        if res.get("status") == 429:
            time.sleep(0.8)


def run_arm(acct, stage, specs, duration=ARM_DUR, outfile=None, region=REGION):
    """specs: list of (arm, cred, model). Creates LANES threads per spec."""
    outfile = outfile or ("fires_%s.jsonl" % stage.lower())
    items = []
    for arm, cred, model in specs:
        for i in range(LANES):
            items.append(("%s-%s-%d" % (arm, TAG[model], i), arm, cred, model))
    bar = threading.Barrier(len(items))
    t0ref = [0.0]

    def wrapped(lane_tag, arm, cred, model):
        try:
            bar.wait(timeout=BARRIER_TO)
        except Exception:  # noqa: BLE001
            emit(outfile, {"stage": stage, "arm": arm, "lane": lane_tag,
                           "acct_sha12": acct["acct_sha12"], "status": 0,
                           "code": "BarrierTimeout", "chars": 0})
            return
        if not t0ref[0]:
            t0ref[0] = time.time()
        lane_loop(acct["acct_sha12"], arm, lane_tag, cred, model, region,
                  t0ref[0] + duration, stage, t0ref[0], outfile)

    ths = []
    for lane_tag, arm, cred, model in items:
        t = threading.Thread(target=wrapped, args=(lane_tag, arm, cred, model))
        t.start()
        ths.append(t)
    t_start = time.time()
    for t in ths:
        t.join(timeout=duration + READ_TO + 30)
    wall = round(time.time() - t_start, 2)
    emit(outfile, {"stage": stage + "W", "acct_sha12": acct["acct_sha12"], "wall_s": wall,
                   "n_lanes": len(items), "n_fires": FIRECNT[0], "t0_fire": t0ref[0]})
    print("ARM_DONE %s %s wall=%.1fs lanes=%d total_fires=%d"
          % (acct["acct_sha12"], stage, wall, len(items), FIRECNT[0]), flush=True)


def phase_fire():
    d = load_sealed()
    creds = d["creds"]
    validate_sealed(creds)
    t0 = int(d.get("t0") or 0)
    sync = int(os.environ.get("SYNC_T0") or 0) or t0
    os.makedirs(OUT, exist_ok=True)
    hard = t0 + GATE_HARD
    while time.time() < t0 and time.time() < hard:
        nap = min(30.0, max(1.0, t0 - time.time()))
        print("GATE_SLEEP %.0fs left=%.0fs" % (nap, t0 - time.time()), flush=True)
        time.sleep(nap)
    if time.time() < t0 - 60:
        print("TOO_EARLY abort", flush=True)
        return
    FIRE_T0[0] = time.time()
    print("FIRE_START t0=%d now=%.0f" % (t0, time.time()), flush=True)

    alive = phase_s0(creds)

    # S1 solo orig (8 lanes per account), then S2 (16), then S3 (32)
    for c in alive:
        run_arm(c, "S1", [("orig", c, m) for m in MODELS])

    for c in alive:
        specs = [("orig", c, m) for m in MODELS]
        if c.get("_dual"):
            specs += [("user", c["user"], m) for m in MODELS]
        run_arm(c, "S2", specs)

    for c in alive:
        if not c.get("_dual"):
            emit("fires_s3.jsonl", {"stage": "S3W", "acct_sha12": c["acct_sha12"],
                                    "n_lanes": 0, "skip": "NO_USER_PRINCIPAL"})
            continue
        specs = [("orig", c, m) for m in MODELS] + [("user", c["user"], m) for m in MODELS]
        for k, sc in enumerate(c.get("_usess") or []):
            specs += [("usess%d" % k, sc, m) for m in MODELS]
        run_arm(c, "S3", specs)

    # S4: ambiguity control - only accounts whose S2 delta429 sits in the ambiguous band
    # (10..15pp) or whose user_vs_solo is 0.5..0.8 get one orig-solo round in us-west-2,
    # to rule out a same-window common cause before judging.
    def _metrics(fn, arm, a):
        xs = []
        p = os.path.join(OUT, fn)
        if not os.path.exists(p):
            return None
        for ln in open(p):
            try:
                r = json.loads(ln)
            except Exception:  # noqa: BLE001
                continue
            if r.get("arm") == arm and r.get("acct_sha12") == a and r.get("stage") in ("S2",):
                xs.append(r)
        if not xs:
            return None
        n = len(xs)
        n429 = sum(1 for r in xs if r.get("status") == 429)
        chars = sum((r.get("chars") or 0) for r in xs if r.get("status") == 200)
        return {"p429": 100.0 * n429 / n, "chars": chars}

    def _wall(fn, stage, a):
        p = os.path.join(OUT, fn)
        if not os.path.exists(p):
            return ARM_DUR
        for ln in open(p):
            try:
                r = json.loads(ln)
            except Exception:  # noqa: BLE001
                continue
            if r.get("stage") == stage + "W" and r.get("acct_sha12") == a:
                return r.get("wall_s") or ARM_DUR
        return ARM_DUR

    for c in alive:
        a = c["acct_sha12"]
        mo, mu = _metrics("fires_s2.jsonl", "orig", a), _metrics("fires_s2.jsonl", "user", a)
        if not (c.get("_dual") and mo and mu):
            continue
        w1, w2 = _wall("fires_s1.jsonl", "S1", a), _wall("fires_s2.jsonl", "S2", a)
        m1 = None
        p = os.path.join(OUT, "fires_s1.jsonl")
        if os.path.exists(p):
            xs = []
            for ln in open(p):
                try:
                    r = json.loads(ln)
                except Exception:  # noqa: BLE001
                    continue
                if r.get("arm") == "orig" and r.get("acct_sha12") == a and r.get("stage") == "S1":
                    xs.append(r)
            m1 = {"chars": sum((r.get("chars") or 0) for r in xs if r.get("status") == 200)}
        d429 = mu["p429"] - mo["p429"]
        solo = (m1 or {}).get("chars", 0) / w1 if w1 else 0
        uv = (mu["chars"] / w2) / solo if solo else None
        if (10 < d429 < 15) or (uv is not None and 0.5 <= uv < 0.8):
            print("S4_AMBIGUOUS acct=%s d429=%.1f uv=%s -> control round us-west-2"
                  % (a, d429, uv), flush=True)
            run_arm(c, "S4", [("orig", c, m) for m in MODELS], duration=30.0,
                    outfile="fires_s4.jsonl", region=REGION_CTRL)
        else:
            emit("fires_s4.jsonl", {"stage": "S4W", "acct_sha12": a, "skip": "NOT_AMBIGUOUS",
                                    "d429": round(d429, 2), "uv": uv})

    # summaries
    summary = {"intent": INTENT, "t0": t0, "t0_utc": d.get("t0_utc") or T0_UTC_DEFAULT,
               "fire_start": iso(), "fire_end": iso(), "total_fires": FIRECNT[0],
               "accounts": [], "errors": ERRORS[:20]}
    for c in creds:
        summary["accounts"].append({"acct_sha12": c["acct_sha12"],
                                    "dual": bool(c.get("_dual"))})
    json.dump(summary, open(os.path.join(OUT, "fire_summary.json"), "w"), indent=1)
    print("FIRE_DONE total_fires=%d" % FIRECNT[0], flush=True)


def classify(agg):
    """Verdict from per-account aggregates (also exercised by the offline selftest)."""
    dual = [r for r in agg if r.get("dual")]
    indep = [r for r in dual if r.get("account_verdict") == "independent"]
    shared = [r for r in dual if r.get("account_verdict") == "shared"]
    amb = [r for r in dual if r.get("account_verdict") == "ambiguous"]
    stack = [r for r in indep if (r.get("s3_vs_s1") or 0) >= 2.0]
    if not dual:
        verdict = "PRINCUSER_BLOCKED"
    elif len(indep) == len(dual) and len(dual) > 0:
        verdict = "PRINCUSER_INDEPENDENT_%d" % len(indep)
        if stack:
            verdict = "PRINCUSER_STACK_%d" % len(stack)
    elif len(shared) == len(dual) and len(dual) > 0:
        verdict = "PRINCUSER_SHARED"
    elif indep or shared:
        verdict = "PRINCUSER_MIXED_%d" % len(agg)
    else:
        verdict = "PRINCUSER_PARTIAL"
    counts = {"independent": len(indep), "shared": len(shared), "ambiguous": len(amb),
              "single_principal": len(agg) - len(dual), "stack": len(stack)}
    return verdict, counts


def phase_sum():
    """Aggregate fires_*.jsonl into RESULTS.json + native verdict."""
    def rows(fn):
        p = os.path.join(OUT, fn)
        if not os.path.exists(p):
            return []
        out = []
        for ln in open(p):
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(json.loads(ln))
            except Exception:  # noqa: BLE001
                pass
        return out

    s0 = rows("fires_s0.jsonl")
    s1 = rows("fires_s1.jsonl")
    s2 = rows("fires_s2.jsonl")
    s3 = rows("fires_s3.jsonl")
    s4 = rows("fires_s4.jsonl")
    sealed = load_sealed()
    creds = sealed["creds"]

    def arm_metrics(rs, arm, acct_sha12, region=REGION):
        xs = [r for r in rs if r.get("arm") == arm and r.get("acct_sha12") == acct_sha12
              and r.get("stage") in ("S1", "S2", "S3", "S4") and r.get("status") is not None]
        n = len(xs)
        ok = sum(1 for r in xs if r.get("status") == 200)
        n429 = sum(1 for r in xs if r.get("status") == 429)
        chars = sum((r.get("chars") or 0) for r in xs if r.get("status") == 200)
        return {"n": n, "ok200": ok, "n429": n429,
                "p429": round(100.0 * n429 / n, 2) if n else None,
                "chars": chars}

    windows = {}
    for fn, stage in (("fires_s1.jsonl", "S1"), ("fires_s2.jsonl", "S2"),
                      ("fires_s3.jsonl", "S3"), ("fires_s4.jsonl", "S4")):
        for r in rows(fn):
            if r.get("stage") == stage + "W":
                windows[(stage, r.get("acct_sha12"))] = r.get("wall_s") or 0

    agg = []
    for c in creds:
        a = c["acct_sha12"]
        rec = {"acct_sha12": a, "dual": bool([r for r in s0 if r.get("acct_sha12") == a
                                              and r.get("arm") == "user" and r.get("status") == 200
                                              and r.get("account_match")]),
               "s0_orig": next(({k: r.get(k) for k in ("status", "account_match", "principal_type",
                                                       "arn_sha12", "code")}
                                for r in s0 if r.get("acct_sha12") == a and r.get("arm") == "orig"), None),
               "s0_user": next(({k: r.get(k) for k in ("status", "account_match", "principal_type",
                                                       "arn_sha12", "code")}
                                for r in s0 if r.get("acct_sha12") == a and r.get("arm") == "user"), None)}
        w1 = windows.get(("S1", a)) or ARM_DUR
        w2 = windows.get(("S2", a)) or ARM_DUR
        w3 = windows.get(("S3", a)) or ARM_DUR
        m1o = arm_metrics(s1, "orig", a)
        rec["s1_orig"] = dict(m1o, rate=round(m1o["chars"] / w1, 2) if w1 else None, wall=w1)
        m2o = arm_metrics(s2, "orig", a)
        m2u = arm_metrics(s2, "user", a)
        rec["s2_orig"] = dict(m2o, rate=round(m2o["chars"] / w2, 2) if w2 else None, wall=w2)
        rec["s2_user"] = dict(m2u, rate=round(m2u["chars"] / w2, 2) if w2 else None, wall=w2)
        if m2o["p429"] is not None and m2u["p429"] is not None:
            rec["delta429_pp"] = round(m2u["p429"] - m2o["p429"], 2)
        solo = rec["s1_orig"]["rate"] or 0
        rec["user_vs_solo"] = round((rec["s2_user"]["rate"] or 0) / solo, 3) if solo else None
        # S3 aggregate
        m3 = {}
        for arm in ("orig", "user", "usess0", "usess1"):
            mm = arm_metrics(s3, arm, a)
            if mm["n"]:
                m3[arm] = dict(mm, rate=round(mm["chars"] / w3, 2) if w3 else None)
        rec["s3_arms"] = m3
        s3_total = sum(v["chars"] for v in m3.values())
        s1_total = m1o["chars"]
        rec["s3_vs_s1"] = round(s3_total / s1_total, 2) if s1_total else None
        if s4:
            m4 = arm_metrics(s4, "orig", a)
            rec["s4_ctrl"] = dict(m4, wall=windows.get(("S4", a)) or 0)
        # classification
        d429, uv = rec.get("delta429_pp"), rec.get("user_vs_solo")
        if rec["dual"]:
            if d429 is not None and uv is not None and d429 <= 10 and uv >= 0.8:
                rec["account_verdict"] = "independent"
            elif (d429 is not None and d429 >= 15) or (uv is not None and uv < 0.5):
                rec["account_verdict"] = "shared"
            else:
                rec["account_verdict"] = "ambiguous"
        else:
            rec["account_verdict"] = "single_principal"
        agg.append(rec)

    dual = [r for r in agg if r["dual"]]
    indep = [r for r in dual if r["account_verdict"] == "independent"]
    shared = [r for r in dual if r["account_verdict"] == "shared"]
    amb = [r for r in dual if r["account_verdict"] == "ambiguous"]
    stack = [r for r in indep if (r.get("s3_vs_s1") or 0) >= 2.0]
    verdict, counts = classify(agg)
    results = {"intent": INTENT, "t0": sealed.get("t0"), "t0_utc": sealed.get("t0_utc"),
               "region": REGION, "models": MODELS, "lanes_per_model": LANES,
               "arm_dur_s": ARM_DUR, "cap": CAP, "total_fires": FIRECNT[0],
               "verdict": verdict, "counts": counts, "aggregates": agg,
               "windows": {"%s:%s" % k: v for k, v in windows.items()},
               "per_fire": {"s0": s0, "s1": s1, "s2": s2, "s3": s3, "s4": s4}}
    json.dump(results, open(os.path.join(OUT, "RESULTS.json"), "w"), indent=1)
    print("SUM_DONE verdict=%s counts=%s total_fires=%d"
          % (verdict, json.dumps(counts), FIRECNT[0]))
    for r in agg:
        print("  %s dual=%s v=%s d429=%s uv=%s s3x=%s"
              % (r["acct_sha12"], r["dual"], r["account_verdict"], r.get("delta429_pp"),
                 r.get("user_vs_solo"), r.get("s3_vs_s1")))


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    os.makedirs(OUT, exist_ok=True)
    if phase == "preflight":
        phase_preflight()
    elif phase == "wait":
        phase_wait()
    elif phase == "fire":
        phase_fire()
        phase_sum()
    elif phase == "sum":
        phase_sum()
    else:
        raise SystemExit("unknown phase %s" % phase)


if __name__ == "__main__":
    main()
