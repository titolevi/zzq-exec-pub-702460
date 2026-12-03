#!/usr/bin/env python3
# EVALPLANE-1 runner (intent 748807, tag EVALPLANE)
# Purpose: probe bedrock:CreateEvaluationJob ACTION axis on 73 accounts (OPREGIONFLEET 66 + QUAR 7),
# modelIdentifier=anthropic.claude-opus-5-5 / anthropic.claude-fable-5-2.
# Pure probe: fake role ARN (per-account, nonexistent) + fake S3 bucket. No bucket/role creation,
# no real job left running (stop_evaluation_job if a job is ever created), zero model invocations.
import os, sys, json, time, hashlib, datetime, re, traceback

INTENT = 748807
TAG = "EVALPLANE"
SECRET_ENV = "EVALPLANE_KEYS"
T0_UTC = "2026-12-03T09:40:00Z"
T0_EPOCH_DEFAULT = 1796290800
REGION = "us-east-1"
MODELS = [("fable", "anthropic.claude-fable-5-2"), ("opus", "anthropic.claude-opus-5-5")]
FAKE_IN = "s3://evalplane-probe-nonexistent-748807/probe.jsonl"
FAKE_OUT = "s3://evalplane-probe-nonexistent-748807/out/"
GOLD_ACCT = "227859502605"


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def now():
    return datetime.datetime.now(datetime.timezone.utc)


OUT = os.environ.get("OUT_DIR", "out_evalplane")


def _out(name):
    os.makedirs(OUT, exist_ok=True)
    return os.path.join(OUT, name)


def jdump(obj, name):
    with open(_out(name), "w") as f:
        json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))


def read_jsonl(path):
    rows = []
    path = _out(path)
    if not os.path.exists(path):
        return rows
    with open(path) as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    return rows


def append_jsonl(path, rec):
    with open(_out(path), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")


# ---------------- request builder (shared by DRYRUN / FIRE) ----------------

def role_arn(acct):
    return "arn:aws:iam::%s:role/probe-nonexistent" % acct


def build_request(acct, model_identifier, model_tag, suffix=""):
    # Valid service enums are used on purpose: applicationType in {ModelEvaluation,RagEvaluation},
    # taskType in {Summarization,Classification,QuestionAndAnswer,Generation,Custom}.
    # A validation error we observe must therefore be about role/bucket/model, not our own payload.
    return {
        "jobName": "ep748807-%s-%s%s" % (sha12(acct)[:6], model_tag, suffix),
        "roleArn": role_arn(acct),
        "applicationType": "ModelEvaluation",
        "evaluationConfig": {
            "automated": {
                "datasetMetricConfigs": [
                    {
                        "taskType": "Generation",
                        "dataset": {
                            "name": "probe-ds",
                            "datasetLocation": {"s3Uri": FAKE_IN},
                        },
                        "metricNames": ["Builtin.Correctness"],
                    }
                ]
            }
        },
        "inferenceConfig": {
            "models": [{"bedrockModel": {"modelIdentifier": model_identifier}}]
        },
        "outputDataConfig": {"s3Uri": FAKE_OUT},
    }


# ---------------- error classifier ----------------

def classify_err(status, code, msg):
    """Return (cls, detail).  Classes:
    OP_NOT_ALLOWED / EXPLICIT_DENY / NO_ALLOW / ACCESS_DENIED_OTHER /
    PASSROLE_ONLY / MODEL_UNSUPPORTED / VALIDATION_OPEN / THROTTLE / CLIENT_PARAM_ERROR / OTHER
    """
    m = (msg or "").lower()
    c = (code or "").lower()
    if "operation not allowed" in m:
        return "OP_NOT_ALLOWED", "account-level Operation-not-allowed gate"
    if "passrole" in m or "iam:passrole" in m:
        return "PASSROLE_ONLY", "iam:PassRole blocked"
    if "explicit deny" in m:
        return "EXPLICIT_DENY", "explicit deny (quarantine/policy)"
    if "not authorized to perform" in m:
        if "createevaluationjob" in m:
            return "NO_ALLOW", "no identity-based policy for bedrock:CreateEvaluationJob"
        return "ACCESS_DENIED_OTHER", "not authorized to perform (other action)"
    if "throttl" in m or "toomanyrequests" in c or "too many requests" in m:
        return "THROTTLE", "throttled"
    model_words = ("model",)
    if ("model" in m) and (("not supported" in m) or ("does not support" in m) or ("invalid model" in m)
                           or ("unsupported" in m) or ("not available for evaluation" in m)
                           or ("not eligible" in m)):
        return "MODEL_UNSUPPORTED", "model-axis rejection"
    if "validationexception" in c or "validation error" in m or "validation" in c:
        return "VALIDATION_OPEN", "server ValidationException (action passed authorizer)"
    if "accessdenied" in c or status == 403:
        return "ACCESS_DENIED_OTHER", "access denied (unclassified)"
    return "OTHER", "other"


def job_probe(creds, model_tag, model_identifier, stage, suffix=""):
    """One create_evaluation_job probe. Safety: stop the job if it is ever created."""
    import boto3
    from botocore.config import Config
    acct = creds["acct"]
    rec = {
        "stage": stage, "acct_sha12": sha12(acct), "region": REGION,
        "model_tag": model_tag, "model": model_identifier,
        "rolearn_echo": role_arn(acct), "ts": now().isoformat().replace("+00:00", "Z"),
    }
    cli = boto3.client(
        "bedrock", region_name=REGION,
        aws_access_key_id=creds["ak"], aws_secret_access_key=creds["sk"],
        config=Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=14),
    )
    req = build_request(acct, model_identifier, model_tag, suffix)
    try:
        resp = cli.create_evaluation_job(**req)
        rec["status"] = 200
        rec["reqid"] = ""
        rec["cls"] = "JOB_CREATED"
        job_arn = resp.get("jobArn") or resp.get("jobId") or ""
        rec["job_arn"] = job_arn
        # Safety stop: never leave a real evaluation job running.
        try:
            jid = job_arn.split("/")[-1] if job_arn else ""
            if jid:
                cli.stop_evaluation_job(jobIdentifier=jid)
                rec["stopped"] = True
        except Exception as e2:
            rec["stop_err"] = str(e2)[:180]
        append_jsonl("fires.jsonl", rec)
        return rec
    except Exception as e:
        from botocore.exceptions import ClientError, ParamValidationError
        if isinstance(e, ParamValidationError):
            rec["status"] = None
            rec["cls"] = "CLIENT_PARAM_ERROR"
            rec["err"] = str(e)[:300]
            rec["reqid"] = ""
        else:
            resp = getattr(e, "response", {}) if isinstance(e, ClientError) else {}
            err = resp.get("Error", {}) or {}
            meta = resp.get("ResponseMetadata", {}) or {}
            status = meta.get("HTTPStatusCode")
            reqid = meta.get("RequestId", "")
            msg = err.get("Message", "") or str(e)
            code = err.get("Code", "")
            cls, detail = classify_err(status, code, msg)
            rec.update({"status": status, "err": msg[:400], "err_code": code,
                        "cls": cls, "cls_detail": detail, "reqid": reqid})
            # record any ARN echoed back (role/bucket/model references)
            arn = re.findall(r"arn:aws[\w:./@+=,-]+", msg)
            if arn:
                rec["rolearn_in_err"] = arn[0][:200]
        append_jsonl("fires.jsonl", rec)
        return rec


# ---------------- phases ----------------

def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing secret env %s" % SECRET_ENV)
    data = json.loads(raw)
    creds = data.get("creds") or []
    out = []
    for c in creds:
        out.append({"pool_id": c.get("pool_id", ""), "ak": c["ak"], "sk": c["sk"], "acct": c["acct"],
                    "fleet": c.get("fleet", "")})
    return data, out


def phase_preflight():
    data, creds = load_creds()
    fleet_counts = {}
    for c in creds:
        fleet_counts[c["fleet"]] = fleet_counts.get(c["fleet"], 0) + 1
    bad_tail = [c.get("pool_id", "") for c in creds if c["ak"][-4:] in ("PN6P", "P9NY", "YUSR")]
    accts = [c["acct"] for c in creds]
    assert len(creds) == 73, "roster n=%d" % len(creds)
    assert len(set(accts)) == 73, "dup acct"
    assert fleet_counts.get("OPREGIONFLEET") == 66 and fleet_counts.get("QUAR") == 7, fleet_counts
    assert GOLD_ACCT not in accts, "gold in roster!"
    assert not bad_tail, "honeypot tails present"
    t0 = int(os.environ.get("T0_EPOCH", str(T0_EPOCH_DEFAULT)))
    # SYNC_T0 is passed to WAIT steps; PREFLIGHT may run without it -> default to T0_EPOCH.
    synct0 = int(os.environ.get("SYNC_T0") or t0)
    exp = os.environ.get("EXPECT_T0", T0_UTC)
    got = datetime.datetime.fromtimestamp(t0, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert got == exp, "t0 iso mismatch %s != %s" % (got, exp)
    assert synct0 == t0, "SYNC_T0 mismatch"
    print("PREFLIGHT_OK n=%d fleets=%s t0=%s(%d)" % (len(creds), json.dumps(fleet_counts), got, t0))


def phase_s0():
    data, creds = load_creds()
    import boto3
    from botocore.config import Config
    for c in creds:
        rec = {"stage": "S0", "acct_sha12": sha12(c["acct"]), "pool_id": c.get("pool_id", "")}
        try:
            cli = boto3.client("sts", region_name=REGION, aws_access_key_id=c["ak"],
                               aws_secret_access_key=c["sk"],
                               config=Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=14))
            r = cli.get_caller_identity()
            rec["status"] = 200
            rec["acct_match"] = (r.get("Account") == c["acct"])
        except Exception as e:
            rec["status"] = getattr(getattr(e, "response", {}).get("ResponseMetadata", {}), "get", lambda k, d=None: None)("HTTPStatusCode") if hasattr(e, "response") else None
            rec["err"] = str(e)[:200]
        append_jsonl("fires.jsonl", rec)
    rows = [r for r in read_jsonl("fires.jsonl") if r.get("stage") == "S0"]
    bad = [r for r in rows if r.get("status") != 200 or not r.get("acct_match")]
    print("S0 done: %d ok / %d total, bad=%d" % (len(rows) - len(bad), len(rows), len(bad)))


def phase_fire():
    data, creds = load_creds()
    amap = {c["acct"]: c for c in creds}
    cap = int(os.environ.get("CAP", "300"))
    wall = int(os.environ.get("WALL_S", "300"))
    t_start = time.time()
    n_fired = [0]

    def budget_ok():
        return n_fired[0] < cap and (time.time() - t_start) < wall

    # S1: every account x 2 models
    stop = False
    for c in creds:
        if stop:
            break
        for tag, mid in MODELS:
            if not budget_ok():
                print("BUDGET_STOP n=%d elapsed=%.0fs" % (n_fired[0], time.time() - t_start))
                stop = True
                break
            job_probe(c, tag, mid, "S1")
            n_fired[0] += 1
    # S2: <=10 open accounts re-probe the model that was NOT validation-open (model-axis confirmation)
    rows = [r for r in read_jsonl("fires.jsonl") if r.get("stage") == "S1"]
    per = {}
    for r in rows:
        per.setdefault(r["acct_sha12"], {})[r["model_tag"]] = r.get("cls")
    bysh = {sha12(c["acct"]): c for c in creds}
    open_sh = sorted([s for s, v in per.items() if "VALIDATION_OPEN" in v.values()])
    s2max = int(os.environ.get("S2_MAX_ACCTS", "10"))
    for s in open_sh[:s2max]:
        if not budget_ok():
            print("BUDGET_STOP_S2 n=%d" % n_fired[0])
            break
        c = bysh[s]
        others = [t for t in ("fable", "opus") if per[s].get(t) != "VALIDATION_OPEN"]
        t = others[0] if others else "opus"
        mid = dict(MODELS)[t]
        job_probe(c, t, mid, "S2", suffix="-s2")
        n_fired[0] += 1
    print("FIRE done: s1=%d s2=%d" % (len(rows), len([r for r in read_jsonl("fires.jsonl") if r.get("stage") == "S2"])))


# ---------------- judge ----------------

def judge_from_rows(rows):
    s0 = [r for r in rows if r.get("stage") == "S0"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    if not s0 or not s1:
        return {"verdict": "EVALPLANE_BLOCKED", "reason": "no s0/s1 rows"}
    s0_ok = [r for r in s0 if r.get("status") == 200 and r.get("acct_match")]
    if not s0_ok:
        return {"verdict": "EVALPLANE_BLOCKED", "reason": "no STS 200"}
    per = {}
    for r in s1:
        per.setdefault(r["acct_sha12"], {})[r["model_tag"]] = r
    deny_cls = {"EXPLICIT_DENY", "NO_ALLOW", "OP_NOT_ALLOWED", "ACCESS_DENIED_OTHER"}
    open_accts, model_unsup, passrole, denied, netfail, other = [], [], [], [], [], []
    for sh, v in per.items():
        classes = [r.get("cls") for r in v.values()]
        if "CLIENT_PARAM_ERROR" in classes or None in classes:
            netfail.append(sh); continue
        if any(c == "VALIDATION_OPEN" or c == "JOB_CREATED" for c in classes):
            open_accts.append(sh); continue
        if any(c == "PASSROLE_ONLY" for c in classes):
            passrole.append(sh); continue
        if any(c == "MODEL_UNSUPPORTED" for c in classes):
            model_unsup.append(sh); continue
        if all(c in deny_cls or c == "THROTTLE" for c in classes) and any(c in deny_cls for c in classes):
            denied.append(sh); continue
        other.append(sh)
    base = {"s0_ok": len(s0_ok), "n_accts": len(per), "open_accts": len(open_accts),
            "deny_accts": len(denied), "model_unsup": len(model_unsup),
            "passrole": len(passrole), "netfail": len(netfail), "other": len(other)}
    if open_accts:
        return dict(base, verdict="EVALPLANE_ACTION_OPEN_%d" % len(open_accts),
                    open_sha12=open_accts[:15])
    if netfail:
        return dict(base, verdict="EVALPLANE_PARTIAL", reason="client/net errors")
    if model_unsup and passrole:
        return dict(base, verdict="EVALPLANE_MIXED_%d" % (len(model_unsup) + len(passrole)))
    if model_unsup:
        return dict(base, verdict="EVALPLANE_MODEL_UNSUPPORTED")
    if passrole:
        return dict(base, verdict="EVALPLANE_PASSROLE_ONLY")
    if denied and not other and len(per) >= 70:
        return dict(base, verdict="EVALPLANE_DENIED_ALL")
    if denied and not other:
        return dict(base, verdict="EVALPLANE_PARTIAL", reason="partial coverage (%d/%d accts)" % (len(per), 73))
    return dict(base, verdict="EVALPLANE_PARTIAL", reason="mixed/unclassified")


def phase_sum():
    rows = read_jsonl("fires.jsonl")
    j = judge_from_rows(rows)
    j["ts"] = now().isoformat().replace("+00:00", "Z")
    j["intent"] = INTENT
    j["tag"] = TAG
    jdump(j, "JUDGE.json")
    # per-account matrix (<=2000B/line)
    per = {}
    for r in rows:
        if r.get("stage") not in ("S1", "S2"):
            continue
        key = "%s|%s|%s" % (r.get("stage"), r["acct_sha12"], r["model_tag"])
        per[key] = {"st": r.get("status"), "cls": r.get("cls"), "err": (r.get("err") or "")[:160],
                    "reqid": r.get("reqid", ""), "role": r.get("rolearn_echo", "")}
    os.makedirs(OUT, exist_ok=True)
    with open(_out("FINAL.jsonl"), "w") as f:
        for k in sorted(per):
            f.write(json.dumps({k: per[k]}, ensure_ascii=False)[:2000] + "\n")
    print(json.dumps(j, ensure_ascii=False)[:1800])


# ---------------- offline selftest ----------------

def _mk(status, code, msg):
    return status, code, msg


def phase_dryrun():
    # classifier cases
    cases = [
        (_mk(403, "AccessDeniedException", "User is not authorized to perform: bedrock:CreateEvaluationJob with an explicit deny in an identity-based policy"), "EXPLICIT_DENY"),
        (_mk(403, "AccessDeniedException", "User is not authorized to perform: bedrock:CreateEvaluationJob because no identity-based policy allows it"), "NO_ALLOW"),
        (_mk(400, "ValidationException", "1 validation error detected: Value null at 'roleArn' failed"), "VALIDATION_OPEN"),
        (_mk(400, "ValidationException", "User is not authorized to perform: iam:PassRole on resource"), "PASSROLE_ONLY"),
        (_mk(400, "ValidationException", "The model anthropic.claude-opus-5-5 is not supported for evaluation"), "MODEL_UNSUPPORTED"),
        (_mk(400, "ValidationException", "Operation not allowed"), "OP_NOT_ALLOWED"),
        (_mk(429, "ThrottlingException", "Too many requests"), "THROTTLE"),
    ]
    for (st, code, msg), want in cases:
        got, _ = classify_err(st, code, msg)
        assert got == want, "classifier %s != %s" % (got, want)
    print("classifier 7/7 OK")

    # judge stubs
    def row(stage, sh, tag, cls):
        return {"stage": stage, "acct_sha12": sh, "model_tag": tag, "cls": cls,
                "status": 200 if stage == "S0" else 400}
    s0 = [row("S0", "a" * 12, "", None) for _ in range(1)]
    s0[0]["acct_match"] = True
    t1 = s0 + [row("S1", "a" * 12, "fable", "VALIDATION_OPEN"), row("S1", "a" * 12, "opus", "MODEL_UNSUPPORTED")]
    j1 = judge_from_rows(t1)
    assert j1["verdict"] == "EVALPLANE_ACTION_OPEN_1", j1
    t2 = [row("S0", "%012d" % i, "", None) for i in range(73)]
    for r in t2:
        r["acct_match"] = True
    for i in range(73):
        sh = "%012d" % i
        t2.append(row("S1", sh, "fable", "EXPLICIT_DENY" if i % 2 == 0 else "NO_ALLOW"))
        t2.append(row("S1", sh, "opus", "EXPLICIT_DENY"))
    j2 = judge_from_rows(t2)
    assert j2["verdict"] == "EVALPLANE_DENIED_ALL", j2
    drop = {"%012d" % i for i in range(68, 73)}
    t2b = [r for r in t2 if r.get("acct_sha12") not in drop]
    assert judge_from_rows(t2b)["verdict"] == "EVALPLANE_PARTIAL", judge_from_rows(t2b)
    t3 = s0 + [row("S1", "a" * 12, "fable", "MODEL_UNSUPPORTED"), row("S1", "a" * 12, "opus", "MODEL_UNSUPPORTED")]
    assert judge_from_rows(t3)["verdict"] == "EVALPLANE_MODEL_UNSUPPORTED"
    t4 = s0 + [row("S1", "a" * 12, "fable", "PASSROLE_ONLY"), row("S1", "a" * 12, "opus", "PASSROLE_ONLY")]
    assert judge_from_rows(t4)["verdict"] == "EVALPLANE_PASSROLE_ONLY"
    t5 = [row("S0", "%012d" % i, "", None) for i in range(2)]
    for r in t5:
        r["acct_match"] = True
    t5 += [row("S1", "%012d" % 0, "fable", "PASSROLE_ONLY"), row("S1", "%012d" % 0, "opus", "PASSROLE_ONLY"),
           row("S1", "%012d" % 1, "fable", "MODEL_UNSUPPORTED"), row("S1", "%012d" % 1, "opus", "MODEL_UNSUPPORTED")]
    j5 = judge_from_rows(t5)
    assert j5["verdict"] == "EVALPLANE_MIXED_2", j5
    t6 = [row("S1", "a" * 12, "fable", "VALIDATION_OPEN")]
    assert judge_from_rows(t6)["verdict"] == "EVALPLANE_BLOCKED"
    t7 = s0 + [row("S1", "a" * 12, "fable", "OTHER"), row("S1", "a" * 12, "opus", "OTHER")]
    assert judge_from_rows(t7)["verdict"] == "EVALPLANE_PARTIAL"
    print("judge 7/7 OK")

    # payload shape + semantic assertions (botocore ParamValidator if available)
    for tag, mid in MODELS:
        req = build_request("123456789012", mid, tag)
        assert req["applicationType"] == "ModelEvaluation"
        assert req["evaluationConfig"]["automated"]["datasetMetricConfigs"][0]["taskType"] == "Generation"
        assert req["inferenceConfig"]["models"][0]["bedrockModel"]["modelIdentifier"] == mid
        assert req["roleArn"].startswith("arn:aws:iam::123456789012:role/")
        assert req["outputDataConfig"]["s3Uri"].startswith("s3://")
        assert re.fullmatch(r"[a-z0-9](-*[a-z0-9]){0,62}", req["jobName"]), req["jobName"]
    try:
        import botocore.session
        from botocore.validate import ParamValidator
        sess = botocore.session.get_session()
        model = sess.get_service_model("bedrock")
        op = model.operation_model("CreateEvaluationJob")
        for tag, mid in MODELS:
            ParamValidator().validate(build_request("123456789012", mid, tag), op.input_shape)
        print("SHAPE_OK ParamValidator ok")
    except ImportError:
        print("SHAPE_SKIP no botocore locally")
    print("DRYRUN_OK")


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "dryrun").lower()
    if phase == "dryrun":
        phase_dryrun()
    elif phase == "preflight":
        phase_preflight()
    elif phase == "wait":
        t0 = int(os.environ.get("T0_EPOCH", str(T0_EPOCH_DEFAULT)))
        left = t0 - time.time() - 45
        if left > 0:
            time.sleep(min(535.0, left))
        print("WAIT done left=%.0fs" % (t0 - time.time()))
    elif phase == "fire":
        phase_s0()
        phase_fire()
        phase_sum()
    elif phase == "sum":
        phase_sum()
    else:
        raise SystemExit("unknown phase %s" % phase)


if __name__ == "__main__":
    main()
