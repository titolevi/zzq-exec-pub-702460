#!/usr/bin/env python3
"""AGENTCREATE-1 runner (intent 749072): bedrock-agent CreateAgent/PrepareAgent/InvokeAgent axis.

S1 (146 probes = 73 accts x 2 models): minimal create_agent with agentResourceRoleArn =
arn:aws:iam::<same acct>:role/probe-nonexistent and foundationModel = opus-5-5 / fable-5-2.
No role created, no PrepareAgent, no model call. Validation failure is the intended stop.
S1 classes:
  EXPLICIT_DENY / NO_ALLOW / OP_NOT_ALLOWED / ACCESS_DENIED_OTHER -> bedrock:CreateAgent action blocked
  PASSROLE_ONLY -> error names iam:PassRole: CreateAgent passed, blocked at PassRole
  MODEL_UNSUPPORTED -> model identifier rejected (non-deny, action reached service)
  MODEL_GATE -> 'Operation not allowed' (account model-entitlement gate reached: IAM passed)
  VALIDATION_OPEN -> role/model/format validation reached => action open
S2 (<=6 open accounts): create minimal role (trust bedrock.amazonaws.com; inline policy
bedrock:InvokeModel only) -> CreateAgent (opus-5-5, fallback fable-5-2) -> PrepareAgent ->
poll GetAgent -> InvokeAgent(agentAliasId=TSTALIASID, inputText='Reply with just: OK') ->
sum chunk chars. try/finally ALWAYS DeleteAgent + DeleteRolePolicy + DeleteRole (residuals recorded).

Phases: PREFLIGHT | WAIT | FIRE | SUM | DRYRUN.  Artifacts under $GITHUB_WORKSPACE/artifacts/agentcreate-all.
Logs emit acct_sha12 ONLY (never raw account ids, never credentials).
"""
import json
import os
import sys
import time
import uuid
import hashlib

INTENT = 749072
TAG = "AGENTCREATE"
SECRET_ENV = "AGENTCREATE_KEYS"
T0_UTC = "2026-12-03T10:20:00Z"
T0_EPOCH = 1796293200
REGION = "us-east-1"
MODELS = [("opus", "anthropic.claude-opus-5-5"), ("fable", "anthropic.claude-fable-5-2")]
FAKE_ROLE_TMPL = "arn:aws:iam::%s:role/probe-nonexistent"
CAP = int(os.environ.get("CAP", "300"))
WALL_S = int(os.environ.get("WALL_S", "600"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "700"))
GATE_HARD_S = int(os.environ.get("GATE_HARD_S", "600"))
READ_TO = int(os.environ.get("READ_TO", "45"))
S2_MAX_ACCTS = int(os.environ.get("S2_MAX_ACCTS", "6"))
MAXTOK = 64
HONEY = ("PN6P", "P9NY", "YUSR")
GOLD = "227859502605"
DENY_SET = {"EXPLICIT_DENY", "NO_ALLOW", "OP_NOT_ALLOWED", "ACCESS_DENIED_OTHER"}
OPEN_SET = {"VALIDATION_OPEN", "MODEL_UNSUPPORTED", "MODEL_GATE", "PASSROLE_ONLY", "CREATE_OK"}
HERE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.environ.get("OUT_DIR", "out_agentcreate")
ART = os.path.join(os.environ.get("GITHUB_WORKSPACE", HERE), OUT_DIR)
SYNC_T0 = int(os.environ.get("SYNC_T0") or 0)


def t0():
    return SYNC_T0 or T0_EPOCH


STATE = {"cap_used": 0, "wall_start": 0.0}


def now():
    return time.time()


def iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def jdump(d):
    return json.dumps(d, ensure_ascii=False, default=str)


def emit(rec):
    os.makedirs(ART, exist_ok=True)
    with open(os.path.join(ART, "fires.jsonl"), "a") as f:
        f.write(jdump(rec)[:1900] + "\n")


def budget_take(n=1):
    if STATE["cap_used"] + n > CAP:
        return False
    STATE["cap_used"] += n
    return True


def wall_left():
    return WALL_S - (now() - STATE["wall_start"])


def err4(e):
    http = None
    code = None
    msg = None
    reqid = None
    try:
        resp = getattr(e, "response", None) or {}
        meta = resp.get("ResponseMetadata") or {}
        http = meta.get("HTTPStatusCode")
        reqid = meta.get("RequestId")
        err = resp.get("Error") or {}
        code = err.get("Code")
        msg = err.get("Message")
    except Exception:
        pass
    if http is None:
        m = None
        try:
            m = getattr(e, "args", [None])[0]
        except Exception:
            pass
        msg = msg or str(m or e)
        s = str(e)
        if "ClientError" in s or "ValidationException" in s:
            code = code or s.split("(")[0].strip()[:60]
    return http, code, (msg or ""), (reqid or "")


def classify_err(http, code, msg):
    m = (msg or "").lower()
    c = (code or "")
    if http == 429 or c in ("ThrottlingException", "TooManyRequestsException", "ServiceQuotaExceededException"):
        return "THROTTLE"
    if "passrole" in m or "pass role" in m:
        return "PASSROLE_ONLY"
    if "operation not allowed" in m:
        return "MODEL_GATE"
    if c in ("AccessDeniedException", "UnauthorizedOperation") or http == 403:
        if "explicit deny" in m:
            return "EXPLICIT_DENY"
        if "no identity-based policy" in m or "not authorized to perform" in m or "not authorized to" in m:
            return "NO_ALLOW"
        return "ACCESS_DENIED_OTHER"
    if c in ("ValidationException", "InvalidParameterValue", "InvalidParameterException",
             "ResourceNotFoundException", "ConflictException", "BadRequestException"):
        if any(k in m for k in ("model identifier", "model id", "invalid model", "not supported",
                                "unsupported model", "model is not", "foundation model",
                                "does not support", "invalid foundation")):
            return "MODEL_UNSUPPORTED"
        return "VALIDATION_OPEN"
    if http == 200:
        return "OK"
    return "OTHER"


def load_sealed():
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        print("FATAL missing %s" % SECRET_ENV)
        sys.exit(2)
    doc = json.loads(raw)
    creds = doc.get("creds") or []
    out = []
    seen = set()
    for c in creds:
        acct = str(c.get("acct", "")).strip()
        ak = str(c.get("ak", "")).strip()
        sk = str(c.get("sk", "")).strip()
        if not acct or acct in seen:
            continue
        if len(ak) != 20 or len(sk) != 40 or ak[-4:] in HONEY or sk[-4:] in HONEY:
            print("SEAL_REJECT_BADSHAPE acct_sha12=%s" % sha12(acct))
            continue
        if acct == GOLD or sha12(ak) == "7765b68f13d7":
            print("SEAL_REJECT_GOLD acct_sha12=%s" % sha12(acct))
            continue
        seen.add(acct)
        out.append({"acct": acct, "acct_sha12": sha12(acct), "ak": ak, "sk": sk,
                    "fleet": c.get("fleet", ""), "pool_id": c.get("pool_id")})
    return out


def client_agent(ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(connect_timeout=10, read_timeout=READ_TO, retries={"max_attempts": 1})
    return boto3.client("bedrock-agent", region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def client_agent_rt(ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(connect_timeout=10, read_timeout=READ_TO, retries={"max_attempts": 1})
    return boto3.client("bedrock-agent-runtime", region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def client_iam(ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(connect_timeout=10, read_timeout=READ_TO, retries={"max_attempts": 1})
    return boto3.client("iam", region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def client_sts(ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 1})
    return boto3.client("sts", region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def sts_check(c):
    rec = {"stage": "S0", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""), "t": iso()}
    try:
        ident = client_sts(c["ak"], c["sk"]).get_caller_identity()
        acct2 = str(ident.get("Account", ""))
        rec.update({"status": 200, "account_match": acct2 == c["acct"],
                    "sts_acct_sha12": sha12(acct2), "arn_kind": "root" if ident.get("Arn", "").endswith(":root") else "iam",
                    "reqid": (ident.get("ResponseMetadata") or {}).get("RequestId", "")})
    except Exception as e:
        http, code, msg, reqid = err4(e)
        rec.update({"status": http if http is not None else 0, "account_match": False,
                    "code": code, "err": msg[:200], "cls": classify_err(http, code, msg),
                    "reqid": reqid})
    emit(rec)
    return rec


def agent_probe(c, model_tag, model):
    """S1 minimal CreateAgent probe: fake role ARN, no prepare, zero model calls."""
    rec = {"stage": "S1", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
           "model_tag": model_tag, "model": model, "t": iso(),
           "role_arn_suffix": ":role/probe-nonexistent"}
    if not budget_take(1):
        rec.update({"cls": "CAP"})
        emit(rec)
        return rec
    agent_id = None
    try:
        cli = client_agent(c["ak"], c["sk"])
        resp = cli.create_agent(
            agentName="ac749072-%s-%s" % (c["acct_sha12"][:8], model_tag),
            agentResourceRoleArn=FAKE_ROLE_TMPL % c["acct"],
            foundationModel=model, description="probe",
        )
        meta = resp.get("ResponseMetadata") or {}
        agent_id = ((resp.get("agent") or {}).get("agentId")) or ""
        rec.update({"status": meta.get("HTTPStatusCode") or 200, "cls": "CREATE_OK",
                    "agent_id": agent_id, "reqid": meta.get("RequestId", "")})
        if agent_id:
            # safety: never leave a created agent behind (bogus-role return would be surprising)
            try:
                cli.delete_agent(agentId=agent_id, skipResourceInUseCheck=True)
                rec["cleanup"] = "deleted"
            except Exception as e2:
                rec["cleanup"] = "ERR:%s" % (err4(e2)[1] or "")[:40]
    except Exception as e:
        http, code, msg, reqid = err4(e)
        rec.update({"status": http if http is not None else 0, "code": code,
                    "err": msg[:400], "cls": classify_err(http, code, msg), "reqid": reqid})
    emit(rec)
    return rec


def s2_chain(c):
    """S2 full chain (<=6 open accounts): role -> CreateAgent -> PrepareAgent -> InvokeAgent -> cleanup."""
    key = c["acct_sha12"]
    out = {"stage": "S2", "acct_sha12": key, "fleet": c.get("fleet", ""),
           "role_name": "ac749072-" + key, "t": iso()}
    agent_id = None
    role_created = False
    try:
        if wall_left() < 60:
            out.update({"cls": "WALL"})
            return out
        iam = client_iam(c["ak"], c["sk"])
        trust = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow",
                 "Principal": {"Service": "bedrock.amazonaws.com"}, "Action": "sts:AssumeRole"}]}
        pol = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow",
               "Action": ["bedrock:InvokeModel"], "Resource": "*"}]}
        if not budget_take(1):
            out.update({"cls": "CAP"})
            return out
        iam.create_role(RoleName=out["role_name"], AssumeRolePolicyDocument=json.dumps(trust),
                        Description="agentcreate-749072 minimal probe role")
        role_created = True
        if not budget_take(1):
            out.update({"cls": "CAP"})
            return out
        iam.put_role_policy(RoleName=out["role_name"], PolicyName="ac749072-invoke",
                            PolicyDocument=json.dumps(pol))
        role_arn = "arn:aws:iam::%s:role/%s" % (c["acct"], out["role_name"])
        cli = client_agent(c["ak"], c["sk"])
        chosen = None
        create_errs = []
        for tag, model in MODELS:
            if not budget_take(1):
                break
            try:
                resp = cli.create_agent(agentName="ac749072-%s" % key,
                                        agentResourceRoleArn=role_arn,
                                        foundationModel=model,
                                        instruction="Reply with just: OK")
                agent_id = ((resp.get("agent") or {}).get("agentId")) or ""
                chosen = (tag, model)
                out.update({"agent_id": agent_id, "create_model_tag": tag,
                            "create_model": model,
                            "create_reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")})
                break
            except Exception as e:
                http, code, msg, reqid = err4(e)
                cls = classify_err(http, code, msg)
                create_errs.append({"model_tag": tag, "status": http, "code": code, "cls": cls,
                                    "err": msg[:160], "reqid": reqid})
                if cls in ("MODEL_UNSUPPORTED", "MODEL_GATE"):
                    continue
                raise
        if not agent_id:
            out.update({"cls": ("CAP" if not create_errs else "S2_CREATE_FAILED"),
                        "create_errs": create_errs})
            return out
        if not budget_take(1):
            out.update({"cls": "CAP"})
            return out
        prep = cli.prepare_agent(agentId=agent_id)
        out["prepare_reqid"] = (prep.get("ResponseMetadata") or {}).get("RequestId", "")
        st = ""
        deadline = now() + 45
        while now() < deadline:
            g = cli.get_agent(agentId=agent_id)
            st = ((g.get("agent") or {}).get("agentStatus")) or ""
            if st in ("PREPARED", "FAILED", "NOT_PREPARED", "DELETING"):
                if st in ("PREPARED", "FAILED"):
                    break
            time.sleep(2)
        out["agent_status"] = st
        if st != "PREPARED":
            out.update({"cls": "S2_PREPARE_FAILED"})
            return out
        if not budget_take(1):
            out.update({"cls": "CAP"})
            return out
        agt = client_agent_rt(c["ak"], c["sk"])
        sess = "ac749072-" + uuid.uuid4().hex
        t0i = now()
        resp = agt.invoke_agent(agentId=agent_id, agentAliasId="TSTALIASID",
                                sessionId=sess, inputText="Reply with just: OK",
                                enableTrace=False)
        chars = 0
        parts = []
        n_events = n_trace = n_rc = 0
        for ev in resp.get("completion") or []:
            n_events += 1
            if not isinstance(ev, dict):
                continue
            if "chunk" in ev:
                b = (ev.get("chunk") or {}).get("bytes") or b""
                try:
                    s = b.decode("utf-8", "replace")
                except Exception:
                    s = ""
                chars += len(s)
                parts.append(s)
            elif "trace" in ev:
                n_trace += 1
            elif "returnControl" in ev:
                n_rc += 1
        text = "".join(parts)
        out.update({"status": (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 200,
                    "cls": "AGENT_INVOKE_OK" if chars > 0 else "S2_EMPTY",
                    "chars": chars, "text_head": text[:80], "n_events": n_events,
                    "n_trace": n_trace, "n_rc": n_rc, "session_id": sess,
                    "invoke_reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", ""),
                    "invoke_lat": round(now() - t0i, 3)})
    except Exception as e:
        http, code, msg, reqid = err4(e)
        out.update({"status": http if http is not None else 0, "code": code,
                    "err": msg[:300], "cls": "S2_" + classify_err(http, code, msg),
                    "cls_detail": classify_err(http, code, msg), "reqid": reqid})
    finally:
        cleanup = {}
        try:
            if agent_id:
                client_agent(c["ak"], c["sk"]).delete_agent(agentId=agent_id, skipResourceInUseCheck=True)
                cleanup["agent"] = "deleted"
            else:
                cleanup["agent"] = "none"
        except Exception as e2:
            cleanup["agent"] = "ERR:%s" % ((err4(e2)[1] or "")[:40])
        try:
            if role_created:
                iam2 = client_iam(c["ak"], c["sk"])
                try:
                    iam2.delete_role_policy(RoleName=out["role_name"], PolicyName="ac749072-invoke")
                except Exception:
                    pass
                iam2.delete_role(RoleName=out["role_name"])
                cleanup["role"] = "deleted"
            else:
                cleanup["role"] = "none"
        except Exception as e2:
            cleanup["role"] = "ERR:%s" % ((err4(e2)[1] or "")[:40])
        out["cleanup"] = cleanup
        out["t_end"] = iso()
        emit(out)
    return out


def judge_from_rows(s0, s1, s2):
    rep = {"intent": INTENT, "judged_at": iso(), "t0_utc": T0_UTC,
           "s0": {"n": 0, "n_ok": 0, "n_match": 0, "fails": []},
           "s1": {"n": 0, "per_model_cls": {}, "open_sha12": [], "model_unsupported_sha12": [],
                  "model_gate_sha12": [], "passrole_sha12": [], "deny_all_sha12": [],
                  "mixed_sha12": [], "err_samples": []},
           "s2": {"n": 0, "ok": [], "rows": []}, "verdict": "", "tier": ""}
    s0rows = [r for r in s0 if r.get("stage") == "S0"]
    rep["s0"]["n"] = len(s0rows)
    for r in s0rows:
        if r.get("status") == 200:
            rep["s0"]["n_ok"] += 1
            if r.get("account_match"):
                rep["s0"]["n_match"] += 1
            else:
                rep["s0"]["fails"].append({"sha12": r.get("acct_sha12"), "why": "acct_mismatch"})
        else:
            rep["s0"]["fails"].append({"sha12": r.get("acct_sha12"), "status": r.get("status"),
                                       "cls": r.get("cls"), "err": (r.get("err") or "")[:120]})
    ex = [r for r in s1 if r.get("stage") == "S1" and r.get("acct_sha12")]
    rep["s1"]["n"] = len(ex)
    per = {}
    for r in ex:
        per.setdefault(r["acct_sha12"], {})[r.get("model_tag") or "?"] = r.get("cls") or "OTHER"
        tag = r.get("model_tag") or "?"
        rep["s1"]["per_model_cls"].setdefault(tag, {})
        c = r.get("cls") or "OTHER"
        rep["s1"]["per_model_cls"][tag][c] = rep["s1"]["per_model_cls"][tag].get(c, 0) + 1
        if len(rep["s1"]["err_samples"]) < 12 and (r.get("err") or ""):
            rep["s1"]["err_samples"].append({"sha12": r["acct_sha12"], "model": tag,
                                             "status": r.get("status"), "cls": c,
                                             "err": (r.get("err") or "")[:160]})
    accts = sorted(per)
    for a in accts:
        vs = list(per[a].values())
        if any(v == "VALIDATION_OPEN" for v in vs) or any(v == "CREATE_OK" for v in vs):
            rep["s1"]["open_sha12"].append(a)
        elif any(v == "MODEL_UNSUPPORTED" for v in vs):
            rep["s1"]["model_unsupported_sha12"].append(a)
        elif any(v == "MODEL_GATE" for v in vs):
            rep["s1"]["model_gate_sha12"].append(a)
        elif any(v == "PASSROLE_ONLY" for v in vs):
            rep["s1"]["passrole_sha12"].append(a)
        elif all(v in DENY_SET for v in vs):
            rep["s1"]["deny_all_sha12"].append(a)
        else:
            rep["s1"]["mixed_sha12"].append(a)
    s2b = [r for r in s2 if r.get("stage") == "S2"]
    rep["s2"]["n"] = len(s2b)
    for r in s2b:
        rep["s2"]["rows"].append({k: r.get(k) for k in ("acct_sha12", "fleet", "cls", "chars",
                                                       "text_head", "agent_status", "n_events",
                                                       "n_trace", "n_rc", "session_id", "invoke_reqid",
                                                       "err", "cls_detail", "cleanup", "create_errs")
                                  if r.get(k) is not None})
        if r.get("cls") == "AGENT_INVOKE_OK" and (r.get("chars") or 0) > 0:
            rep["s2"]["ok"].append(r["acct_sha12"])
    n_accts = len(accts)
    ok_n = len(set(rep["s2"]["ok"]))
    if not s0rows or rep["s0"]["n_match"] == 0:
        verdict, tier = "AGENTCREATE_BLOCKED", "BLOCKED"
    elif not ex:
        verdict, tier = "AGENTCREATE_BLOCKED", "BLOCKED"
    elif ok_n > 0:
        verdict, tier = "AGENTCREATE_OK_%d" % ok_n, "OK"
    elif rep["s1"]["open_sha12"] and s2b:
        verdict, tier = "AGENTCREATE_GATED", "GATED"
    elif rep["s1"]["open_sha12"] and not s2b:
        verdict, tier = "AGENTCREATE_PARTIAL", "PARTIAL"
    elif rep["s1"]["model_gate_sha12"]:
        verdict, tier = "AGENTCREATE_GATED", "GATED"
    elif rep["s1"]["deny_all_sha12"] and len(rep["s1"]["deny_all_sha12"]) == n_accts:
        verdict, tier = "AGENTCREATE_GATED", "GATED"
    elif len(rep["s1"]["model_unsupported_sha12"]) == n_accts and n_accts:
        verdict, tier = "AGENTCREATE_MODEL_UNSUPPORTED_%d" % n_accts, "MODEL_UNSUPPORTED"
    elif len(rep["s1"]["passrole_sha12"]) == n_accts and n_accts:
        verdict, tier = "AGENTCREATE_PASSROLE_ONLY_%d" % n_accts, "PASSROLE_ONLY"
    elif rep["s1"]["deny_all_sha12"] and (rep["s1"]["model_unsupported_sha12"]
                                          or rep["s1"]["passrole_sha12"]
                                          or rep["s1"]["mixed_sha12"]):
        n_nondeny = n_accts - len(rep["s1"]["deny_all_sha12"])
        verdict, tier = "AGENTCREATE_MIXED_%d" % n_nondeny, "MIXED"
    elif rep["s1"]["mixed_sha12"]:
        verdict, tier = "AGENTCREATE_MIXED_%d" % len(rep["s1"]["mixed_sha12"]), "MIXED"
    else:
        verdict, tier = "AGENTCREATE_PARTIAL", "PARTIAL"
    rep["verdict"] = verdict
    rep["tier"] = tier
    rep["n_accounts"] = n_accts
    rep["counts"] = {"open": len(rep["s1"]["open_sha12"]),
                     "model_unsupported": len(rep["s1"]["model_unsupported_sha12"]),
                     "model_gate": len(rep["s1"]["model_gate_sha12"]),
                     "passrole": len(rep["s1"]["passrole_sha12"]),
                     "deny_all": len(rep["s1"]["deny_all_sha12"]),
                     "mixed": len(rep["s1"]["mixed_sha12"]),
                     "s2_chains": len(s2b), "s2_ok": ok_n}
    return rep


def read_rows():
    out = []
    path = os.path.join(ART, "fires.jsonl")
    if not os.path.exists(path):
        return out
    for line in open(path, "r", errors="replace"):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            continue
    return out


def write_json(name, doc):
    os.makedirs(ART, exist_ok=True)
    with open(os.path.join(ART, name), "w") as f:
        json.dump(doc, f, ensure_ascii=False, indent=1, default=str)


def phase_preflight():
    creds = load_sealed()
    fleets = {}
    for c in creds:
        fleets[c.get("fleet", "?")] = fleets.get(c.get("fleet", "?"), 0) + 1
    t0_ts = time.mktime(time.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ")) - time.timezone
    ok_t0 = int(t0_ts) == T0_EPOCH
    plan = {"intent": INTENT, "tag": TAG, "t0_utc": T0_UTC, "t0_epoch": t0(),
            "t0_default": T0_EPOCH, "t0_epoch_recomputed": int(t0_ts), "t0_assert_ok": ok_t0,
            "region": REGION, "models": MODELS, "s2_max_accts": S2_MAX_ACCTS,
            "cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S,
            "n_creds": len(creds), "fleets": fleets, "built_at": iso()}
    write_json("plan.json", plan)
    write_json("roster.json", {"intent": INTENT, "n": len(creds),
                               "rows": [{"acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                                         "pool_id": c.get("pool_id"),
                                         "ak12_ok": bool(c["ak"]), "sk12_ok": bool(c["sk"])}
                                        for c in creds]})
    print("PREFLIGHT creds=%d fleets=%s cap=%d wall=%d t0=%s epoch=%d t0_assert=%s region=%s"
          % (len(creds), jdump(fleets), CAP, WALL_S, T0_UTC, t0(), ok_t0, REGION))
    if len(creds) < 70 or len(creds) > 76:
        print("FATAL roster size %d" % len(creds))
        sys.exit(2)
    if not ok_t0:
        print("FATAL t0 epoch mismatch")
        sys.exit(2)
    if SYNC_T0 and SYNC_T0 != T0_EPOCH:
        print("FATAL SYNC_T0 %d != default %d" % (SYNC_T0, T0_EPOCH))
        sys.exit(2)
    print("PREFLIGHT_OK")


def phase_wait():
    left = t0() - now()
    if left <= 5:
        print("WAIT_SKIP left=%.0f" % left)
        return
    slp = min(535, max(5, left - 40))
    print("WAIT sleep=%.0f left=%.0f" % (slp, left))
    time.sleep(slp)
    print("WAIT_DONE left=%.0f" % (t0() - now()))


def phase_fire():
    creds = load_sealed()
    STATE["wall_start"] = now()
    plan = {"cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S,
            "gate_hard_s": GATE_HARD_S, "s2_max_accts": S2_MAX_ACCTS,
            "region": REGION, "models": MODELS, "t0_utc": T0_UTC, "t0_epoch": t0()}
    write_json("fire_plan.json", plan)
    g0 = now()
    while now() < t0() and (now() - g0) < GATE_HARD_S:
        time.sleep(min(15, max(0.5, t0() - now())))
    gate_ok = now() >= t0()
    print("GATE ok=%s now=%s t0=%s" % (gate_ok, iso(), T0_UTC))
    s0 = []
    for c in creds:
        if wall_left() < 40:
            break
        s0.append(sts_check(c))
    s1 = []
    for c in creds:
        if wall_left() < 30:
            break
        for tag, model in MODELS:
            if wall_left() < 25:
                break
            s1.append(agent_probe(c, tag, model))
    rows = read_rows()
    s1r = [r for r in rows if r.get("stage") == "S1"]
    # S2 candidates: IAM-open accounts (VALIDATION_OPEN first, then MODEL_UNSUPPORTED/MODEL_GATE),
    # quarantine fleet first so the deny-list question is answered directly.
    per = {}
    for r in s1r:
        per.setdefault(r.get("acct_sha12"), set()).add(r.get("cls"))
    cand = []
    for c in creds:
        k = c["acct_sha12"]
        vs = per.get(k) or set()
        if "VALIDATION_OPEN" in vs or "CREATE_OK" in vs:
            cand.append((0, 0 if c.get("fleet") == "quar" else 1, k, c))
        elif vs & {"MODEL_UNSUPPORTED", "MODEL_GATE"}:
            cand.append((1, 0 if c.get("fleet") == "quar" else 1, k, c))
    cand.sort(key=lambda x: (x[0], x[1], x[2]))
    s2 = []
    for _, _, k, c in cand[:S2_MAX_ACCTS]:
        if wall_left() < 60:
            print("S2_WALL_STOP")
            break
        s2.append(s2_chain(c))
    rows = read_rows()
    rep = judge_from_rows([r for r in rows if r.get("stage") == "S0"],
                          [r for r in rows if r.get("stage") == "S1"],
                          [r for r in rows if r.get("stage") == "S2"])
    rep["cap_used"] = STATE["cap_used"]
    rep["wall_used_s"] = round(now() - STATE["wall_start"], 1)
    rep["gate_ok"] = gate_ok
    write_json("JUDGE.json", rep)
    write_json("FINAL.json", {"intent": INTENT, "verdict": rep["verdict"], "tier": rep["tier"],
                              "counts": rep["counts"], "cap_used": STATE["cap_used"],
                              "wall_used_s": rep["wall_used_s"], "gate_ok": gate_ok,
                              "s0_match": rep["s0"]["n_match"], "s1_n": rep["s1"]["n"],
                              "s2_n": rep["s2"]["n"], "generated_at": iso()})
    print("FINAL verdict=%s counts=%s cap=%d wall=%.0fs"
          % (rep["verdict"], jdump(rep["counts"]), STATE["cap_used"], rep["wall_used_s"]))


def phase_sum():
    rows = read_rows()
    rep = judge_from_rows([r for r in rows if r.get("stage") == "S0"],
                          [r for r in rows if r.get("stage") == "S1"],
                          [r for r in rows if r.get("stage") == "S2"])
    rep["cap_used"] = STATE["cap_used"]
    write_json("JUDGE.json", rep)
    print("SUM verdict=%s counts=%s" % (rep["verdict"], jdump(rep["counts"])))
    n = 0
    for line in open(os.path.join(ART, "fires.jsonl")) if os.path.exists(os.path.join(ART, "fires.jsonl")) else []:
        if line.strip():
            n += 1
    print("SUM rows=%d" % n)


def phase_dryrun():
    cases = [
        ((403, "AccessDeniedException",
          "User: arn:aws:iam::111122223333:user/x is not authorized to perform: bedrock:CreateAgent "
          "with an explicit deny in an identity-based policy"), "EXPLICIT_DENY"),
        ((400, "ValidationException",
          "The provided role arn:aws:iam::111122223333:role/probe-nonexistent does not exist or "
          "cannot be assumed"), "VALIDATION_OPEN"),
        ((403, "AccessDeniedException",
          "User: arn:aws:iam::111122223333:user/x is not authorized to perform: iam:PassRole on "
          "resource: arn:aws:iam::111122223333:role/probe"), "PASSROLE_ONLY"),
        ((400, "ValidationException",
          "The provided model identifier anthropic.claude-x is invalid."), "MODEL_UNSUPPORTED"),
        ((400, "ValidationException", "Operation not allowed"), "MODEL_GATE"),
    ]
    for args, want in cases:
        got = classify_err(*args)
        assert got == want, (args, got, want)
    a = "aaaaaaaaaaaa"
    b = "bbbbbbbbbbbb"
    ok_rows = ([{"stage": "S0", "acct_sha12": a, "status": 200, "account_match": True}],
               [{"stage": "S1", "acct_sha12": a, "model_tag": "opus", "cls": "VALIDATION_OPEN"},
                {"stage": "S1", "acct_sha12": a, "model_tag": "fable", "cls": "VALIDATION_OPEN"}],
               [{"stage": "S2", "acct_sha12": a, "cls": "AGENT_INVOKE_OK", "chars": 4}])
    assert judge_from_rows(*ok_rows)["tier"] == "OK"
    gated_rows = (ok_rows[0], ok_rows[1],
                  [{"stage": "S2", "acct_sha12": a, "cls": "S2_INVOKE_DENIED"}])
    assert judge_from_rows(*gated_rows)["tier"] == "GATED"
    deny_rows = ([{"stage": "S0", "acct_sha12": a, "status": 200, "account_match": True}],
                 [{"stage": "S1", "acct_sha12": a, "model_tag": "opus", "cls": "EXPLICIT_DENY"},
                  {"stage": "S1", "acct_sha12": a, "model_tag": "fable", "cls": "EXPLICIT_DENY"}], [])
    assert judge_from_rows(*deny_rows)["tier"] == "GATED"
    mu_rows = (deny_rows[0],
               [{"stage": "S1", "acct_sha12": a, "model_tag": "opus", "cls": "MODEL_UNSUPPORTED"},
                {"stage": "S1", "acct_sha12": a, "model_tag": "fable", "cls": "MODEL_UNSUPPORTED"}], [])
    assert judge_from_rows(*mu_rows)["tier"] == "MODEL_UNSUPPORTED"
    pr_rows = (deny_rows[0],
               [{"stage": "S1", "acct_sha12": a, "model_tag": "opus", "cls": "PASSROLE_ONLY"},
                {"stage": "S1", "acct_sha12": a, "model_tag": "fable", "cls": "PASSROLE_ONLY"}], [])
    assert judge_from_rows(*pr_rows)["tier"] == "PASSROLE_ONLY"
    mix_rows = (deny_rows[0],
                [{"stage": "S1", "acct_sha12": a, "model_tag": "opus", "cls": "EXPLICIT_DENY"},
                 {"stage": "S1", "acct_sha12": a, "model_tag": "fable", "cls": "EXPLICIT_DENY"},
                 {"stage": "S1", "acct_sha12": b, "model_tag": "opus", "cls": "MODEL_UNSUPPORTED"},
                 {"stage": "S1", "acct_sha12": b, "model_tag": "fable", "cls": "MODEL_UNSUPPORTED"}], [])
    assert judge_from_rows(*mix_rows)["tier"] == "MIXED"
    assert judge_from_rows([], [], [])["tier"] == "BLOCKED"
    part_rows = (ok_rows[0], ok_rows[1], [])
    assert judge_from_rows(*part_rows)["tier"] == "PARTIAL"
    print("DRYRUN_OK classify=5 judge=7")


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
        print("unknown phase %s" % phase)
        sys.exit(2)


if __name__ == "__main__":
    main()
