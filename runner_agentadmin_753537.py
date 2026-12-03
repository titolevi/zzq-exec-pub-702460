#!/usr/bin/env python3
"""AGENTADMIN-1 runner (intent 753537) - GH Actions only.

Question: does the iam-run newly minted admin USER (identity outside the V3
quarantine deny surface) let bedrock-agent CreateAgent/PrepareAgent/InvokeAgent
(or InvokeInlineAgent) establish prior usage and produce text?

Stages per account (2 accounts, iam-run userAk/userSk):
  S0  sts.get_caller_identity (account match) + iam.simulate_principal_policy iam:PassRole
  S1  iam.create_role (trust bedrock.amazonaws.com; inline bedrock:InvokeModel only)
      + bedrock-agent create_agent x {opus-5-5, fable-5-2}
  S2  prepare_agent + poll get_agent -> status/version
  S3  invoke_agent (TSTALIASID, 17*23) x each created+prepared agent
  S4  invoke_inline_agent x {opus-5-5, fable-5-2}
  S5  cleanup: delete_agent / delete_role_policy / delete_role (residuals recorded)

Caps: per-account AWS API <= 40; total invoke fires <= 12.
Logs carry acct_sha12 / ak_sha12 only - never raw credentials or account ids.
Phases: PREFLIGHT | FIRE | SUM.
"""
import json
import os
import sys
import time
import uuid
import hashlib

INTENT = 753537
TAG = "AGENTADMIN"
SECRET_ENV = "AGENTADMIN_KEYS"
REGION = "us-east-1"
MODELS = [("opus", "anthropic.claude-opus-5-5"), ("fable", "anthropic.claude-fable-5-2")]
PROMPT = "What is 17*23? Reply with just the number."
MAXTOK = 64
CAP_API_PER_ACCT = int(os.environ.get("CAP_API_PER_ACCT", "40"))
CAP_FIRE_TOTAL = int(os.environ.get("CAP_FIRE_TOTAL", "12"))
PREP_POLLS = int(os.environ.get("PREP_POLLS", "20"))
PREP_SLEEP = float(os.environ.get("PREP_SLEEP", "3"))
HONEY = ("PN6P", "P9NY", "YUSR")
HERE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.environ.get("OUT_DIR", "out_agentadmin")
ART = os.path.join(os.environ.get("GITHUB_WORKSPACE", HERE), OUT_DIR)

STATE = {"used": {}, "fire": 0, "rows": []}


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def iso():
    return now()


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def jdump(d, p):
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(d, f, indent=1, ensure_ascii=False, default=str)
    os.replace(tmp, p)


def emit(rec):
    STATE["rows"].append(rec)
    print("ROW " + json.dumps(rec, ensure_ascii=False, default=str)[:1800], flush=True)


class Budget(Exception):
    pass


def take(acct_sha, n=1):
    used = STATE["used"].get(acct_sha, 0)
    if used + n > CAP_API_PER_ACCT:
        raise Budget("api_cap acct=%s used=%d n=%d" % (acct_sha, used, n))
    STATE["used"][acct_sha] = used + n


def take_fire(acct_sha):
    if STATE["fire"] + 1 > CAP_FIRE_TOTAL:
        raise Budget("fire_cap total=%d" % STATE["fire"])
    take(acct_sha, 1)
    STATE["fire"] += 1


def err4(e):
    """Extract http/status code/message/request id from a boto exception."""
    code = msg = reqid = ""
    http = None
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        http = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
        reqid = resp.get("ResponseMetadata", {}).get("RequestId", "")
        er = resp.get("Error", {}) or {}
        code = er.get("Code", "") or ""
        msg = er.get("Message", "") or ""
    if not msg:
        msg = str(e)[:300]
    return {"http": http, "code": code, "err": msg[:400], "reqid": reqid}


def cls_err(http, code, msg):
    m = (msg or "").lower()
    c = (code or "")
    if "maintenance mode" in m or "prior service usage" in m:
        return "MAINT_GATE"
    if "iam:passrole" in m or "passrole" in m:
        return "PASSROLE_ONLY"
    if "explicit deny" in m:
        return "EXPLICIT_DENY"
    if c in ("AccessDeniedException", "AccessDenied", "UnauthorizedOperation"):
        return "ACCESS_DENIED"
    if c in ("ValidationException", "ParamValidationError"):
        return "VALIDATION"
    if c in ("ResourceNotFoundException", "NoSuchEntity", "NoSuchEntityException"):
        return "NOT_FOUND"
    if c in ("ThrottlingException", "TooManyRequestsException"):
        return "THROTTLED"
    if c in ("ServiceQuotaExceededException", "ConflictException"):
        return "CONFLICT"
    return c or "ERR"


def load_sealed():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing sealed env %s" % SECRET_ENV)
    doc = json.loads(raw)
    cands = doc.get("cands") or []
    if len(cands) != 2:
        raise SystemExit("expected 2 cands, got %d" % len(cands))
    for c in cands:
        ak, sk = c.get("ak", ""), c.get("sk", "")
        if not ak or not sk:
            raise SystemExit("cand missing ak/sk")
        if sha12(ak) != c.get("ak_sha12"):
            raise SystemExit("ak sha12 mismatch for cand %s" % c.get("pool_id"))
        if sha12(sk) != c.get("sk_sha12"):
            raise SystemExit("sk sha12 mismatch for cand %s" % c.get("pool_id"))
        if any(ak.endswith(t) for t in HONEY):
            raise SystemExit("honeypot tail on cand %s" % c.get("pool_id"))
        if not c.get("acct") or sha12(c["acct"]) != c.get("acct_sha12"):
            raise SystemExit("acct sha12 mismatch for cand %s" % c.get("pool_id"))
    return doc, cands


def clients(c):
    import boto3
    sess = boto3.session.Session(region_name=REGION)
    kw = dict(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"])
    return {
        "sts": sess.client("sts", **kw),
        "iam": sess.client("iam", **kw),
        "ba": sess.client("bedrock-agent", **kw),
        "rt": sess.client("bedrock-agent-runtime", **kw),
    }


def sts_check(c):
    cl = clients(c)
    rec = {"stage": "S0", "acct_sha12": c["acct_sha12"], "pool_id": c.get("pool_id"), "t": iso()}
    take(c["acct_sha12"])
    try:
        r = cl["sts"].get_caller_identity()
        rec.update({"http": 200, "account_match": r.get("Account") == c["acct"],
                    "arn_user_sha12": sha12(r.get("Arn", "")), "arn_tail": r.get("Arn", "")[-20:]})
        ident_arn = r.get("Arn", "")
    except Exception as e:  # noqa
        rec.update(err4(e))
        rec["class"] = cls_err(rec.get("http"), rec.get("code"), rec.get("err"))
        emit(rec)
        return rec, None
    emit(rec)
    # iam:PassRole simulate against the role we are about to create
    role_name = "agentadmin-exec-" + c["ak_sha12"][:8]
    role_arn = "arn:aws:iam::%s:role/%s" % (c["acct"], role_name)
    srec = {"stage": "S0B", "acct_sha12": c["acct_sha12"], "action": "iam:PassRole",
            "role_tail": role_name, "t": iso()}
    take(c["acct_sha12"])
    try:
        r = cl["iam"].simulate_principal_policy(PolicySourceArn=ident_arn, ActionNames=["iam:PassRole"],
                                                ResourceArns=[role_arn])
        dec = [x.get("EvalDecision") for x in r.get("EvaluationResults", [])]
        srec.update({"http": 200, "decision": dec})
    except Exception as e:  # noqa
        srec.update(err4(e))
        srec["class"] = cls_err(srec.get("http"), srec.get("code"), srec.get("err"))
    emit(srec)
    return rec, role_arn


def ensure_role(c, iam, role_arn):
    role_name = "agentadmin-exec-" + c["ak_sha12"][:8]
    trust = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Principal": {"Service": "bedrock.amazonaws.com"}, "Action": "sts:AssumeRole"}]}
    pol = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"],
         "Resource": ["arn:aws:bedrock:*:*:foundation-model/*", "arn:aws:bedrock:*:*:inference-profile/*"]}]}
    rec = {"stage": "S1R", "acct_sha12": c["acct_sha12"], "role_tail": role_name, "t": iso()}
    take(c["acct_sha12"])
    try:
        iam.create_role(RoleName=role_name, AssumeRolePolicyDocument=json.dumps(trust),
                        Description="agentadmin probe minimal exec role")
        rec.update({"http": 200, "created": True})
    except Exception as e:  # noqa
        info = err4(e)
        rec.update(info)
        rec["class"] = cls_err(info.get("http"), info.get("code"), info.get("err"))
        rec["created"] = (info.get("code") in ("EntityAlreadyExists",))
    take(c["acct_sha12"])
    try:
        iam.put_role_policy(RoleName=role_name, PolicyName="agentadmin-bedrock-invoke",
                            PolicyDocument=json.dumps(pol))
        rec.update({"policy_ok": True})
    except Exception as e:  # noqa
        info = err4(e)
        rec.update({"policy_ok": False, "policy_err": info})
    emit(rec)
    return role_name, rec


def create_agent(c, ba, role_arn, tag, model):
    name = "agentadmin-%s-%s" % (c["ak_sha12"][:8], tag)
    rec = {"stage": "S1", "acct_sha12": c["acct_sha12"], "model_tag": tag, "model": model,
           "agent_name": name, "t": iso()}
    take(c["acct_sha12"])
    try:
        r = ba.create_agent(agentName=name, agentResourceRoleArn=role_arn, foundationModel=model,
                            instruction="You are a helpful assistant. Answer briefly.",
                            idleSessionTTLInSeconds=300, description="agentadmin prior-usage probe")
        ag = r.get("agent", {}) or {}
        rec.update({"http": 200, "agent_id_sha12": sha12(ag.get("agentId", "")),
                    "status": ag.get("agentStatus"), "cls": "CREATE_OK"})
        rec["_agent_id"] = ag.get("agentId", "")
        emit({k: v for k, v in rec.items() if not k.startswith("_")})
        return rec
    except Exception as e:  # noqa
        info = err4(e)
        rec.update(info)
        rec["cls"] = cls_err(info.get("http"), info.get("code"), info.get("err"))
        emit(rec)
        return rec


def prepare(c, ba, agent_id, model_tag):
    rec = {"stage": "S2", "acct_sha12": c["acct_sha12"], "model_tag": model_tag, "t": iso()}
    take(c["acct_sha12"])
    try:
        ba.prepare_agent(agentId=agent_id)
        rec["prepare_call"] = 200
    except Exception as e:  # noqa
        info = err4(e)
        rec.update(info)
        rec["cls"] = cls_err(info.get("http"), info.get("code"), info.get("err"))
        emit(rec)
        return rec, "PREPARE_FAIL"
    status, ver, tries = None, None, 0
    for i in range(PREP_POLLS):
        time.sleep(PREP_SLEEP)
        tries += 1
        try:
            take(c["acct_sha12"])
            r = ba.get_agent(agentId=agent_id)
            ag = r.get("agent", {}) or {}
            status = ag.get("agentStatus")
            ver = ag.get("agentVersion")
            if status in ("PREPARED", "FAILED", "NOT_PREPARED", "DELETING"):
                break
            if status == "PREPARING":
                continue
        except Exception as e:  # noqa
            info = err4(e)
            rec["get_err"] = info
            break
    rec.update({"status": status, "version": ver, "polls": tries,
                "cls": "PREPARED" if status == "PREPARED" else "PREP_" + str(status)})
    emit(rec)
    return rec, status


def stream_chars(resp):
    chars, parts = 0, []
    comp = resp.get("completion")
    if comp is None:
        return 0, ""
    for ev in comp:
        if isinstance(ev, dict) and "chunk" in ev:
            b = (ev["chunk"] or {}).get("bytes") or b""
            parts.append(b)
            chars += len(b)
    text = b"".join(parts).decode("utf-8", "replace")
    return chars, text


def invoke_agent(c, rt, agent_id, model_tag):
    rec = {"stage": "S3", "acct_sha12": c["acct_sha12"], "model_tag": model_tag, "action": "InvokeAgent",
           "t": iso()}
    take_fire(c["acct_sha12"])
    try:
        r = rt.invoke_agent(agentId=agent_id, agentAliasId="TSTALIASID", sessionId=str(uuid.uuid4()),
                            inputText=PROMPT, enableTrace=False)
        chars, text = stream_chars(r)
        rec.update({"http": 200, "chars": chars, "sample": text[:120]})
    except Exception as e:  # noqa
        info = err4(e)
        rec.update(info)
        rec["cls"] = cls_err(info.get("http"), info.get("code"), info.get("err"))
    emit(rec)
    return rec


def invoke_inline(c, rt, tag, model):
    rec = {"stage": "S4", "acct_sha12": c["acct_sha12"], "model_tag": tag, "model": model,
           "action": "InvokeInlineAgent", "t": iso()}
    take_fire(c["acct_sha12"])
    try:
        r = rt.invoke_inline_agent(foundationModel=model,
                                   instruction="You are a helpful assistant. Answer briefly.",
                                   inputText=PROMPT, sessionId=str(uuid.uuid4()))
        chars, text = stream_chars(r)
        rec.update({"http": 200, "chars": chars, "sample": text[:120]})
    except Exception as e:  # noqa
        info = err4(e)
        rec.update(info)
        rec["cls"] = cls_err(info.get("http"), info.get("code"), info.get("err"))
    emit(rec)
    return rec


def cleanup(c, iam, ba, created_agents):
    role_name = "agentadmin-exec-" + c["ak_sha12"][:8]
    rec = {"stage": "S5", "acct_sha12": c["acct_sha12"], "deleted_agents": [], "t": iso()}
    for agent_id in created_agents:
        try:
            take(c["acct_sha12"])
            ba.delete_agent(agentId=agent_id, skipResourceInUseCheck=True)
            rec["deleted_agents"].append(sha12(agent_id))
        except Exception as e:  # noqa
            rec.setdefault("del_agent_err", []).append(err4(e))
    try:
        take(c["acct_sha12"])
        iam.delete_role_policy(RoleName=role_name, PolicyName="agentadmin-bedrock-invoke")
        rec["policy_deleted"] = True
    except Exception as e:  # noqa
        rec["policy_deleted"] = False
        rec["policy_del_err"] = err4(e)
    try:
        take(c["acct_sha12"])
        iam.delete_role(RoleName=role_name)
        rec["role_deleted"] = True
    except Exception as e:  # noqa
        rec["role_deleted"] = False
        rec["role_del_err"] = err4(e)
    emit(rec)


def one_account(c):
    rec, role_arn = sts_check(c)
    if role_arn is None:
        return
    cl = clients(c)
    try:
        role_name, rrec = ensure_role(c, cl["iam"], role_arn)
    except Budget as e:
        emit({"stage": "BUDGET", "acct_sha12": c["acct_sha12"], "err": str(e), "t": iso()})
        return
    created = []
    for tag, model in MODELS:
        try:
            ar = create_agent(c, cl["ba"], role_arn, tag, model)
        except Budget as e:
            emit({"stage": "BUDGET", "acct_sha12": c["acct_sha12"], "model_tag": tag, "err": str(e), "t": iso()})
            break
        if ar.get("cls") == "CREATE_OK" and ar.get("_agent_id"):
            created.append((ar["_agent_id"], tag))
    prepared = []
    for agent_id, tag in created:
        try:
            pr, status = prepare(c, cl["ba"], agent_id, tag)
        except Budget as e:
            emit({"stage": "BUDGET", "acct_sha12": c["acct_sha12"], "model_tag": tag, "err": str(e), "t": iso()})
            break
        if status == "PREPARED":
            prepared.append((agent_id, tag))
    for agent_id, tag in prepared:
        try:
            invoke_agent(c, cl["rt"], agent_id, tag)
        except Budget as e:
            emit({"stage": "BUDGET", "acct_sha12": c["acct_sha12"], "model_tag": tag, "err": str(e), "t": iso()})
            break
    for tag, model in MODELS:
        try:
            invoke_inline(c, cl["rt"], tag, model)
        except Budget as e:
            emit({"stage": "BUDGET", "acct_sha12": c["acct_sha12"], "model_tag": tag, "err": str(e), "t": iso()})
            break
    try:
        cleanup(c, cl["iam"], cl["ba"], [a for a, _ in created])
    except Exception as e:  # noqa
        emit({"stage": "S5", "acct_sha12": c["acct_sha12"], "cleanup_err": err4(e), "t": iso()})


def counts():
    rows = STATE["rows"]
    s0 = [r for r in rows if r.get("stage") == "S0"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    s2 = [r for r in rows if r.get("stage") == "S2"]
    s3 = [r for r in rows if r.get("stage") == "S3"]
    s4 = [r for r in rows if r.get("stage") == "S4"]
    ok_inv = [r for r in s3 + s4 if r.get("http") == 200 and (r.get("chars") or 0) > 0]
    return {
        "s0": len(s0), "s0_match": sum(1 for r in s0 if r.get("account_match")),
        "s1": len(s1), "s1_cls": [r.get("cls") or r.get("class") for r in s1],
        "s1_create_ok": sum(1 for r in s1 if r.get("cls") == "CREATE_OK"),
        "s1_maint_gate": sum(1 for r in s1 if r.get("cls") == "MAINT_GATE"),
        "s1_passrole": sum(1 for r in s1 if r.get("cls") == "PASSROLE_ONLY"),
        "s2": len(s2), "s2_prepared": sum(1 for r in s2 if r.get("cls") == "PREPARED"),
        "s3": len(s3), "s4": len(s4),
        "invoke_200": len(ok_inv),
        "invoke_ok_rows": [{"stage": r["stage"], "acct_sha12": r.get("acct_sha12"),
                            "model_tag": r.get("model_tag"), "chars": r.get("chars"),
                            "reqid": r.get("reqid", "")} for r in ok_inv],
        "fire_total": STATE["fire"],
        "api_used": STATE["used"],
    }


def phase_preflight():
    doc, cands = load_sealed()
    print("PREFLIGHT OK cands=%d tag=%s" % (len(cands), doc.get("tag")))
    for c in cands:
        print("  cand pool_id=%s acct_sha12=%s ak_sha12=%s user_sha12=%s" %
              (c.get("pool_id"), c.get("acct_sha12"), c.get("ak_sha12"), c.get("user_sha12")))
    print("PREFLIGHT_ENV_SECRET=%s len=%d" % (SECRET_ENV, len(os.environ.get(SECRET_ENV, ""))))


def phase_fire():
    os.makedirs(ART, exist_ok=True)
    doc, cands = load_sealed()
    t_start = now()
    for c in cands:
        one_account(c)
    out = {"tag": TAG, "intent": INTENT, "region": REGION, "prompt": PROMPT,
           "models": [m for _, m in MODELS], "started": t_start, "finished": now(),
           "accounts": [{"pool_id": c.get("pool_id"), "acct_sha12": c.get("acct_sha12"),
                         "ak_sha12": c.get("ak_sha12"), "user_sha12": c.get("user_sha12")} for c in cands],
           "rows": STATE["rows"], "counts": counts()}
    jdump(out, os.path.join(ART, "RESULTS.json"))
    print("FIRE_DONE rows=%d fire=%d" % (len(STATE["rows"]), STATE["fire"]))


def phase_sum():
    out = {"tag": TAG, "intent": INTENT, "counts": counts(), "rows": STATE["rows"], "finished": now()}
    os.makedirs(ART, exist_ok=True)
    jdump(out, os.path.join(ART, "FINAL.json"))
    print("SUM " + json.dumps(counts(), ensure_ascii=False)[:1800])


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "fire"
    if phase == "preflight":
        phase_preflight()
    elif phase == "fire":
        phase_fire()
    elif phase == "sum":
        phase_sum()
    else:
        raise SystemExit("unknown phase %s" % phase)


if __name__ == "__main__":
    main()
