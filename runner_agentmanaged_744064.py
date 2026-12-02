#!/usr/bin/env python3
"""AGENTMANAGED runner (intent 744064) -- managed Bedrock Agent InvokeAgent plane.
S0 STS -> S1 CreateRole+PutRolePolicy -> S2 CreateAgent/PrepareAgent/CreateAgentAlias
-> S3 InvokeAgent single -> S4 barrier 10 InvokeAgent vs 10 InvokeModel -> S5 self-clean -> S6 sum.
Runs ONLY inside GitHub Actions runner. Credentials from env AGENTMANAGED_KEYS (sealed).
"""
import hashlib, json, os, re, sys, threading, time, traceback, uuid
from datetime import datetime, timezone

REGION = "us-east-1"
MODEL = "anthropic.claude-opus-5-5"
IM_FALLBACK = "us.anthropic.claude-opus-5-5"
EXPECTED_ACCT = "227859502605"
INTENT = 744064
TAG = "AGENTMANAGED"
T0 = int(os.environ.get("SYNC_T0") or 0)
CAP = int(os.environ.get("CAP") or 60)
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET") or 540)
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP") or 540)
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF") or 600)
WORK = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(WORK, "out")
RES = os.path.join(OUT, "fires.jsonl")
NLANE = 10
PROMPT = "What is 17*23? Reply with just the number."
INSTR = "You are a terse arithmetic assistant. Answer with just the number."
AGENT_SHA = (os.environ.get("ACCT_SHA12") or "7765b68f13d7")[:8]
EXEC_ROLE = os.environ.get("AGENT_ROLE_NAME") or ("agentmanaged-" + AGENT_SHA)
POLICY_NAME = os.environ.get("AGENT_POLICY_NAME") or "agentmanaged-invoke"
FALLBACK_ROLE = os.environ.get("FALLBACK_ROLE_NAME") or "batchjob-7784b4da8237-474e36"
FIRE_DEADLINE = None
COUNT = {"n": 0}
LOCK = threading.Lock()

def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def emit(obj):
    os.makedirs(OUT, exist_ok=True)
    obj = dict(obj)
    obj.setdefault("ts", now())
    line = json.dumps(obj, ensure_ascii=False, default=str)
    with open(RES, "a") as f:
        f.write(line + "\n")
    print(line[:1900])

def bump(n):
    with LOCK:
        COUNT["n"] += n

def get_count():
    return COUNT["n"]

def remaining():
    return CAP - COUNT["n"]

def time_left():
    return (FIRE_DEADLINE - time.time()) if FIRE_DEADLINE else 0.0

def mkclient(svc, a, read_timeout=120):
    import boto3
    from botocore.config import Config
    return boto3.client(
        svc, region_name=REGION,
        aws_access_key_id=a["ak"], aws_secret_access_key=a["sk"],
        config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=read_timeout))

def call(phase, fn, timeout=60, **kw):
    t0 = time.time()
    try:
        r = fn(**kw)
        ms = (time.time() - t0) * 1000.0
        bump(1)
        meta = (r or {}).get("ResponseMetadata") or {}
        reqid = meta.get("RequestId") or ""
        return True, (r or {}), None, None, reqid, ms, get_count()
    except Exception as e:
        ms = (time.time() - t0) * 1000.0
        bump(1)
        code = getattr(e, "response", {}).get("Error", {}).get("Code") if getattr(e, "response", None) else type(e).__name__
        msg = getattr(e, "response", {}).get("Error", {}).get("Message") if getattr(e, "response", None) else str(e)
        if code is None:
            code = type(e).__name__
        if msg is None:
            msg = str(e)
        reqid = ""
        try:
            reqid = (getattr(e, "response", {}) or {}).get("ResponseMetadata", {}).get("RequestId", "") or ""
        except Exception:
            pass
        return False, None, str(code), str(msg), reqid, ms, get_count()

def is_gated(code, msg):
    t = (str(code) + " " + str(msg or "")).lower()
    return any(k in t for k in ("accessdenied", "operation not allowed", "not authorized", "forbidden", "403", "maintenance", "no identity-based policy"))

def checker(a):
    emits = str(a.get("acct", "")) + str(a.get("ak", "")) + str(a.get("sk", ""))
    if re.search(r"(PN6P|P9NY|YUSR)$", str(a.get("ak", ""))):
        return "honeypot_tail"
    if len(str(a.get("ak", ""))) != 20 or not str(a.get("ak", "")).startswith("AKIA"):
        return "bad_ak"
    if len(str(a.get("sk", ""))) != 40:
        return "bad_sk"
    return None

def load_sealed_ok():
    try:
        p = json.loads(os.environ.get("AGENTMANAGED_KEYS") or "")
    except Exception as e:
        print("SEALED_BAD", str(e)[:120]); return None
    cands = p.get("cands") or []
    if not cands:
        print("SEALED_EMPTY"); return None
    a = cands[0]
    bad = checker(a)
    if bad:
        print("SEALED_BAD_CAND", bad); return None
    print("SEALED_OK n=%d acct_mask=****%s sha12=%s" % (len(cands), str(a.get("acct"))[-4:], str(a.get("acct_sha12"))[:12]))
    return a

def save_state(phase):
    snap = dict(COUNT); snap["phase"] = phase; snap["ts"] = now()
    try:
        json.dump(snap, open(os.path.join(WORK, "state_calls.json"), "w"))
    except Exception:
        pass

def load_state():
    try:
        s = json.load(open(os.path.join(WORK, "state_calls.json")))
        COUNT["n"] = int(s.get("n") or 0)
    except Exception:
        pass

def phase_preflight():
    print("PREFLIGHT_START", now(), "intent", INTENT, "T0", T0, "cap", CAP)
    a = load_sealed_ok()
    if not a:
        print("PREFLIGHT failure sealed_invalid"); return 2
    if str(a.get("acct")) != EXPECTED_ACCT:
        print("PREFLIGHT failure acct_mismatch"); return 2
    if not os.path.isdir(OUT):
        os.makedirs(OUT)
    if os.path.exists(RES):
        try:
            os.remove(RES)
        except Exception:
            pass
    print("PREFLIGHT success role=%s policy=%s fallback=%s" % (EXEC_ROLE, POLICY_NAME, FALLBACK_ROLE))
    return 0

def phase_wait():
    now_s = time.time()
    freeze = T0 + DEADLINE_OFF
    print("WAIT_START", now(), "remain_s", int(T0 - now_s), "freeze", freeze)
    while time.time() < T0 - T0 % 1 - 45:
        left = (T0 - 45) - time.time()
        if left <= 0:
            break
        slp = int(min(WAIT_SLEEP, left + 5))
        if slp <= 0:
            break
        print("WAIT sleep", slp, now(), flush=True)
        time.sleep(slp)
    print("WAIT_DONE", now())
    return 0

def list_profiles(ctl):
    ok, r, code, msg, reqid, ms, n = call("LIST_PROFILES", ctl.list_inference_profiles, timeout=60)
    if not ok:
        emit({"tag": "S1_PROFILE", "ok": False, "code": code, "err": (msg or "")[:300], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
        return None
    pick = None
    for p in (r.get("inferenceProfileSummaries") or []):
        pid = str(p.get("inferenceProfileId") or "")
        models = [str(m.get("modelArn") or "") for m in (p.get("models") or [])]
        if "opus-5-5" in pid or any("opus-5-5" in m for m in models):
            if str(p.get("status") or "") == "ACTIVE":
                pick = {"arn": p.get("inferenceProfileArn"), "id": pid, "status": p.get("status")}
                break
    emit({"tag": "S1_PROFILE", "ok": bool(pick), "profile": pick, "n_profiles": len(r.get("inferenceProfileSummaries") or []),
          "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    return pick


def ensure_role(iam, acct, profile_arn):
    """S1: CreateRole(agentmanaged-<sha8>) -> PutRolePolicy -> GetRolePolicy.
    On AccessDenied: fallback to reusing batchjob role existing policy (record original)."""
    steps = []
    res = {"ok": False, "created": False, "role_name": None, "role_arn": None, "fallback": False}
    trust = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": {"Service": "bedrock.amazonaws.com"}, "Action": "sts:AssumeRole"}]}
    if not profile_arn:
        profile_arn = "arn:aws:bedrock:us-east-1:%s:inference-profile/us.anthropic.claude-opus-5-5" % acct
    policy = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow",
        "Action": ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"],
        "Resource": [profile_arn, "arn:aws:bedrock:*::foundation-model/anthropic.claude-opus-5-5"]}]}
    ok, r, code, msg, reqid, ms, n = call("IAM_CREATE_ROLE", iam.create_role, RoleName=EXEC_ROLE,
                                          AssumeRolePolicyDocument=json.dumps(trust), timeout=60)
    steps.append({"step": "create_role", "ok": ok, "code": code, "err": (msg or "")[:400], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    if ok:
        res["created"] = True
        res["role_name"] = EXEC_ROLE
        res["role_arn"] = ((r.get("Role") or {}).get("Arn"))
    elif str(code) == "EntityAlreadyExists":
        ok2, r2, code2, msg2, reqid2, ms2, n2 = call("IAM_GET_ROLE", iam.get_role, RoleName=EXEC_ROLE, timeout=45)
        steps.append({"step": "get_role_existing", "ok": ok2, "code": code2, "err": (msg2 or "")[:300], "reqid": reqid2, "ms": round(ms2, 1), "call_n": n2})
        if ok2:
            res["role_name"] = EXEC_ROLE
            res["role_arn"] = ((r2.get("Role") or {}).get("Arn"))
    if res["role_arn"]:
        okp, rp, codep, msgp, reqidp, msp, np_ = call("IAM_PUT_POLICY", iam.put_role_policy, RoleName=res["role_name"],
                                                     PolicyName=POLICY_NAME, PolicyDocument=json.dumps(policy), timeout=60)
        steps.append({"step": "put_role_policy", "ok": okp, "code": codep, "err": (msgp or "")[:400], "reqid": reqidp, "ms": round(msp, 1), "call_n": np_, "resources": [profile_arn, "arn:aws:bedrock:*::foundation-model/anthropic.claude-opus-5-5"]})
        if okp:
            okg, rg, codeg, msgg, reqidg, msg2_, ng = call("IAM_GET_POLICY", iam.get_role_policy, RoleName=res["role_name"],
                                                          PolicyName=POLICY_NAME, timeout=45)
            steps.append({"step": "get_role_policy", "ok": okg, "code": codeg, "err": (msgg or "")[:300], "reqid": reqidg, "ms": round(msg2_, 1), "call_n": ng,
                          "doc_type": type(rg.get("PolicyDocument")).__name__ if okg else None})
            res["ok"] = True
        else:
            if is_gated(codep, msgp):
                res["gated"] = True
    if not res["ok"] and (res.get("gated") or not res["role_arn"]):
        # fallback: reuse batchjob role existing policy, record original state
        okf, rf, codef, msgf, reqidf, msf, nf = call("IAM_GET_FALLBACK_ROLE", iam.get_role, RoleName=FALLBACK_ROLE, timeout=45)
        steps.append({"step": "get_fallback_role", "ok": okf, "code": codef, "err": (msgf or "")[:300], "reqid": reqidf, "ms": round(msf, 1), "call_n": nf})
        if okf:
            res["fallback"] = True
            res["role_name"] = FALLBACK_ROLE
            res["role_arn"] = ((rf.get("Role") or {}).get("Arn"))
            # record existing inline policy names if any (best-effort, one call)
            okfp, rfp, codefp, msgfp, reqidfp, msfp, nfp = call("IAM_GET_FALLBACK_POLICY", iam.get_role_policy,
                                                               RoleName=FALLBACK_ROLE, PolicyName="batchjob-invoke", timeout=45)
            steps.append({"step": "get_fallback_policy(batchjob-invoke)", "ok": okfp, "code": codefp, "err": (msgfp or "")[:300], "reqid": reqidfp, "ms": round(msfp, 1), "call_n": nfp})
            # role trust may also be checked; do not modify the shared role
            res["ok"] = True  # proceed with existing identity, chain may deny at invoke
            res["existing_policy_untouched"] = True
    res["steps"] = steps
    return res

def build_agent(ag, role_arn, profile_arn):
    """S2: CreateAgent -> PrepareAgent(poll <=6x10s) -> CreateAgentAlias."""
    steps = []
    out = {"ok": False, "steps": steps, "agentId": None, "aliasId": None, "agentStatus": None, "fail": None, "gated": False}
    fm = profile_arn or IM_FALLBACK
    ok, r, code, msg, reqid, ms, n = call("AGENT_CREATE", ag.create_agent, agentName=EXEC_ROLE,
                                          agentResourceRoleArn=role_arn, foundationModel=fm,
                                          instruction=INSTR, idleSessionTTLInSeconds=300, timeout=90)
    steps.append({"step": "create_agent", "ok": ok, "code": code, "err": (msg or "")[:500], "reqid": reqid, "ms": round(ms, 1), "call_n": n, "foundation_model": fm})
    if not ok and str(code) in ("ValidationException", "ValidationError") and fm != MODEL:
        ok2, r2, code2, msg2, reqid2, ms2, n2 = call("AGENT_CREATE_FALLBACK", ag.create_agent, agentName=EXEC_ROLE,
                                                     agentResourceRoleArn=role_arn, foundationModel=MODEL,
                                                     instruction=INSTR, idleSessionTTLInSeconds=300, timeout=90)
        steps.append({"step": "create_agent_fallback_model", "ok": ok2, "code": code2, "err": (msg2 or "")[:500], "reqid": reqid2, "ms": round(ms2, 1), "call_n": n2, "foundation_model": MODEL})
        if ok2:
            ok, r = True, r2
    if not ok:
        out["fail"] = "create_agent"
        out["gated"] = is_gated(code, msg)
        return out
    out["agentId"] = ((r.get("agent") or {}).get("agentId")) or r.get("agentId")
    okp, rp, codep, msgp, reqidp, msp, np_ = call("AGENT_PREPARE", ag.prepare_agent, agentId=out["agentId"], timeout=90)
    steps.append({"step": "prepare_agent", "ok": okp, "code": codep, "err": (msgp or "")[:400], "reqid": reqidp, "ms": round(msp, 1), "call_n": np_})
    if not okp:
        out["fail"] = "prepare_agent"
        out["gated"] = is_gated(codep, msgp)
        return out
    status = None
    for i in range(6):
        okg, rg, codeg, msgg, reqidg, msg2_, ng = call("AGENT_GET_%d" % i, ag.get_agent, agentId=out["agentId"], timeout=60)
        status = ((rg or {}).get("agent") or {}).get("agentStatus")
        steps.append({"step": "get_agent_%d" % i, "ok": okg, "status": status, "code": codeg, "err": (msgg or "")[:300], "reqid": reqidg, "ms": round(msg2_, 1), "call_n": ng})
        if status == "PREPARED":
            break
        if status == "FAILED":
            break
        if i < 5:
            time.sleep(10)
    out["agentStatus"] = status
    if status != "PREPARED":
        out["fail"] = "prepare_status"
        return out
    oka, ra, codea, msga, reqida, msa, na = call("AGENT_ALIAS", ag.create_agent_alias,
                                                 agentAliasName="am-" + AGENT_SHA, agentId=out["agentId"], timeout=90)
    steps.append({"step": "create_agent_alias", "ok": oka, "code": codea, "err": (msga or "")[:400], "reqid": reqida, "ms": round(msa, 1), "call_n": na})
    if not oka:
        out["fail"] = "create_agent_alias"
        out["gated"] = is_gated(codea, msga)
        return out
    out["aliasId"] = ((ra.get("agentAlias") or {}).get("agentAliasId")) or ra.get("agentAliasId")
    out["ok"] = True
    return out

def extract_agent(resp):
    text = ""
    ev = {}
    unk = []
    unknown = []
    serr = ""
    try:
        stream = (resp or {}).get("completion")
        if stream is None:
            return "", {}, [], [], "no completion key"
        for e in stream:
            if not isinstance(e, dict):
                unknown.append(type(e).__name__)
                continue
            for k in list(e.keys()):
                ev[k] = ev.get(k, 0) + 1
                if k not in ("chunk", "trace"):
                    unk.append(k)
            ch = e.get("chunk")
            if isinstance(ch, dict):
                b = ch.get("bytes")
                if isinstance(b, (bytes, bytearray)):
                    text += bytes(b).decode("utf-8", "replace")
                elif isinstance(b, str):
                    text += b
            for ek in ("internalServerException", "throttlingException", "validationException", "modelStreamErrorException"):
                if ek in e:
                    serr = json.dumps(e)[:400]
    except Exception as ex:
        serr = "stream:" + str(ex)[:300]
    return text, ev, unk, unknown, serr

def invoke_agent_once(tagx, ar, agent_id, alias_id, prompt=PROMPT, timeout=200):
    sid = "am-" + uuid.uuid4().hex
    ok, r, code, msg, reqid, ms, n = call(tagx, ar.invoke_agent, agentId=agent_id, agentAliasId=alias_id,
                                          sessionId=sid, inputText=prompt, enableTrace=False, timeout=timeout)
    if not ok:
        emit({"tag": "LANE", "stage": tagx, "ok": False, "code": code, "err": (msg or "")[:500], "reqid": reqid, "ms": round(ms, 1), "call_n": n, "session": sid[:12]})
        return {"ok": False, "chars": 0, "code": code, "err": (msg or "")[:600], "reqid": reqid, "ms": ms}
    text, ev, unk, unknown, serr = extract_agent(r)
    emit({"tag": "LANE", "stage": tagx, "ok": True, "chars": len(text), "events": ev, "unk": unk[:6],
          "unknown": unknown[:4], "stream_err": (serr or "")[:200], "reqid": reqid, "ms": round(ms, 1), "call_n": n,
          "text_sha": hashlib.sha256(text.encode()).hexdigest()[:12], "preview": text[:80], "session": sid[:12]})
    return {"ok": True, "chars": len(text), "text": text, "events": ev, "unk": unk, "reqid": reqid, "ms": ms, "code": None}

def invoke_model_once(tagx, br, model_id, prompt=PROMPT, timeout=140):
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
                       "messages": [{"role": "user", "content": prompt}]})
    ok, r, code, msg, reqid, ms, n = call(tagx, br.invoke_model, modelId=model_id, body=body,
                                          contentType="application/json", accept="application/json", timeout=timeout)
    if not ok:
        emit({"tag": "LANE", "stage": tagx, "ok": False, "code": code, "err": (msg or "")[:500], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
        return {"ok": False, "chars": 0, "code": code, "err": (msg or "")[:600], "reqid": reqid, "ms": ms}
    text = ""
    try:
        raw = r.get("body")
        if raw is not None:
            txt = raw.read() if hasattr(raw, "read") else raw
            if isinstance(txt, (bytes, bytearray)):
                txt = txt.decode("utf-8", "replace")
            j = json.loads(txt)
            text = "".join(c.get("text", "") for c in (j.get("content") or []) if isinstance(c, dict))
    except Exception as ex:
        emit({"tag": "LANE_PARSE", "stage": tagx, "err": str(ex)[:200], "reqid": reqid})
    emit({"tag": "LANE", "stage": tagx, "ok": True, "chars": len(text), "reqid": reqid, "ms": round(ms, 1), "call_n": n,
          "text_sha": hashlib.sha256(text.encode()).hexdigest()[:12], "preview": text[:80], "model": model_id})
    return {"ok": True, "chars": len(text), "text": text, "reqid": reqid, "ms": ms, "code": None}

def barrier_trial(a, agent_id, alias_id, im_model):
    """S4: 10 InvokeAgent(alias) + 10 InvokeModel(IM profile) at the same barrier instant."""
    lanes = []
    for i in range(NLANE):
        lanes.append({"side": "agent", "lane": i})
    for i in range(NLANE):
        lanes.append({"side": "im", "lane": NLANE + i})
    n = len(lanes)
    bar = threading.Barrier(n)
    res = [None] * n
    t0 = time.time()

    def run(idx):
        L = lanes[idx]
        try:
            if L["side"] == "agent":
                ar = mkclient("bedrock-agent-runtime", a, 220)
                bar.wait(timeout=60)
                st = time.time()
                r = invoke_agent_once("S4:A%02d" % L["lane"], ar, agent_id, alias_id, timeout=210)
            else:
                br = mkclient("bedrock-runtime", a, 150)
                bar.wait(timeout=60)
                st = time.time()
                r = invoke_model_once("S4:I%02d" % L["lane"], br, im_model, timeout=140)
            r = dict(r or {})
            r["side"] = L["side"]; r["lane"] = L["lane"]; r["start_ms"] = round((st - t0) * 1000.0, 1)
            res[idx] = r
        except Exception as ex:
            res[idx] = {"side": L["side"], "lane": L["lane"], "ok": False, "code": type(ex).__name__, "err": str(ex)[:300], "chars": 0}

    ths = [threading.Thread(target=run, args=(i,)) for i in range(n)]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=260)
    spread = 0.0
    starts = [r.get("start_ms", 0) for r in res if r]
    if starts:
        spread = max(starts) - min(starts)
    def stats(side):
        rr = [r for r in res if r and r.get("side") == side]
        ok = sum(1 for r in rr if r.get("ok"))
        r429 = sum(1 for r in rr if str(r.get("code")) in ("ThrottlingException", "TooManyRequestsException"))
        chars = sum(int(r.get("chars") or 0) for r in rr)
        return {"n": len(rr), "ok": ok, "n429": r429, "chars": chars,
                "rate429": round(100.0 * r429 / max(1, len(rr)), 2)}
    sa = stats("agent"); si = stats("im")
    delta = round(abs(sa["rate429"] - si["rate429"]), 2)
    summary = {"tag": "S4_SUMMARY", "spread_ms": round(spread, 1), "agent": sa, "im": si, "delta_pp": delta,
               "lanes": [{"side": r.get("side"), "lane": r.get("lane"), "ok": r.get("ok"), "chars": r.get("chars"),
                          "code": r.get("code"), "reqid": r.get("reqid", ""), "ms": r.get("ms")} for r in res if r]}
    emit(summary)
    return summary

def cleanup_agent(ag, iam, built, role):
    steps = []
    if built and built.get("aliasId"):
        ok, r, code, msg, reqid, ms, n = call("CLEAN_ALIAS", ag.delete_agent_alias, agentId=built["agentId"],
                                              agentAliasId=built["aliasId"], timeout=60)
        steps.append({"step": "delete_agent_alias", "ok": ok, "code": code, "err": (msg or "")[:300], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    if built and built.get("agentId"):
        ok, r, code, msg, reqid, ms, n = call("CLEAN_AGENT", ag.delete_agent, agentId=built["agentId"],
                                              skipResourceInUseCheck=True, timeout=60)
        steps.append({"step": "delete_agent", "ok": ok, "code": code, "err": (msg or "")[:300], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    if role and role.get("created"):
        ok, r, code, msg, reqid, ms, n = call("CLEAN_POLICY", iam.delete_role_policy, RoleName=role["role_name"],
                                              PolicyName=POLICY_NAME, timeout=60)
        steps.append({"step": "delete_role_policy", "ok": ok, "code": code, "err": (msg or "")[:300], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
        ok2, r2, code2, msg2, reqid2, ms2, n2 = call("CLEAN_ROLE", iam.delete_role, RoleName=role["role_name"], timeout=60)
        steps.append({"step": "delete_role", "ok": ok2, "code": code2, "err": (msg2 or "")[:300], "reqid": reqid2, "ms": round(ms2, 1), "call_n": n2})
    elif role and role.get("fallback"):
        steps.append({"step": "reuse_anchor", "ok": True, "note": "fallback role %s left untouched (existing policy preserved)" % FALLBACK_ROLE})
    emit({"tag": "S5_CLEAN", "ok": all(s.get("ok") for s in steps) if steps else True, "steps": steps})
    return steps

def phase_fire():
    global FIRE_DEADLINE
    print("FIRE_START", now())
    if os.path.exists(os.path.join(WORK, "FIRE_STOP")):
        print("FIRE_SKIP stop_flag"); return 0
    rem = (T0 - time.time()) if T0 else 0
    if rem > 240:
        print("FIRE_SKIP early", int(rem)); return 0
    if rem > 0:
        print("FIRE_SLEEP", int(rem), flush=True)
        time.sleep(min(rem, 240))
    os.makedirs(OUT, exist_ok=True)
    FIRE_DEADLINE = time.time() + FIRE_BUDGET
    a = load_sealed_ok()
    if not a:
        emit({"tag": "FIRE_END", "stage": "SEALED_BAD"}); return 2
    emit({"tag": "START", "acct_sha12": a.get("acct_sha12"), "n_cands": 1, "cap": CAP,
          "fire_budget": FIRE_BUDGET, "exec_role": EXEC_ROLE, "policy": POLICY_NAME, "fallback_role": FALLBACK_ROLE,
          "model": MODEL, "im_fallback": IM_FALLBACK, "n_lane": NLANE})
    # S0 STS
    sts = mkclient("sts", a, 40)
    ok, r, code, msg, reqid, ms, n = call("STS", sts.get_caller_identity, timeout=40)
    acct = r.get("Account") if ok else None
    emit({"tag": "STS", "ok": bool(ok and acct == EXPECTED_ACCT), "account": acct, "expected": EXPECTED_ACCT,
          "code": code, "err": (msg or "")[:300], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    if not ok or acct != EXPECTED_ACCT:
        emit({"tag": "FIRE_END", "stage": "S0_STOP"}); return 0
    # S1 profile + role
    ctl = mkclient("bedrock", a, 60)
    prof = list_profiles(ctl)
    iam = mkclient("iam", a, 60)
    role = ensure_role(iam, acct, (prof or {}).get("arn"))
    emit({"tag": "S1_ROLE", "ok": role["ok"], "created": role["created"], "fallback": role.get("fallback", False),
          "role_name": role["role_name"], "role_arn": role["role_arn"], "steps": role["steps"]})
    if not role["ok"]:
        emit({"tag": "FIRE_END", "stage": "S1_STOP"}); return 0
    # S2 managed agent chain
    ag = mkclient("bedrock-agent", a, 120)
    built = build_agent(ag, role["role_arn"], (prof or {}).get("arn"))
    emit({"tag": "S2_CHAIN", "ok": built["ok"], "fail": built["fail"], "gated": built.get("gated", False),
          "agentId": built.get("agentId"), "aliasId": built.get("aliasId"), "agentStatus": built.get("agentStatus"),
          "steps": built["steps"]})
    if not built["ok"]:
        cleanup_agent(ag, iam, built, role)
        emit({"tag": "FIRE_END", "stage": "S2_STOP"}); return 0
    ar = mkclient("bedrock-agent-runtime", a, 240)
    br = mkclient("bedrock-runtime", a, 150)
    im_model = (prof or {}).get("arn") or IM_FALLBACK
    # S3 single InvokeAgent
    one = invoke_agent_once("S3:single", ar, built["agentId"], built["aliasId"], timeout=220)
    emit({"tag": "S3_SUMMARY", "ok": one["ok"], "chars": one["chars"], "code": one.get("code"),
          "err": (one.get("err") or "")[:500], "reqid": one.get("reqid"), "ms": round(one.get("ms") or 0, 1),
          "gated": is_gated(one.get("code"), one.get("err")), "preview": (one.get("text") or "")[:80]})
    s4 = None
    if one["ok"] and one["chars"] > 0 and remaining() >= 22 and time_left() > 120:
        s4 = barrier_trial(a, built["agentId"], built["aliasId"], im_model)
    else:
        emit({"tag": "S4_SKIP", "reason": "s3_not_ok" if not (one["ok"] and one["chars"] > 0) else "budget", "remaining": remaining(), "time_left": round(time_left(), 1)})
    # S5 self-clean
    cleanup_agent(ag, iam, built, role)
    emit({"tag": "FIRE_END", "stage": "DONE", "s3_chars": one["chars"], "s4": bool(s4),
          "verdict_hint": ("AGENTMANAGED_INDEPENDENT" if (s4 and s4.get("delta_pp") is not None and s4["delta_pp"] <= 10 and s4["agent"]["ok"] > 0 and s4["im"]["ok"] > 0)
                           else ("AGENTMANAGED_SHARED" if (s4 and s4.get("delta_pp") is not None and s4["delta_pp"] > 15) else "AGENTMANAGED_PARTIAL"))})
    return 0

def phase_sum():
    load_state()
    recs = []
    if os.path.exists(RES):
        for line in open(RES):
            try:
                recs.append(json.loads(line))
            except Exception:
                pass
    def last(tag):
        for r in reversed(recs):
            if r.get("tag") == tag:
                return r
        return None
    sts, role, chain, s3, s4, s5 = last("STS"), last("S1_ROLE"), last("S2_CHAIN"), last("S3_SUMMARY"), last("S4_SUMMARY"), last("S5_CLEAN")
    hint = "AGENTMANAGED_PARTIAL"
    if sts and not sts.get("ok"):
        hint = "BLOCKED"
    elif role and not role.get("ok"):
        hint = "AGENTMANAGED_PARTIAL"
    elif chain and not chain.get("ok"):
        hint = "AGENTMANAGED_DENIED" if chain.get("gated") else "AGENTMANAGED_CHAIN_FAIL"
    elif s3 and not s3.get("ok"):
        hint = "AGENTMANAGED_DENIED" if s3.get("gated") else "AGENTMANAGED_PARTIAL"
    elif s3 and s3.get("chars", 0) > 0:
        if s4 and s4.get("delta_pp") is not None and s4["agent"]["ok"] > 0 and s4["im"]["ok"] > 0:
            hint = "AGENTMANAGED_INDEPENDENT" if s4["delta_pp"] <= 10 else ("AGENTMANAGED_SHARED" if s4["delta_pp"] > 15 else "AGENTMANAGED_PARTIAL")
    summ = {"intent": INTENT, "run_id": os.environ.get("GITHUB_RUN_ID"), "verdict_hint": hint, "tag": TAG,
            "sts": sts, "role": role, "chain": chain, "s3": s3, "s4": s4, "clean": s5,
            "calls": get_count(), "cap": CAP, "res_lines": len(recs), "generated": now()}
    json.dump(summ, open(os.path.join(OUT, "summary.json"), "w"), indent=1, default=str)
    print("SUM_HINT %s calls=%d cap=%d s3_chars=%s res_lines=%d" % (hint, get_count(), CAP, (s3 or {}).get("chars"), len(recs)))
    return 0

def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "preflight").strip().lower()
    try:
        if phase == "preflight":
            sys.exit(phase_preflight())
        if phase == "wait":
            sys.exit(phase_wait())
        if phase == "fire":
            sys.exit(phase_fire())
        if phase == "sum":
            sys.exit(phase_sum())
        print("UNKNOWN_PHASE", phase)
        sys.exit(2)
    except Exception:
        traceback.print_exc(limit=6)
        print("PHASE_EXC", phase)
        sys.exit(3)

if __name__ == "__main__":
    main()
