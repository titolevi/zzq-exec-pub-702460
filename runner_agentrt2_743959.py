#!/usr/bin/env python3
"""AGENTRT2-1 (intent 743959) runner.

Composite agent-runtime arm on the only IM/OP-entitled account 227859502605:
  S0 STS -> S1 IAM fix of the flow exec role (grant bedrock:InvokeModel) ->
  S2 flow control plane chain (CreateFlow/Prepare/GetFlow/CreateFlowVersion/CreateFlowAlias) ->
  S3 InvokeFlow single acceptance -> S4 barrier(10 InvokeFlow vs 10 InvokeModel) ->
  S5 InvokeInlineAgent retest (Agents prior usage now accumulated) -> S6 self-clean.
Phases: PREFLIGHT | WAIT | FIRE | SUM. All calls counted, hard CAP enforced.
"""
import json, os, signal, sys, threading, time, traceback, uuid
from datetime import datetime, timezone

REGION = os.environ.get("REGION", "us-east-1")
MODEL = os.environ.get("MODEL_ID", "anthropic.claude-opus-5-5")
IM_FALLBACK = os.environ.get("IM_MODEL_FALLBACK", "us.anthropic.claude-opus-5-5")
T0 = int(os.environ.get("SYNC_T0") or os.environ.get("T0_EPOCH") or "0")
CAP = int(os.environ.get("CAP", "60"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "540"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
PROMPT = os.environ.get("PROMPT", "Compute 17*23. Reply with just the integer and nothing else.")
NLANE = int(os.environ.get("NLANE", "10"))
NCHAIN = int(os.environ.get("NCHAIN", "19"))
NODEMAX = int(os.environ.get("NODE_MAXTOKENS", "64000"))
EXEC_ROLE = os.environ.get("EXEC_ROLE_NAME", "batchjob-7784b4da8237-474e36")
POLICY_NAME = os.environ.get("POLICY_NAME", "agentrt2-invoke")
INLINE_MODEL = os.environ.get("INLINE_MODEL", "anthropic.claude-opus-5-5")
INLINE_INSTR = os.environ.get("INLINE_INSTR", "You are a terse arithmetic assistant. Answer with just the number.")
INLINE_INPUT = os.environ.get("INLINE_INPUT", "Compute 17*23 and reply with just the number.")
INTENT = int(os.environ.get("INTENT", "743959"))
TAG = "AGENTRT2"
EXPECTED_ACCT = os.environ.get("EXPECTED_ACCT", "227859502605")

WORK = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(WORK, "out")
RES = os.path.join(OUT, "res.jsonl")
STATE_STOP = os.path.join(WORK, "STOP")
LOCK = threading.Lock()
COUNT = {"n": 0}
FIRE_DEADLINE = 0.0
FIRE_T0 = 0.0

class SoftTimeout(Exception):
    pass

def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def _alarm(sig, frm):
    raise SoftTimeout("soft_timeout")

def emit(rec):
    rec = dict(rec)
    rec.setdefault("ts", now())
    rec["intent"] = INTENT
    with LOCK:
        os.makedirs(OUT, exist_ok=True)
        with open(RES, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")

def get_count():
    with LOCK:
        return COUNT["n"]

def bump():
    with LOCK:
        COUNT["n"] += 1
        n = COUNT["n"]
    try:
        with open(os.path.join(WORK, "state_calls.json"), "w") as f:
            json.dump({"n": n, "ts": now()}, f)
    except Exception:
        pass
    return n

def remaining():
    return CAP - get_count()

def time_left():
    return FIRE_DEADLINE - time.time()

def call(tagx, fn, timeout=90, **kw):
    if get_count() >= CAP:
        return (False, None, "CAP_EXCEEDED",
                "aws call cap %d reached" % CAP, None, 0.0, get_count())
    n = bump()
    t = time.time()
    main_thread = threading.current_thread() is threading.main_thread()
    try:
        if main_thread:
            signal.signal(signal.SIGALRM, _alarm)
            signal.alarm(timeout)
        try:
            r = fn(**kw)
        finally:
            if main_thread:
                signal.alarm(0)
        ms = (time.time() - t) * 1000.0
        reqid = None
        try:
            reqid = r.get("ResponseMetadata", {}).get("RequestId")
        except Exception:
            pass
        return (True, r, None, None, reqid, ms, n)
    except SoftTimeout:
        return (False, None, "SoftTimeout", "call exceeded %ss" % timeout,
                None, (time.time() - t) * 1000.0, n)
    except Exception as e:
        code = None
        msg = str(e)
        reqid = None
        rm = getattr(e, "response", None)
        if isinstance(rm, dict):
            err = rm.get("Error") or {}
            code = err.get("Code")
            msg = err.get("Message") or msg
            reqid = (rm.get("ResponseMetadata") or {}).get("RequestId")
        if not code:
            code = type(e).__name__
        return (False, None, code, msg, reqid, (time.time() - t) * 1000.0, n)

def is_gated(code, msg):
    s = ("%s %s" % (code or "", msg or "")).lower()
    for k in ("accessdenied", "operation not allowed", "not authorized",
              "not authorized to perform", "403"):
        if k in s:
            return True
    return False

def mkclient(service, a, read_timeout=120):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=10, read_timeout=read_timeout)
    return boto3.client(service, region_name=REGION,
                        aws_access_key_id=a["ak"],
                        aws_secret_access_key=a["sk"], config=cfg)

def flow_def_main():
    """ACT-8 V1 form (verified 200 through Version1/Alias on a gated account)."""
    return {
        "nodes": [
            {"name": "FlowInputNode", "type": "Input",
             "configuration": {"input": {}},
             "outputs": [{"name": "document", "type": "String"}]},
            {"name": "PromptNode", "type": "Prompt",
             "configuration": {"prompt": {"sourceConfiguration": {"inline": {
                 "templateType": "TEXT",
                 "templateConfiguration": {"text": {
                     "text": "{{document}}",
                     "inputVariables": [{"name": "document"}]}},
                 "modelId": MODEL,
                 "inferenceConfiguration": {"text": {
                     "temperature": 0, "maxTokens": NODEMAX}}}}}},
             "inputs": [{"name": "document", "type": "String", "expression": "$.data"}],
             "outputs": [{"name": "modelCompletion", "type": "String"}]},
            {"name": "FlowOutputNode", "type": "Output",
             "configuration": {"output": {}},
             "inputs": [{"name": "document", "type": "String",
                         "expression": "$.data.modelCompletion"}]},
        ],
        "connections": [
            {"type": "Data", "name": "in_to_prompt",
             "source": "FlowInputNode", "target": "PromptNode",
             "configuration": {"data": {"sourceOutput": "document",
                                        "targetInput": "document"}}},
            {"type": "Data", "name": "prompt_to_out",
             "source": "PromptNode", "target": "FlowOutputNode",
             "configuration": {"data": {"sourceOutput": "modelCompletion",
                                        "targetInput": "document"}}},
        ],
    }

def flow_def_ser(n):
    """#690303 serial-chain shape (21 nodes / 20 connections at n=19), node maxTokens 64000."""
    nodes = [{"name": "FlowInputNode", "type": "Input",
              "configuration": {"input": {}},
              "outputs": [{"name": "document", "type": "String"}]}]
    for i in range(1, n + 1):
        nodes.append({
            "name": "S%d" % i, "type": "Prompt",
            "configuration": {"prompt": {"sourceConfiguration": {"inline": {
                "templateType": "TEXT",
                "templateConfiguration": {"text": {
                    "text": ("Prior step output: {{topic}}. Compute 137*29 "
                             "and reply with only the integer."),
                    "inputVariables": [{"name": "topic"}]}},
                "modelId": MODEL,
                "inferenceConfiguration": {"text": {
                    "temperature": 0, "maxTokens": NODEMAX}}}}}},
            "inputs": [{"name": "topic", "type": "String", "expression": "$.data"}],
            "outputs": [{"name": "modelCompletion", "type": "String"}]})
    nodes.append({"name": "FlowOutputNode", "type": "Output",
                  "configuration": {"output": {}},
                  "inputs": [{"name": "document", "type": "String",
                              "expression": "$.data.modelCompletion"}]})
    conns = [{"type": "Data", "name": "InToS1", "source": "FlowInputNode",
              "target": "S1", "configuration": {"data": {
                  "sourceOutput": "document", "targetInput": "topic"}}}]
    for i in range(1, n):
        conns.append({"type": "Data", "name": "S%dToS%d" % (i, i + 1),
                      "source": "S%d" % i, "target": "S%d" % (i + 1),
                      "configuration": {"data": {"sourceOutput": "modelCompletion",
                                                 "targetInput": "topic"}}})
    conns.append({"type": "Data", "name": "S%dToOut" % n, "source": "S%d" % n,
                  "target": "FlowOutputNode",
                  "configuration": {"data": {"sourceOutput": "modelCompletion",
                                             "targetInput": "document"}}})
    return {"nodes": nodes, "connections": conns}

def invoke_inputs(prompt):
    return [{"content": {"document": prompt},
             "nodeName": "FlowInputNode", "nodeOutputName": "document"}]

def read_flow_stream(tagx, agent, fid, alias_id, prompt, enable_trace=False, timeout=150, extra=None):
    ok, r, code, msg, reqid, ms, n = call(
        tagx, agent.invoke_flow, timeout=timeout,
        flowIdentifier=fid, flowAliasIdentifier=alias_id,
        inputs=invoke_inputs(prompt), enableTrace=enable_trace)
    if not ok:
        rec = {"tag": tagx, "stage": tagx.split(":")[0], "action": "InvokeFlow",
               "model": MODEL, "flowId": fid, "aliasArn": alias_id,
               "ok": False, "code": code, "err": (msg or "")[:900],
               "http": None, "chars": 0, "reqid": reqid, "ms": round(ms, 1),
               "call_n": n}
        rec.update(extra or {})
        emit(rec)
        return {"ok": False, "code": code, "msg": msg, "chars": 0, "text": "",
                "events": [], "trace_nodes": 0, "ms": ms, "reqid": reqid}
    text = ""
    events = []
    exc_txt = None
    trace_nodes = 0
    try:
        stream = r.get("responseStream") or []
        for ev in stream:
            if not isinstance(ev, dict):
                continue
            k = list(ev.keys())[0] if ev else "?"
            events.append(k)
            if k == "flowOutputEvent":
                doc = ((ev.get("flowOutputEvent") or {}).get("content") or {}).get("document")
                if isinstance(doc, str):
                    text += doc
            elif k == "flowTraceEvent":
                tr = (ev.get("flowTraceEvent") or {}).get("trace") or {}
                if "nodeActionTrace" in tr:
                    trace_nodes += 1
            elif "xception" in k or "error" in k.lower():
                exc_txt = json.dumps(ev, ensure_ascii=False)[:900]
    except Exception as e:
        exc_txt = "stream_read:%s:%s" % (type(e).__name__, str(e)[:500])
    chars = len(text)
    rec = {"tag": tagx, "stage": tagx.split(":")[0], "action": "InvokeFlow",
           "model": MODEL, "flowId": fid, "aliasArn": alias_id,
           "ok": (chars > 0 and exc_txt is None), "code": ("StreamError" if exc_txt else None),
           "err": (exc_txt or "")[:900], "http": 200, "chars": chars,
           "text_sample": text[:300], "event_keys": sorted(set(events)),
           "n_events": len(events), "trace_nodes": trace_nodes,
           "reqid": reqid, "ms": round(ms, 1), "call_n": n}
    rec.update(extra or {})
    emit(rec)
    return {"ok": (chars > 0 and exc_txt is None), "code": ("StreamError" if exc_txt else None),
            "msg": exc_txt or "", "chars": chars, "text": text,
            "events": sorted(set(events)), "trace_nodes": trace_nodes,
            "ms": ms, "reqid": reqid}

def invoke_model_once(tagx, rt, model_id, prompt=None, max_tokens=32, timeout=150, extra=None):
    """Runtime InvokeModel (non-stream) one shot, anthropic body."""
    body = json.dumps({
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": max_tokens,
        "messages": [{"role": "user", "content": prompt or PROMPT}],
    })
    ok, r, code, msg, reqid, ms, n = call(
        tagx, rt.invoke_model, timeout=timeout,
        modelId=model_id, body=body,
        accept="application/json", contentType="application/json")
    text = ""
    if ok:
        try:
            payload = json.loads((r.get("body") or b"").read().decode("utf-8", "replace"))
            parts = []
            for c in (payload.get("content") or []):
                if isinstance(c, dict) and isinstance(c.get("text"), str):
                    parts.append(c["text"])
            text = "".join(parts)
        except Exception as e:
            msg = "parse:%s:%s" % (type(e).__name__, str(e)[:300])
    rec = {"tag": tagx, "stage": tagx.split(":")[0], "action": "InvokeModel",
           "model": model_id, "profileArn": model_id, "ok": bool(ok and text),
           "code": code, "err": (msg or "")[:900], "http": (200 if ok else None),
           "chars": len(text), "text_sample": text[:200], "reqid": reqid,
           "ms": round(ms, 1), "call_n": n}
    rec.update(extra or {})
    emit(rec)
    return {"ok": bool(ok and text), "code": code, "msg": msg,
            "chars": len(text), "ms": ms, "reqid": reqid}

def pick_role_from_list(roles):
    """Pick best execution role; prefer bedrock.amazonaws.com trust + bedrock-ish names."""
    def trust_bedrock(role):
        doc = role.get("AssumeRolePolicyDocument") or {}
        for st in (doc.get("Statement") or []):
            pr = st.get("Principal") or {}
            svc = pr.get("Service")
            svcs = svc if isinstance(svc, list) else [svc]
            if any(isinstance(s, str) and "bedrock.amazonaws.com" in s for s in svcs):
                return True
        return False
    def score(role):
        name = (role.get("RoleName") or "").lower()
        s = 0
        if not trust_bedrock(role):
            s += 10
        if "bedrock" not in name:
            s += 3
        if "flow" not in name and "agent" not in name:
            s += 1
        return s
    if not roles:
        return None, {"n_roles": 0, "bedrock_trust": 0}
    ranked = sorted(roles, key=score)
    best = ranked[0]
    btrust = sum(1 for r in roles if trust_bedrock(r))
    return (best.get("Arn"), {"n_roles": len(roles), "bedrock_trust": btrust,
                              "picked": best.get("RoleName"),
                              "picked_trust_bedrock": trust_bedrock(best)})

def build_flow(agent, tagp, definition, name, role_arn, getflow_tries=3, getflow_sleeps=None):
    """Serial control plane: CreateFlow -> PrepareFlow -> GetFlow(Prepared) ->
    CreateFlowVersion(version=1) -> CreateFlowAlias(routingVersion=1). Stop on first failure."""
    out = {"steps": [], "flowId": None, "aliasId": None, "version": None,
           "stage": tagp, "ok": False}
    def step(name_, fn, **kw):
        ok, r, code, msg, reqid, ms, n = call("%s:%s" % (tagp, name_), fn, timeout=90, **kw)
        rec = {"tag": "%s:%s" % (tagp, name_), "stage": tagp, "step": name_,
               "ok": bool(ok), "code": code, "err": (msg or "")[:900],
               "http": (200 if ok else None), "reqid": reqid,
               "ms": round(ms, 1), "call_n": n}
        if ok and name_ == "CreateFlow":
            rec["flowId"] = r.get("id")
            rec["flowArn"] = r.get("arn")
            rec["status"] = r.get("status")
        if ok and name_ == "GetFlow":
            rec["status"] = r.get("status")
            rec["validations"] = r.get("validations")
        if ok and name_ == "CreateFlowVersion":
            rec["version"] = r.get("version")
        if ok and name_ == "CreateFlowAlias":
            rec["aliasId"] = r.get("id")
            rec["aliasArn"] = r.get("arn")
        emit(rec)
        out["steps"].append({"step": name_, "ok": bool(ok), "code": code,
                             "err": (msg or "")[:500], "http": rec["http"]})
        return ok, r, code, msg, reqid, ms
    ok, r, code, msg, reqid, ms = step(
        "CreateFlow", agent.create_flow, name=name,
        description="agentrt2-743959 flow-plane verdict probe",
        executionRoleArn=role_arn, definition=definition,
        clientToken="agentrt2-%d-%s" % (INTENT, uuid.uuid4().hex))
    if not ok:
        out["fail"] = {"step": "CreateFlow", "code": code, "err": msg}
        return out
    fid = r.get("id")
    out["flowId"] = fid
    ok, r, code, msg, reqid, ms = step("PrepareFlow", agent.prepare_flow, flowIdentifier=fid)
    if not ok:
        out["fail"] = {"step": "PrepareFlow", "code": code, "err": msg}
        return out
    st = None
    sleeps = getflow_sleeps or ([8, 6, 6, 8] if getflow_tries >= 4 else [8, 6, 6])
    for i in range(getflow_tries):
        time.sleep(sleeps[min(i, len(sleeps) - 1)])
        ok, r, code, msg, reqid, ms = step("GetFlow", agent.get_flow, flowIdentifier=fid)
        if not ok:
            out["fail"] = {"step": "GetFlow", "code": code, "err": msg}
            return out
        st = r.get("status")
        if st == "Prepared":
            break
    if st != "Prepared":
        out["fail"] = {"step": "GetFlow", "code": "NotPrepared",
                       "err": "status=%s validations=%s" % (st, r.get("validations"))}
        return out
    ok, r, code, msg, reqid, ms = step("CreateFlowVersion", agent.create_flow_version,
                                       flowIdentifier=fid)
    if not ok:
        out["fail"] = {"step": "CreateFlowVersion", "code": code, "err": msg}
        return out
    ver = r.get("version")
    out["version"] = ver
    ok, r, code, msg, reqid, ms = step(
        "CreateFlowAlias", agent.create_flow_alias, flowIdentifier=fid,
        name="agentrt2", routingConfiguration=[{"flowVersion": ver}],
        clientToken="agentrt2-al-%d-%s" % (INTENT, uuid.uuid4().hex))
    if not ok:
        out["fail"] = {"step": "CreateFlowAlias", "code": code, "err": msg}
        return out
    out["aliasId"] = r.get("id")
    out["aliasArn"] = r.get("arn")
    out["ok"] = True
    return out

def list_profiles(bedrock_control):
    prof = []
    token = None
    for i in range(2):
        kw = {"maxResults": 100}
        if token:
            kw["nextToken"] = token
        ok, r, code, msg, reqid, ms, n = call("LISTPROFILES", bedrock_control.list_inference_profiles,
                                              timeout=60, **kw)
        emit({"tag": "LISTPROFILES", "stage": "S1", "step": "ListInferenceProfiles",
              "ok": bool(ok), "code": code, "err": (msg or "")[:700],
              "http": (200 if ok else None), "reqid": reqid, "ms": round(ms, 1),
              "n": (len(r.get("inferenceProfileSummaries") or []) if ok else 0),
              "call_n": n})
        if not ok:
            return None
        prof.extend(r.get("inferenceProfileSummaries") or [])
        token = r.get("nextToken")
        if not token:
            break
    best = None
    for p in prof:
        pid = p.get("inferenceProfileId") or ""
        models = [m.get("modelArn") or "" for m in (p.get("models") or [])]
        if any("anthropic.claude-opus-5-5" in m for m in models) and pid.startswith("us."):
            best = p
            break
    if best is None:
        for p in prof:
            pid = p.get("inferenceProfileId") or ""
            models = [m.get("modelArn") or "" for m in (p.get("models") or [])]
            if any("anthropic.claude-opus-5-5" in m for m in models):
                best = p
                break
    emit({"tag": "PROFILE_PICK", "stage": "S1",
          "profileId": (best or {}).get("inferenceProfileId"),
          "profileArn": (best or {}).get("inferenceProfileArn"),
          "n_scanned": len(prof),
          "n_profiles": len(prof)})
    return best

def barrier_trial(a, fid, alias_id, im_model):
    """S4_BARRIER: NLANE InvokeFlow + NLANE InvokeModel released at the same instant."""
    barrier = threading.Barrier(2 * NLANE)
    results = []
    rlock = threading.Lock()
    def _add(rec):
        with rlock:
            results.append(rec)
    def flow_lane(i):
        lane = "flow%02d" % i
        try:
            agent = mkclient("bedrock-agent-runtime", a, read_timeout=180)
            barrier.wait(timeout=120)
            t_start = time.time()
            res = read_flow_stream("S4F:" + lane, agent, fid, alias_id, PROMPT,
                                   extra={"lane": lane, "side": "flow", "t_start": round(t_start, 3)})
            _add({"lane": lane, "side": "flow", "ok": res["ok"], "code": res["code"],
                  "chars": res["chars"], "ms": res["ms"], "reqid": res["reqid"],
                  "msg": (res.get("msg") or "")[:400], "t_start": t_start})
        except Exception as e:
            _add({"lane": lane, "side": "flow", "ok": False, "code": type(e).__name__,
                  "chars": 0, "ms": 0, "reqid": None, "msg": str(e)[:400],
                  "t_start": time.time()})
    def im_lane(i):
        lane = "im%02d" % i
        try:
            rt = mkclient("bedrock-runtime", a, read_timeout=180)
            barrier.wait(timeout=120)
            t_start = time.time()
            res = invoke_model_once("S4I:" + lane, rt, im_model,
                                    extra={"lane": lane, "side": "im", "t_start": round(t_start, 3)})
            _add({"lane": lane, "side": "im", "ok": res["ok"], "code": res["code"],
                  "chars": res["chars"], "ms": res["ms"], "reqid": res["reqid"],
                  "msg": (res.get("msg") or "")[:400], "t_start": t_start})
        except Exception as e:
            _add({"lane": lane, "side": "im", "ok": False, "code": type(e).__name__,
                  "chars": 0, "ms": 0, "reqid": None, "msg": str(e)[:400],
                  "t_start": time.time()})
    threads = []
    for i in range(NLANE):
        threads.append(threading.Thread(target=flow_lane, args=(i,), daemon=True))
    for i in range(NLANE):
        threads.append(threading.Thread(target=im_lane, args=(i,), daemon=True))
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=240)
    flow = [r for r in results if r["side"] == "flow"]
    im = [r for r in results if r["side"] == "im"]
    def is429(r):
        c = (r.get("code") or "")
        m = (r.get("msg") or "")
        return ("Throttl" in c or "TooManyRequests" in c or "Throttl" in m or "429" in c)
    def rate429(rows):
        if not rows:
            return None
        return sum(1 for r in rows if is429(r)) / float(len(rows))
    def chars_sum(rows):
        return sum(r.get("chars") or 0 for r in rows)
    tstarts = [r["t_start"] for r in results if r.get("t_start")]
    spread_ms = round((max(tstarts) - min(tstarts)) * 1000.0, 1) if len(tstarts) > 1 else None
    fr = rate429(flow)
    ir = rate429(im)
    delta_pp = None
    if fr is not None and ir is not None:
        delta_pp = round(abs(fr - ir) * 100.0, 2)
    summary = {
        "tag": "S4_SUMMARY", "stage": "S4",
        "n_flow": len(flow), "n_im": len(im),
        "flow_ok": sum(1 for r in flow if r["ok"]), "im_ok": sum(1 for r in im if r["ok"]),
        "flow_429": sum(1 for r in flow if is429(r)),
        "im_429": sum(1 for r in im if is429(r)),
        "flow_429_rate": (round(fr, 4) if fr is not None else None),
        "im_429_rate": (round(ir, 4) if ir is not None else None),
        "delta_pp": delta_pp,
        "flow_chars": chars_sum(flow), "im_chars": chars_sum(im),
        "barrier_spread_ms": spread_ms,
        "flow_errs": [{"lane": r["lane"], "code": r["code"], "err": r["msg"]} for r in flow if not r["ok"]][:10],
        "im_errs": [{"lane": r["lane"], "code": r["code"], "err": r["msg"]} for r in im if not r["ok"]][:10],
    }
    emit(summary)
    return summary


def ensure_role(iam, acct):
    """S1: grant bedrock:InvokeModel+InvokeModelWithResponseStream to the flow exec role.
    GetRolePolicy (record orig) -> PutRolePolicy(agentrt2-invoke) -> GetRolePolicy readback.
    On AccessDenied/NoSuchEntity fall back to CreateRole agentrt2-<sha8> (trust bedrock) + PutRolePolicy."""
    res = ["arn:aws:bedrock:%s::foundation-model/%s" % (REGION, MODEL),
           "arn:aws:bedrock:*::foundation-model/%s" % MODEL,
           "arn:aws:bedrock:*:*:inference-profile/*"]
    doc = {"Version": "2012-10-17",
           "Statement": [{"Effect": "Allow",
                          "Action": ["bedrock:InvokeModel",
                                     "bedrock:InvokeModelWithResponseStream"],
                          "Resource": res}]}
    out = {"ok": False, "created": False, "policy": POLICY_NAME,
           "role_name": EXEC_ROLE,
           "role_arn": "arn:aws:iam::%s:role/%s" % (acct, EXEC_ROLE),
           "steps": []}
    ok, r, code, msg, reqid, ms, n = call(
        "S1:GetRolePolicy", iam.get_role_policy, timeout=45,
        RoleName=EXEC_ROLE, PolicyName=POLICY_NAME)
    emit({"tag": "IAM_GET_ORIG", "stage": "S1", "ok": bool(ok), "code": code,
          "err": (msg or "")[:500], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    out["steps"].append({"step": "get_orig", "ok": bool(ok), "code": code,
                         "err": (msg or "")[:300]})
    okp, rp, codep, msgp, reqidp, msp, np = call(
        "S1:PutRolePolicy", iam.put_role_policy, timeout=45,
        RoleName=EXEC_ROLE, PolicyName=POLICY_NAME,
        PolicyDocument=json.dumps(doc))
    emit({"tag": "IAM_PUT", "stage": "S1", "role": EXEC_ROLE, "ok": bool(okp),
          "code": codep, "err": (msgp or "")[:600], "reqid": reqidp,
          "ms": round(msp, 1), "call_n": np})
    out["steps"].append({"step": "put", "ok": bool(okp), "code": codep,
                         "err": (msgp or "")[:300]})
    if okp:
        out["ok"] = True
    else:
        rn = "agentrt2-%s" % uuid.uuid4().hex[:8]
        trust = {"Version": "2012-10-17",
                 "Statement": [{"Effect": "Allow",
                                "Principal": {"Service": "bedrock.amazonaws.com"},
                                "Action": "sts:AssumeRole"}]}
        okc, rc, codec, msgc, reqidc, msc, nc = call(
            "S1:CreateRole", iam.create_role, timeout=45,
            RoleName=rn, AssumeRolePolicyDocument=json.dumps(trust),
            Description="agentrt2-743959 flow exec (fallback)")
        emit({"tag": "IAM_CREATE_ROLE", "stage": "S1", "ok": bool(okc), "role": rn,
              "code": codec, "err": (msgc or "")[:600], "reqid": reqidc,
              "ms": round(msc, 1), "call_n": nc})
        out["steps"].append({"step": "create_role", "ok": bool(okc), "code": codec,
                             "err": (msgc or "")[:300]})
        if okc:
            out.update({"created": True, "role_name": rn,
                        "role_arn": "arn:aws:iam::%s:role/%s" % (acct, rn)})
            okp2, rp2, codep2, msgp2, reqidp2, msp2, np2 = call(
                "S1:PutRolePolicy2", iam.put_role_policy, timeout=45,
                RoleName=rn, PolicyName=POLICY_NAME, PolicyDocument=json.dumps(doc))
            emit({"tag": "IAM_PUT2", "stage": "S1", "role": rn, "ok": bool(okp2),
                  "code": codep2, "err": (msgp2 or "")[:600], "reqid": reqidp2,
                  "ms": round(msp2, 1), "call_n": np2})
            out["steps"].append({"step": "put2", "ok": bool(okp2), "code": codep2,
                                 "err": (msgp2 or "")[:300]})
            out["ok"] = bool(okp2)
    rn2 = out["role_name"]
    okg, rg, codeg, msgg, reqidg, msg, ng = call(
        "S1:GetRolePolicy2", iam.get_role_policy, timeout=45,
        RoleName=out["role_name"], PolicyName=POLICY_NAME)
    dlen = None
    try:
        dlen = len((rg or {}).get("PolicyDocument") or "")
    except Exception:
        pass
    emit({"tag": "IAM_GET_BACK", "stage": "S1", "role": rn2, "ok": bool(okg),
          "code": codeg, "err": (msgg or "")[:500], "doc_len": dlen,
          "reqid": reqidg, "ms": round(msg, 1), "call_n": ng})
    out["steps"].append({"step": "get_back", "ok": bool(okg), "code": codeg,
                         "err": (msgg or "")[:300], "doc_len": dlen})
    return out


def extract_inline(r):
    """Same shape as i740010 (fact#740067 hook-passed): r.get('completion') -> event['chunk']['bytes']."""
    text = ""
    chunks = []
    events = {}
    unknown = []
    members = sorted(list(r.keys())) if isinstance(r, dict) else []
    serr = None
    try:
        stream = r.get("completion") or []
        for ev in stream:
            if not isinstance(ev, dict):
                continue
            k = list(ev.keys())[0] if ev else "?"
            events[k] = events.get(k, 0) + 1
            if k == "chunk":
                data = ev.get("chunk") or {}
                b = data.get("bytes")
                if isinstance(b, (bytes, bytearray)):
                    piece = bytes(b).decode("utf-8", "replace")
                    text += piece
                    chunks.append(piece)
            else:
                if k not in unknown:
                    unknown.append(k)
    except Exception as e:
        serr = str(e)[:300]
    return text, chunks, events, unknown[:20], members, serr


def invoke_inline_once(tagx, ar, timeout=150):
    """InvokeInlineAgent retest: opus-5-5 inline agent config, event decode as i740010."""
    ok, r, code, msg, reqid, ms, n = call(
        tagx, ar.invoke_inline_agent, timeout=timeout,
        foundationModel=INLINE_MODEL, instruction=INLINE_INSTR, inputText=INLINE_INPUT,
        sessionId="agentrt2-" + uuid.uuid4().hex[:16],
        endSession=False, enableTrace=False)
    if not ok:
        emit({"tag": tagx, "stage": "S5", "action": "InvokeInlineAgent",
              "model": INLINE_MODEL, "ok": False, "code": code,
              "err": (msg or "")[:900], "gated": is_gated(code, msg),
              "reqid": reqid, "ms": round(ms, 1), "call_n": n})
        return {"ok": False, "chars": 0, "code": code, "msg": msg,
                "reqid": reqid, "ms": ms}
    text, chunks, events, unknown, members, serr = extract_inline(r)
    emit({"tag": tagx, "stage": "S5", "action": "InvokeInlineAgent",
          "model": INLINE_MODEL, "ok": True, "http": 200, "chars": len(text),
          "chunks": len(chunks), "events": events, "resp_members": members,
          "stream_error": serr, "unknown_events": unknown,
          "text_head": text[:160].replace("\n", " "),
          "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    return {"ok": True, "chars": len(text), "code": code, "msg": msg,
            "events": events, "reqid": reqid, "ms": ms}


def inline_trial(ar, a):
    """S5: single InvokeInlineAgent first; on 200 true output fan out 4 lanes."""
    out = {"single": None, "lanes": [], "n_ok": 0, "chars": 0}
    one = invoke_inline_once("S5:single", ar)
    out["single"] = one
    if not one["ok"] or one["chars"] <= 0:
        emit({"tag": "S5_SUMMARY", "stage": "S5", "ok": False,
              "single_ok": bool(one["ok"]), "single_chars": one["chars"],
              "code": one["code"],
              "gated": is_gated(one.get("code"), one.get("msg")), "lanes": []})
        return out
    nlanes = min(4, max(0, remaining() - 3))
    if nlanes <= 0:
        out["n_ok"] = 1
        out["chars"] = one["chars"]
        emit({"tag": "S5_SUMMARY", "stage": "S5", "ok": True, "single_ok": True,
              "single_chars": one["chars"], "lanes": [], "fanout": 0,
              "n_ok": 1, "chars": one["chars"]})
        return out
    bar = threading.Barrier(nlanes)
    rows = []
    lock = threading.Lock()

    def lane(i):
        try:
            rt2 = mkclient("bedrock-agent-runtime", a, read_timeout=200)
            bar.wait(timeout=90)
            r = invoke_inline_once("S5:lane%02d" % i, rt2)
            row = {"lane": i, "ok": r["ok"], "chars": r["chars"],
                   "code": r["code"], "ms": round(r["ms"], 3)}
        except Exception as e:  # noqa: BLE001
            row = {"lane": i, "ok": False, "chars": 0,
                   "code": type(e).__name__, "err": str(e)[:300]}
        with lock:
            rows.append(row)

    ths = [threading.Thread(target=lane, args=(i,), daemon=True) for i in range(nlanes)]
    for t in ths:
        t.start()
        time.sleep(1.0)
    for t in ths:
        t.join(timeout=200)
    out["lanes"] = sorted(rows, key=lambda x: x.get("lane", 0))
    out["n_ok"] = 1 + sum(1 for r in rows if r.get("ok") and r.get("chars", 0) > 0)
    out["chars"] = one["chars"] + sum(r.get("chars", 0) for r in rows)
    emit({"tag": "S5_SUMMARY", "stage": "S5", "ok": out["n_ok"] > 0,
          "single_ok": True, "single_chars": one["chars"],
          "fanout": nlanes, "n_ok": out["n_ok"], "chars": out["chars"],
          "lanes": out["lanes"]})
    return out


def cleanup(ag, iam, chains, rf=None):
    for ch in chains or []:
        fid, aid = ch.get("flowId"), ch.get("aliasId")
        if aid and fid:
            ok, r, code, msg, reqid, ms, n = call(
                "S6:del_alias", ag.delete_flow_alias, timeout=60,
                flowIdentifier=fid, flowAliasIdentifier=aid)
            emit({"tag": "DELALIAS", "stage": "S6", "ok": bool(ok), "code": code,
                  "err": (msg or "")[:400], "reqid": reqid, "ms": round(ms, 1),
                  "call_n": n})
        if fid:
            ok, r, code, msg, reqid, ms, n = call(
                "S6:del_flow", ag.delete_flow, timeout=60, flowIdentifier=fid)
            emit({"tag": "DELFLOW", "stage": "S6", "ok": bool(ok), "code": code,
                  "err": (msg or "")[:400], "reqid": reqid, "ms": round(ms, 1),
                  "call_n": n})
    if rf:
        rn = rf.get("role_name")
        if rn and rf.get("ok"):
            ok, r, code, msg, reqid, ms, n = call(
                "S6:del_pol", iam.delete_role_policy, timeout=45,
                RoleName=rn, PolicyName=rf.get("policy") or POLICY_NAME)
            emit({"tag": "DELPOLICY", "stage": "S6", "role": rn, "ok": bool(ok),
                  "code": code, "err": (msg or "")[:400], "reqid": reqid,
                  "ms": round(ms, 1), "call_n": n})
        if rn and rf.get("created"):
            ok, r, code, msg, reqid, ms, n = call(
                "S6:del_role", iam.delete_role, timeout=45, RoleName=rn)
            emit({"tag": "DELROLE", "stage": "S6", "role": rn, "ok": bool(ok),
                  "code": code, "err": (msg or "")[:400], "reqid": reqid,
                  "ms": round(ms, 1), "call_n": n})
    return


def phase_preflight():
    print("PREFLIGHT %s intent=%d region=%s model=%s cap=%d nlane=%d nchain=%d nodemax=%d"
          % (now(), INTENT, REGION, MODEL, CAP, NLANE, NCHAIN, NODEMAX))
    if not T0:
        print("PREFLIGHT_FAIL missing SYNC_T0")
        return 1
    raw = os.environ.get("AGENTRT2_KEYS", "")
    if not raw:
        print("PREFLIGHT_FAIL missing AGENTRT2_KEYS")
        return 1
    try:
        payload = json.loads(raw)
        cands = payload.get("cands") or []
    except Exception as e:
        print("PREFLIGHT_FAIL AGENTRT2_KEYS parse: %s" % e)
        return 1
    if not cands:
        print("PREFLIGHT_FAIL empty cands")
        return 1
    for c in cands:
        if not c.get("ak") or not c.get("sk"):
            print("PREFLIGHT_FAIL cand missing ak/sk")
            return 1
    print("PREFLIGHT_OK n_cands=%d acct_sha12=%s pool_id=%s T0=%s"
          % (len(cands), cands[0].get("acct_sha12"), cands[0].get("pool_id"),
             datetime.fromtimestamp(T0, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")))
    return 0

def phase_wait():
    if not T0:
        print("WAIT_FAIL missing SYNC_T0")
        return 1
    rem = T0 - time.time()
    if rem > 0:
        s = min(rem, WAIT_SLEEP)
        print("WAIT %s rem=%.0fs sleep=%.0fs" % (now(), rem, s))
        time.sleep(s)
    else:
        print("WAIT_PAST %s rem=%.0fs" % (now(), rem))
    return 0

def phase_fire():
    global FIRE_DEADLINE
    guard = os.path.join(OUT, "fire_started.json")
    if os.path.exists(guard):
        try:
            prev = json.load(open(guard))
        except Exception:
            prev = {}
        if int(prev.get("calls") or 0) > 0 or prev.get("started_ts"):
            emit({"tag": "FIRE_ALREADY", "stage": "S0", "prev": prev})
            print("FIRE_ALREADY", prev)
            return 0
    os.makedirs(OUT, exist_ok=True)
    json.dump({"started_ts": now(), "t0": T0, "calls": 0}, open(guard, "w"))
    FIRE_DEADLINE = time.time() + FIRE_BUDGET
    emit({"tag": "FIRE_START", "stage": "S0", "t0": T0, "cap": CAP,
          "budget_s": FIRE_BUDGET, "region": REGION, "model": MODEL,
          "exec_role": EXEC_ROLE, "policy": POLICY_NAME,
          "inline_model": INLINE_MODEL, "expected_acct": EXPECTED_ACCT})
    rem = T0 - time.time()
    if rem > 240:
        emit({"tag": "FIRE_EARLY_EXIT", "stage": "S0", "rem_s": round(rem, 1)})
        print("FIRE_EARLY_EXIT rem=%.0fs" % rem)
        return 0
    if rem > 0:
        time.sleep(min(rem, 240))
    try:
        payload = json.loads(os.environ["AGENTRT2_KEYS"])
    except Exception as e:  # noqa: BLE001
        emit({"tag": "FIRE_FATAL", "stage": "S0", "err": "keys:%s" % str(e)[:300]})
        return 1
    cands = payload.get("cands") or []
    if not cands:
        emit({"tag": "FIRE_FATAL", "stage": "S0", "err": "no cands"})
        return 1
    a = cands[0]
    emit({"tag": "ROSTER", "stage": "S0", "n": len(cands),
          "acct": a.get("acct"), "acct_sha12": a.get("acct_sha12"),
          "pool_id": a.get("pool_id"), "group": a.get("group"),
          "ak_sha12": a.get("ak_sha12"), "sk_sha12": a.get("sk_sha12")})
    try:
        json.dump({"n": len(cands), "t0": T0, "ts": now(),
                   "cands": [{"acct": c.get("acct"), "acct_sha12": c.get("acct_sha12"),
                              "pool_id": c.get("pool_id"), "ak_sha12": c.get("ak_sha12"),
                              "sk_sha12": c.get("sk_sha12"), "group": c.get("group")}
                             for c in cands]},
                  open(os.path.join(OUT, "roster.json"), "w"))
    except Exception:
        pass
    sts = mkclient("sts", a, read_timeout=30)
    ok, r, code, msg, reqid, ms, n = call("STS", sts.get_caller_identity, timeout=40)
    if not ok:
        emit({"tag": "STS", "stage": "S0", "ok": False, "code": code,
              "err": (msg or "")[:600], "reqid": reqid, "ms": round(ms, 1),
              "call_n": n})
        return 0
    acct = r.get("Account")
    emit({"tag": "STS", "stage": "S0", "ok": True, "account": acct,
          "acct_sha12": a.get("acct_sha12"), "arn": r.get("Arn"),
          "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    if acct != EXPECTED_ACCT:
        emit({"tag": "ACCT_MISMATCH", "stage": "S0", "account": acct,
              "expected": EXPECTED_ACCT})
        return 0
    iam = mkclient("iam", a, read_timeout=45)
    bedrock_ctl = mkclient("bedrock", a, read_timeout=60)
    ag = mkclient("bedrock-agent", a, read_timeout=90)
    ar = mkclient("bedrock-agent-runtime", a, read_timeout=210)
    rf = ensure_role(iam, acct)
    emit({"tag": "S1_ROLE_FIX", "stage": "S1", "ok": rf.get("ok"),
          "role": rf.get("role_name"), "arn": rf.get("role_arn"),
          "created": rf.get("created"), "policy": rf.get("policy"),
          "steps": rf.get("steps")})
    try:
        prof = list_profiles(bedrock_ctl)
    except Exception as e:  # noqa: BLE001
        prof = None
        emit({"tag": "PROFILE_ERR", "stage": "S1", "err": str(e)[:400]})
    im_model = (prof or {}).get("inferenceProfileArn") or IM_FALLBACK
    emit({"tag": "IM_MODEL", "stage": "S1", "model": im_model,
          "profile_found": bool(prof)})
    if not rf.get("ok"):
        emit({"tag": "S1_STOP", "stage": "S1", "why": "role_fix_failed"})
        cleanup(ag, iam, [], rf)
        return 0
    chain = build_flow(ag, "S2", flow_def_main(), "agentrt2-743959-main",
                       rf.get("role_arn"))
    emit({"tag": "CHAIN", "stage": "S2", "ok": chain["ok"],
          "flowId": chain.get("flowId"), "aliasId": chain.get("aliasId"),
          "version": chain.get("version"), "fail": chain.get("fail"),
          "steps": chain["steps"]})
    if not chain["ok"]:
        cleanup(ag, iam, [chain], rf)
        return 0
    fid, alias_id = chain["flowId"], chain["aliasId"]
    s3 = read_flow_stream("S3:accept", ar, fid, alias_id, PROMPT)
    emit({"tag": "S4_SUMMARY", "stage": "S4", "ok": s3["ok"],
          "chars": s3["chars"], "event_keys": s3["events"],
          "n_events": len(s3["events"]), "ms": round(s3["ms"], 1),
          "code": s3["code"], "err": (s3.get("msg") or "")[:800]})
    gated3 = (not s3["ok"]) and is_gated(s3.get("code"), s3.get("msg"))
    if not s3["ok"]:
        emit({"tag": "S3_STOP", "stage": "S3", "gated": gated3,
              "chars": s3["chars"]})
    s4 = None
    if s3["ok"] and s3["chars"] > 0:
        if remaining() >= 2 * NLANE + 6 and time_left() > 210:
            s4 = barrier_trial(a, fid, alias_id, im_model)
        else:
            emit({"tag": "S4_SKIP", "stage": "S4", "why": "budget",
                  "remaining": remaining()})
    else:
        emit({"tag": "S4_SKIP", "stage": "S4", "why": "s3_not_output",
              "s3_ok": bool(s3["ok"]), "chars": s3["chars"], "gated": gated3})
    inline = inline_trial(ar, a) if time_left() > 75 else {"n_ok": 0, "chars": 0, "single": None, "lanes": []}
    cleanup(ag, iam, [chain], rf)
    emit({"tag": "FIRE_END", "stage": "S6", "calls": COUNT["n"],
          "remaining": remaining(), "s4": bool(s4),
          "inline_n_ok": inline.get("n_ok"), "inline_chars": inline.get("chars")})
    return 0


def phase_sum():
    try:
        with open(os.path.join(WORK, "state_calls.json")) as f:
            COUNT["n"] = int(json.load(f).get("n") or 0)
    except Exception:
        pass
    recs = []
    if os.path.exists(RES):
        with open(RES, errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    recs.append(json.loads(line))
                except Exception:
                    pass
    def last(tagx):
        rows = [r for r in recs if r.get("tag") == tagx]
        return rows[-1] if rows else None
    sts = last("STS")
    role = last("S1_ROLE_FIX")
    chain = last("CHAIN")
    s3 = last("S3_SUMMARY")
    s3stop = last("S3_STOP")
    s4 = last("S4_SUMMARY")
    s4skip = last("S4_SKIP")
    inline = last("S5_SUMMARY")
    flow_v = "PARTIAL"
    if not sts or not sts.get("ok"):
        flow_v = "BLOCKED"
    elif role and not role.get("ok"):
        flow_v = "PARTIAL"
    elif chain and not chain.get("ok"):
        codes = [str((x or {}).get("code")) + " " + str((x or {}).get("err"))
                 for x in (chain.get("steps") or []) if not (x or {}).get("ok")]
        flow_v = ("AGENTRT2_FLOW_STILL_GATED" if any(is_gated(None, c) for c in codes)
                  else "AGENTRT2_CHAIN_FAIL")
    elif s3 is not None and not s3.get("ok"):
        flow_v = ("AGENTRT2_FLOW_STILL_GATED"
                  if (s3stop or {}).get("gated") or is_gated(s3.get("code"), s3.get("err"))
                  else "PARTIAL")
    elif s3 is not None and s3.get("chars", 0) > 0:
        if s4:
            delta = s4.get("delta_pp")
            if (s4.get("flow_ok", 0) > 0 and s4.get("im_ok", 0) > 0
                    and delta is not None and delta <= 10):
                flow_v = "AGENTRT2_FLOW_INDEPENDENT"
            elif delta is not None and delta > 15:
                flow_v = "AGENTRT2_FLOW_SHARED"
        else:
            flow_v = "PARTIAL"
    inline_v = "PARTIAL"
    if inline:
        n_ok = int(inline.get("n_ok") or 0)
        if inline.get("ok") and n_ok > 0:
            inline_v = "AGENTRT2_INLINE_OK_%d" % n_ok
        elif inline.get("gated"):
            inline_v = "AGENTRT2_INLINE_STILL_GATED"
    final = {
        "intent": INTENT, "tag": TAG, "phase": "SUM", "ts": now(),
        "t0": T0, "region": REGION, "model": MODEL, "cap": CAP,
        "calls_used": get_count(),
        "acct_sha12": (sts or {}).get("acct_sha12"),
        "acct": (sts or {}).get("account"),
        "sts_ok": bool(sts and sts.get("ok")),
        "role_fix": {k: role.get(k) for k in ("ok", "role", "arn", "created", "policy")} if role else None,
        "chain_main": {k: chain.get(k) for k in ("ok", "flowId", "aliasId", "version", "fail")} if chain else None,
        "s3": {k: s3.get(k) for k in ("ok", "chars", "event_keys", "n_events", "ms", "code", "err")} if s3 else None,
        "s4": s4,
        "s4_skip": s4skip,
        "s5_inline": inline,
        "flow_verdict": flow_v,
        "inline_verdict": inline_v,
        "verdict_hint": "%s|%s" % (flow_v, inline_v),
        "n_calls": len([r for r in recs if r.get("call_n")]),
    }
    try:
        os.makedirs(OUT, exist_ok=True)
        with open(os.path.join(OUT, "summary.json"), "w") as f:
            json.dump(final, f, ensure_ascii=False, indent=1)
    except Exception:
        pass
    print(json.dumps({"flow_verdict": flow_v, "inline_verdict": inline_v,
                      "calls_used": get_count(),
                      "s3_chars": (s3 or {}).get("chars"),
                      "s4": ({k: s4.get(k) for k in ("flow_ok", "im_ok", "delta_pp", "barrier_spread_ms")} if s4 else None),
                      "inline_n_ok": (inline or {}).get("n_ok"),
                      "inline_chars": (inline or {}).get("chars")}, ensure_ascii=False)[:1800])
    return 0


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "").lower()
    os.makedirs(OUT, exist_ok=True)
    t = time.time()
    try:
        if phase == "preflight":
            rc = phase_preflight()
        elif phase == "wait":
            rc = phase_wait()
        elif phase == "fire":
            rc = phase_fire()
        elif phase == "sum":
            rc = phase_sum()
        else:
            print("unknown phase %r" % phase)
            rc = 2
    except Exception:
        tb = traceback.format_exc()
        try:
            emit({"tag": "PHASE_FATAL", "stage": phase.upper(),
                  "err": tb[-1800:]})
            os.makedirs(OUT, exist_ok=True)
            with open(os.path.join(OUT, "fire_fatal.json"), "w") as f:
                f.write(tb[-4000:])
        except Exception:
            pass
        print("PHASE_FATAL %s\n%s" % (phase, tb[-1500:]))
        rc = 1
    print("PHASE_END %s rc=%d elapsed=%.1fs calls=%d" % (phase, rc, time.time() - t, get_count()))
    return rc

if __name__ == "__main__":
    sys.exit(main())
