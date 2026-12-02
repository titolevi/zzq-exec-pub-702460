#!/usr/bin/env python3
"""FLOW-ENTITLED-1 (intent 741641) runner.

Flow-plane verdict arm on the only IM/OP-entitled account 227859502605:
  S0 STS -> S1 flow control plane chain -> S2 InvokeFlow acceptance ->
  S3 barrier(10 InvokeFlow vs 10 InvokeModel) -> S4 condition 19-node chain.
Phases: PREFLIGHT | WAIT | FIRE | SUM. All calls counted, hard CAP enforced.
"""
import json, os, signal, sys, threading, time, traceback, uuid
from datetime import datetime, timezone

REGION = os.environ.get("REGION", "us-east-1")
MODEL = os.environ.get("MODEL_ID", "anthropic.claude-opus-5-5")
IM_FALLBACK = os.environ.get("IM_MODEL_FALLBACK", "us.anthropic.claude-opus-5-5")
T0 = int(os.environ.get("SYNC_T0") or os.environ.get("T0_EPOCH") or "0")
CAP = int(os.environ.get("CAP", "50"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "480"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
PROMPT = os.environ.get("PROMPT", "Compute 17*23. Reply with just the integer and nothing else.")
NLANE = int(os.environ.get("NLANE", "10"))
NCHAIN = int(os.environ.get("NCHAIN", "19"))
NODEMAX = int(os.environ.get("NODE_MAXTOKENS", "64000"))
INTENT = int(os.environ.get("INTENT", "741641"))
TAG = "FLOWENT"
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
        description="flowent-741641 flow-plane verdict probe",
        executionRoleArn=role_arn, definition=definition,
        clientToken="flowent-%d-%s" % (INTENT, uuid.uuid4().hex))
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
        name="flowent", routingConfiguration=[{"flowVersion": ver}],
        clientToken="flowent-al-%d-%s" % (INTENT, uuid.uuid4().hex))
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
    """S3_BARRIER: NLANE InvokeFlow + NLANE InvokeModel released at the same instant."""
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
            res = read_flow_stream("S3F:" + lane, agent, fid, alias_id, PROMPT,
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
            res = invoke_model_once("S3I:" + lane, rt, im_model,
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
        "tag": "S3_SUMMARY", "stage": "S3",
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

def cleanup(agent, chains):
    if remaining() < 4:
        emit({"tag": "CLEANUP_SKIP", "stage": "S9", "why": "budget", "remaining": remaining()})
        return
    for ch in chains:
        if not ch or not ch.get("flowId"):
            continue
        try:
            if ch.get("aliasId"):
                ok, r, code, msg, reqid, ms, n = call(
                    "DELALIAS", agent.delete_flow_alias, timeout=45,
                    flowIdentifier=ch["flowId"], aliasIdentifier=ch["aliasId"])
                emit({"tag": "DELALIAS", "stage": "S9", "flowId": ch["flowId"],
                      "aliasId": ch["aliasId"], "ok": bool(ok), "code": code,
                      "err": (msg or "")[:300], "call_n": n})
            ok, r, code, msg, reqid, ms, n = call(
                "DELFLOW", agent.delete_flow, timeout=45, flowIdentifier=ch["flowId"])
            emit({"tag": "DELFLOW", "stage": "S9", "flowId": ch["flowId"],
                  "ok": bool(ok), "code": code, "err": (msg or "")[:300], "call_n": n})
        except Exception as e:
            emit({"tag": "CLEANUP_ERR", "stage": "S9", "err": str(e)[:300]})

def phase_preflight():
    print("PREFLIGHT %s intent=%d region=%s model=%s cap=%d nlane=%d nchain=%d nodemax=%d"
          % (now(), INTENT, REGION, MODEL, CAP, NLANE, NCHAIN, NODEMAX))
    if not T0:
        print("PREFLIGHT_FAIL missing SYNC_T0")
        return 1
    raw = os.environ.get("FLOWENT_KEYS", "")
    if not raw:
        print("PREFLIGHT_FAIL missing FLOWENT_KEYS")
        return 1
    try:
        payload = json.loads(raw)
        cands = payload.get("cands") or []
    except Exception as e:
        print("PREFLIGHT_FAIL FLOWENT_KEYS parse: %s" % e)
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
          "expected_acct": EXPECTED_ACCT})
    rem = T0 - time.time()
    if rem > 240:
        emit({"tag": "FIRE_EARLY_EXIT", "stage": "S0", "rem_s": round(rem, 1)})
        print("FIRE_EARLY_EXIT rem=%.0fs" % rem)
        return 0
    if rem > 0:
        time.sleep(min(rem, 240))
    try:
        payload = json.loads(os.environ["FLOWENT_KEYS"])
    except Exception as e:
        emit({"tag": "FIRE_FATAL", "stage": "S0", "err": "keys:%s" % e})
        return 1
    cands = payload.get("cands") or []
    a = cands[0]
    emit({"tag": "ROSTER", "stage": "S0", "n": len(cands),
          "acct_sha12": a.get("acct_sha12"), "pool_id": a.get("pool_id"),
          "group": a.get("group")})
    try:
        json.dump({"n": len(cands), "cands": [{"acct": a.get("acct"),
                   "acct_sha12": a.get("acct_sha12"), "pool_id": a.get("pool_id"),
                   "ak_sha12": a.get("ak_sha12"), "sk_sha12": a.get("sk_sha12"),
                   "group": a.get("group")}], "t0": T0, "ts": now()},
                  open(os.path.join(OUT, "roster.json"), "w"))
    except Exception:
        pass
    sts = mkclient("sts", a, read_timeout=30)
    ok, r, code, msg, reqid, ms, n = call("STS", sts.get_caller_identity, timeout=40)
    if not ok:
        emit({"tag": "STS", "stage": "S0", "ok": False, "code": code,
              "err": (msg or "")[:600], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
        return 0
    acct = r.get("Account")
    emit({"tag": "STS", "stage": "S0", "ok": True, "account": acct,
          "acct_sha12": a.get("acct_sha12"), "arn": r.get("Arn"),
          "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    if acct != EXPECTED_ACCT:
        emit({"tag": "ACCT_MISMATCH", "stage": "S0", "account": acct,
              "expected": EXPECTED_ACCT})
        return 0
    iam = mkclient("iam", a, read_timeout=40)
    bedrock_ctl = mkclient("bedrock", a, read_timeout=60)
    ag = mkclient("bedrock-agent", a, read_timeout=90)
    ar = mkclient("bedrock-agent-runtime", a, read_timeout=180)
    try:
        prof = list_profiles(bedrock_ctl)
    except Exception as e:
        prof = None
        emit({"tag": "PROFILE_ERR", "stage": "S1", "err": str(e)[:400]})
    im_model = (prof or {}).get("inferenceProfileArn") or IM_FALLBACK
    emit({"tag": "IM_MODEL", "stage": "S1", "model": im_model,
          "profile_found": bool(prof)})
    role_name = a.get("role_name") or ""
    role_arn = None
    if role_name:
        role_arn = "arn:aws:iam::%s:role/%s" % (acct, role_name)
        emit({"tag": "ROLE", "stage": "S1", "source": "roster",
              "role": role_name, "arn": role_arn})
    else:
        ok, r, code, msg, reqid, ms, n = call("LISTROLES", iam.list_roles,
                                              timeout=60, MaxItems=100)
        if ok:
            role_arn, meta = pick_role_from_list(r.get("Roles") or [])
            emit({"tag": "ROLE", "stage": "S1", "source": "list_roles",
                  "arn": role_arn, "ok": bool(role_arn), "call_n": n, **meta})
        else:
            emit({"tag": "ROLE", "stage": "S1", "source": "list_roles", "ok": False,
                  "code": code, "err": (msg or "")[:500], "call_n": n})
    chain = build_flow(ag, "S1", flow_def_main(), "flowent-741641-main", role_arn)
    emit({"tag": "CHAIN", "stage": "S1", "ok": chain["ok"], "flowId": chain.get("flowId"),
          "aliasId": chain.get("aliasId"), "version": chain.get("version"),
          "fail": chain.get("fail"), "steps": chain["steps"]})
    if not chain["ok"]:
        return 0
    fid, alias_id = chain["flowId"], chain["aliasId"]
    s2 = read_flow_stream("S2:accept", ar, fid, alias_id, PROMPT)
    emit({"tag": "S2_SUMMARY", "stage": "S2", "ok": s2["ok"], "chars": s2["chars"],
          "event_keys": s2["events"], "n_events": len(s2["events"]),
          "ms": round(s2["ms"], 1), "code": s2["code"],
          "err": (s2.get("msg") or "")[:600]})
    if not s2["ok"]:
        emit({"tag": "S2_STOP", "stage": "S2",
              "gated": is_gated(s2.get("code"), s2.get("msg")),
              "chars": s2["chars"]})
        cleanup(ag, [chain])
        return 0
    if remaining() < 2 * NLANE + 2:
        emit({"tag": "S3_SKIP", "stage": "S3", "why": "budget",
              "remaining": remaining()})
        cleanup(ag, [chain])
        return 0
    s3 = barrier_trial(a, fid, alias_id, im_model)
    if not (s3["flow_ok"] == NLANE and s3["im_ok"] == NLANE):
        emit({"tag": "S4_SKIP", "stage": "S4", "why": "s3_not_both_full",
              "flow_ok": s3["flow_ok"], "im_ok": s3["im_ok"],
              "delta_pp": s3["delta_pp"]})
        cleanup(ag, [chain])
        return 0
    if remaining() < 6:
        emit({"tag": "S4_SKIP", "stage": "S4", "why": "budget",
              "remaining": remaining()})
        cleanup(ag, [chain])
        return 0
    if time_left() < 120:
        emit({"tag": "S4_SKIP", "stage": "S4", "why": "time",
              "left_s": round(time_left(), 1)})
        cleanup(ag, [chain])
        return 0
    chain2 = build_flow(ag, "S4", flow_def_ser(NCHAIN),
                        "flowent-741641-chain%d" % NCHAIN, role_arn,
                        getflow_tries=4, getflow_sleeps=[8, 8, 8, 8])
    emit({"tag": "CHAIN2", "stage": "S4", "ok": chain2["ok"],
          "flowId": chain2.get("flowId"), "aliasId": chain2.get("aliasId"),
          "version": chain2.get("version"), "fail": chain2.get("fail"),
          "steps": chain2["steps"]})
    if not chain2["ok"]:
        cleanup(ag, [chain])
        return 0
    s4 = read_flow_stream("S4:chain%d" % NCHAIN, ar, chain2["flowId"],
                          chain2["aliasId"], PROMPT, enable_trace=True, timeout=300)
    emit({"tag": "S4_SUMMARY", "stage": "S4", "ok": s4["ok"], "chars": s4["chars"],
          "ms": round(s4["ms"], 1), "event_keys": s4["events"],
          "trace_nodes": s4["trace_nodes"], "code": s4["code"],
          "err": (s4.get("msg") or "")[:600]})
    cleanup(ag, [chain, chain2])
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
    chain = last("CHAIN")
    chain2 = last("CHAIN2")
    s2 = last("S2_SUMMARY")
    s3 = last("S3_SUMMARY")
    s4 = last("S4_SUMMARY")
    s2stop = last("S2_STOP")
    s4skip = last("S4_SKIP")
    verdict = "PARTIAL"
    if not sts or not sts.get("ok"):
        verdict = "BLOCKED"
    elif chain and not chain.get("ok"):
        codes = [str((x or {}).get("code")) + " " + str((x or {}).get("err"))
                 for x in (chain.get("steps") or []) if not (x or {}).get("ok")]
        verdict = "FLOWENT_GATED" if any(is_gated(None, c) for c in codes) else "FLOWENT_CHAIN_FAIL"
    elif s2 is not None and not s2.get("ok"):
        verdict = ("FLOWENT_GATED"
                   if (s2stop or {}).get("gated") or is_gated(s2.get("code"), s2.get("err"))
                   else "FLOWENT_CHAIN_FAIL")
    elif s2 is not None and s2.get("chars", 0) > 0:
        if s3:
            delta = s3.get("delta_pp")
            if s3.get("flow_ok", 0) > 0 and s3.get("im_ok", 0) > 0 and delta is not None and delta <= 10:
                verdict = "FLOWENT_INDEPENDENT"
            elif delta is not None and delta > 15:
                verdict = "FLOWENT_SHARED"
            else:
                verdict = "PARTIAL"
        else:
            verdict = "PARTIAL"
    final = {
        "intent": INTENT, "tag": TAG, "phase": "SUM", "ts": now(),
        "t0": T0, "region": REGION, "model": MODEL, "cap": CAP,
        "calls_used": get_count(),
        "acct_sha12": (sts or {}).get("acct_sha12"),
        "acct": (sts or {}).get("account"),
        "sts_ok": bool(sts and sts.get("ok")),
        "chain_main": {k: chain.get(k) for k in ("ok", "flowId", "aliasId", "version", "fail")} if chain else None,
        "chain_s4": {k: chain2.get(k) for k in ("ok", "flowId", "aliasId", "version", "fail")} if chain2 else None,
        "s2": {k: s2.get(k) for k in ("ok", "chars", "event_keys", "n_events", "ms", "code", "err")} if s2 else None,
        "s3": s3,
        "s4": {k: s4.get(k) for k in ("ok", "chars", "ms", "trace_nodes", "event_keys", "code", "err")} if s4 else None,
        "s4_skip": s4skip,
        "verdict_hint": verdict,
        "n_calls": len([r for r in recs if r.get("call_n")]),
    }
    try:
        os.makedirs(OUT, exist_ok=True)
        with open(os.path.join(OUT, "summary.json"), "w") as f:
            json.dump(final, f, ensure_ascii=False, indent=1)
    except Exception:
        pass
    print(json.dumps({"verdict_hint": verdict, "calls_used": get_count(),
                      "s2_chars": (s2 or {}).get("chars"),
                      "s3": ({k: s3.get(k) for k in ("flow_ok", "im_ok", "delta_pp", "barrier_spread_ms")} if s3 else None),
                      "s4_chars": (s4 or {}).get("chars")}, ensure_ascii=False)[:1800])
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
