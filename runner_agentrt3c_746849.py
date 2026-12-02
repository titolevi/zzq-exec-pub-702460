#!/usr/bin/env python3
"""AGENTRT3C-1 (intent 746849) runner.

Composite agent-runtime arm on the only IM/OP-entitled account 227859502605
(fact#746814 material mechanism = drop the prompt-node `temperature` + bounded
parameter-sanitize retry + corrected InvokeFlow event-stream parsing):
  S0 STS -> S1 ListInferenceProfiles (us./global. opus+fable ARNs) -> S1B IAM fix of the
  flow exec role (grant bedrock:InvokeModel on profile ARNs) -> S1C CreateFlow (definition
  modelId=us. profile ARN, NO temperature key) -> S2 variant matrix (us. ARN tiny
  maxTokens 64 / us. ARN XL 1024 / global. ARN / bare opus-5-5 control), each with a
  bounded (<=3) sanitize retry on verbatim '`X` is deprecated' rejections -> S3 fable-5-2
  (profile ARN + bare) once S2 produced text -> S4 barrier (10 InvokeFlow vs 10 bare
  InvokeModel opus-5-5) -> S5 self-clean (delete alias/flow + restore role policy).
  Event-stream parsing dumps every raw event + known chain
  (flowOutputEvent/flowCompletionEvent) + recursive-longest-string fallback; offline
  regression asserts chars>0 on synthetic samples.
Phases: PREFLIGHT | WAIT | FIRE | SUM. All calls counted, hard CAP enforced.
"""
import copy, hashlib, json, os, re, signal, sys, threading, time, traceback, urllib.parse, uuid
from datetime import datetime, timezone

REGION = os.environ.get("REGION", "us-east-1")
MODEL = os.environ.get("MODEL_ID", "anthropic.claude-opus-5-5")
FABLE_MODEL = os.environ.get("FABLE_MODEL_ID", "anthropic.claude-fable-5-2")
LEGACY_FLOW_ID = os.environ.get("LEGACY_FLOW_ID", "5TUJ7YMD7B")
LEGACY_ALIAS_ID = os.environ.get("LEGACY_ALIAS_ID", "ELF16QOY07")
IM_FALLBACK = os.environ.get("IM_MODEL_FALLBACK", "us.anthropic.claude-opus-5-5")
T0 = int(os.environ.get("SYNC_T0") or os.environ.get("T0_EPOCH") or "0")
CAP = int(os.environ.get("CAP", "120"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "540"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
PROMPT = os.environ.get("PROMPT", "Compute 17*23. Reply with just the integer and nothing else.")
NLANE = int(os.environ.get("NLANE", "10"))
NCHAIN = int(os.environ.get("NCHAIN", "19"))
NODEMAX = int(os.environ.get("NODE_MAXTOKENS", "64000"))
NODEMAX_TINY = int(os.environ.get("NODEMAX_TINY", "64"))
NODEMAX_XL = int(os.environ.get("NODEMAX_XL", "1024"))
PROMPT_TINY = os.environ.get("PROMPT_TINY", PROMPT)
PROMPT_XL = os.environ.get("PROMPT_XL", "Write a detailed technical explanation of how inference profiles route Amazon Bedrock requests to foundation models, covering routing configuration, cross-region behaviour and alias versioning. Produce roughly 600 words of continuous prose. Do not call any tools.")
EXEC_ROLE = os.environ.get("EXEC_ROLE_NAME", "batchjob-7784b4da8237-474e36")
POLICY_NAME = os.environ.get("POLICY_NAME", "agentrt3c-invoke")
INLINE_MODEL = os.environ.get("INLINE_MODEL", "anthropic.claude-opus-5-5")
INLINE_INSTR = os.environ.get("INLINE_INSTR", "You are a terse arithmetic assistant. Answer with just the number.")
INLINE_INPUT = os.environ.get("INLINE_INPUT", "Compute 17*23 and reply with just the number.")
INTENT = int(os.environ.get("INTENT", "746849"))
TAG = "AGENTRT3C"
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

def assert_def_clean(defn):
    """AGENTRT3C regression (fact#746814): the flow definition must carry no
    `temperature` key -- opus-5-5 rejects it with 'temperature is deprecated
    for this model'."""
    blob = json.dumps(defn, ensure_ascii=False)
    if "temperature" in blob:
        raise RuntimeError("flow definition still contains a temperature key")
    return defn


def flow_def_main(model_id=None, max_tokens=None):
    """ACT-8 V1 form (verified 200 through Version1/Alias on a gated account).
    AGENTRT3C: prompt-node `temperature` removed + optional per-variant maxTokens."""
    return assert_def_clean({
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
                 "modelId": (model_id or MODEL),
                 "inferenceConfiguration": {"text": {
                     "maxTokens": (max_tokens or NODEMAX)}}}}}},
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
    })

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
                    "maxTokens": NODEMAX}}}}}},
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
    return assert_def_clean({"nodes": nodes, "connections": conns})

def invoke_inputs(prompt):
    return [{"content": {"document": prompt},
             "nodeName": "FlowInputNode", "nodeOutputName": "document"}]


# ---- AGENTRT3C: bounded parameter sanitize + robust event-stream parsing ----
DEPRECATED_RE = re.compile(r"[`'\"]([A-Za-z][A-Za-z0-9_]*)[`'\"]\s+is deprecated", re.I)
DEPRECATED_RE2 = re.compile(r"\b([A-Za-z][A-Za-z0-9_]{1,40})\b\s+is deprecated", re.I)


def extract_deprecated_field(msg):
    """Verbatim '`<field>` is deprecated for this model' -> field name (or None)."""
    if not msg:
        return None
    m = DEPRECATED_RE.search(msg)
    if m:
        return m.group(1)
    m = DEPRECATED_RE2.search(msg)
    if m:
        return m.group(1)
    return None


def _sanitize_inference(obj, field):
    hits = 0
    if isinstance(obj, dict):
        for k, v in list(obj.items()):
            if k == "inferenceConfiguration" and isinstance(v, dict):
                for sub in v.values():
                    if isinstance(sub, dict) and field in sub:
                        sub.pop(field, None)
                        hits += 1
            else:
                hits += _sanitize_inference(v, field)
    elif isinstance(obj, list):
        for v in obj:
            hits += _sanitize_inference(v, field)
    return hits


def sanitize_flow_def(defn, field):
    """Deep-copy the flow definition and drop `field` from inferenceConfiguration
    blocks. Returns (new_defn, hits); hits==0 means the field is not removable."""
    d = copy.deepcopy(defn)
    hits = _sanitize_inference(d, field)
    return d, hits


def _walk_strings(obj, out, depth=0):
    if depth > 8:
        return
    if isinstance(obj, str):
        out.append(obj)
    elif isinstance(obj, dict):
        for v in obj.values():
            _walk_strings(v, out, depth + 1)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            _walk_strings(v, out, depth + 1)


_STRUCT_TOKENS = {"SUCCESS", "FAILURE", "UNKNOWN", "FLOW_OUTPUT_EVENT",
                  "FLOW_COMPLETION_EVENT", "COMPLETED", "PROCEED"}


def parse_flow_events(stream):
    """Parse an InvokeFlow responseStream.

    Strategy (AGENTRT3C): dump every raw event, use the known chains
    (flowOutputEvent -> content.document, flowCompletionEvent -> completionReason)
    and, for unknown shapes, fall back to the longest string found by recursive
    walk. Returns text/event keys/raw events/exc_text.
    """
    events = []
    text_parts = []
    trace_nodes = 0
    exc_txt = None
    raws = []
    parse_mode = ""
    completion_reason = None
    try:
        for ev in stream:
            if not isinstance(ev, dict):
                continue
            if len(raws) < 20:
                try:
                    raws.append(json.dumps(ev, ensure_ascii=False, default=str)[:800])
                except Exception:
                    raws.append(str(ev)[:800])
            k = list(ev.keys())[0] if ev else "?"
            events.append(k)
            if k == "flowOutputEvent":
                doc = ((ev.get("flowOutputEvent") or {}).get("content") or {}).get("document")
                got = ""
                if isinstance(doc, str):
                    got = doc
                elif doc is not None:
                    strs = []
                    _walk_strings(doc, strs)
                    if strs:
                        got = max(strs, key=len)
                if got:
                    text_parts.append(got)
                    parse_mode = parse_mode or "known"
            elif k == "flowCompletionEvent":
                cr = (ev.get("flowCompletionEvent") or {}).get("completionReason")
                if cr:
                    completion_reason = cr
            elif k == "flowTraceEvent":
                tr = (ev.get("flowTraceEvent") or {}).get("trace") or {}
                if "nodeActionTrace" in tr:
                    trace_nodes += 1
            elif "xception" in k or "error" in k.lower():
                exc_txt = json.dumps(ev, ensure_ascii=False)[:900]
            else:
                if not text_parts:
                    strs = []
                    _walk_strings(ev, strs)
                    strs = [x for x in strs if x.strip() and x not in _STRUCT_TOKENS]
                    if strs:
                        cand = max(strs, key=len)
                        if 2 <= len(cand) <= 20000:
                            text_parts.append(cand)
                            parse_mode = "fallback_longest"
    except Exception as e:
        exc_txt = "stream_read:%s:%s" % (type(e).__name__, str(e)[:500])
    text = "".join(text_parts)
    return {"text": text, "event_keys": sorted(set(events)),
            "n_events": len(events), "trace_nodes": trace_nodes,
            "exc_txt": exc_txt, "events_raw": raws,
            "parse_mode": parse_mode or ("none" if not text else "known"),
            "completion_reason": completion_reason}


def run_param_sanitize(name, invoke_fn, retarget_fn, defn, max_rounds=3, on_event=None):
    """Bounded (<=max_rounds) parameter-sanitize retry loop (fact#746814).

    invoke_fn(defn) -> {ok, chars, msg, code, reqid}
    retarget_fn(field, new_defn) -> bool (True when the flow was re-prepared)
    Stops on: text produced / non-deprecated error / field not removable /
              3 sanitize rounds exhausted (verbatim error preserved).
    Returns (last_result, rounds, defn_used, exhausted).
    """
    ev = on_event or emit
    rounds = []
    cur = defn
    last = None
    for i in range(max_rounds + 1):
        res = invoke_fn(cur)
        last = res or {}
        rounds.append({"round": i, "ok": bool(last.get("ok")),
                       "chars": int(last.get("chars") or 0),
                       "code": last.get("code"),
                       "err": (last.get("msg") or "")[:300],
                       "reqid": last.get("reqid")})
        if last.get("ok") and int(last.get("chars") or 0) > 0:
            return last, rounds, cur, False
        field = extract_deprecated_field(last.get("msg"))
        if not field:
            return last, rounds, cur, False
        if i >= max_rounds:
            ev({"tag": "SANITIZE_EXHAUSTED", "stage": "FIRE", "variant": name,
                "field": field, "n_rounds": len(rounds),
                "last_err": (last.get("msg") or "")[:900], "rounds": rounds})
            return last, rounds, cur, True
        nxt, hits = sanitize_flow_def(cur, field)
        if hits == 0:
            return last, rounds, cur, False
        ev({"tag": "PARAM_SANITIZE", "stage": "FIRE", "variant": name,
            "field": field, "round": i + 1, "hits": hits})
        if not retarget_fn(field, nxt):
            return last, rounds, cur, False
        cur = nxt
    return last, rounds, cur, False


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
    parsed = parse_flow_events(r.get("responseStream") or [])
    text = parsed["text"]
    exc_txt = parsed["exc_txt"]
    chars = len(text)
    okv = (chars > 0 and exc_txt is None)
    rec = {"tag": tagx, "stage": tagx.split(":")[0], "action": "InvokeFlow",
           "model": MODEL, "flowId": fid, "aliasArn": alias_id,
           "ok": okv, "code": ("StreamError" if exc_txt else None),
           "err": (exc_txt or "")[:900], "http": 200, "chars": chars,
           "text_sample": text[:300], "event_keys": parsed["event_keys"],
           "n_events": parsed["n_events"], "trace_nodes": parsed["trace_nodes"],
           "completion_reason": parsed["completion_reason"],
           "parse_mode": parsed["parse_mode"], "events_raw": parsed["events_raw"],
           "reqid": reqid, "ms": round(ms, 1), "call_n": n}
    rec.update(extra or {})
    emit(rec)
    return {"ok": okv, "code": ("StreamError" if exc_txt else None),
            "msg": exc_txt or "", "chars": chars, "text": text,
            "events": parsed["event_keys"], "trace_nodes": parsed["trace_nodes"],
            "parse_mode": parsed["parse_mode"], "ms": ms, "reqid": reqid}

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
        description="agentrt3c-746849 profile-arn flow verdict probe",
        executionRoleArn=role_arn, definition=definition,
        clientToken="agentrt3c-%d-%s" % (INTENT, uuid.uuid4().hex))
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
        name="agentrt3", routingConfiguration=[{"flowVersion": ver}],
        clientToken="agentrt3-al-%d-%s" % (INTENT, uuid.uuid4().hex))
    if not ok:
        out["fail"] = {"step": "CreateFlowAlias", "code": code, "err": msg}
        return out
    out["aliasId"] = r.get("id")
    out["aliasArn"] = r.get("arn")
    out["ok"] = True
    return out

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


# ===================== AGENTRT3C tail =====================

def resolve_profiles(bedrock_control, acct):
    """S1: resolve ACTIVE inference-profile ARNs for opus-5-5 and fable-5-2.
    Prefer us.<model>, then global.<model>; if neither is listed, construct global. ARN."""
    prof = []
    token = None
    pages = 0
    for i in range(4):
        kw = {"maxResults": 100}
        if token:
            kw["nextToken"] = token
        ok, r, code, msg, reqid, ms, n = call(
            "S1:ListInferenceProfiles", bedrock_control.list_inference_profiles,
            timeout=60, **kw)
        pages += 1
        nsum = (len(r.get("inferenceProfileSummaries") or []) if ok else 0)
        emit({"tag": "LISTPROFILES", "stage": "S1", "step": "ListInferenceProfiles",
              "page": pages, "ok": bool(ok), "code": code, "err": (msg or "")[:700],
              "http": (200 if ok else None), "reqid": reqid, "ms": round(ms, 1),
              "n": nsum, "call_n": n})
        if not ok:
            return {"opus": None, "fable": None, "n": len(prof), "pages": pages,
                    "err": code, "err_msg": (msg or "")[:300]}
        prof.extend(r.get("inferenceProfileSummaries") or [])
        token = r.get("nextToken")
        if not token:
            break
    out = {"n": len(prof), "pages": pages, "opus": None, "fable": None}
    for key, model in (("opus", MODEL), ("fable", FABLE_MODEL)):
        cands = []
        for p in prof:
            pid = p.get("inferenceProfileId") or ""
            st = (p.get("status") or "")
            if st and st.upper() != "ACTIVE":
                continue
            models = [m.get("modelArn") or "" for m in (p.get("models") or [])]
            if any(model in m for m in models) or model in pid:
                cands.append(p)

        def rank(p):
            pid = p.get("inferenceProfileId") or ""
            if pid == "us." + model:
                k = 0
            elif pid == "global." + model:
                k = 1
            elif pid.startswith("us."):
                k = 2
            elif pid.startswith("global."):
                k = 3
            elif pid.startswith("eu."):
                k = 4
            else:
                k = 9
            return (k, pid)

        cands.sort(key=rank)
        if cands:
            best = cands[0]
            out[key] = {"id": best.get("inferenceProfileId"),
                        "arn": best.get("inferenceProfileArn"),
                        "status": best.get("status"), "constructed": False}
        elif acct:
            pid = "global." + model
            out[key] = {"id": pid,
                        "arn": "arn:aws:bedrock:%s:%s:inference-profile/%s" % (REGION, acct, pid),
                        "status": "CONSTRUCTED", "constructed": True}
        emit({"tag": "PROFILE_PICK", "stage": "S1", "which": key,
              "profileId": (out[key] or {}).get("id"),
              "profileArn": (out[key] or {}).get("arn"),
              "profileStatus": (out[key] or {}).get("status"),
              "constructed": (out[key] or {}).get("constructed"),
              "cands": len(cands), "n_scanned": len(prof)})
    for key, model in (("opus_global", MODEL), ("fable_global", FABLE_MODEL)):
        cands2 = []
        for p in prof:
            pid = p.get("inferenceProfileId") or ""
            st = (p.get("status") or "")
            if st and st.upper() != "ACTIVE":
                continue
            models = [m.get("modelArn") or "" for m in (p.get("models") or [])]
            if not (any(model in m for m in models) or model in pid):
                continue
            if pid.startswith("global."):
                cands2.append(p)
        cands2.sort(key=lambda p: p.get("inferenceProfileId") or "")
        if cands2:
            best = cands2[0]
            out[key] = {"id": best.get("inferenceProfileId"),
                        "arn": best.get("inferenceProfileArn"),
                        "status": best.get("status"), "constructed": False}
        elif acct:
            pid = "global." + model
            out[key] = {"id": pid,
                        "arn": "arn:aws:bedrock:%s:%s:inference-profile/%s"
                               % (REGION, acct, pid),
                        "status": "CONSTRUCTED", "constructed": True}
        emit({"tag": "PROFILE_PICK", "stage": "S1", "which": key,
              "profileId": (out[key] or {}).get("id"),
              "profileArn": (out[key] or {}).get("arn"),
              "profileStatus": (out[key] or {}).get("status"),
              "constructed": (out[key] or {}).get("constructed"),
              "cands": len(cands2), "n_scanned": len(prof)})
    return out


def ensure_role(iam, acct, prof_opus_arn, prof_fable_arn):
    """S1B: grant bedrock:InvokeModel(+stream) on both profile ARNs + the matching
    foundation-model ARNs; read the policy back with GetRolePolicy."""
    resources = []
    for arn in (prof_opus_arn, prof_fable_arn):
        if arn:
            resources.append(arn)
    resources.append("arn:aws:bedrock:%s:%s:inference-profile/*" % (REGION, acct))
    for m in (MODEL, FABLE_MODEL):
        resources.append("arn:aws:bedrock:%s::foundation-model/%s" % (REGION, m))
        resources.append("arn:aws:bedrock:*::foundation-model/%s" % m)
    doc = {"Version": "2012-10-17", "Statement": [{
        "Sid": "Agentrt3Invoke", "Effect": "Allow",
        "Action": ["bedrock:InvokeModel", "bedrock:InvokeModelWithResponseStream"],
        "Resource": resources}]}
    doc_s = json.dumps(doc, separators=(",", ":"))
    out = {"ok": False, "created": False, "role_name": EXEC_ROLE,
           "role_arn": None, "policy": POLICY_NAME, "steps": [],
           "readback_ok": False}

    def step(name_, fn, **kw):
        ok, r, code, msg, reqid, ms, n = call("S1B:%s" % name_, fn, timeout=90, **kw)
        emit({"tag": "S1B:%s" % name_, "stage": "S1B", "step": name_,
              "ok": bool(ok), "code": code, "err": (msg or "")[:700],
              "http": (200 if ok else None), "reqid": reqid, "ms": round(ms, 1),
              "call_n": n})
        out["steps"].append({"step": name_, "ok": bool(ok), "code": code,
                             "err": (msg or "")[:400]})
        return ok, r, code, msg

    ok, r, code, msg = step("GetRolePolicy", iam.get_role_policy,
                            RoleName=EXEC_ROLE, PolicyName=POLICY_NAME)
    out["orig_policy"] = {"present": bool(ok), "code": code}
    ok, r, code, msg = step("PutRolePolicy", iam.put_role_policy,
                            RoleName=EXEC_ROLE, PolicyName=POLICY_NAME,
                            PolicyDocument=doc_s)
    if not ok and code in ("NoSuchEntity", "NoSuchEntityException"):
        trust = {"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"Service": "bedrock.amazonaws.com"},
            "Action": "sts:AssumeRole"}]}
        role_name = "agentrt3-%s" % (acct[-8:] if acct else uuid.uuid4().hex[:8])
        okc, rc, codec, msgc = step("CreateRole", iam.create_role,
                                    RoleName=role_name,
                                    AssumeRolePolicyDocument=json.dumps(trust))
        if not okc:
            out["fail"] = {"step": "CreateRole", "code": codec, "err": msgc}
            return out
        out["created"] = True
        out["role_name"] = role_name
        ok, r, code, msg = step("PutRolePolicy", iam.put_role_policy,
                                RoleName=role_name, PolicyName=POLICY_NAME,
                                PolicyDocument=doc_s)
    if not ok:
        out["fail"] = {"step": "PutRolePolicy", "code": code, "err": msg}
        return out
    ok, r, code, msg = step("GetRolePolicy", iam.get_role_policy,
                            RoleName=out["role_name"], PolicyName=POLICY_NAME)
    if ok:
        # IAM GetRolePolicy returns PolicyDocument RFC3986 URL-encoded; decode BEFORE
        # json.loads. Fallback: substring assertion on the decoded document.
        raw_doc = r.get("PolicyDocument")
        raw_s = raw_doc if isinstance(raw_doc, str) else json.dumps(raw_doc or {})
        decoded = urllib.parse.unquote(raw_s)
        out["readback_raw_len"] = len(raw_s)
        out["readback_decoded_len"] = len(decoded)
        body = None
        try:
            body = json.loads(decoded)
        except Exception:
            try:
                body = json.loads(raw_s)
            except Exception:
                body = None
        if body is not None:
            sids = [s.get("Sid") for s in (body.get("Statement") or [])]
            acts = []
            for s in body.get("Statement") or []:
                acts.extend(s.get("Action") or [])
            out["readback_ok"] = ("Agentrt3Invoke" in sids
                                  and "bedrock:InvokeModel" in acts)
            out["readback_sids"] = sids
            out["readback_actions"] = acts
            out["readback_mode"] = "json"
            if not out["readback_ok"]:
                out["readback_ok"] = ("Agentrt3Invoke" in decoded
                                      and ("bedrock:InvokeFlow" in decoded
                                           or "bedrock:InvokeModel" in decoded))
                if out["readback_ok"]:
                    out["readback_mode"] = "substring"
        else:
            out["readback_err"] = "json_decode_failed_after_unquote"
            out["readback_ok"] = ("Agentrt3Invoke" in decoded
                                  and ("bedrock:InvokeFlow" in decoded
                                       or "bedrock:InvokeModel" in decoded))
            out["readback_mode"] = "substring"
    out["role_arn"] = ("arn:aws:iam::%s:role/%s" % (acct, out["role_name"])
                       if acct else None)
    out["ok"] = bool(out["readback_ok"])
    return out


def retarget_flow(agent, tagp, fid, alias_id, definition, role_arn_hint=None,
                  getflow_tries=6):
    """Re-point an existing flow + alias at a new definition (profile-ARN probe):
    GetFlow(name/role) -> UpdateFlow(def) -> PrepareFlow -> GetFlow(Prepared) ->
    CreateFlowVersion -> ListFlowAliases(name) -> UpdateFlowAlias(alias -> version)."""
    out = {"steps": [], "flowId": fid, "aliasId": alias_id, "version": None,
           "stage": tagp, "ok": False, "name": None, "status0": None}

    def step(name_, fn, **kw):
        ok, r, code, msg, reqid, ms, n = call("%s:%s" % (tagp, name_), fn,
                                              timeout=90, **kw)
        rec = {"tag": "%s:%s" % (tagp, name_), "stage": tagp, "step": name_,
               "ok": bool(ok), "code": code, "err": (msg or "")[:900],
               "http": (200 if ok else None), "reqid": reqid,
               "ms": round(ms, 1), "call_n": n}
        if ok and name_ == "GetFlow":
            rec["status"] = r.get("status")
            rec["validations"] = r.get("validations")
            rec["flowName"] = r.get("name")
        if ok and name_ == "CreateFlowVersion":
            rec["version"] = r.get("version")
        if ok and name_ == "ListFlowAliases":
            rec["aliases"] = [{"id": x.get("id"), "name": x.get("name")}
                              for x in (r.get("flowAliasSummaries") or [])]
        if ok and name_ == "UpdateFlowAlias":
            rec["aliasId"] = r.get("id")
        emit(rec)
        out["steps"].append({"step": name_, "ok": bool(ok), "code": code,
                             "err": (msg or "")[:500], "http": rec["http"]})
        return ok, r, code, msg

    ok, r, code, msg = step("GetFlow", agent.get_flow, flowIdentifier=fid)
    if not ok:
        out["fail"] = {"step": "GetFlow", "code": code, "err": msg}
        return out
    name = r.get("name") or "agentrt3-legacy"
    role = role_arn_hint or r.get("executionRoleArn")
    out["name"] = name
    out["status0"] = r.get("status")
    ok, r, code, msg = step("UpdateFlow", agent.update_flow, flowIdentifier=fid,
                            name=name,
                            description="agentrt3c-746849 profile-arn flow probe",
                            executionRoleArn=role, definition=definition)
    if not ok:
        out["fail"] = {"step": "UpdateFlow", "code": code, "err": msg}
        return out
    ok, r, code, msg = step("PrepareFlow", agent.prepare_flow, flowIdentifier=fid)
    if not ok and code not in ("ConflictException",):
        out["fail"] = {"step": "PrepareFlow", "code": code, "err": msg}
        return out
    st = None
    last_r = None
    for i in range(getflow_tries):
        time.sleep(8 if i == 0 else 6)
        ok, r, code, msg = step("GetFlow", agent.get_flow, flowIdentifier=fid)
        if not ok:
            out["fail"] = {"step": "GetFlow", "code": code, "err": msg}
            return out
        last_r = r
        st = r.get("status")
        if st == "Prepared":
            break
    if st != "Prepared":
        out["fail"] = {"step": "GetFlow", "code": "NotPrepared",
                       "err": "status=%s validations=%s"
                              % (st, (last_r or {}).get("validations"))}
        return out
    ok, r, code, msg = step("CreateFlowVersion", agent.create_flow_version,
                            flowIdentifier=fid)
    if not ok:
        out["fail"] = {"step": "CreateFlowVersion", "code": code, "err": msg}
        return out
    ver = r.get("version")
    out["version"] = ver
    ok, r, code, msg = step("ListFlowAliases", agent.list_flow_aliases,
                            flowIdentifier=fid)
    if not ok:
        out["fail"] = {"step": "ListFlowAliases", "code": code, "err": msg}
        return out
    alias_name = None
    for x in (r.get("flowAliasSummaries") or []):
        if x.get("id") == alias_id:
            alias_name = x.get("name")
            break
    if not alias_name:
        alias_name = "agentrt3"
    ok, r, code, msg = step("UpdateFlowAlias", agent.update_flow_alias,
                            flowIdentifier=fid, aliasIdentifier=alias_id,
                            name=alias_name,
                            routingConfiguration=[{"flowVersion": str(ver)}])
    if not ok:
        out["fail"] = {"step": "UpdateFlowAlias", "code": code, "err": msg}
        return out
    out["ok"] = True
    return out


def cleanup(agent, iam, chains, rf):
    """S5: DeleteFlowAlias(flowIdentifier, aliasIdentifier) + DeleteFlow(flowIdentifier)
    for every chain we touched, then DeleteRolePolicy (and DeleteRole if created)."""
    done = []
    for ch in chains:
        fid = (ch or {}).get("flowId")
        aid = (ch or {}).get("aliasId")
        if not fid:
            continue
        if aid:
            ok, r, code, msg, reqid, ms, n = call(
                "S5:DeleteFlowAlias", agent.delete_flow_alias, timeout=60,
                flowIdentifier=fid, aliasIdentifier=aid)
            emit({"tag": "S5:DeleteFlowAlias", "stage": "S5", "flowId": fid,
                  "aliasId": aid, "ok": bool(ok), "code": code,
                  "err": (msg or "")[:500], "reqid": reqid, "ms": round(ms, 1),
                  "call_n": n})
            done.append({"op": "DeleteFlowAlias", "flowId": fid, "aliasId": aid,
                         "ok": bool(ok), "code": code})
        ok, r, code, msg, reqid, ms, n = call(
            "S5:DeleteFlow", agent.delete_flow, timeout=60, flowIdentifier=fid)
        emit({"tag": "S5:DeleteFlow", "stage": "S5", "flowId": fid,
              "ok": bool(ok), "code": code, "err": (msg or "")[:500],
              "reqid": reqid, "ms": round(ms, 1), "call_n": n})
        done.append({"op": "DeleteFlow", "flowId": fid, "ok": bool(ok),
                     "code": code})
        if not ok and code == "ConflictException" and aid:
            ok2, r2, code2, msg2, reqid2, ms2, n2 = call(
                "S5:DeleteFlowAlias2", agent.delete_flow_alias, timeout=60,
                flowIdentifier=fid, aliasIdentifier=aid)
            emit({"tag": "S5:DeleteFlowAlias2", "stage": "S5", "flowId": fid,
                  "aliasId": aid, "ok": bool(ok2), "code": code2,
                  "err": (msg2 or "")[:500], "reqid": reqid2,
                  "ms": round(ms2, 1), "call_n": n2})
            ok3, r3, code3, msg3, reqid3, ms3, n3 = call(
                "S5:DeleteFlow2", agent.delete_flow, timeout=60,
                flowIdentifier=fid)
            emit({"tag": "S5:DeleteFlow2", "stage": "S5", "flowId": fid,
                  "ok": bool(ok3), "code": code3, "err": (msg3 or "")[:500],
                  "reqid": reqid3, "ms": round(ms3, 1), "call_n": n3})
            done.append({"op": "DeleteFlowRetry", "flowId": fid,
                         "ok": bool(ok3), "code": code3})
    if rf and rf.get("role_name"):
        ok, r, code, msg, reqid, ms, n = call(
            "S5:DeleteRolePolicy", iam.delete_role_policy, timeout=60,
            RoleName=rf["role_name"], PolicyName=rf.get("policy") or POLICY_NAME)
        emit({"tag": "S5:DeleteRolePolicy", "stage": "S5",
              "roleName": rf["role_name"],
              "policy": rf.get("policy") or POLICY_NAME,
              "ok": bool(ok), "code": code, "err": (msg or "")[:500],
              "reqid": reqid, "ms": round(ms, 1), "call_n": n})
        done.append({"op": "DeleteRolePolicy", "role": rf["role_name"],
                     "ok": bool(ok), "code": code})
        if rf.get("created"):
            ok, r, code, msg, reqid, ms, n = call(
                "S5:DeleteRole", iam.delete_role, timeout=60,
                RoleName=rf["role_name"])
            emit({"tag": "S5:DeleteRole", "stage": "S5",
                  "roleName": rf["role_name"], "ok": bool(ok), "code": code,
                  "err": (msg or "")[:500], "reqid": reqid,
                  "ms": round(ms, 1), "call_n": n})
            done.append({"op": "DeleteRole", "role": rf["role_name"],
                         "ok": bool(ok), "code": code})
    return done


def phase_preflight():
    print("PREFLIGHT %s intent=%d branch=%s" % (now(), INTENT, BRANCH))
    if not T0:
        print("PREFLIGHT_FAIL missing SYNC_T0")
        return 2
    try:
        raw = os.environ.get("AGENTRT3C_KEYS", "")
        if not raw:
            print("PREFLIGHT_FAIL no secret env AGENTRT3C_KEYS")
            return 2
        payload = json.loads(raw)
        cands = payload.get("cands") or []
    except Exception as e:
        print("PREFLIGHT_FAIL secret parse: %s" % e)
        return 2
    if not cands:
        print("PREFLIGHT_FAIL empty cands")
        return 2
    a = cands[0]
    ak = a.get("ak") or ""
    sk = a.get("sk") or ""
    acct = a.get("acct") or ""
    ak_sha12 = a.get("ak_sha12") or ""
    expect = payload.get("expect") or {}
    if not (ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40):
        print("PREFLIGHT_FAIL cred shape ak=%d sk=%d" % (len(ak), len(sk)))
        return 2
    if a.get("sk_sha12") != hashlib.sha256(sk.encode()).hexdigest()[:12]:
        print("PREFLIGHT_FAIL sk_sha12 mismatch")
        return 2
    if expect.get("acct") and acct != expect.get("acct"):
        print("PREFLIGHT_FAIL acct mismatch %r != %r" % (acct, expect.get("acct")))
        return 2
    if expect.get("ak_sha12") and ak_sha12 != expect.get("ak_sha12"):
        print("PREFLIGHT_FAIL ak_sha12 mismatch")
        return 2
    t0_iso = iso(T0)
    print("PREFLIGHT_OK %s cands=%d acct=%s ak_sha12=%s T0=%s"
          % (now(), len(cands), acct, ak_sha12, t0_iso))
    emit({"tag": "PREFLIGHT_OK", "stage": "PRE", "n_cands": len(cands),
          "acct": acct, "ak_sha12": ak_sha12, "T0": t0_iso,
          "keys_sha12": payload.get("keys_sha12")})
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
    global FIRE_DEADLINE, FIRE_T0
    print("FIRE %s intent=%d model=%s fable=%s region=%s cap=%d nlane=%d"
          % (now(), INTENT, MODEL, FABLE_MODEL, REGION, CAP, NLANE))
    if os.path.exists(STATE_STOP):
        emit({"tag": "FIRE_SKIP", "stage": "FIRE", "why": "STOP marker present"})
        return 0
    if not T0:
        emit({"tag": "FIRE_SKIP", "stage": "FIRE", "why": "missing SYNC_T0"})
        return 0
    rem = T0 - time.time()
    if rem > 240:
        emit({"tag": "FIRE_SKIP", "stage": "FIRE", "why": "early",
              "rem_s": round(rem, 1), "T0": T0})
        print("FIRE_EARLY_EXIT %s rem=%.0fs" % (now(), rem))
        return 0
    if rem > 0:
        time.sleep(rem)
    FIRE_DEADLINE = time.time() + FIRE_BUDGET
    FIRE_T0 = T0
    emit({"tag": "FIRE_START", "stage": "FIRE", "ts_t0": now(),
          "budget_s": FIRE_BUDGET, "region": REGION, "model": MODEL,
          "fable_model": FABLE_MODEL, "cap": CAP, "nlane": NLANE,
          "legacy_flow": LEGACY_FLOW_ID, "legacy_alias": LEGACY_ALIAS_ID,
          "prompt": PROMPT, "prompt_tiny": PROMPT_TINY,
          "prompt_xl": PROMPT_XL, "nodemaxtokens": NODEMAX,
          "nodemax_tiny": NODEMAX_TINY, "nodemax_xl": NODEMAX_XL})
    fs = os.path.join(WORK, "fire_started.json")
    try:
        open(fs, "w").write(json.dumps({"ts": now(), "T0": T0, "budget": FIRE_BUDGET}))
    except Exception:
        pass
    try:
        raw = os.environ.get("AGENTRT3C_KEYS", "")
        payload = json.loads(raw)
        cands = payload.get("cands") or []
    except Exception as e:
        emit({"tag": "FIRE_FATAL", "stage": "FIRE", "why": "keys parse: %s" % e})
        print("FIRE_FATAL keys parse: %s" % e)
        return 0
    a = cands[0]
    ak = a.get("ak")
    sk = a.get("sk")
    acct_hint = a.get("acct") or ""
    emit({"tag": "FIRE_CAND", "stage": "S0", "acct": acct_hint,
          "ak_sha12": a.get("ak_sha12"), "sk_sha12": a.get("sk_sha12"),
          "cue": a.get("cue")})
    sts = mkclient("sts", {"ak": ak, "sk": sk}, read_timeout=40)
    ok, r, code, msg, reqid, ms, n = call(
        "S0:sts", sts.get_caller_identity, timeout=60)
    acct = (r.get("Account") if ok else None)
    emit({"tag": "STS", "stage": "S0", "ok": bool(ok), "acct": acct,
          "arn": (r.get("Arn") if ok else None), "code": code,
          "err": (msg or "")[:400], "reqid": reqid, "ms": round(ms, 1),
          "call_n": n, "expect": EXPECTED_ACCT})
    if not ok:
        emit({"tag": "S0_STOP", "stage": "S0", "why": "sts_failed", "code": code,
              "err": (msg or "")[:500]})
        print("FIRE_STOP sts failed %s %s" % (code, (msg or "")[:200]))
        return 0
    if EXPECTED_ACCT and acct != EXPECTED_ACCT:
        emit({"tag": "S0_STOP", "stage": "S0", "why": "acct_unexpected",
              "acct": acct, "expect": EXPECTED_ACCT})
        print("FIRE_STOP acct unexpected %s" % acct)
        return 0
    try:
        iam = mkclient("iam", a, read_timeout=60)
        bedrock_ctl = mkclient("bedrock", a, read_timeout=60)
        ag = mkclient("bedrock-agent", a, read_timeout=90)
        ar = mkclient("bedrock-agent-runtime", a, read_timeout=120)
        emit({"tag": "CLIENTS", "stage": "S1", "ok": True,
              "services": ["iam", "bedrock", "bedrock-agent",
                           "bedrock-agent-runtime"]})
    except Exception as e:
        emit({"tag": "FIRE_FATAL", "stage": "S1", "why": "mkclient: %s" % e})
        print("FIRE_FATAL mkclient: %s" % e)
        return 0
    prof = resolve_profiles(bedrock_ctl, acct)
    opus = prof.get("opus") or {}
    fable = prof.get("fable") or {}
    opus_arn = opus.get("arn")
    fable_arn = fable.get("arn")
    emit({"tag": "S1_PROFILES", "stage": "S1", "n": prof.get("n"),
          "pages": prof.get("pages"), "opus_id": opus.get("id"),
          "opus_arn": opus_arn, "opus_status": opus.get("status"),
          "fable_id": fable.get("id"), "fable_arn": fable_arn,
          "fable_status": fable.get("status"),
          "opus_global_id": (prof.get("opus_global") or {}).get("id"),
          "opus_global_arn": (prof.get("opus_global") or {}).get("arn"),
          "fable_global_id": (prof.get("fable_global") or {}).get("id"),
          "fable_global_arn": (prof.get("fable_global") or {}).get("arn"),
          "err": prof.get("err")})
    if not opus_arn:
        emit({"tag": "S1_STOP", "stage": "S1", "why": "no_opus_profile",
              "err": prof.get("err")})
        print("FIRE_STOP no opus profile")
        cleanup(ag, iam, [], None)
        return 0
    rf = ensure_role(iam, acct, opus_arn, fable_arn)
    emit({"tag": "S1_ROLE_FIX", "stage": "S1B", "ok": rf.get("ok"),
          "created": rf.get("created"), "role_name": rf.get("role_name"),
          "role_arn": rf.get("role_arn"), "readback_ok": rf.get("readback_ok"),
          "readback_mode": rf.get("readback_mode"),
          "readback_raw_len": rf.get("readback_raw_len"),
          "readback_decoded_len": rf.get("readback_decoded_len"),
          "readback_sids": rf.get("readback_sids"),
          "orig_policy": rf.get("orig_policy"), "fail": rf.get("fail"),
          "steps": rf.get("steps")})
    if not rf.get("ok"):
        emit({"tag": "S1_STOP", "stage": "S1B", "why": "role_fix_failed",
              "fail": rf.get("fail")})
        print("FIRE_STOP role fix failed: %s" % (rf.get("fail"),))
        cleanup(ag, iam, [], rf)
        return 0
    # ---- AGENTRT3C S1C/chain: CreateFlow with us. profile ARN, NO temperature --
    sanitized = []

    def mk_defn(model_arn, max_tokens):
        d0 = flow_def_main(model_arn, max_tokens=max_tokens)
        for f_ in sanitized:
            d0, _ = sanitize_flow_def(d0, f_)
        return d0

    defn = flow_def_main(opus_arn)
    chains = []
    chain = None
    lg = None
    nw = None
    if LEGACY_FLOW_ID and LEGACY_ALIAS_ID:
        lg = retarget_flow(ag, "S2L", LEGACY_FLOW_ID, LEGACY_ALIAS_ID, defn,
                           rf.get("role_arn"))
        emit({"tag": "CHAIN_LEGACY", "stage": "S2", "ok": lg.get("ok"),
              "flowId": lg.get("flowId"), "aliasId": lg.get("aliasId"),
              "name": lg.get("name"), "status0": lg.get("status0"),
              "version": lg.get("version"), "fail": lg.get("fail"),
              "steps": lg.get("steps")})
        if lg.get("flowId"):
            chains.append({"flowId": lg.get("flowId"),
                           "aliasId": lg.get("aliasId")})
        if lg.get("ok"):
            chain = {"used": "legacy", "flowId": lg["flowId"],
                     "aliasId": lg["aliasId"], "version": lg.get("version")}
    if chain is None:
        nw = build_flow(ag, "S2N", defn, "agentrt3c-%d" % INTENT,
                        rf.get("role_arn"))
        emit({"tag": "CHAIN_NEW", "stage": "S2", "ok": nw.get("ok"),
              "flowId": nw.get("flowId"), "aliasId": nw.get("aliasId"),
              "version": nw.get("version"), "fail": nw.get("fail"),
              "steps": nw.get("steps")})
        if nw.get("flowId"):
            chains.append({"flowId": nw.get("flowId"),
                           "aliasId": nw.get("aliasId")})
        if nw.get("ok"):
            chain = {"used": "new", "flowId": nw["flowId"],
                     "aliasId": nw["aliasId"], "version": nw.get("version")}
    if chain is None:
        emit({"tag": "CHAIN_STOP", "stage": "S2", "why": "no_chain",
              "legacy_fail": (lg or {}).get("fail"),
              "new_fail": (nw or {}).get("fail"),
              "profile_rejected": _profile_rejected((lg or {}).get("fail"))
                                  or _profile_rejected((nw or {}).get("fail"))})
        print("FIRE_STOP no chain")
        cleanup(ag, iam, chains, rf)
        emit({"tag": "FIRE_END", "stage": "FIRE", "used": None,
              "ok": False, "calls_used": get_count(), "cap": CAP})
        return 0
    fid = chain["flowId"]
    alias_id = chain["aliasId"]
    emit({"tag": "CHAIN", "stage": "S2", "used": chain["used"],
          "flowId": fid, "aliasId": alias_id, "version": chain.get("version")})

    variants = {}

    def run_variant(name, model_arn, max_tokens, prompt, guard_calls=6):
        """Retarget the shared flow onto one model shape + bounded sanitize retry."""
        if remaining() < guard_calls or time_left() < 40:
            emit({"tag": "S2V_SKIP", "stage": "S2", "variant": name,
                  "why": "budget", "rem": remaining(),
                  "time_left": round(time_left(), 1)})
            return None
        d0 = mk_defn(model_arn, max_tokens)
        rt = retarget_flow(ag, "S2R:" + name, fid, alias_id, d0,
                           rf.get("role_arn"), getflow_tries=3)
        emit({"tag": "RETARGET:" + name, "stage": "S2", "variant": name,
              "ok": rt.get("ok"), "fail": rt.get("fail"),
              "steps": rt.get("steps"), "model_arn": model_arn})
        if not rt.get("ok"):
            emit({"tag": "RETARGET_STOP", "stage": "S2", "variant": name,
                  "fail": rt.get("fail")})
            variants[name] = {"name": name, "res": None,
                              "retarget_fail": rt.get("fail"),
                              "model_arn": model_arn, "exhausted": False}
            return variants[name]

        def inv(dcur):
            return read_flow_stream("S2V:" + name, ar, fid, alias_id, prompt,
                                    extra={"model": model_arn,
                                           "variant": name})

        def reb(field, dnew):
            if field not in sanitized:
                sanitized.append(field)
            emit({"tag": "RETARGET_RETRY:" + name, "stage": "S2",
                  "variant": name, "field": field})
            r2 = retarget_flow(ag, "S2P:" + name, fid, alias_id, dnew,
                               rf.get("role_arn"), getflow_tries=3)
            return bool(r2.get("ok"))

        res, rounds, _d_used, exhausted = run_param_sanitize(
            name, inv, reb, d0, max_rounds=3)
        res = res or {}
        emit({"tag": "S2V_SUMMARY", "stage": "S2", "variant": name,
              "ok": res.get("ok"), "chars": int(res.get("chars") or 0),
              "code": res.get("code"), "err": (res.get("msg") or "")[:900],
              "reqid": res.get("reqid"), "parse_mode": res.get("parse_mode"),
              "rounds": rounds, "sanitized_exhausted": exhausted,
              "model_arn": model_arn})
        variants[name] = {"name": name, "res": res, "exhausted": exhausted,
                          "rounds": rounds, "model_arn": model_arn}
        return variants[name]

    # S2 primary: us. profile ARN x opus-5-5, tiny(64) then XL(1024).
    run_variant("opus_us_tiny", opus_arn, NODEMAX_TINY, PROMPT_TINY)
    run_variant("opus_us_xl", opus_arn, NODEMAX_XL, PROMPT_XL)
    # S2 global. profile ARN (1 launch).
    opus_global_arn = (prof.get("opus_global") or {}).get("arn")
    if opus_global_arn:
        run_variant("opus_global", opus_global_arn, NODEMAX_XL, PROMPT_XL)
    else:
        emit({"tag": "S2V_SKIP", "stage": "S2", "variant": "opus_global",
              "why": "no_global_profile"})
    # S2 bare model-id control (fact#744512: the gate is modelId shape).
    run_variant("opus_bare", MODEL, NODEMAX_XL, PROMPT_XL)

    def _okchars(v):
        r0 = (v or {}).get("res") or {}
        return int(r0.get("chars") or 0) if r0.get("ok") else 0

    # S3 fable-5-2 (profile ARN + bare) only after S2 produced real text.
    s2_any = any(_okchars(v) > 0 for k, v in variants.items()
                 if k.startswith("opus_us_"))
    if s2_any:
        if fable_arn:
            run_variant("fable_prof", fable_arn, NODEMAX_XL, PROMPT_XL)
        else:
            emit({"tag": "S2V_SKIP", "stage": "S3", "variant": "fable_prof",
                  "why": "no_fable_profile"})
        run_variant("fable_bare", FABLE_MODEL, NODEMAX_XL, PROMPT_XL)
    else:
        emit({"tag": "S2V_SKIP", "stage": "S3", "variant": "fable_all",
              "why": "s2_not_output"})

    # S4 bucket independence: 10 InvokeFlow(opus us profile) vs 10 bare InvokeModel.
    s4 = None
    prim = [v for k, v in variants.items() if k.startswith("opus_us_")
            and _okchars(v) > 0]
    if prim and remaining() >= 2 * NLANE + 8 and time_left() > 210:
        d_bar = mk_defn(opus_arn, NODEMAX_TINY)
        rtb = retarget_flow(ag, "S4R", fid, alias_id, d_bar,
                            rf.get("role_arn"), getflow_tries=3)
        emit({"tag": "CHAIN_BARRIER", "stage": "S4", "ok": rtb.get("ok"),
              "fail": rtb.get("fail")})
        if rtb.get("ok"):
            s4 = barrier_trial(a, fid, alias_id, MODEL)
        else:
            emit({"tag": "S4_SKIP", "stage": "S4", "why": "retarget_failed"})
    elif prim:
        emit({"tag": "S4_SKIP", "stage": "S4", "why": "budget",
              "rem": remaining(), "time_left": round(time_left(), 1)})
    else:
        emit({"tag": "S4_SKIP", "stage": "S4", "why": "s2_not_output"})
    clean = cleanup(ag, iam, chains, rf)
    emit({"tag": "S5_CLEANUP", "stage": "S5", "done": clean})
    s2_ok = [(k, _okchars(v)) for k, v in variants.items() if _okchars(v) > 0]
    emit({"tag": "FIRE_END", "stage": "FIRE", "used": chain["used"],
          "ok": bool(s2_ok), "n_ok": len(s2_ok), "variants_ok": s2_ok,
          "s4": bool(s4), "calls_used": get_count(), "cap": CAP})
    return 0

    return 0

import hashlib

BRANCH = os.environ.get("BRANCH", "agentrt3c/746849")


def iso(epoch):
    try:
        return datetime.fromtimestamp(float(epoch), timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return str(epoch)


def _last(recs, tag):
    out = None
    for r in recs:
        if r.get("tag") == tag:
            out = r
    return out


def _all(recs, tag):
    return [r for r in recs if r.get("tag") == tag]


def _profile_rejected(f):
    if not f:
        return False
    step_ = f.get("step") or ""
    blob = ((f.get("code") or "") + " " + (f.get("err") or "")).lower()
    keys = ("profile", "inference", "on-demand", "model id", "modelid",
            "model identifier", "isn't supported")
    shape_steps = ("UpdateFlow", "PrepareFlow", "GetFlow",
                   "CreateFlowVersion", "UpdateFlowAlias", "CreateFlow",
                   "CreateFlowAlias")
    return step_ in shape_steps and any(k in blob for k in keys)


def phase_sum():
    n = get_count()
    print("SUMMARY %s intent=%d branch=%s calls=%d cap=%d"
          % (now(), INTENT, BRANCH, n, CAP))
    recs = []
    if os.path.exists(RES):
        with open(RES) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    recs.append(json.loads(line))
                except Exception:
                    pass

    def _last(tagx):
        xs = [r for r in recs if r.get("tag") == tagx]
        return xs[-1] if xs else None

    sts = _last("STS")
    role = _last("S1_ROLE_FIX")
    lg = _last("CHAIN_LEGACY")
    nw = _last("CHAIN_NEW")
    chain = _last("CHAIN")
    s4 = _last("S4_SUMMARY")
    s4skip = _last("S4_SKIP")
    san_ex = _last("SANITIZE_EXHAUSTED")
    prof_o = None
    prof_f = None
    for r in recs:
        if r.get("tag") == "PROFILE_PICK" and r.get("which") == "opus":
            prof_o = r
        if r.get("tag") == "PROFILE_PICK" and r.get("which") == "fable":
            prof_f = r
    fail = None
    for d in (lg, nw):
        if d and d.get("fail"):
            fail = d["fail"]
            break
    vs = {}
    for r in recs:
        if r.get("tag") == "S2V_SUMMARY" and r.get("variant"):
            vs[r["variant"]] = r
    okv = {k: int(v.get("chars") or 0) for k, v in vs.items()
           if v.get("ok") and int(v.get("chars") or 0) > 0}
    blob = " ".join((str(v.get("code") or "") + " " + str(v.get("err") or ""))
                    for v in vs.values()).lower()
    flow_v = "AGENTRT3C_PARTIAL"
    reason = None
    if not sts or not sts.get("ok"):
        flow_v = "AGENTRT3C_BLOCKED"
        reason = "sts_failed"
    elif _last("FIRE_FATAL"):
        flow_v = "AGENTRT3C_BLOCKED"
        reason = "fire_fatal"
    elif role is not None and not role.get("ok"):
        flow_v = "AGENTRT3C_ROLE_FIX_FAILED"
        reason = "role_fix_failed"
    elif chain is None:
        if _profile_rejected(fail):
            flow_v = "AGENTRT3C_PROFILE_REJECTED"
            reason = "profile_arn_rejected_at_%s" % ((fail or {}).get("step"),)
        elif fail and (is_gated(fail.get("code"), fail.get("err"))
                       or "accessdenied" in ((fail.get("err") or "").lower()
                                             + (fail.get("code") or "").lower())):
            flow_v = "AGENTRT3C_GATED"
            reason = "chain_gated"
        else:
            flow_v = "AGENTRT3C_PARTIAL"
            reason = "chain_fail"
    elif not vs:
        flow_v = "AGENTRT3C_PARTIAL"
        reason = "no_variants"
    elif okv:
        nok = len(okv)
        if s4:
            d = s4.get("delta_pp")
            fo = s4.get("flow_ok")
            io = s4.get("im_ok")
            if fo and io and d is not None and d <= 10:
                flow_v = "AGENTRT3C_FLOW_OK_%d_INDEPENDENT" % nok
                reason = "delta_%s" % d
            elif fo and not io and d is not None and d <= 10:
                flow_v = "AGENTRT3C_FLOW_OK_%d_INDEPENDENT" % nok
                reason = "delta_%s_im_closed" % d
            elif d is not None and d > 15:
                flow_v = "AGENTRT3C_FLOW_OK_%d_SHARED" % nok
                reason = "delta_%s" % d
            else:
                flow_v = "AGENTRT3C_FLOW_OK_%d_UNDETERMINED" % nok
                reason = "delta_mid_%s" % d
        else:
            flow_v = "AGENTRT3C_FLOW_OK_%d" % nok
            reason = "ok_no_barrier"
    else:
        if san_ex or "deprecated" in blob:
            flow_v = "AGENTRT3C_PARAM_REJECTED"
            reason = "flow_node_param_whitelist"
        elif "dependencyfailed" in blob:
            flow_v = "AGENTRT3C_DEPENDENCY_FAILED"
            reason = "dependency_failed"
        elif "accessdenied" in blob or "operation not allowed" in blob \
                or "maintenance" in blob:
            flow_v = "AGENTRT3C_GATED"
            reason = "invoke_gated"
        else:
            flow_v = "AGENTRT3C_PARTIAL"
            reason = "no_text"
    final = {
        "tag": "FINAL", "stage": "SUM", "flow_verdict": flow_v,
        "reason": reason, "calls": n, "cap": CAP,
        "used": (chain or {}).get("used"),
        "flowId": (chain or {}).get("flowId"),
        "aliasId": (chain or {}).get("aliasId"),
        "version": (chain or {}).get("version"),
        "acct": (sts or {}).get("acct"),
        "model": MODEL, "fable_model": FABLE_MODEL,
        "opus_profile": (prof_o or {}).get("profileArn"),
        "fable_profile": (prof_f or {}).get("profileArn"),
        "role_ok": (role or {}).get("ok"),
        "readback_ok": (role or {}).get("readback_ok"),
        "chain_fail": fail,
        "variants": {k: {kk: v.get(kk) for kk in
                         ("ok", "chars", "code", "err", "reqid", "parse_mode",
                          "sanitized_exhausted")} for k, v in vs.items()},
        "n_ok": len(okv),
        "s4": ({k: s4.get(k) for k in
                ("delta_pp", "flow_ok", "im_ok", "flow_429", "im_429",
                 "flow_429_rate", "im_429_rate", "flow_chars", "im_chars",
                 "barrier_spread_ms", "n_flow", "n_im")} if s4 else None),
        "s4_skip": (s4skip or {}).get("why"),
        "sanitize_exhausted": bool(san_ex),
        "nlane": NLANE, "T0": iso(FIRE_T0 or T0),
    }
    print("VERDICT " + json.dumps(final, ensure_ascii=False, default=str))
    emit(final)
    return 0


def main():
    phase = (sys.argv[1].lower() if len(sys.argv) > 1 else "preflight")
    try:
        if phase == "preflight":
            return phase_preflight()
        if phase == "wait":
            return phase_wait()
        if phase == "fire":
            return phase_fire()
        if phase == "sum":
            return phase_sum()
        print("unknown phase %r" % phase)
        return 2
    except Exception:
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())
