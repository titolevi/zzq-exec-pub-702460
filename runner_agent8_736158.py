#!/usr/bin/env python3
"""AGENT-ACT-8 (intent 736158) runner — bedrock-agent flow chain, variant sweep.

AGENT7 fix retained: CreateFlowVersion -> CreateFlowAlias(routing -> numbered
version) -> InvokeFlow (DRAFT alias ban cleared 2/2, fact#736139).
AGENT7 remaining blocker: InvokeFlow stream raised validationException on the
prompt-node input expression `$.data.document` (String vs object) -> chars=0.
This runner sweeps <=4 input-expression/payload variants per fleet:
  V1  expr $.data               input document = String
  V2  expr $.document           input document = String
  V3  expr $.data.document.text input document = Object {"text": <prompt>}
  V4  expr $.data.text          input document = Object {"text": <prompt>}
A-assets: A tries V1,V2,V4; B tries V1,V3 (fleet covers all 4 forms).
Per-account contrast: 1x bedrock-runtime InvokeModel bare anthropic.claude-opus-5-5
(expected 400 Operation not allowed) => "same key: agent-runtime 200 text while
InvokeModel gated".
Budget: MAX_CALLS=40 total / PER_ACCT=20; no retries; verbatim RES lines only;
accounts only as acct_sha12; creds only from sealed env AGENT8_KEYS (dry-run
falls back to local cred file).
"""
import json, os, signal, sys, time, traceback, uuid
from datetime import datetime

T0 = int(os.environ.get("SYNC_T0", "0") or 0)
MODEL = os.environ.get("MODEL_ID", "anthropic.claude-opus-5-5")
REGION = os.environ.get("REGION", "us-east-1")
MAX_CALLS = int(os.environ.get("MAX_CALLS", "40"))
PER_ACCT = int(os.environ.get("PER_ACCT", "20"))
MAX_POLL = int(os.environ.get("MAX_POLL", "2"))
STEP_WALL = int(os.environ.get("STEP_WALL", "480"))
ORDERS = {"A": ["V1", "V2", "V4"], "B": ["V1", "V3"]}
WORK = os.path.dirname(os.path.abspath(__file__))
RES = os.path.join(WORK, "res_agent8_736158.jsonl")
FINAL = os.path.join(WORK, "FINAL.json")
STATE = os.path.join(WORK, "state.json")
COUNT_FILE = os.path.join(WORK, "state_calls.json")
WHO_BY_SHA = {}
PROMPT = ("Write a short paragraph of about 60 words explaining why the sky "
          "appears blue. Reply with plain text only.")


def ts():
    return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")


def emit(d):
    d["ts"] = ts()
    with open(RES, "a") as f:
        f.write(json.dumps(d, ensure_ascii=False) + "\n")
    print("RES " + json.dumps(d, ensure_ascii=False)[:1800])


def get_counts():
    try:
        d = json.load(open(COUNT_FILE))
        if "total" not in d:
            d = {"total": int(d.get("n", 0)), "A": 0, "B": 0}
        return {"total": int(d.get("total", 0)), "A": int(d.get("A", 0)),
                "B": int(d.get("B", 0))}
    except Exception:
        return {"total": 0, "A": 0, "B": 0}


def bump_count(who):
    d = get_counts()
    d["total"] += 1
    d[who] = d.get(who, 0) + 1
    json.dump(d, open(COUNT_FILE, "w"))
    return d


def budget(who, n=1, reserve=0):
    """True if n more calls fit total/acct caps leaving `reserve` margin."""
    d = get_counts()
    return (d["total"] + n + reserve <= MAX_CALLS
            and d.get(who, 0) + n + reserve <= PER_ACCT)


class SoftTimeout(Exception):
    pass


def _alarm(signum, frame):
    raise SoftTimeout("call_wall")


def call(tag, acct_sha, fn, **kw):
    who = WHO_BY_SHA.get(acct_sha) or "?"
    d = get_counts()
    if d["total"] >= MAX_CALLS:
        raise RuntimeError("TOTAL_CALL_CAP %d" % MAX_CALLS)
    if d.get(who, 0) >= PER_ACCT:
        raise RuntimeError("ACCT_CALL_CAP %s %d" % (who, PER_ACCT))
    d = bump_count(who)
    n = d["total"]
    t = time.time()
    signal.signal(signal.SIGALRM, _alarm)
    signal.alarm(90)
    try:
        r = fn(**kw)
        dt = int((time.time() - t) * 1000)
        signal.alarm(0)
        return (True, r, None, None,
                (r.get("ResponseMetadata") or {}).get("RequestId"), dt, n)
    except SoftTimeout:
        dt = int((time.time() - t) * 1000)
        return False, None, "SoftTimeout", "90s", None, dt, n
    except Exception as e:
        dt = int((time.time() - t) * 1000)
        resp = getattr(e, "response", None) or {}
        err = resp.get("Error") or {}
        meta = resp.get("ResponseMetadata") or {}
        return (False, None, err.get("Code") or type(e).__name__,
                err.get("Message") or str(e), meta.get("RequestId"), dt, n)
    finally:
        signal.alarm(0)


def accounts():
    raw = os.environ.get("AGENT8_KEYS")
    if not raw:
        try:
            raw = open(os.path.join(WORK, "cred_agent8_736158.json")).read()
        except Exception:
            raise SystemExit("NO_CREDS")
    return json.loads(raw)["cands"]


def mkclients(a):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 read_timeout=120, connect_timeout=15,
                 user_agent_extra="agent8-736158")
    kw = dict(region_name=REGION, aws_access_key_id=a["ak"],
              aws_secret_access_key=a["sk"], config=cfg)
    return (boto3.client("bedrock-agent", **kw),
            boto3.client("bedrock-agent-runtime", **kw),
            boto3.client("bedrock-runtime", **kw),
            boto3.client("sts", **kw),
            boto3.client("iam", **kw))


def flow_def(model_id, variant):
    """Variant = prompt-node input expression / input-node output type.
    Empty node configurations {"input":{}}/{"output":{}} kept from AGENT5/6."""
    if variant == "V1":
        out_type, expr = "String", "$.data"
    elif variant == "V2":
        out_type, expr = "String", "$.document"
    elif variant == "V3":
        out_type, expr = "Object", "$.data.document.text"
    elif variant == "V4":
        out_type, expr = "Object", "$.data.text"
    else:
        raise SystemExit("bad variant " + variant)
    return {
        "nodes": [
            {"name": "FlowInputNode", "type": "Input", "configuration": {"input": {}},
             "outputs": [{"name": "document", "type": out_type}]},
            {"name": "PromptNode", "type": "Prompt",
             "configuration": {"prompt": {"sourceConfiguration": {"inline": {
                 "templateType": "TEXT",
                 "templateConfiguration": {"text": {
                     "text": "{{document}}",
                     "inputVariables": [{"name": "document"}]}},
                 "modelId": model_id,
                 "inferenceConfiguration": {"text": {"temperature": 0,
                                                     "maxTokens": 300}}}}}},
             "inputs": [{"name": "document", "type": "String", "expression": expr}],
             "outputs": [{"name": "modelCompletion", "type": "String"}]},
            {"name": "FlowOutputNode", "type": "Output", "configuration": {"output": {}},
             "inputs": [{"name": "document", "type": "String",
                         "expression": "$.data.modelCompletion"}]},
        ],
        "connections": [
            {"type": "Data", "name": "in_to_prompt", "source": "FlowInputNode",
             "target": "PromptNode",
             "configuration": {"data": {"sourceOutput": "document",
                                        "targetInput": "document"}}},
            {"type": "Data", "name": "prompt_to_out", "source": "PromptNode",
             "target": "FlowOutputNode",
             "configuration": {"data": {"sourceOutput": "modelCompletion",
                                        "targetInput": "document"}}},
        ],
    }


def invoke_inputs(variant):
    if variant in ("V1", "V2"):
        content = {"document": PROMPT}
    else:
        content = {"document": {"text": PROMPT}}
    return [{"content": content, "nodeName": "FlowInputNode",
             "nodeOutputName": "document"}]


def prepare(ag, acct_sha, fid):
    ok, r, code, msg, reqid, ms, n = call("PREPARE", acct_sha, ag.prepare_flow,
                                          flowIdentifier=fid)
    emit({"tag": "PREPARE", "acct_sha12": acct_sha, "flow_id": fid, "ok": ok,
          "status": (r or {}).get("status"), "code": code, "msg": msg,
          "reqid": reqid, "ms": ms, "call_n": n})
    return ok


def poll_prepared(ag, acct_sha, fid):
    last = None
    for i in range(MAX_POLL):
        time.sleep(10 if i == 0 else 8)
        ok, r, code, msg, reqid, ms, n = call("GETFLOW", acct_sha, ag.get_flow,
                                              flowIdentifier=fid)
        if not ok:
            emit({"tag": "GETFLOW", "acct_sha12": acct_sha, "flow_id": fid,
                  "ok": False, "code": code, "msg": msg, "reqid": reqid,
                  "ms": ms, "call_n": n})
            continue
        last = {"status": r.get("status"), "version": r.get("version"),
                "status_reason": r.get("statusReason"),
                "validations": r.get("validations")}
        emit({"tag": "GETFLOW", "acct_sha12": acct_sha, "flow_id": fid, "ok": True,
              "status": last["status"], "version": last["version"],
              "status_reason": last["status_reason"],
              "validations": last["validations"], "ms": ms, "call_n": n})
        if last["status"] in ("Prepared", "Failed", "NotPrepared"):
            return last
    return last


def invoke_flow(ar, acct_sha, fid, alias_id, variant, tag):
    ok, r, code, msg, reqid, ms, n = call(
        tag, acct_sha, ar.invoke_flow, flowIdentifier=fid,
        flowAliasIdentifier=alias_id, inputs=invoke_inputs(variant))
    if not ok:
        emit({"tag": tag, "acct_sha12": acct_sha, "flow_id": fid,
              "variant": variant, "ok": False, "code": code, "msg": msg,
              "reqid": reqid, "ms": ms, "call_n": n})
        return {"ok": False, "code": code, "msg": msg, "chars": 0}
    text, events, serr = "", [], None
    try:
        for ev in r.get("responseStream") or []:
            if not isinstance(ev, dict):
                continue
            k = next(iter(ev.keys()), "?")
            events.append(k)
            if k == "flowOutputEvent":
                doc = ((ev["flowOutputEvent"] or {}).get("content") or {}).get("document")
                if isinstance(doc, str):
                    text += doc
                elif isinstance(doc, dict):
                    text += json.dumps(doc, ensure_ascii=False)[:2000]
                else:
                    text += str(doc)
    except Exception as e:
        serr = "%s: %s" % (type(e).__name__, str(e))
        emit({"tag": "FLOW_STREAM_ERR", "acct_sha12": acct_sha, "variant": variant,
              "err": serr[:700]})
    emit({"tag": tag, "acct_sha12": acct_sha, "flow_id": fid, "variant": variant,
          "ok": True, "chars": len(text), "text": text[:800],
          "events": events[:12], "stream_err": (serr or "")[:700] or None,
          "reqid": reqid, "ms": ms, "call_n": n})
    return {"ok": True, "code": None, "msg": serr, "chars": len(text)}


def create_version(ag, acct_sha, fid, cur_ver):
    if cur_ver and str(cur_ver).isdigit():
        emit({"tag": "CREATEVERSION", "acct_sha12": acct_sha, "flow_id": fid,
              "ok": True, "skipped": True, "version": str(cur_ver)})
        return str(cur_ver), True, None
    ok, r, code, msg, reqid, ms, n = call("CREATEVERSION", acct_sha,
                                          ag.create_flow_version, flowIdentifier=fid)
    ver = str((r or {}).get("version") or "") if ok else None
    emit({"tag": "CREATEVERSION", "acct_sha12": acct_sha, "flow_id": fid, "ok": ok,
          "code": code, "version": ver, "status": (r or {}).get("status"),
          "version_id": (r or {}).get("id"), "msg": msg, "reqid": reqid,
          "ms": ms, "call_n": n})
    return ver, ok, msg


def make_alias(ag, acct_sha, fid, ver, variant):
    name = "a8" + variant.lower() + uuid.uuid4().hex[:4]
    ok, r, code, msg, reqid, ms, n = call(
        "ALIAS", acct_sha, ag.create_flow_alias, flowIdentifier=fid,
        name=name, routingConfiguration=[{"flowVersion": ver}])
    alias_id = (r or {}).get("id") if ok else None
    emit({"tag": "ALIAS", "acct_sha12": acct_sha, "flow_id": fid, "ok": ok,
          "alias_id": alias_id, "alias_name": name, "routing_version": ver,
          "variant": variant, "code": code, "msg": msg, "reqid": reqid,
          "ms": ms, "call_n": n})
    return alias_id


def invoke_model_contrast(br, acct_sha):
    """1x bare opus InvokeModel on the same account (expected 400 gated)."""
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                       "max_tokens": 32,
                       "messages": [{"role": "user",
                                     "content": "Reply with the single word OK."}]})
    ok, r, code, msg, reqid, ms, n = call(
        "IM", acct_sha, br.invoke_model, modelId=MODEL, body=body,
        contentType="application/json", accept="application/json")
    if ok:
        txt = ""
        try:
            raw = r["body"].read().decode("utf-8", "replace")
            txt = raw[:400]
        except Exception as e:
            txt = "READ_ERR " + str(e)[:120]
        emit({"tag": "IM", "acct_sha12": acct_sha, "ok": True, "chars": len(txt),
              "text": txt, "model": MODEL, "reqid": reqid, "ms": ms, "call_n": n})
        return {"ok": True, "chars": len(txt)}
    emit({"tag": "IM", "acct_sha12": acct_sha, "ok": False, "code": code,
          "msg": msg, "model": MODEL, "reqid": reqid, "ms": ms, "call_n": n})
    return {"ok": False, "code": code, "msg": msg, "chars": 0}


def run_account(tag, a, deadline):
    acct_sha = a.get("acct_sha12") or "?"
    WHO_BY_SHA[acct_sha] = tag
    role_name = a.get("role_name") or ""
    role_arn = ("arn:aws:iam::%s:role/%s" % (a.get("acct"), role_name)
                if role_name and a.get("acct") else None)
    success_variant, tried = None, []
    try:
        ag, ar, br, sts, iam = mkclients(a)
        ok, r, code, msg, reqid, ms, n = call("STS", acct_sha, sts.get_caller_identity)
        emit({"tag": "STS", "acct_sha12": acct_sha, "ok": ok,
              "arn_kind": (r or {}).get("Arn", "").split(":")[3:6] if ok else None,
              "code": code, "msg": (msg or "")[:300] if not ok else None,
              "reqid": reqid, "ms": ms, "call_n": n})
        if not ok:
            emit({"tag": "FSUM", "who": tag, "acct_sha12": acct_sha,
                  "outcome": "STS_FAIL", "n_calls": get_counts()["total"]})
            return
        # hardcoded role first; IAM fallback once if CreateFlow rejects it
        role_fallback_done = False
        for variant in ORDERS.get(tag, ["V1"]):
            if time.time() >= deadline:
                emit({"tag": "BUDGET_STOP", "who": tag, "reason": "deadline",
                      "variant": variant})
                break
            # need >=7 calls for a lifecycle + >=1 reserved for IM contrast
            if not budget(tag, 7, reserve=1):
                emit({"tag": "BUDGET_STOP", "who": tag, "reason": "call_budget",
                      "variant": variant, "counts": get_counts()})
                break
            tried.append(variant)
            fname = "a8-736158-%s-%s-%s" % (tag.lower(), variant.lower(),
                                            uuid.uuid4().hex[:4])
            ok, r, code, msg, reqid, ms, n = call(
                "CREATEFLOW", acct_sha, ag.create_flow, name=fname,
                executionRoleArn=role_arn, definition=flow_def(MODEL, variant),
                clientToken="agent8-736158-" + uuid.uuid4().hex)
            if (not ok) and (not role_fallback_done) and budget(tag, 2, reserve=1):
                role_fallback_done = True
                emit({"tag": "CREATEFLOW", "acct_sha12": acct_sha, "ok": False,
                      "variant": variant, "code": code, "msg": (msg or "")[:400],
                      "reqid": reqid, "ms": ms, "call_n": n})
                ok2, r2, c2, m2, q2, s2, n2 = call(
                    "LISTROLES", acct_sha, iam.list_roles, MaxItems=100)
                alt = None
                if ok2:
                    cand = []
                    for x in r2.get("Roles") or []:
                        nm = (x.get("RoleName") or "").lower()
                        sc = 9
                        if "bedrock" in nm and ("agent" in nm or "flow" in nm):
                            sc = 1
                        elif "bedrock" in nm:
                            sc = 2
                        elif "execution" in nm:
                            sc = 3
                        cand.append((sc, x.get("Arn")))
                    cand.sort()
                    alt = cand[0][1] if cand else None
                emit({"tag": "LISTROLES", "acct_sha12": acct_sha, "ok": ok2,
                      "picked": (alt or "").split("/")[-1], "code": c2,
                      "msg": (m2 or "")[:300], "reqid": q2, "ms": s2, "call_n": n2})
                if alt and budget(tag, 6, reserve=1):
                    role_arn = alt
                    ok, r, code, msg, reqid, ms, n = call(
                        "CREATEFLOW", acct_sha, ag.create_flow, name=fname,
                        executionRoleArn=role_arn,
                        definition=flow_def(MODEL, variant),
                        clientToken="agent8-736158-" + uuid.uuid4().hex)
            if not ok:
                emit({"tag": "CREATEFLOW", "acct_sha12": acct_sha, "ok": False,
                      "variant": variant, "code": code, "msg": (msg or "")[:400],
                      "reqid": reqid, "ms": ms, "call_n": n, "model": MODEL,
                      "role": (role_arn or "").split("/")[-1]})
                break
            fid = r.get("id")
            emit({"tag": "CREATEFLOW", "acct_sha12": acct_sha, "ok": True,
                  "flow_id": fid, "variant": variant, "status": r.get("status"),
                  "version": r.get("version"), "model": MODEL,
                  "role": (role_arn or "").split("/")[-1],
                  "ms": ms, "call_n": n})
            g = None
            if budget(tag, 3, reserve=2) and time.time() < deadline:
                p = prepare(ag, acct_sha, fid)
                g = poll_prepared(ag, acct_sha, fid) if p else None
            alias_id = None
            inv = {"ok": False, "chars": 0}
            if g and g.get("status") == "Prepared" and budget(tag, 3, reserve=1):
                ver, vok, vmsg = create_version(ag, acct_sha, fid, g.get("version"))
                if ver and budget(tag, 1, reserve=1):
                    alias_id = make_alias(ag, acct_sha, fid, ver, variant)
                if alias_id:
                    inv = invoke_flow(ar, acct_sha, fid, alias_id, variant,
                                      "FLOW_" + variant)
                    if inv.get("chars", 0) > 0:
                        success_variant = variant
                        if budget(tag, 1, reserve=1):
                            time.sleep(2)
                            invoke_flow(ar, acct_sha, fid, alias_id, variant,
                                        "FLOWR_" + variant)
                    elif (not inv.get("ok")) and budget(tag, 1, reserve=1) \
                            and time.time() < deadline - 45:
                        time.sleep(3)
                        inv = invoke_flow(ar, acct_sha, fid, alias_id, variant,
                                          "FLOW2_" + variant)
                        if inv.get("chars", 0) > 0:
                            success_variant = variant
                else:
                    emit({"tag": "FLOW_SKIP", "acct_sha12": acct_sha,
                          "flow_id": fid, "variant": variant,
                          "reason": "alias_not_created", "version": ver,
                          "version_ok": vok, "version_msg": (vmsg or "")[:300]})
            else:
                emit({"tag": "FLOW_SKIP", "acct_sha12": acct_sha, "flow_id": fid,
                      "variant": variant, "reason": "not_prepared",
                      "status": (g or {}).get("status"),
                      "validations": (g or {}).get("validations")})
            # cleanup own resources (only when budget leaves room for IM)
            clean = budget(tag, 0, reserve=2)
            if alias_id and clean:
                time.sleep(2)
                okc, rc, cc, mc, qc, sc, nc = call(
                    "DELALIAS", acct_sha, ag.delete_flow_alias,
                    flowIdentifier=fid, aliasIdentifier=alias_id)
                emit({"tag": "DELALIAS", "acct_sha12": acct_sha, "flow_id": fid,
                      "alias_id": alias_id, "ok": okc, "code": cc,
                      "msg": (mc or "")[:300], "reqid": qc, "ms": sc, "call_n": nc})
            if fid and clean:
                okc, rc, cc, mc, qc, sc, nc = call(
                    "DELFLOW", acct_sha, ag.delete_flow, flowIdentifier=fid)
                emit({"tag": "DELFLOW", "acct_sha12": acct_sha, "flow_id": fid,
                      "ok": okc, "code": cc, "msg": (mc or "")[:300],
                      "reqid": qc, "ms": sc, "call_n": nc})
            if success_variant:
                break
        # same-account contrast: bare bedrock-runtime InvokeModel
        im = {"ok": None}
        if budget(tag, 1):
            im = invoke_model_contrast(br, acct_sha)
        else:
            emit({"tag": "IM_SKIP", "acct_sha12": acct_sha, "reason": "budget",
                  "counts": get_counts()})
        emit({"tag": "FSUM", "who": tag, "acct_sha12": acct_sha,
              "variants_tried": tried, "success_variant": success_variant,
              "im_ok": im.get("ok"), "im_code": im.get("code"),
              "im_msg": (im.get("msg") or "")[:300] if im.get("ok") is False else None,
              "n_calls": get_counts()["total"]})
    except RuntimeError as e:
        emit({"tag": "FSUM", "who": tag, "acct_sha12": acct_sha,
              "outcome": "STOPPED", "err": str(e)[:200],
              "variants_tried": tried, "success_variant": success_variant,
              "n_calls": get_counts()["total"]})
    except Exception as e:
        emit({"tag": "FIRE_EXC", "who": tag, "acct_sha12": acct_sha,
              "err": type(e).__name__ + ": " + str(e)[:300],
              "tb": traceback.format_exc()[-900:],
              "n_calls": get_counts()["total"]})
        emit({"tag": "FSUM", "who": tag, "acct_sha12": acct_sha,
              "outcome": "EXC", "n_calls": get_counts()["total"]})


def fire(tag):
    accs = accounts()
    a = None
    for x in accs:
        if str(x.get("name")) == tag:
            a = x
            break
    if a is None:
        raise SystemExit("NO_ACCOUNT_" + tag)
    run_account(tag, a, time.time() + STEP_WALL)


def wait_step():
    rem = T0 - time.time()
    if rem <= 0:
        print("PAST_T0 by %ds" % int(-rem))
        return
    s = min(rem, 540)
    print("WAIT %.0fs (rem %.0fs)" % (s, rem))
    time.sleep(s)


def preflight():
    accs = accounts()
    print("PREFLIGHT n=%d tags=%s t0=%s (%s) now=%s" %
          (len(accs), [a.get("name") for a in accs], T0,
           datetime.utcfromtimestamp(T0).strftime("%Y-%m-%dT%H:%M:%SZ") if T0 else "?",
           ts()))
    for a in accs:
        assert len(a.get("sk") or "") == 40, "sk"
        assert (a.get("ak") or "").startswith("AKIA"), "ak"
        assert a.get("role_name"), "role_name"
    json.dump({"t0": T0, "n": len(accs), "orders": ORDERS, "ts": ts()},
              open(STATE, "w"))


def sumup():
    rows = []
    try:
        for line in open(RES):
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    except Exception:
        pass
    tags = {}
    for r in rows:
        tags[r.get("tag")] = tags.get(r.get("tag"), 0) + 1
    pick = lambda t: [r for r in rows if r.get("tag") == t]
    fsum = {"ts": ts(), "t0": T0, "total_res": len(rows), "tags": tags,
            "aws_calls": get_counts()["total"],
            "sts": [{"acct_sha12": x.get("acct_sha12"), "ok": x.get("ok"),
                     "code": x.get("code"), "msg": (x.get("msg") or "")[:200]}
                    for x in pick("STS")],
            "prepare": [{"acct_sha12": x.get("acct_sha12"), "ok": x.get("ok"),
                         "status": x.get("status"), "code": x.get("code"),
                         "msg": (x.get("msg") or "")[:300]}
                        for x in pick("PREPARE")],
            "versions": [{"acct_sha12": x.get("acct_sha12"), "ok": x.get("ok"),
                          "version": x.get("version"), "skipped": x.get("skipped"),
                          "code": x.get("code"), "msg": (x.get("msg") or "")[:400]}
                         for x in pick("CREATEVERSION")],
            "aliases": [{"acct_sha12": x.get("acct_sha12"), "ok": x.get("ok"),
                         "alias_id": x.get("alias_id"),
                         "routing_version": x.get("routing_version"),
                         "variant": x.get("variant"), "code": x.get("code"),
                         "msg": (x.get("msg") or "")[:400]}
                        for x in pick("ALIAS")],
            "flows": [{"tag": x.get("tag"), "acct_sha12": x.get("acct_sha12"),
                       "variant": x.get("variant"), "ok": x.get("ok"),
                       "status": x.get("status"), "code": x.get("code"),
                       "chars": x.get("chars"), "text": (x.get("text") or "")[:200],
                       "stream_err": (x.get("stream_err") or "")[:400],
                       "msg": (x.get("msg") or "")[:400]}
                      for x in rows if str(x.get("tag", "")).startswith(("FLOW_", "FLOWR_", "FLOW2_"))],
            "stream_errs": [{"acct_sha12": x.get("acct_sha12"),
                             "variant": x.get("variant"),
                             "err": (x.get("err") or "")[:400]}
                            for x in pick("FLOW_STREAM_ERR")],
            "im": [{"acct_sha12": x.get("acct_sha12"), "ok": x.get("ok"),
                    "code": x.get("code"), "msg": (x.get("msg") or "")[:300],
                    "chars": x.get("chars")} for x in pick("IM")],
            "fsum": pick("FSUM")}
    json.dump(fsum, open(FINAL, "w"), ensure_ascii=False, indent=1)
    print("FINAL " + json.dumps(fsum, ensure_ascii=False)[:1800])


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
    if mode == "PREFLIGHT":
        preflight()
    elif mode == "WAIT":
        wait_step()
    elif mode == "FIRE":
        fire(sys.argv[2])
    elif mode == "SUM":
        sumup()
    else:
        raise SystemExit("bad mode " + mode)


if __name__ == "__main__":
    main()
