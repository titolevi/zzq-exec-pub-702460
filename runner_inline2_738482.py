#!/usr/bin/env python3
"""INLINE-PRIOR-2 (intent 738482) GH Actions runner - zero platform-side AWS.

Fixed shape vs INLINE-PRIOR-1: InvokeInlineAgent body now carries non-empty `inputText`
(the sole gap that produced 400 ValidationException "inputText must be non-empty").

Single account: 809575175701 (prior-usage; AGENT-8 flow fire 200 @20:20:01Z, INLINE-PRIOR-1
STS 200 @23:45:00Z).
S0 STS <=1; S1 InvokeInlineAgent opus-5-5 1 fire; S2 fable-5-2 1 fire only if S1 200 w/ text;
S3 control ALWAYS: bare InvokeModel opus-5-5 1 fire (max_tokens 32) = agent-runtime vs
InvokeModel contrast; if 400 needs-inference-profile -> ListInferenceProfiles <=1 + profile-form
InvokeModel 1 fire. S1 403 (maintenance/access_denied) => no S2. Hard AWS cap 10 (planned max 5).
No CreateAccessKey / CreateAgent / no persistent resources. Logs emit acct_sha12 only.
Phases: PREFLIGHT | WAIT | FIRE | SUM.
"""
import base64
import hashlib
import json
import os
import struct
import sys
import time
import uuid
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

HERE = os.path.dirname(os.path.abspath(__file__))
MODEL = "anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5-2"
REGION = "us-east-1"
INSTRUCTION = "You are a terse arithmetic assistant. Answer with just the number."
INPUT_TEXT = "Compute 17*23 and reply with just the number."
CFG = Config(retries={"max_attempts": 0, "mode": "standard"},
             read_timeout=170, connect_timeout=10)
AWS_FIRE_CAP = int(os.environ.get("AWS_FIRE_CAP", "10"))
OUT = os.environ.get("OUT_DIR", "out")
REFUSAL_KW = ("i can't", "i cannot", "unable to", "not able to", "sorry")


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def outdir():
    os.makedirs(OUT, exist_ok=True)
    return OUT


def budget_used():
    try:
        return int(open(os.path.join(outdir(), "budget_used.txt")).read().strip() or 0)
    except Exception:
        return 0


def budget_take():
    used = budget_used()
    if used >= AWS_FIRE_CAP:
        return False
    with open(os.path.join(outdir(), "budget_used.txt"), "w") as f:
        f.write(str(used + 1))
    return True


def append_rec(name, rec):
    with open(os.path.join(outdir(), name), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def read_recs(name):
    out = []
    try:
        for line in open(os.path.join(outdir(), name)):
            line = line.strip()
            if line:
                out.append(json.loads(line))
    except FileNotFoundError:
        pass
    return out


def emit(obj):
    print("RES " + json.dumps(obj, ensure_ascii=False), flush=True)


def load_payload():
    return json.loads(os.environ["INLINE2_KEYS"])


def load_cands():
    return load_payload()["cands"]


def parse_sync_t0():
    v = os.environ.get("SYNC_T0") or "0"
    try:
        return float(v)
    except ValueError:
        try:
            return datetime.strptime(v, "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=timezone.utc).timestamp()
        except ValueError:
            return 0.0


def new_client(region, ak, sk, service="bedrock-agent-runtime"):
    return boto3.client(service, region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=CFG)


def parse_ia_stream(resp):
    """Iterate InlineAgentResponseStream; return (text, n_chunks, stream_error)."""
    parts, n, serr = [], 0, None
    stream = resp.get("completion")
    if stream is None:
        return "", 0, {"code": "NO_STREAM", "message": str(resp)[:300]}
    for ev in stream:
        if not isinstance(ev, dict):
            continue
        if "chunk" in ev:
            b = (ev["chunk"] or {}).get("bytes") or b""
            if isinstance(b, str):
                b = b.encode()
            parts.append(b.decode("utf-8", "replace"))
            n += 1
        elif "trace" in ev or "returnControl" in ev:
            pass
        else:
            for k in ("accessDeniedException", "validationException", "throttlingException",
                      "serviceQuotaExceededException", "internalServerException",
                      "resourceNotFoundException", "conflictException",
                      "dependencyFailedException", "badGatewayException"):
                if k in ev:
                    serr = {"code": k, "message": json.dumps(ev[k], ensure_ascii=False)[:400]}
                    break
    return "".join(parts), n, serr


def _parse_eventstream_bytes(raw):
    """Minimal AWS event-stream frame parser -> list of (event_type, payload_json)."""
    out, off = [], 0
    while off + 12 <= len(raw):
        total = struct.unpack(">I", raw[off:off + 4])[0]
        hlen = struct.unpack(">I", raw[off + 4:off + 8])[0]
        if total < 16 or off + total > len(raw):
            break
        hdr, p = raw[off + 12:off + 12 + hlen], raw[off + 12 + hlen:off + total - 4]
        headers, ho = {}, 0
        while ho < len(hdr):
            nl = hdr[ho]
            ho += 1
            name = hdr[ho:ho + nl].decode("utf-8", "replace")
            ho += nl
            htype = hdr[ho]
            ho += 1
            if htype == 7:
                vl = struct.unpack(">H", hdr[ho:ho + 2])[0]
                ho += 2
                headers[name] = hdr[ho:ho + vl].decode("utf-8", "replace")
                ho += vl
            elif htype == 0:
                headers[name] = True
            elif htype == 1:
                headers[name] = False
            elif htype == 2:
                headers[name] = hdr[ho]
                ho += 1
            elif htype == 4:
                headers[name] = struct.unpack(">I", hdr[ho:ho + 4])[0]
                ho += 4
            elif htype == 8:
                headers[name] = struct.unpack(">q", hdr[ho:ho + 8])[0]
                ho += 8
            else:
                break
        et = headers.get(":event-type", "")
        if et == "chunk":
            try:
                out.append(("chunk", json.loads(p)))
            except Exception:
                out.append(("chunk_raw", {"b64": base64.b64encode(p).decode()}))
        else:
            try:
                out.append((et or headers.get(":exception-type", "?"),
                            json.loads(p) if p else {}))
            except Exception:
                out.append((et or "?", {}))
        off += total
    return out


def raw_invoke_inline_agent(acct, body):
    import urllib.request
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    url = ("https://bedrock-agent-runtime.%s.amazonaws.com/agents/invoke-inline-agent"
           % REGION)
    data = json.dumps(body).encode()
    req = AWSRequest(method="POST", url=url, data=data,
                     headers={"Content-Type": "application/json",
                              "Accept": "application/vnd.amazon.eventstream"})
    SigV4Auth(Credentials(acct["ak"], acct["sk"]), "bedrock-agent-runtime", REGION).add_auth(req)
    r = urllib.request.urlopen(req.prepare(), timeout=170)
    raw = r.read()
    ctype = r.headers.get("Content-Type", "")
    events = _parse_eventstream_bytes(raw) if "eventstream" in ctype else [("json", json.loads(raw))]
    parts, n, serr = [], 0, None
    for et, pl in events:
        if et == "chunk":
            try:
                parts.append(base64.b64decode(pl.get("bytes", "")).decode("utf-8", "replace"))
                n += 1
            except Exception:
                pass
        elif et not in ("trace", "returnControl"):
            serr = {"code": et, "message": json.dumps(pl, ensure_ascii=False)[:400]}
    return "".join(parts), n, serr, r.status


def classify_gate(rec):
    msg = (rec.get("error") or "").lower()
    if rec.get("http") == 403:
        if "maintenance mode" in msg:
            return "maintenance"
        if "quarantine" in msg:
            return "quarantine"
        return "access_denied"
    return None


# ---------- S1/S2: InvokeInlineAgent ----------

def ia_fire(acct, model, tag):
    if not budget_take():
        return {"tag": tag, "phase": "IA", "action": "InvokeInlineAgent",
                "acct_sha12": acct["ak_sha12"], "http": None, "chars": 0,
                "error_code": "BUDGET_EXHAUSTED",
                "error": "AWS_FIRE_CAP=%d reached" % AWS_FIRE_CAP, "at": now()}
    t0 = time.time()
    rec = {"tag": tag, "phase": "IA", "action": "InvokeInlineAgent",
           "acct_sha12": acct["ak_sha12"], "group": acct.get("group"), "region": REGION,
           "model": model, "instruction_len": len(INSTRUCTION),
           "input_text_len": len(INPUT_TEXT),
           "t_start": now(), "t_start_epoch": round(t0, 3), "http": None,
           "error_code": None, "error": None, "chars": 0, "chunks": 0,
           "answer_ok": False, "latency": None, "reqid": None, "preview": "",
           "session_id": None, "transport": "sdk"}
    # FIX vs INLINE-PRIOR-1: inputText is REQUIRED non-empty (400 without it).
    body = {"foundationModel": model, "instruction": INSTRUCTION,
            "inputText": INPUT_TEXT,
            "sessionId": str(uuid.uuid4()), "endSession": True, "enableTrace": False}
    rec["session_id"] = body["sessionId"]
    try:
        c = new_client(REGION, acct["ak"], acct["sk"])
        if hasattr(c, "invoke_inline_agent"):
            resp = c.invoke_inline_agent(**body)
            rec["http"] = 200
            rec["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId")
            txt, n, serr = parse_ia_stream(resp)
            rec["chunks"] = n
            if serr:
                rec["error_code"] = serr["code"]
                rec["error"] = serr["message"]
                if serr["code"] == "accessDeniedException":
                    rec["http"] = 403
            rec["chars"] = len(txt)
            low = txt[:400].lower()
            rec["answer_ok"] = rec["http"] == 200 and len(txt) > 0 and \
                not any(k in low for k in REFUSAL_KW)
            rec["preview"] = txt[:160].replace("\n", " ")
        else:
            txt, n, serr, st = raw_invoke_inline_agent(acct, body)
            rec["http"] = st
            rec["chunks"] = n
            rec["chars"] = len(txt)
            if serr:
                rec["error_code"] = serr["code"]
                rec["error"] = serr["message"]
                if serr["code"] == "accessDeniedException":
                    rec["http"] = 403
            low = txt[:400].lower()
            rec["answer_ok"] = rec["http"] == 200 and len(txt) > 0 and \
                not any(k in low for k in REFUSAL_KW)
            rec["preview"] = txt[:160].replace("\n", " ")
            rec["transport"] = "raw_sigv4"
    except ClientError as e:
        rec["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        err = e.response.get("Error", {})
        rec["error_code"] = err.get("Code")
        rec["error"] = (err.get("Message") or "")[:400]
        rec["reqid"] = e.response.get("ResponseMetadata", {}).get("RequestId")
    except Exception as e:  # noqa: BLE001
        rec["error"] = "%s: %s" % (type(e).__name__, str(e)[:300])
    rec["gate"] = classify_gate(rec)
    rec["t_end"] = now()
    rec["latency"] = round(time.time() - t0, 3)
    return rec


def sts_check(acct):
    if not budget_take():
        return {"tag": "STS", "acct_sha12": acct["ak_sha12"],
                "skipped": "BUDGET_EXHAUSTED", "at": now()}
    rec = {"tag": "STS", "acct_sha12": acct["ak_sha12"], "t_start": now()}
    t0 = time.time()
    try:
        c = new_client("us-east-1", acct["ak"], acct["sk"], service="sts")
        r = c.get_caller_identity()
        rec.update(http=200, arn_kind=(r.get("Arn") or "").split("/")[:2],
                   reqid=(r.get("ResponseMetadata") or {}).get("RequestId"))
    except ClientError as e:
        rec["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        rec["error_code"] = e.response.get("Error", {}).get("Code")
        rec["error"] = (e.response.get("Error", {}).get("Message") or "")[:300]
    except Exception as e:  # noqa: BLE001
        rec["error"] = "%s: %s" % (type(e).__name__, str(e)[:200])
    rec["latency"] = round(time.time() - t0, 3)
    return rec


# ---------- S3: bare InvokeModel control ----------

def im_body():
    return json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
                       "messages": [{"role": "user", "content": INPUT_TEXT}]})


def im_fire(acct, model_or_arn, tag):
    """Bare InvokeModel control fire."""
    if not budget_take():
        return {"tag": tag, "phase": "CTL", "action": "InvokeModel",
                "acct_sha12": acct["ak_sha12"], "http": None, "chars": 0,
                "error_code": "BUDGET_EXHAUSTED",
                "error": "AWS_FIRE_CAP=%d reached" % AWS_FIRE_CAP, "at": now()}
    t0 = time.time()
    rec = {"tag": tag, "phase": "CTL", "action": "InvokeModel",
           "acct_sha12": acct["ak_sha12"], "group": acct.get("group"), "region": REGION,
           "model": model_or_arn, "t_start": now(), "http": None, "error_code": None,
           "error": None, "chars": 0, "answer_ok": False, "latency": None,
           "reqid": None, "preview": ""}
    try:
        c = new_client(REGION, acct["ak"], acct["sk"], service="bedrock-runtime")
        resp = c.invoke_model(modelId=model_or_arn, body=im_body(),
                              accept="application/json", contentType="application/json")
        rec["http"] = 200
        rec["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId")
        b = resp.get("body")
        raw = b.read() if hasattr(b, "read") else b
        txt = ""
        try:
            j = json.loads(raw.decode("utf-8", "replace"))
            txt = "".join(x.get("text", "") for x in (j.get("content") or [])
                          if isinstance(x, dict))
        except Exception:
            txt = ""
        rec["chars"] = len(txt)
        low = txt[:400].lower()
        rec["answer_ok"] = len(txt) > 0 and not any(k in low for k in REFUSAL_KW)
        rec["preview"] = txt[:160].replace("\n", " ")
    except ClientError as e:
        rec["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        err = e.response.get("Error", {})
        rec["error_code"] = err.get("Code")
        rec["error"] = (err.get("Message") or "")[:400]
        rec["reqid"] = e.response.get("ResponseMetadata", {}).get("RequestId")
    except Exception as e:  # noqa: BLE001
        rec["error"] = "%s: %s" % (type(e).__name__, str(e)[:300])
    rec["gate"] = classify_gate(rec)
    rec["t_end"] = now()
    rec["latency"] = round(time.time() - t0, 3)
    return rec


def list_profiles(acct):
    rec = {"tag": "CTL_PROFILES", "action": "ListInferenceProfiles",
           "acct_sha12": acct["ak_sha12"], "at": now(),
           "http": None, "n": 0, "profiles": [], "pick": None}
    if not budget_take():
        rec["skipped"] = "BUDGET_EXHAUSTED"
        return rec
    t0 = time.time()
    try:
        c = new_client(REGION, acct["ak"], acct["sk"], service="bedrock")
        r = c.list_inference_profiles()
        rec["http"] = 200
        sums = r.get("inferenceProfileSummaries") or []
        rec["n"] = len(sums)
        rec["profiles"] = [{
            "id": s.get("inferenceProfileId"),
            "name": s.get("inferenceProfileName"),
            "type": s.get("type"),
            "models": [m.get("modelArn", "").split("/")[-1] for m in (s.get("models") or [])][:4],
        } for s in sums][:10]
        pick = None
        for s in sums:
            mods = [m.get("modelArn", "") for m in (s.get("models") or [])]
            if any("opus-5-5" in m for m in mods) and s.get("inferenceProfileId"):
                pick = s["inferenceProfileId"]
                break
        if not pick:
            for s in sums:
                if s.get("inferenceProfileId"):
                    pick = s["inferenceProfileId"]
                    break
        rec["pick"] = pick
    except ClientError as e:
        rec["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        rec["error_code"] = e.response.get("Error", {}).get("Code")
        rec["error"] = (e.response.get("Error", {}).get("Message") or "")[:300]
    except Exception as e:  # noqa: BLE001
        rec["error"] = "%s: %s" % (type(e).__name__, str(e)[:200])
    rec["latency"] = round(time.time() - t0, 3)
    return rec


# ---------- phases ----------

def phase_preflight():
    p = load_payload()
    cs = p.get("cands") or []
    if len(cs) != 1:
        raise SystemExit("PREFLIGHT_FAIL cands=%d" % len(cs))
    c = cs[0]
    if not (c["ak"].startswith("AKIA") and len(c["ak"]) == 20):
        raise SystemExit("PREFLIGHT_FAIL ak_len=%d" % len(c["ak"]))
    if len(c["sk"]) != 40:
        raise SystemExit("PREFLIGHT_FAIL sk_len=%d" % len(c["sk"]))
    if sha12(c["ak"]) != c["ak_sha12"]:
        raise SystemExit("PREFLIGHT_FAIL ak_sha12")
    if sha12(c["sk"]) != c["sk_sha12"]:
        raise SystemExit("PREFLIGHT_FAIL sk_sha12")
    plan = p.get("plan") or {}
    with open(os.path.join(outdir(), "plan.json"), "w") as f:
        json.dump(plan, f, indent=1)
    with open(os.path.join(outdir(), "roster.json"), "w") as f:
        json.dump([{"acct_sha12": c["ak_sha12"], "group": c.get("group")}], f, indent=1)
    with open(os.path.join(outdir(), "markers.json"), "a") as f:
        f.write(json.dumps({"ev": "preflight", "ts": now(), "n": len(cs),
                            "t0": parse_sync_t0()}) + "\n")
    print("PREFLIGHT ok n=%d a12=%s t0=%d" % (len(cs), c["ak_sha12"], parse_sync_t0()))


def phase_wait():
    t0 = parse_sync_t0()
    left = t0 - time.time()
    emit({"tag": "WAIT", "sync_t0": t0, "left": round(left, 1), "at": now()})
    if left <= 1:
        return
    end = min(time.time() + 540, t0)
    while time.time() < end:
        time.sleep(min(30, end - time.time()))
    emit({"tag": "WAIT_DONE", "left": round(t0 - time.time(), 1), "at": now()})


def phase_fire():
    cands = load_cands()
    deadline = time.time() + int(os.environ.get("FIRE_BUDGET", "300"))
    sts_done = {r.get("acct_sha12") for r in read_recs("fires_sts.jsonl")}
    s1_done = {r.get("acct_sha12") for r in read_recs("fires_s1.jsonl")
               if r.get("tag") == "S1_OPUS"}
    ctl_done = {r.get("acct_sha12") for r in read_recs("fires_ctl.jsonl")
                if r.get("tag") == "S3_CTL_INVOKEMODEL"}
    emit({"tag": "FIRE_START", "sync_t0": parse_sync_t0(),
          "left": round(parse_sync_t0() - time.time(), 1), "n": len(cands),
          "sts_done": len(sts_done), "s1_done": len(s1_done), "at": now()})
    for c in cands:
        a12 = c["ak_sha12"]
        if a12 not in sts_done:
            r = sts_check(c)
            append_rec("fires_sts.jsonl", r)
            emit(r)
            sts_done.add(a12)
            if r.get("http") != 200:
                emit({"tag": "FIRE_ABORT", "acct_sha12": a12,
                      "reason": "sts_not_200", "at": now()})
                return
            time.sleep(0.4)
        # ---- S1 InvokeInlineAgent (fixed: inputText present) ----
        if a12 not in s1_done:
            if time.time() > deadline:
                emit({"tag": "FIRE_BUDGET_STOP", "at": now()})
                return
            r1 = ia_fire(c, MODEL, "S1_OPUS")
            append_rec("fires_s1.jsonl", r1)
            emit(r1)
            s1_done.add(a12)
            if r1.get("http") == 200 and r1.get("chars", 0) > 0 and not r1.get("error_code"):
                if time.time() < deadline:
                    r2 = ia_fire(c, FABLE, "S2_FABLE")
                    append_rec("fires_s2.jsonl", r2)
                    emit(r2)
            # S1 403 maintenance/access_denied => no S2; S3 control still runs below
        # ---- S3 control: bare InvokeModel (always, unless already done) ----
        if a12 not in ctl_done and time.time() < deadline:
            r3 = im_fire(c, MODEL, "S3_CTL_INVOKEMODEL")
            append_rec("fires_ctl.jsonl", r3)
            emit(r3)
            ctl_done.add(a12)
            if r3.get("http") == 400 and "inference profile" in (r3.get("error") or "").lower():
                if time.time() < deadline:
                    rp = list_profiles(c)
                    append_rec("fires_ctl.jsonl", rp)
                    emit(rp)
                    pick = rp.get("pick")
                    if pick and time.time() < deadline:
                        r4 = im_fire(c, pick, "S3B_PROFILE_INVOKEMODEL")
                        append_rec("fires_ctl.jsonl", r4)
                        emit(r4)
                    else:
                        emit({"tag": "PROFILE_SKIP", "acct_sha12": a12,
                              "reason": "no_real_profile_id", "at": now()})
    emit({"tag": "FIRE_DONE", "at": now()})


def phase_sum():
    sts = read_recs("fires_sts.jsonl")
    s1 = read_recs("fires_s1.jsonl")
    s2 = read_recs("fires_s2.jsonl")
    ctl = read_recs("fires_ctl.jsonl")
    verdict = "PARTIAL"
    ok = [r for r in s1 if r.get("http") == 200 and r.get("chars", 0) > 0
          and not r.get("error_code")]
    gated = [r for r in s1 if r.get("gate") == "maintenance"]
    denied = [r for r in s1 if r.get("http") == 403 and r.get("gate") != "maintenance"]
    validation = [r for r in s1 if r.get("http") == 400 and
                  "inputtext" in (r.get("error") or "").lower()]
    if ok:
        verdict = "INLINE_PRIOR2_OK"
    elif gated:
        verdict = "INLINE_PRIOR2_GATED"
    elif denied:
        verdict = "INLINE_PRIOR2_DENIED"
    elif validation:
        verdict = "INLINE_PRIOR2_VALIDATION"
    elif s1 and all(r.get("error") for r in s1):
        verdict = "BLOCKED" if all("Error" in (r.get("error") or "") or
                                   r.get("error_code") == "BUDGET_EXHAUSTED" for r in s1) else "PARTIAL"
    s3ctl = [r for r in ctl if r.get("tag") in ("S3_CTL_INVOKEMODEL", "S3B_PROFILE_INVOKEMODEL")]
    final = {
        "intent": 738482, "artifact": "inline2-all", "ts": now(),
        "budget_used": budget_used(), "cap": AWS_FIRE_CAP,
        "sts": [{k: r.get(k) for k in ("acct_sha12", "http", "error_code", "latency")} for r in sts],
        "s1": [{k: r.get(k) for k in ("tag", "action", "acct_sha12", "model", "http",
                                      "error_code", "error", "chars", "chunks", "answer_ok",
                                      "gate", "latency", "reqid", "preview", "session_id")}
               for r in s1],
        "s2": [{k: r.get(k) for k in ("tag", "action", "acct_sha12", "model", "http",
                                      "error_code", "error", "chars", "chunks", "answer_ok",
                                      "gate", "latency", "reqid", "preview", "session_id")}
               for r in s2],
        "s3_control": [{k: r.get(k) for k in ("tag", "action", "acct_sha12", "model", "http",
                                              "error_code", "error", "chars", "answer_ok",
                                              "gate", "latency", "reqid", "preview")}
                       for r in s3ctl],
        "ctl_other": [r for r in ctl if r not in s3ctl],
        "verdict_prelim": verdict,
        "contrast": {
            "agent_runtime_s1_http": (s1[0].get("http") if s1 else None),
            "invoke_model_s3_http": (s3ctl[0].get("http") if s3ctl else None),
        },
    }
    with open(os.path.join(outdir(), "FINAL.json"), "w") as f:
        json.dump(final, f, indent=1, ensure_ascii=False)
    print("SUM verdict_prelim=%s budget=%d/%d" % (verdict, budget_used(), AWS_FIRE_CAP))
    emit({"tag": "SUM", "verdict_prelim": verdict, "at": now()})


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if phase == "PREFLIGHT":
        phase_preflight()
    elif phase == "WAIT":
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    else:
        raise SystemExit("unknown phase %s" % phase)


if __name__ == "__main__":
    main()
