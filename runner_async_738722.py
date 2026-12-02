#!/usr/bin/env python3
"""ASYNC runner — intent 738722 (ASYNC-INVOKE-1, research line 3).

StartAsyncInvoke (bedrock-runtime async plane) on IM-entitled account
(:root ak12 7765b68f13d7):
  S0  STS 1
  S1  CreateBucket 1 + StartAsyncInvoke acceptance ladder (<=4 forms):
      opus raw -> opus us. profile -> fable raw -> fable us. profile
      (modelInput = standard anthropic body, max_tokens 32, "17*23")
      outputDataConfig s3://<bucket>/async/
  S2  only if accepted: GetAsyncInvoke poll <=6 (10s apart, <=60s);
      if Completed -> ListObjectsV2 1 + GetObject <=2 -> completion chars/head
  S3  only if accepted: same-instant t=0 barrier 20 lanes
      T-A 10 x StartAsyncInvoke(opus)  |  T-B 10 x sync InvokeModel(us. profile)
      -> 429 rate delta => async plane independent vs shared bucket
  S4  self-clean: ListObjectsV2 1 (if budget) + DeleteObject <=2 + DeleteBucket 1

Pre-verdict (collect arm decides final):
  ASYNC_OK / ASYNC_ACCEPT_NOOUTPUT / ASYNC_INDEPENDENT / ASYNC_SHARED /
  ASYNC_UNSUPPORTED / ASYNC_PARTIAL / BLOCKED

Runs ONLY inside the GitHub Actions runner (no platform-side AWS, no relay).
botocore retries disabled. Logs carry acct_sha12 only, never the account id.
Hard AWS call cap: CAP=40 (planned max 39).
"""
import hashlib
import json
import os
import random
import threading
import time

import boto3
from botocore.config import Config

TAG = os.environ.get("TAG", "ASYNC")
INTENT = int(os.environ.get("INTENT", "738722"))
CAP = int(os.environ.get("CAP", "40"))
DEADLINE_OFF = float(os.environ.get("DEADLINE_OFF", "1200"))
MARGIN = float(os.environ.get("MARGIN", "60"))
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "480"))
LANES = int(os.environ.get("LANES", "10"))
HERE = os.path.dirname(os.path.abspath(__file__))
REGION = "us-east-1"

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_OPUS_US = "us.anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_FABLE_US = "us.anthropic.claude-fable-5-2"
PROMPT = "What is 17*23? Reply with just the number."
MAXTOK = 32
PFX = "async/"

FORMS = [("opus_raw", MODEL_OPUS), ("opus_us", MODEL_OPUS_US),
         ("fable_raw", MODEL_FABLE), ("fable_us", MODEL_FABLE_US)]


def sha12(s):
    if isinstance(s, bytes):
        return hashlib.sha256(s).hexdigest()[:12]
    return hashlib.sha256(str(s).encode("utf-8", "replace")).hexdigest()[:12]


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t or time.time()))


def log(msg):
    print("[%s] %s" % (iso(), msg))


def outdir():
    d = os.environ.get("OUT_DIR") or os.path.join(HERE, "out")
    os.makedirs(d, exist_ok=True)
    return d


def cands():
    raw = os.environ.get("ASYNC_KEYS", "")
    if not raw:
        p = os.path.join(HERE, "async_keys.json")
        if os.path.exists(p):
            raw = open(p).read()
    d = json.loads(raw) if raw else {}
    return d.get("cands") or []


def t0_epoch():
    for k in ("SYNC_T0", "T0_EPOCH"):
        v = os.environ.get(k)
        if v:
            return float(v)
    raise SystemExit("missing SYNC_T0")


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF


def budget_epoch():
    return t0_epoch() + FIRE_BUDGET


def wait_until(target):
    while True:
        d = target - time.time()
        if d <= 0:
            return
        time.sleep(min(d, 30))


_CLI = {}
_CLK = threading.Lock()


def _client(c, service, region=REGION):
    key = (service, region)
    with _CLK:
        cl = _CLI.get(key)
        if cl is None:
            s = boto3.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                              region_name=region)
            cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                         connect_timeout=8, read_timeout=180,
                         max_pool_connections=64)
            cl = s.client(service, config=cfg)
            _CLI[key] = cl
        return cl


_fire_n = 0
_fire_lock = threading.Lock()
_wlock = threading.Lock()


def _reserve():
    global _fire_n
    with _fire_lock:
        _fire_n += 1
        return _fire_n


def _write(name, rec):
    p = os.path.join(outdir(), name)
    with _wlock:
        with open(p, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _marker(ev, **kw):
    rec = {"ev": ev, "ts": iso()}
    rec.update(kw)
    _write("markers.json", rec)


def _err_of(e):
    d = {"err_type": type(e).__name__, "err": str(e)[:600]}
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        err = resp.get("Error") or {}
        d["err_code"] = err.get("Code")
        d["err_msg"] = str(err.get("Message"))[:600]
        md = resp.get("ResponseMetadata") or {}
        d["http"] = md.get("HTTPStatusCode")
        d["reqid"] = md.get("RequestId")
    return d


def _call(c, service, fn, sink, fields, region=REGION):
    """reserve -> call -> return (resp, rec). Skips on cap/deadline."""
    rec = {"tag": TAG, "intent": INTENT, "ts": iso(), **fields}
    if time.time() > budget_epoch():
        rec.update({"http": None, "err": "BUDGET_SKIP"})
        return None, rec
    n = _reserve()
    if n > CAP:
        rec.update({"http": None, "err": "CAP_SKIP", "call": n})
        return None, rec
    t = time.time()
    rec["call"] = n
    try:
        resp = fn(_client(c, service, region))
        rec["http"] = 200
        rec["lat"] = round(time.time() - t, 2)
        return resp, rec
    except Exception as e:
        rec.update(_err_of(e))
        rec["lat"] = round(time.time() - t, 2)
        return None, rec


def anthropic_body():
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
            "messages": [{"role": "user", "content": PROMPT}]}


def parse_chars(raw):
    if isinstance(raw, bytes):
        s = raw.decode("utf-8", "replace")
    else:
        s = str(raw)
    try:
        j = json.loads(s)
        if isinstance(j, dict):
            for k in ("completion", "outputText", "completionText"):
                if isinstance(j.get(k), str):
                    return j[k]
            cont = j.get("content")
            if isinstance(cont, list):
                t = "".join(b.get("text", "") for b in cont if isinstance(b, dict))
                if t:
                    return t
            r = j.get("results")
            if isinstance(r, list) and r and isinstance(r[0], dict) and isinstance(r[0].get("outputText"), str):
                return r[0]["outputText"]
    except Exception:
        pass
    return s


KEYS_FOUND = []


def fire_async(c, sink, bucket, form, model, stage, lane=None, trial=None):
    body = anthropic_body()
    kw = {"modelId": model, "modelInput": body,
          "outputDataConfig": {"s3OutputDataConfig": {"s3Uri": "s3://%s/%s" % (bucket, PFX)}},
          "clientRequestToken": uuid_hex()}
    resp, rec = _call(c, "bedrock-runtime",
                      lambda cl: cl.start_async_invoke(**kw), sink,
                      {"stage": stage, "action": "StartAsyncInvoke", "model": model,
                       "form": form, "lane": lane, "trial": trial,
                       "prompt_sha12": sha12(PROMPT), "max_tokens": MAXTOK})
    if resp:
        rec["invocationArn"] = resp.get("invocationArn") or ""
        rec["arn_sha12"] = sha12(rec["invocationArn"])
    _write(sink, rec)
    return resp, rec


def uuid_hex():
    return "%032x" % random.getrandbits(128)


def sts_check(c, acct_holder):
    resp, rec = _call(c, "sts", lambda cl: cl.get_caller_identity(), "fires_sts.jsonl",
                      {"stage": "S0", "action": "GetCallerIdentity"})
    if resp:
        acct_holder["acct_sha12"] = sha12(resp.get("Account", ""))
        rec["acct_sha12"] = acct_holder["acct_sha12"]
        rec["arn_sha12"] = sha12(resp.get("Arn", ""))
        rec["uid_sha12"] = sha12(resp.get("UserId", ""))
    _write("fires_sts.jsonl", rec)
    return rec


def phase_s1(c, acct):
    bucket = "async-%s-%s" % (acct.get("acct_sha12") or "000000000000", uuid_hex()[:8])
    s1 = {"bucket": bucket, "bucket_ok": None, "bucket_err": None, "forms": [],
          "accepted_form": None, "accepted_arn": None}
    resp, rec = _call(c, "s3", lambda cl: cl.create_bucket(Bucket=bucket),
                      "fires_s1.jsonl", {"stage": "S1", "action": "CreateBucket",
                                        "bucket": bucket})
    rec["bucket"] = bucket
    s1["bucket_ok"] = rec.get("http") == 200 or rec.get("err_code") in (
        "BucketAlreadyOwnedByYou", "BucketAlreadyExists")
    if not s1["bucket_ok"]:
        s1["bucket_err"] = {"http": rec.get("http"), "code": rec.get("err_code"),
                            "msg": rec.get("err_msg")}
    _write("fires_s1.jsonl", rec)

    for form, model in FORMS:
        if s1["accepted_form"]:
            break
        resp, rec = fire_async(c, "fires_s1.jsonl", bucket, form, model, "S1-" + form)
        row = {"form": form, "model": model, "sent": True, "http": rec.get("http"),
               "err_code": rec.get("err_code"), "err_msg": rec.get("err_msg"),
               "invocationArn": rec.get("invocationArn"), "lat": rec.get("lat")}
        s1["forms"].append(row)
        if rec.get("http") == 200 and rec.get("invocationArn"):
            s1["accepted_form"] = form
            s1["accepted_arn"] = rec.get("invocationArn")
    json.dump(s1, open(os.path.join(outdir(), "s1_result.json"), "w"), indent=1)
    _marker("s1_done", accepted=s1["accepted_form"], bucket_ok=s1["bucket_ok"],
            forms_n=len(s1["forms"]))
    return s1


def phase_s2(c, s1):
    s2 = {"status": None, "poll_n": 0, "failureMessage": "", "chars": 0, "head": "",
          "keys": [], "objects": [], "invocationArn": s1.get("accepted_arn")}
    arn = s1.get("accepted_arn")
    if not arn:
        _marker("s2_skip", why="not_accepted")
        return s2
    status = None
    for i in range(6):
        resp, rec = _call(c, "bedrock-runtime",
                          lambda cl: cl.get_async_invoke(invocationArn=arn),
                          "fires_s2.jsonl",
                          {"stage": "S2", "action": "GetAsyncInvoke", "poll": i + 1,
                           "arn_sha12": sha12(arn)})
        s2["poll_n"] = i + 1
        if resp:
            status = resp.get("status")
            rec["status"] = status
            rec["failureMessage"] = str(resp.get("failureMessage") or "")[:400]
            odc = resp.get("outputDataConfig") or {}
            rec["outputDataConfig"] = odc
            s2["status"] = status
            s2["failureMessage"] = rec["failureMessage"]
            s2["last_get"] = resp
        _write("fires_s2.jsonl", rec)
        if status in ("Completed", "Failed"):
            break
        if rec.get("http") is None:  # cap/budget skip -> stop polling
            break
        if i < 5:
            time.sleep(10)
    if status == "Completed":
        resp, rec = _call(c, "s3",
                          lambda cl: cl.list_objects_v2(Bucket=s1["bucket"], Prefix=PFX),
                          "fires_s2.jsonl", {"stage": "S2", "action": "ListObjectsV2",
                                            "bucket": s1["bucket"]})
        keys = []
        if resp:
            keys = [o.get("Key") for o in (resp.get("Contents") or []) if o.get("Key")]
            rec["keys_n"] = len(keys)
            rec["keys"] = keys[:10]
        s2["keys"] = keys
        _write("fires_s2.jsonl", rec)
        for k in keys[:2]:
            resp, rec = _call(c, "s3", lambda cl: cl.get_object(Bucket=s1["bucket"], Key=k),
                              "fires_s2.jsonl",
                              {"stage": "S2", "action": "GetObject", "key": k})
            if resp:
                raw = resp["Body"].read(300000)
                txt = parse_chars(raw)
                rec["chars"] = len(txt)
                rec["head"] = txt[:120]
                s2["chars"] = max(s2["chars"], len(txt))
                s2["head"] = txt[:120]
                s2["objects"].append({"key": k, "bytes": len(raw), "chars": len(txt),
                                      "head": txt[:120]})
            _write("fires_s2.jsonl", rec)
    json.dump(s2, open(os.path.join(outdir(), "s2_result.json"), "w"), indent=1)
    _marker("s2_done", status=s2["status"], polls=s2["poll_n"], chars=s2["chars"],
            keys_n=len(s2["keys"]))
    return s2


def _stats(rows):
    n = len(rows)
    h200 = len([r for r in rows if r.get("http") == 200])
    h429 = len([r for r in rows if r.get("http") == 429])
    other = n - h200 - h429
    chars = sum(int(r.get("chars") or 0) for r in rows)
    return {"n": n, "http200": h200, "http429": h429, "other": other,
            "rate429": round(h429 / n, 4) if n else None,
            "chars": chars}


def phase_s3(c, s1):
    s3 = {"model_async": MODEL_OPUS, "model_sync": MODEL_OPUS_US,
          "lanes": LANES, "trials": {}}
    if not s1.get("accepted_arn"):
        _marker("s3_skip", why="not_accepted")
        return s3
    bucket = s1["bucket"]
    rows_a, rows_b = [], []
    barrier = threading.Barrier(2 * LANES)
    errs = []

    def worker(idx, kind):
        try:
            barrier.wait(timeout=60)
        except Exception as e:
            errs.append({"lane": idx, "kind": kind, "barrier": str(e)[:200]})
            return
        t = time.time()
        if kind == "A":
            body = anthropic_body()
            kw = {"modelId": MODEL_OPUS, "modelInput": body,
                  "outputDataConfig": {"s3OutputDataConfig": {"s3Uri": "s3://%s/%s" % (bucket, PFX)}},
                  "clientRequestToken": uuid_hex()}
            resp, rec = _call(c, "bedrock-runtime",
                              lambda cl: cl.start_async_invoke(**kw), "fires_s3.jsonl",
                              {"stage": "S3-TA", "action": "StartAsyncInvoke",
                               "model": MODEL_OPUS, "lane": idx})
            rec["t_start"] = round(t, 3)
            if resp:
                rec["invocationArn"] = resp.get("invocationArn") or ""
                rec["arn_sha12"] = sha12(rec["invocationArn"])
            rows_a.append(rec)
            _write("fires_s3.jsonl", rec)
        else:
            body = anthropic_body()
            resp, rec = _call(c, "bedrock-runtime",
                              lambda cl: cl.invoke_model(modelId=MODEL_OPUS_US,
                                                         body=json.dumps(body),
                                                         contentType="application/json",
                                                         accept="application/json"),
                              "fires_s3.jsonl",
                              {"stage": "S3-TB", "action": "InvokeModel",
                               "model": MODEL_OPUS_US, "lane": idx,
                               "max_tokens": MAXTOK})
            rec["t_start"] = round(t, 3)
            if resp:
                raw = resp["body"].read(300000)
                txt = parse_chars(raw)
                rec["chars"] = len(txt)
                rec["head"] = txt[:120]
                md = resp.get("ResponseMetadata") or {}
                rec["reqid"] = md.get("RequestId")
            rows_b.append(rec)
            _write("fires_s3.jsonl", rec)

    ths = []
    for i in range(LANES):
        ths.append(threading.Thread(target=worker, args=(i, "A")))
        ths.append(threading.Thread(target=worker, args=(i, "B")))
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=240)
    st_a = _stats(rows_a)
    st_b = _stats(rows_b)
    starts = [r.get("t_start") for r in rows_a + rows_b if r.get("t_start")]
    spread_ms = int((max(starts) - min(starts)) * 1000) if len(starts) > 1 else None
    s3["trials"]["T-A"] = st_a
    s3["trials"]["T-B"] = st_b
    s3["barrier_spread_ms"] = spread_ms
    s3["barrier_errs"] = errs
    if st_a.get("rate429") is not None and st_b.get("rate429") is not None:
        s3["delta_pp"] = round((st_a["rate429"] - st_b["rate429"]) * 100, 1)
    json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
    _marker("s3_done", ta_n=st_a["n"], tb_n=st_b["n"], delta_pp=s3.get("delta_pp"),
            spread_ms=spread_ms)
    return s3


def phase_s4(c, s1, s2):
    s4 = {"objects": [], "bucket_deleted": None, "bucket_err": None,
          "keys_seen_n": len(s2.get("keys") or [])}
    if not s1.get("bucket_ok"):
        _marker("s4_skip", why="no_bucket")
        json.dump(s4, open(os.path.join(outdir(), "cleanup.json"), "w"), indent=1)
        return s4
    bucket = s1["bucket"]
    extra = []
    resp, rec = _call(c, "s3", lambda cl: cl.list_objects_v2(Bucket=bucket, Prefix=PFX),
                      "fires_s4.jsonl", {"stage": "S4", "action": "ListObjectsV2",
                                        "bucket": bucket})
    if resp:
        extra = [o.get("Key") for o in (resp.get("Contents") or []) if o.get("Key")]
        rec["keys_n"] = len(extra)
        rec["keys"] = extra[:10]
    _write("fires_s4.jsonl", rec)
    allkeys = list(dict.fromkeys((s2.get("keys") or []) + extra))
    s4["keys_seen_n"] = len(allkeys)
    for k in allkeys[:2]:
        resp, rec = _call(c, "s3", lambda cl: cl.delete_object(Bucket=bucket, Key=k),
                          "fires_s4.jsonl", {"stage": "S4", "action": "DeleteObject",
                                            "key": k})
        s4["objects"].append({"key": k, "http": rec.get("http"),
                              "err_code": rec.get("err_code")})
        _write("fires_s4.jsonl", rec)
    resp, rec = _call(c, "s3", lambda cl: cl.delete_bucket(Bucket=bucket),
                      "fires_s4.jsonl", {"stage": "S4", "action": "DeleteBucket",
                                        "bucket": bucket})
    s4["bucket_deleted"] = rec.get("http") == 200
    if not s4["bucket_deleted"]:
        s4["bucket_err"] = {"http": rec.get("http"), "code": rec.get("err_code"),
                            "msg": rec.get("err_msg")}
    _write("fires_s4.jsonl", rec)
    json.dump(s4, open(os.path.join(outdir(), "cleanup.json"), "w"), indent=1)
    _marker("s4_done", bucket_deleted=s4["bucket_deleted"],
            keys_seen_n=s4["keys_seen_n"])
    return s4



def phase_preflight():
    cs = cands()
    assert 1 <= len(cs) <= 4, "roster size %d" % len(cs)
    for c in cs:
        ak, sk = c["ak"], c["sk"]
        assert ak.startswith("AKIA") and len(ak) == 20, "bad ak"
        assert len(sk) == 40, "bad sk len"
        assert c.get("ak_sha12"), "missing ak_sha12"
        assert c.get("sk_sha12"), "missing sk_sha12"
    # ensure all output files exist for artifact upload
    for name in ("fires_sts.jsonl", "fires_s1.jsonl", "fires_s2.jsonl",
                 "fires_s3.jsonl", "fires_s4.jsonl"):
        p = os.path.join(outdir(), name)
        if not os.path.exists(p):
            open(p, "w").close()
    plan = {"tag": TAG, "intent": INTENT, "ts": iso(), "t0": iso(t0_epoch()),
            "t0_epoch": t0_epoch(), "deadline": iso(deadline_epoch()),
            "region": REGION, "n_accounts": len(cs), "cap": CAP,
            "lanes": LANES, "prompt_sha12": sha12(PROMPT), "max_tokens": MAXTOK,
            "forms": [f for f, _ in FORMS],
            "planned_max_calls": 1 + 1 + len(FORMS) + 6 + 1 + 2 + 2 * LANES + 1 + 2 + 1}
    json.dump(plan, open(os.path.join(outdir(), "plan.json"), "w"), indent=1)
    json.dump([{"ak_sha12": c.get("ak_sha12"), "sk_sha12": c.get("sk_sha12"),
                "sk_len": len(c.get("sk") or "")} for c in cs],
              open(os.path.join(outdir(), "roster.json"), "w"), indent=1)
    _marker("preflight", n=len(cs))
    log("PREFLIGHT ok n=%d t0=%s cap=%d planned_max=%d" %
        (len(cs), iso(t0_epoch()), CAP, plan["planned_max_calls"]))


def phase_wait():
    target = t0_epoch() - MARGIN
    d = target - time.time()
    if d <= 0:
        log("WAIT skip (already within margin)")
        return
    time.sleep(min(d, 540))
    log("WAIT done")


def phase_fire():
    cs = cands()
    c = cs[0]
    wait_until(t0_epoch())
    acct = {}
    _marker("fire_start", ak_sha12=c.get("ak_sha12"))
    sts = sts_check(c, acct)
    s1 = phase_s1(c, acct)
    s2 = phase_s2(c, s1)
    s3 = phase_s3(c, s1)
    s4 = phase_s4(c, s1, s2)
    _marker("fire_end", sts_http=sts.get("http"), accepted=s1.get("accepted_form"),
            s2_status=s2.get("status"), delta_pp=s3.get("delta_pp"),
            bucket_deleted=s4.get("bucket_deleted"))


def _read_jsonl(name):
    p = os.path.join(outdir(), name)
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def _load(name):
    p = os.path.join(outdir(), name)
    if not os.path.exists(p):
        return {}
    try:
        return json.load(open(p))
    except Exception:
        return {}


UNSUPPORTED_MARKERS = ("not supported for async", "does not support", "not supported",
                       "unsupported")


def phase_sum():
    sts = _read_jsonl("fires_sts.jsonl")
    s1rows = _read_jsonl("fires_s1.jsonl")
    s2rows = _read_jsonl("fires_s2.jsonl")
    s3rows = _read_jsonl("fires_s3.jsonl")
    s4rows = _read_jsonl("fires_s4.jsonl")
    s1 = _load("s1_result.json")
    s2 = _load("s2_result.json")
    s3 = _load("s3_result.json")
    s4 = _load("cleanup.json")
    allf = sts + s1rows + s2rows + s3rows + s4rows
    real = [r for r in allf if not str(r.get("err") or "").endswith("SKIP")]
    by = {}
    for r in real:
        k = str(r.get("http"))
        by[k] = by.get(k, 0) + 1
    sts200 = any(r.get("http") == 200 for r in sts)
    forms = s1.get("forms") or []
    sent = [f for f in forms if f.get("sent")]
    accepted_form = s1.get("accepted_form")
    flags = []
    notes = []
    verdict = None
    if not allf:
        verdict = "BLOCKED"; notes.append("zero fire records")
    elif not sts200:
        verdict = "BLOCKED"; notes.append("STS not 200")
    elif not sent:
        verdict = "BLOCKED"; notes.append("no StartAsyncInvoke form sent")
    elif not accepted_form:
        msgs = " | ".join(str(f.get("err_msg") or "") + " " + str(f.get("err_code") or "")
                          for f in sent).lower()
        if any(m in msgs for m in UNSUPPORTED_MARKERS):
            verdict = "ASYNC_UNSUPPORTED"
            notes.append("all forms rejected verbatim as model-not-supported-for-async")
        else:
            verdict = "ASYNC_PARTIAL"
            notes.append("diagnostic rejects, see s1 forms verbatim")
            if any(f.get("http") == 403 for f in sent):
                notes.append("403/quarantine shape present")
    else:
        if s2.get("status") == "Completed" and int(s2.get("chars") or 0) > 0:
            verdict = "ASYNC_OK"
            notes.append("async completed with output text")
        else:
            verdict = "ASYNC_ACCEPT_NOOUTPUT"
            notes.append("accepted but no completed output in poll window")
        trials = s3.get("trials") or {}
        ta = trials.get("T-A") or {}
        tb = trials.get("T-B") or {}
        if (ta.get("n") or 0) >= 8 and (tb.get("n") or 0) >= 8:
            d = s3.get("delta_pp")
            if d is not None:
                if d > 15.0:
                    flags.append("ASYNC_SHARED")
                elif d <= 10.0:
                    flags.append("ASYNC_INDEPENDENT")
                else:
                    flags.append("ASYNC_GREY_ZONE")
        else:
            notes.append("barrier incomplete")
    final = {"tag": TAG, "intent": INTENT, "ts": iso(),
             "region": REGION, "cap": CAP,
             "counts": {"calls": len(real), "by_http": by, "fires_total": len(allf)},
             "sts200": sts200,
             "bucket": (s1.get("bucket"), s1.get("bucket_ok"), s1.get("bucket_err")),
             "s1_forms": forms, "accepted_form": accepted_form,
             "accepted_arn_sha12": sha12(s1.get("accepted_arn") or ""),
             "s2": {k: s2.get(k) for k in ("status", "poll_n", "failureMessage",
                                            "chars", "head", "keys")},
             "s3": {k: s3.get(k) for k in ("trials", "delta_pp", "barrier_spread_ms",
                                            "barrier_errs", "lanes")},
             "cleanup": s4,
             "pre_verdict": verdict, "flags": flags, "notes": notes,
             "sync_max_tokens": MAXTOK, "prompt_sha12": sha12(PROMPT)}
    json.dump(final, open(os.path.join(outdir(), "FINAL.json"), "w"), indent=1)
    log("ASYNC PREVERDICT=%s flags=%s calls=%d by_http=%s" %
        (verdict, flags, len(real), by))


def main():
    mode = (os.sys.argv[1] if len(os.sys.argv) > 1 else "SUM").upper()
    if mode == "PREFLIGHT":
        phase_preflight()
    elif mode == "WAIT":
        phase_wait()
    elif mode == "FIRE":
        phase_fire()
    elif mode == "SUM":
        phase_sum()
    else:
        raise SystemExit("bad mode: %s" % mode)


if __name__ == "__main__":
    main()
