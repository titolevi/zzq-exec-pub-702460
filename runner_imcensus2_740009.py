#!/usr/bin/env python3
"""IMCENSUS2 runner — intent 740009 (IM-CENSUS-2 fix-deploy).

Same IM census as intent 739447, with the S0 credential-injection bug fixed:
the previous runner built a boto3.Session but then passed the *credential
dict* into call()/client(), producing AttributeError: 'dict' object has no
attribute 'client' on the very first STS call (zero real AWS HTTP).

Fix (per intent): boto3 clients are now constructed with EXPLICIT parameters
    boto3.client(service,
                 aws_access_key_id=cred["ak"],
                 aws_secret_access_key=cred["sk"],
                 region_name=REGION, config=...)
so no Session object is required and a dict can never be dereferenced as
`dict.client()`. A hard TypeError guard rejects non-dict credentials.

  PREFLIGHT : validate payload env, write plan/roster markers
  WAIT      : sleep toward SYNC_T0 (<=540s per invocation)
  FIRE      : STS 1 -> InvokeModel(opus-5-5) 1 -> conditional fable-5-2 1
  SUM       : aggregate per-account matrix + verdict hint

Runs ONLY inside the GitHub Actions runner. Logs carry acct_sha12 / ak_sha12
only, never the raw account id or credential material.
Hard AWS call cap: CAP=30 (planned max: 8 STS + 8 IM + 2 fable + slack = 26).
"""
import hashlib
import json
import os
import random
import time
from datetime import datetime, timezone

import boto3
from botocore.config import Config

TAG = os.environ.get("TAG", "IMCENSUS2")
INTENT = int(os.environ.get("INTENT", "740009"))
CAP = int(os.environ.get("CAP", "30"))
DEADLINE_OFF = float(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = float(os.environ.get("MARGIN", "60"))
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "240"))
HERE = os.path.dirname(os.path.abspath(__file__))
REGION = "us-east-1"

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
PROMPT = "Compute 17*23 and reply with just the number."
MAXTOK = 32
MAX_FABLE = 2

_CALLS = 0


def sha12(s):
    if isinstance(s, bytes):
        return hashlib.sha256(s).hexdigest()[:12]
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def iso(t=None):
    return datetime.fromtimestamp(time.time() if t is None else t,
                                  tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def outdir():
    d = os.environ.get("OUT_DIR", "out")
    os.makedirs(d, exist_ok=True)
    return d


def writej(name, obj):
    with open(os.path.join(outdir(), name), "w") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False)


def append(name, obj):
    with open(os.path.join(outdir(), name), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def log(msg):
    print("[%s] %s" % (iso(), msg), flush=True)


def payload():
    raw = os.environ.get("IMCENSUS2_KEYS") or os.environ.get("IMCENSUS_KEYS") or ""
    if not raw:
        raise SystemExit("NO_KEYS_ENV")
    d = json.loads(raw)
    if not d.get("cands"):
        raise SystemExit("EMPTY_CANDS")
    return d


def t0_epoch():
    return int(os.environ.get("SYNC_T0") or payload()["plan"]["t0"])


def budget_epoch():
    return t0_epoch() + FIRE_BUDGET


def reserve():
    global _CALLS
    _CALLS += 1
    return _CALLS


def wait_until(target):
    while True:
        d = target - time.time()
        if d <= 0:
            return
        time.sleep(min(d, 30))


def _err_of(e):
    d = {"err_type": type(e).__name__, "err": str(e)[:400]}
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        err = resp.get("Error") or {}
        d["err_code"] = err.get("Code")
        d["err_msg"] = str(err.get("Message"))[:400]
        md = resp.get("ResponseMetadata") or {}
        d["http"] = md.get("HTTPStatusCode")
        d["reqid"] = md.get("RequestId")
    return d


def client(cred, service):
    """Build a boto3 client with EXPLICIT credentials.

    FIX(740009): the old runner passed a credential dict into sess.client().
    Credentials come from the sealed env payload as a plain dict, so we must
    construct the client directly instead of calling .client() on it.
    """
    if not isinstance(cred, dict):
        raise TypeError("cred must be a dict with ak/sk, got %s" % type(cred).__name__)
    return boto3.client(
        service,
        aws_access_key_id=cred["ak"],
        aws_secret_access_key=cred["sk"],
        region_name=REGION,
        config=Config(retries={"max_attempts": 0}, connect_timeout=8,
                      read_timeout=45, region_name=REGION),
    )


def call(c, service, fn, sink, fields, enrich=None):
    rec = {"tag": TAG, "intent": INTENT, "ts": iso(), **fields}
    if time.time() > budget_epoch():
        rec.update({"http": None, "err": "BUDGET_SKIP"})
        append(sink, rec)
        return None, rec
    n = reserve()
    if n > CAP:
        rec.update({"http": None, "err": "CAP_SKIP", "call": n})
        append(sink, rec)
        return None, rec
    rec["call"] = n
    t = time.time()
    try:
        resp = fn(client(c, service))
        rec["http"] = 200
        rec["lat"] = round(time.time() - t, 2)
        if enrich is not None:
            try:
                rec.update(enrich(resp) or {})
            except Exception as ee:  # enrichment must never kill the record
                rec["enrich_err"] = str(ee)[:200]
        append(sink, rec)
        return resp, rec
    except Exception as e:
        rec.update(_err_of(e))
        rec["lat"] = round(time.time() - t, 2)
        append(sink, rec)
        return None, rec


def anthropic_body():
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
            "messages": [{"role": "user", "content": PROMPT}]}


def parse_text(raw):
    if isinstance(raw, bytes):
        s = raw.decode("utf-8", "replace")
    else:
        s = str(raw)
    try:
        j = json.loads(s)
    except Exception:
        return s[:300]
    if isinstance(j, dict):
        for k in ("completion", "outputText", "completionText", "text"):
            if isinstance(j.get(k), str):
                return j[k]
        cont = j.get("content")
        if isinstance(cont, list):
            return "".join(b.get("text", "") for b in cont if isinstance(b, dict))
    return s[:300]


def phase_preflight():
    d = payload()
    cands = d["cands"]
    plan = dict(d.get("plan") or {})
    plan.update({"t0": t0_epoch(), "t0_iso": iso(t0_epoch()),
                 "cap": CAP, "deadline_off": DEADLINE_OFF,
                 "fire_budget": FIRE_BUDGET, "margin": MARGIN,
                 "region": REGION, "n": len(cands),
                 "model_opus": MODEL_OPUS, "model_fable": MODEL_FABLE,
                 "max_tokens": MAXTOK, "max_fable": MAX_FABLE,
                 "prompt_sha12": sha12(PROMPT)})
    writej("plan.json", plan)
    writej("roster.json", [{"acct_sha12": sha12(c["acct"]),
                            "ak_sha12": c.get("ak_sha12"),
                            "sk_sha12": c.get("sk_sha12"),
                            "group": c.get("group"),
                            "hist_im": c.get("hist_im")} for c in cands])
    writej("markers.json", {"payload_env_ok": True, "n": len(cands),
                            "ts": iso(), "t0": t0_epoch()})
    log("IMCENSUS2 PREFLIGHT OK n=%d t0=%s cap=%d fire_budget=%ss" %
        (len(cands), iso(t0_epoch()), CAP, FIRE_BUDGET))


def phase_wait():
    target = t0_epoch() - MARGIN
    d = target - time.time()
    if d <= 0:
        log("WAIT skip (already within margin)")
        return
    time.sleep(min(d, 540))
    log("WAIT done")


def _im_enrich(resp):
    raw = resp.get("body")
    try:
        text = parse_text(raw.read() if hasattr(raw, "read") else raw)
    except Exception:
        text = ""
    return {"chars": len(text or ""), "text_head": (text or "")[:80],
            "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId")}


def fire_im(c, sink, acct_sha):
    body = json.dumps(anthropic_body())
    return call(c, "bedrock-runtime",
                lambda cl: cl.invoke_model(modelId=MODEL_OPUS, body=body,
                                           contentType="application/json",
                                           accept="application/json"),
                sink, {"stage": "S1", "action": "InvokeModel", "model": MODEL_OPUS,
                       "acct_sha12": acct_sha, "group": c.get("group"),
                       "hist_im": c.get("hist_im"),
                       "max_tokens": MAXTOK, "prompt_sha12": sha12(PROMPT)},
                enrich=_im_enrich)


def fire_fable(c, sink, acct_sha):
    body = json.dumps(anthropic_body())
    return call(c, "bedrock-runtime",
                lambda cl: cl.invoke_model(modelId=MODEL_FABLE, body=body,
                                           contentType="application/json",
                                           accept="application/json"),
                sink, {"stage": "S2", "action": "InvokeModel", "model": MODEL_FABLE,
                       "acct_sha12": acct_sha, "group": c.get("group"),
                       "hist_im": c.get("hist_im"),
                       "max_tokens": MAXTOK, "prompt_sha12": sha12(PROMPT)},
                enrich=_im_enrich)


def phase_fire():
    d = payload()
    cands = d["cands"]
    wait_until(t0_epoch())
    writej("markers_fire.json", {"fire_start": iso(), "t0": t0_epoch(),
                                 "budget_end": iso(budget_epoch())})
    fable_done = 0
    for i, c in enumerate(cands):
        acct_sha = sha12(c["acct"])
        if i > 0:
            time.sleep(random.uniform(2, 5))
        if time.time() > budget_epoch():
            append("markers.jsonl", {"event": "BUDGET_STOP", "at": iso(),
                                     "idx": i, "acct_sha12": acct_sha})
            break
        sts, srec = call(c, "sts", lambda cl: cl.get_caller_identity(),
                         "fires_sts.jsonl",
                         {"stage": "S0", "action": "GetCallerIdentity",
                          "acct_sha12": acct_sha, "group": c.get("group")})
        if not sts:
            append("fires_im.jsonl", {"tag": TAG, "intent": INTENT, "ts": iso(),
                                      "stage": "S1", "action": "InvokeModel",
                                      "acct_sha12": acct_sha, "group": c.get("group"),
                                      "status": "STS_FAIL_SKIP"})
            continue
        sts_acct_sha = sha12(sts.get("Account", ""))
        if sts_acct_sha != acct_sha:
            append("markers.jsonl", {"event": "ACCT_MISMATCH", "at": iso(),
                                     "expected": acct_sha, "actual": sts_acct_sha})
        resp, rec = fire_im(c, "fires_im.jsonl", acct_sha)
        if resp is not None and (rec.get("chars") or 0) > 0 and fable_done < MAX_FABLE:
            fire_fable(c, "fires_fable.jsonl", acct_sha)
            fable_done += 1
    writej("markers_fire_end.json", {"fire_end": iso(), "calls": _CALLS,
                                     "fable_shots": fable_done})
    log("IMCENSUS2 FIRE done calls=%d fable=%d" % (_CALLS, fable_done))


def load_jsonl(name):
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


def phase_sum():
    roster = json.load(open(os.path.join(outdir(), "roster.json")))
    sts = [r for r in load_jsonl("fires_sts.jsonl") if r.get("acct_sha12")]
    ims = load_jsonl("fires_im.jsonl")
    fab = load_jsonl("fires_fable.jsonl")
    calls = 0
    mf = os.path.join(outdir(), "markers_fire_end.json")
    if os.path.exists(mf):
        try:
            calls = int(json.load(open(mf)).get("calls") or 0)
        except Exception:
            calls = 0
    if not calls:
        calls = len(sts) + len(ims) + len(fab)
    by_http = {}
    for r in ims:
        k = str(r.get("http"))
        by_http[k] = by_http.get(k, 0) + 1
    per = {}
    for r in roster:
        per[r["acct_sha12"]] = {"acct_sha12": r["acct_sha12"],
                                "ak_sha12": r.get("ak_sha12"),
                                "group": r.get("group"),
                                "hist_im": r.get("hist_im"),
                                "sts": None, "im": None}
    for r in sts:
        per.setdefault(r["acct_sha12"], {"acct_sha12": r["acct_sha12"]})["sts"] = {
            "http": r.get("http"), "err": r.get("err_code") or r.get("err"),
            "err_msg": r.get("err_msg"), "lat": r.get("lat")}
    for r in ims:
        a = r.get("acct_sha12")
        if not a:
            continue
        per.setdefault(a, {"acct_sha12": a, "group": r.get("group")})["im"] = {
            "http": r.get("http"), "status": r.get("status"),
            "err": r.get("err_code") or r.get("err"),
            "err_msg": r.get("err_msg"), "chars": r.get("chars"),
            "reqid": r.get("reqid"), "lat": r.get("lat"),
            "text_head": r.get("text_head")}
    fable = {}
    for r in fab:
        fable[r.get("acct_sha12")] = {"http": r.get("http"), "chars": r.get("chars"),
                                      "err": r.get("err_code") or r.get("err"),
                                      "err_msg": r.get("err_msg")}
    n_im200 = sum(1 for a in per.values()
                  if (a.get("im") or {}).get("http") == 200
                  and ((a.get("im") or {}).get("chars") or 0) > 0)
    n_sts_ok = sum(1 for a in per.values() if (a.get("sts") or {}).get("http") == 200)
    n_attempted = sum(1 for a in per.values() if a.get("im") is not None)
    a_fired = [a for a in per.values() if a.get("group") == "A" and a.get("im")]
    if calls == 0 and not ims:
        hint = "IMCENSUS2_BLOCKED"
    elif n_im200 > 0:
        hint = "IMCENSUS2_OK_%d" % n_im200
    elif n_attempted >= len(roster):
        hint = "IMCENSUS2_ZERO"
    else:
        hint = "IMCENSUS2_PARTIAL"
    final = {"tag": TAG, "intent": INTENT, "ts": iso(),
             "verdict_hint": hint, "n_roster": len(roster),
             "n_sts_ok": n_sts_ok, "n_attempted": n_attempted,
             "n_im200_true_output": n_im200,
             "im_http_hist": by_http, "calls": calls,
             "a_group_fired": len(a_fired),
             "a_group_200": sum(1 for a in a_fired
                                if (a.get("im") or {}).get("http") == 200),
             "fable": fable, "per_account": per,
             "t0": t0_epoch(), "t0_iso": iso(t0_epoch())}
    writej("FINAL.json", final)
    log("IMCENSUS2 SUM hint=%s n200=%d sts_ok=%d attempted=%d calls=%d http=%s" %
        (hint, n_im200, n_sts_ok, n_attempted, calls, by_http))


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
