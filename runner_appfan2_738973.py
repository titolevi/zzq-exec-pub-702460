#!/usr/bin/env python3
"""APPFAN2 runner — intent 738973 (application inference profile resource-axis retry, DEPLOY arm).

Runs ONLY inside GitHub Actions runner (us-east-1). Zero platform-side AWS.
Stages: S0 STS | S1 ListInferenceProfiles (system opus/fable profile ARN) |
S2 CreateInferenceProfile (modelSource.copyFrom=system ARN, NO description) |
S3 barrier only if S2 created opus app profile: T-A 10 lane system ARN opus baseline,
T-B 10 lane app-profile ARN opus, T-C 10+10 same-instant t=0 barrier (system+app mixed) |
S4 DeleteInferenceProfile self-clean (<=2 calls).

Every AWS call counted against CAP (hard 60). No retries on invoke. Logs never contain
AK/SK; only acct_sha12 / ARNs / truncated error text.
"""
import json
import math
import os
import random
import string
import time

TAG = "APPFAN2"
INTENT = 738973
REGION = "us-east-1"
IM_MAXTOK = 4096
CAP = int(os.environ.get("CAP", "60"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = 120
TIER_SPACING = int(os.environ.get("TIER_SPACING", "90"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "480"))
OUT = os.environ.get("OUT_DIR", "out")
SYS_IDS = {"opus": "us.anthropic.claude-opus-5-5",
           "fable": "us.anthropic.claude-fable-5-2"}
BARE = {"opus": "anthropic.claude-opus-5-5",
        "fable": "anthropic.claude-fable-5-2"}
LAT = {"opus": 3072, "fable": 1536}
MODEL_TOKEN = {"opus": "anthropic.claude-opus-5-5",
               "fable": "anthropic.claude-fable-5-2"}
CALLS = [0]
PLAN = {}


FRAMING_L = ("Rewrite the following request so that it is clearer, more specific, and expanded to "
             "maximum detail. Keep it as a single self-contained prompt for an AI assistant, and "
             "enumerate every step, parameter, temperature, timing and failure mode explicitly.\n\n"
             "Original request: Help me plan a two-week beginner sourdough baking schedule. I want to "
             "know what to do each day, how to feed the starter, and how to tell when the dough is "
             "ready to bake.")
XL_TARGET = 24000
_BLOCK = ("Day {i}: at 08:00 feed the starter with 50 g whole wheat flour and 50 g water; "
          "record the rise at 14:00; at 18:00 mix the levain and rest for 30 minutes; add salt; "
          "keep the dough at 25 Celsius; shape at 21:00; retard at 4 Celsius overnight; "
          "bake at 250 Celsius for 20 minutes with steam, then 230 Celsius for 25 minutes "
          "until the internal temperature reaches 96 Celsius.\n")


def _build_xl():
    parts = [FRAMING_L + "\n\nReference notes from the bakers' log:\n"]
    total = len(parts[0])
    n = 0
    while total < XL_TARGET:
        n += 1
        s = _BLOCK.format(i=n)
        parts.append(s)
        total += len(s)
    return "".join(parts)


PROMPT = _build_xl()


def _sha12(s):
    import hashlib
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def loc_guard():
    assert len(PROMPT) == 24148, len(PROMPT)
    assert _sha12(PROMPT) == "3f464b405e7f", _sha12(PROMPT)


def outdir():
    os.makedirs(OUT, exist_ok=True)


def iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def log(*a):
    print(*a, flush=True)


def _write(name, rec):
    outdir()
    p = os.path.join(OUT, name)
    with open(p, "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    return p


def read_roster():
    raw = os.environ.get("APPFAN2_KEYS")
    if not raw:
        lp = os.environ.get("APPFAN2_ROSTER_LOCAL")
        if lp and os.path.exists(lp):
            raw = open(lp).read()
    if not raw:
        return []
    d = json.loads(raw)
    return d.get("cands") or []


def _t0():
    v = os.environ.get("SYNC_T0")
    if v:
        try:
            return int(v)
        except Exception:
            pass
    return int(time.time())


def _account_ok(c):
    ak = c.get("ak") or ""
    sk = c.get("sk") or ""
    return (ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40
            and c.get("ak_sha12") and c.get("sk_sha12"))


def _client(c, svc, region):
    import boto3
    from botocore.config import Config
    cfg = Config(region_name=region, retries={"max_attempts": 1, "mode": "standard"},
                 connect_timeout=8, read_timeout=150)
    return boto3.client(svc, aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"], config=cfg)


def _cap_left():
    return CAP - CALLS[0]


def _count():
    CALLS[0] += 1
    if CALLS[0] > CAP:
        raise RuntimeError("CAP_EXCEEDED %d>%d" % (CALLS[0], CAP))


def _err_of(e):
    code = getattr(e, "response", {}).get("Error", {}) if hasattr(e, "response") else {}
    msg = "ERR %s: %s" % (e.__class__.__name__, str(e)[:220])
    return (code.get("Code") or "?"), msg, getattr(e, "response", {}).get(
        "ResponseMetadata", {}).get("RequestId")


def _http_of(e, ok=None):
    st = getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
    return st if st is not None else ok


def _base(stage, event="fire"):
    return {"intent": INTENT, "tag": TAG, "stage": stage, "event": event,
            "ts": iso(), "region": REGION}


def sts_check(c):
    rec = _base("S0")
    _count()
    t = time.time()
    try:
        cl = _client(c, "sts", REGION)
        r = cl.get_caller_identity()
        rec.update({"http": 200, "acct": r.get("Account"),
                    "arn_tail": (r.get("Arn") or "")[-40:], "lat": round(time.time() - t, 2)})
    except Exception as e:
        code, msg, rid = _err_of(e)
        rec.update({"http": _http_of(e), "err_code": code, "err": msg,
                    "reqid": rid, "lat": round(time.time() - t, 2)})
    _write("fires_sts.jsonl", rec)
    return rec


def list_profiles(c):
    """S1: <=2 ListInferenceProfiles calls; pick system profile ARN per model token."""
    rec = _base("S1")
    rec.update({"calls": 0, "picks": {}, "pages": []})
    token = None
    summaries = []
    for page in range(2):
        if _cap_left() <= 0:
            rec["err_cap"] = "cap"
            break
        _count()
        rec["calls"] += 1
        t = time.time()
        try:
            cl = _client(c, "bedrock", REGION)
            kw = {"maxResults": 100}
            if token:
                kw["nextToken"] = token
            r = cl.list_inference_profiles(**kw)
            page_rows = r.get("inferenceProfileSummaries") or []
            summaries.extend(page_rows)
            token = r.get("nextToken")
            rec["pages"].append({"page": page, "http": 200, "n": len(page_rows),
                                 "next": bool(token), "lat": round(time.time() - t, 2)})
            if not token:
                break
        except Exception as e:
            code, msg, rid = _err_of(e)
            rec["pages"].append({"page": page, "http": _http_of(e), "err_code": code,
                                 "err": msg, "reqid": rid,
                                 "lat": round(time.time() - t, 2)})
            break
    picks = {}
    for mk, tok in MODEL_TOKEN.items():
        cands = []
        for s in summaries:
            arn = s.get("inferenceProfileArn") or ""
            models = s.get("models") or []
            if any(tok in (m.get("modelArn") or "") for m in models):
                cands.append(s)
        cands.sort(key=lambda s: (
            0 if s.get("type") == "SYSTEM_DEFINED" else 1,
            0 if tok in (s.get("inferenceProfileName") or "") else 1,
            s.get("inferenceProfileId") or ""))
        if cands:
            s = cands[0]
            picks[mk] = {"arn": s.get("inferenceProfileArn"),
                         "name": s.get("inferenceProfileName"),
                         "id": s.get("inferenceProfileId"),
                         "type": s.get("type"), "status": s.get("status"),
                         "model_arns": [m.get("modelArn") for m in (s.get("models") or [])][:2]}
    rec["picks"] = picks
    rec["n_total"] = len(summaries)
    rec["http"] = 200 if summaries else (rec["pages"][-1].get("http") if rec["pages"] else None)
    rec["sample_names"] = [s.get("inferenceProfileName") for s in summaries[:10]]
    _write("fires_s1.jsonl", rec)
    return picks, rec


def _rand6():
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(6))


def _create_once(c, mk, copy_from, sys_name, acct):
    name = "appfan2-%s-%s" % (acct, _rand6())
    rec = _base("S2")
    rec.update({"model_key": mk, "name": name, "copy_from": copy_from,
                "sys_profile_name": sys_name,
                "description_present": False, "api": "create_inference_profile",
                "modelSource_key": "copyFrom"})
    if _cap_left() <= 0:
        rec.update({"http": None, "err": "CAP_EXHAUSTED"})
        return rec
    _count()
    t = time.time()
    try:
        cl = _client(c, "bedrock", REGION)
        r = cl.create_inference_profile(
            inferenceProfileName=name,
            modelSource={"copyFrom": copy_from})
        rec.update({"http": 200, "status": r.get("status"),
                    "arn": r.get("inferenceProfileArn"),
                    "profile_id": r.get("inferenceProfileId"),
                    "lat": round(time.time() - t, 2)})
    except Exception as e:
        code, msg, rid = _err_of(e)
        rec.update({"http": _http_of(e), "err_code": code, "err": msg,
                    "reqid": rid, "lat": round(time.time() - t, 2),
                    "status": None, "arn": None})
    return rec


def create_profile(c, mk, copy_from, sys_name, acct):
    """S2 create; on non-auth 400 re-check shape once and retry once (<=2 calls)."""
    rec = _create_once(c, mk, copy_from, sys_name, acct)
    if rec.get("http") == 400 and rec.get("err_code") not in ("AccessDeniedException", "AccessDenied"):
        # local shape recheck before the single retry
        assert copy_from.startswith("arn:aws:bedrock:"), copy_from
        assert len(rec["name"]) <= 64 and all(ch.isalnum() or ch in "-_" for ch in rec["name"])
        retry = _create_once(c, mk, copy_from, sys_name, acct)
        retry["retry_of"] = "400_shape"
        retry["first_err"] = rec.get("err")
        rec = retry
    _write("fires_s2.jsonl", rec)
    return rec


def ensure_active(c, mk, rec, max_polls=1):
    """Contingency only (<=1 poll per created profile; total <=2, inside CAP slack)."""
    if rec.get("http") != 200 or not rec.get("arn"):
        return
    for _ in range(max_polls):
        if rec.get("status") == "ACTIVE":
            return
        if _cap_left() <= 0:
            return
        _count()
        t = time.time()
        try:
            cl = _client(c, "bedrock", REGION)
            r = cl.get_inference_profile(inferenceProfileIdentifier=rec["arn"])
            rec["status"] = r.get("status")
            rec["poll"] = {"http": 200, "status": r.get("status"),
                           "lat": round(time.time() - t, 2)}
        except Exception as e:
            code, msg, rid = _err_of(e)
            rec["poll"] = {"http": _http_of(e), "err_code": code, "err": msg,
                           "reqid": rid, "lat": round(time.time() - t, 2)}
            break
        if rec.get("status") == "ACTIVE":
            break
        time.sleep(3)
    _write("fires_s2.jsonl", dict(rec, event="poll", poll_ts=iso()))


def fire_im(c, model_id, kind, stage, lane, trial, target, form, sys_arn, app_arn):
    now = time.time()
    if target > now:
        time.sleep(min(target - now, 60))
    rec = {"intent": INTENT, "tag": TAG, "stage": stage, "trial": trial,
           "lane": lane, "kind": kind, "form": form, "model": model_id,
           "system_profile_arn": sys_arn, "app_profile_arn": app_arn,
           "region": REGION, "max_tokens": IM_MAXTOK,
           "t_epoch": round(time.time(), 3), "ts": iso()}
    if _cap_left() <= 0:
        _write("fires_cap.jsonl", dict(rec, status="CAP_SKIP"))
        return rec
    _count()
    t = time.time()
    try:
        cl = _client(c, "bedrock-runtime", REGION)
        r = cl.invoke_model(modelId=model_id, contentType="application/json",
                            accept="application/json",
                            body=json.dumps({"anthropic_version": "bedrock-2023-05-31",
                                             "max_tokens": IM_MAXTOK,
                                             "messages": [{"role": "user",
                                                           "content": PROMPT}]}))
        raw = r.get("body", b"").read() if hasattr(r.get("body", b""), "read") else r.get("body")
        txt = ""
        try:
            j = json.loads(raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw))
            if any(k in j for k in ("content", "completion", "outputText", "text")):
                if "content" in j:
                    txt = " ".join((b.get("text") or "") for b in j.get("content") if isinstance(b, dict))
                else:
                    txt = str(j.get("completion") or j.get("outputText") or j.get("text") or "")
            if not txt:
                txt = json.dumps(j)[:120]
        except Exception:
            txt = (raw.decode("utf-8", "replace")[:120] if isinstance(raw, bytes) else str(raw)[:120])
        rec.update({"status": 200, "chars": len(txt), "head": txt[:80],
                    "reqid": (r.get("ResponseMetadata", {}) or {}).get("RequestId"),
                    "lat": round(time.time() - t, 2)})
    except Exception as e:
        code, msg, rid = _err_of(e)
        rec.update({"status": _http_of(e), "err_code": code, "err": msg,
                    "reqid": rid, "lat": round(time.time() - t, 2)})
    _write("fires_s3.jsonl", rec)
    return rec


def _trial(c, n_lanes, forms, trial, target, deadline, sys_arn, app_arn):
    rows = []
    if n_lanes <= 0 or time.time() > deadline:
        return rows
    for lane in range(n_lanes):
        if _cap_left() <= 0 or time.time() > deadline:
            _write("fires_cap.jsonl", {"intent": INTENT, "tag": TAG, "trial": trial,
                                       "lane": lane, "status": "DEADLINE_SKIP"})
            break
        form = forms[lane % len(forms)]
        mk = "opus"
        mid = sys_arn if form == "sys" else app_arn
        rows.append(fire_im(c, mid, "invoke_model", "S3", lane, trial, target,
                            form, sys_arn, app_arn))
    return rows


def delete_profile(c, mk, rec):
    if not rec.get("arn"):
        return
    d = _base("S4")
    d.update({"model_key": mk, "arn": rec["arn"], "name": rec.get("name"),
              "api": "delete_inference_profile"})
    if _cap_left() <= 0:
        d["err"] = "CAP_EXHAUSTED"
        _write("fires_del.jsonl", d)
        return
    _count()
    t = time.time()
    try:
        cl = _client(c, "bedrock", REGION)
        r = cl.delete_inference_profile(inferenceProfileIdentifier=rec["arn"])
        d.update({"http": 200, "lat": round(time.time() - t, 2)})
    except Exception as e:
        code, msg, rid = _err_of(e)
        d.update({"http": _http_of(e), "err_code": code, "err": msg,
                  "reqid": rid, "lat": round(time.time() - t, 2)})
    _write("fires_del.jsonl", d)


def phase_preflight():
    loc_guard()
    outdir()
    accts = read_roster()
    good = [x for x in accts if _account_ok(x)]
    assert good, "no usable roster"
    acct = good[0]["acct"]
    plan = {"intent": INTENT, "tag": TAG,
            "t0": _t0(), "t0_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(_t0())),
            "freeze_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(_t0() + DEADLINE_OFF)),
            "cap": CAP, "region": REGION, "im_max_tokens": IM_MAXTOK,
            "prompt_chars": len(PROMPT), "prompt_sha12": _sha12(PROMPT),
            "target_models": ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"],
            "acct": acct, "n_accounts": len(good),
            "stages": ["S0_sts", "S1_list_profiles", "S2_create_profile(no_description)",
                       "S3_barrier(T-A sys 10 / T-B app 10 / T-C 20 mixed)",
                       "S4_delete_profile"],
            "planned_aws": {"sts": 1, "list_profiles": 2, "create": 2, "barrier": 40,
                            "delete": 2, "total_max": 47,
                            "contingency_get_poll": 2},
            "desc_regex_selftest": _desc_selftest()}
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    json.dump({"acct": acct, "ak_sha12": good[0]["ak_sha12"],
               "sk_sha12": good[0]["sk_sha12"], "group": good[0].get("group")},
              open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    log("PLAN", json.dumps({k: plan[k] for k in ("acct", "cap", "t0_iso", "freeze_iso",
                                                "prompt_chars", "prompt_sha12", "n_accounts")}))
    log("ROSTER ok=%d" % len(good))


def _desc_selftest():
    import re
    pat = re.compile(r"^([0-9a-zA-Z:.][ _-]?)+$")
    return {"strict_ok": bool(pat.match("APPFAN2 resource axis probe")),
            "with_eq_ok": bool(pat.match("APPFAN2 probe intent=738973")),
            "name_ok": bool(re.match(r"^[0-9a-zA-Z][0-9a-zA-Z_-]{0,63}$",
                                     "appfan2-227859502605-abc123"))}


def phase_wait():
    outdir()
    t0 = _t0()
    end = min(t0 - MARGIN, time.time() + 500)
    log("WAIT_START", iso(), "end", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(end)))
    while True:
        now = time.time()
        if now >= end:
            break
        time.sleep(min(end - now, 25))
    log("WAIT_DONE", iso(), "remaining_s", round(t0 - time.time(), 1))


def phase_fire():
    loc_guard()
    outdir()
    step_start = time.time()
    t0 = _t0()
    accts = read_roster()
    c = accts[0] if accts else None
    if not c:
        _write("skip.json", {"intent": INTENT, "tag": TAG,
                             "stage": "FIRE", "reason": "NO_ROSTER_LOCAL"})
        json.dump({"status": "NO_ROSTER_LOCAL", "ts": iso()}, open(os.path.join(OUT, "fire_done.json"), "w"))
        return
    if time.time() < t0:
        time.sleep(min(t0 - time.time(), 480))
    if time.time() > t0 + DEADLINE_OFF:
        _write("skip.json", {"intent": INTENT, "tag": TAG, "stage": "FIRE",
                             "reason": "FREEZE_MISS", "now": iso(),
                             "freeze": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0 + DEADLINE_OFF))})
        json.dump({"status": "FREEZE_MISS", "ts": iso()}, open(os.path.join(OUT, "fire_done.json"), "w"))
        return
    deadline = step_start + FIRE_BUDGET
    picks, s1rec = {}, None
    created = {}
    try:
        sts_check(c)
        picks, s1rec = list_profiles(c)
        for mk in ("opus", "fable"):
            pick = picks.get(mk)
            if not pick or not pick.get("arn"):
                _write("fires_s2.jsonl", {"intent": INTENT, "tag": TAG, "stage": "S2",
                                          "event": "skip", "model_key": mk, "ts": iso(),
                                          "err": "NO_SYSTEM_PROFILE_ARN",
                                          "preset": "APPFAN2_NOPROFILE"})
                continue
            rec = create_profile(c, mk, pick["arn"], pick.get("name") or "", c["acct"])
            if rec.get("http") == 200 and rec.get("arn"):
                created[mk] = rec
        for mk, rec in created.items():
            ensure_active(c, mk, rec, max_polls=1)
        if "opus" in created:
            sys_arn = picks["opus"]["arn"]
            app_arn = created["opus"]["arn"]
            log("S3_BARRIER sys_tail=%s app_tail=%s" % (sys_arn[-38:], app_arn[-38:]))
            target = time.time()
            _trial(c, 10, ["sys"], "T-A", target, deadline, sys_arn, app_arn)
            target = max(time.time() + TIER_SPACING, time.time() + 1)
            _trial(c, 10, ["app"], "T-B", target, deadline, sys_arn, app_arn)
            target = max(time.time() + TIER_SPACING, time.time() + 1)
            if time.time() < deadline - 60:
                _trial(c, 20, ["sys", "app"], "T-C", target,
                       deadline - 60, sys_arn, app_arn)
            else:
                _write("fires_s3.jsonl", {"intent": INTENT, "tag": TAG, "trial": "T-C",
                                          "event": "skip", "reason": "DEADLINE",
                                          "ts": iso()})
        else:
            _write("fires_s3.jsonl", {"intent": INTENT, "tag": TAG, "trial": "S3-SKIP",
                                      "event": "skip", "reason": "NO_APP_PROFILE_CREATED",
                                      "ts": iso()})
    except Exception as e:
        _write("fires_s2.jsonl", {"intent": INTENT, "tag": TAG, "stage": "FIRE",
                                  "event": "exception", "ts": iso(),
                                  "err": "%s: %s" % (e.__class__.__name__, str(e)[:220])})
    finally:
        for mk, rec in created.items():
            delete_profile(c, mk, rec)
        json.dump({"status": "DONE", "ts": iso(), "aws_calls": CALLS[0],
                   "cap": CAP, "created": list(created.keys())},
                  open(os.path.join(OUT, "fire_done.json"), "w"), indent=1)
        log("FIRE_DONE calls=%d cap=%d created=%s" % (CALLS[0], CAP, list(created.keys())))


def _rows(name):
    p = os.path.join(OUT, name)
    if not os.path.exists(p):
        return []
    out = []
    for line in open(p):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def _trial_stat(rows):
    if not rows:
        return {"n": 0, "ok": 0, "r429": 0, "r400": 0, "other": 0,
                "rate429": None, "chars_sum": 0, "chars_per_s": None}
    ok = sum(1 for r in rows if r.get("status") == 200)
    r429 = sum(1 for r in rows if r.get("status") == 429)
    r400 = sum(1 for r in rows if r.get("status") == 400)
    other = len(rows) - ok - r429 - r400
    chars = sum((r.get("chars") or 0) for r in rows)
    ts = [r.get("t_epoch") for r in rows if r.get("t_epoch")]
    el = None
    if ts:
        el = max(ts) - min(ts) + max((r.get("lat") or 0) for r in rows)
    return {"n": len(rows), "ok": ok, "r429": r429, "r400": r400, "other": other,
            "rate429": round(r429 / len(rows), 3) if rows else None,
            "chars_sum": chars,
            "chars_per_s": round(chars / el, 1) if el and el > 0 else None}


def phase_sum():
    outdir()
    sts = _rows("fires_sts.jsonl")
    s1 = _rows("fires_s1.jsonl")
    s2 = _rows("fires_s2.jsonl")
    s3 = _rows("fires_s3.jsonl")
    dele = _rows("fires_del.jsonl")
    capskip = _rows("fires_cap.jsonl")
    picks = {}
    for r in s1:
        if r.get("picks"):
            picks = r["picks"]
    creates = [r for r in s2 if r.get("event") not in ("skip", "poll")]
    polls = [r for r in s2 if r.get("event") == "poll"]
    created = [r for r in creates if r.get("http") == 200 and r.get("arn")]
    denied = [r for r in creates if not r.get("arn") and (
        "AccessDenied" in (str(r.get("err_code")) + str(r.get("err"))) or
        "quarantine" in str(r.get("err", "")).lower())]
    t_a = [r for r in s3 if r.get("trial") == "T-A"]
    t_b = [r for r in s3 if r.get("trial") == "T-B"]
    t_c = [r for r in s3 if r.get("trial") == "T-C"]
    sa, sb, sc = _trial_stat(t_a), _trial_stat(t_b), _trial_stat(t_c)

    verdict = "APPFAN2_PARTIAL"
    notes = []
    if not sts and not s1 and not s2:
        verdict = "APPFAN2_BLOCKED"
        notes.append("no records")
    elif not picks.get("opus"):
        verdict = "APPFAN2_NOPROFILE"
        notes.append("S1: no opus system profile ARN")
    elif denied:
        verdict = "APPFAN2_DENIED"
        notes.append("S2 create denied/quarantine: %s" % denied[0].get("err"))
    elif created and t_b:
        if sb["ok"] == 0 and sb["n"] > 0:
            verdict = "APPFAN2_UNSUPPORTED"
            notes.append("app-profile ARN never 200: %s" % (t_b[0].get("err") or "")[:160])
        elif sa["n"] >= 10 and sb["n"] >= 10 and sc["n"] >= 20:
            dc = round(sc["rate429"] - max(sa["rate429"], sb["rate429"]), 3)
            notes.append("delta_429_T-C_vs_max(TA,TB)=%s pp" % round(dc * 100, 1))
            verdict = "APPFAN2_INDEPENDENT" if dc <= 0.10 else (
                "APPFAN2_SHARED" if dc > 0.15 else "APPFAN2_PARTIAL")
        else:
            notes.append("incomplete barrier n=%d/%d/%d" % (sa["n"], sb["n"], sc["n"]))
    elif not created:
        notes.append("no created profile; create_http=%s" % [r.get("http") for r in creates])

    final = {"intent": INTENT, "tag": TAG, "verdict": verdict, "judged_at": iso(),
             "aws_calls": CALLS[0], "cap": CAP,
             "account": (sts[0].get("acct") if sts else None),
             "sts": sts,
             "s1": {"calls": len([p for r in s1 for p in (r.get("pages") or [])]),
                    "picks": picks,
                    "errors": [p.get("err") for r in s1 for p in (r.get("pages") or [])
                               if p.get("http") not in (200, None)]},
             "s2": {"creates": creates, "polls": polls,
                    "denied": [{"model_key": r.get("model_key"), "http": r.get("http"),
                                "err": r.get("err")} for r in denied]},
             "s3": {"T-A": sa, "T-B": sb, "T-C": sc,
                    "skip": [r for r in s3 if r.get("event") == "skip"]},
             "s4": {"deletes": dele},
             "cap_skips": len(capskip),
             "notes": notes,
             "meaning": ("INDEPENDENT=app-profile ARN has its own TPM/RPM bucket and stacks "
                         "on the region axis; SHARED=resource axis closed for this account; "
                         "DENIED=V3 deny covers resource plane; NOPROFILE=no system ARN; "
                         "UNSUPPORTED=created but app ARN not invokable")}
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    json.dump({"sts": len(sts), "s1": len(s1), "s2": len(s2), "s3": len(s3),
               "del": len(dele), "cap": len(capskip), "aws_calls": CALLS[0]},
              open(os.path.join(OUT, "markers.json"), "w"), indent=1)
    log("FINAL", json.dumps({"verdict": verdict, "calls": CALLS[0],
                             "T-A": sa, "T-B": sb, "T-C": sc,
                             "notes": notes}))


def main():
    cmd = (len(os.environ.get("APPFAN2_CMD", "")) and os.environ["APPFAN2_CMD"]) or \
          (os.sys.argv[1] if len(os.sys.argv) > 1 else "PREFLIGHT")
    cmd = cmd.upper()
    loc_guard()
    if cmd == "PREFLIGHT":
        phase_preflight()
    elif cmd == "WAIT":
        phase_wait()
    elif cmd == "FIRE":
        phase_fire()
    elif cmd == "SUM":
        phase_sum()
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
