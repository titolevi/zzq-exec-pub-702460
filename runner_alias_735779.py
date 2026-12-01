#!/usr/bin/env python3
"""IM-PROFILE-ALIAS-1 runner (intent 735779).

Single-job runner, phases selected by argv[1]:
  PREFLIGHT | WAIT | STS | P1 | P2 | P3 | P4 | SUM

Goal: on the 59-account fleet (N41 39 + MASSFLEET 20, AGENT-ACT-7 & RORATE-2 dead excluded),
measure acceptance of IM-plane inference-profile aliases (us./global./eu./apac. + -v1:0
variants, real IDs via ListInferenceProfiles when permitted) for
anthropic.claude-opus-5-5 / anthropic.claude-fable-5-2, then discriminate quota buckets
(alias vs bare modelId same-instant 10/10 lanes; global vs bare same-instant 100 vs 100).

Discipline: per-fire provenance (status/err/chars/reqid/lat off), no retries, total AWS
calls capped by FIRES_CAP (<=380, hard 400), plaintext keys never logged (acct_sha12 only).
"""
import hashlib
import json
import os
import re
import sys
import threading
import time
from datetime import datetime, timezone

PHASE = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
OUT = os.environ.get("OUT_DIR", "out")
os.makedirs(OUT, exist_ok=True)
TAG = "ALIAS"
INTENT = 735779
REGION = "us-east-1"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
PROMPT = "Reply with the single word OK and nothing else."
PREFIXES = ["us.", "global.", "eu.", "apac."]
EXTRA_SUFFIX = [("us.", "-v1:0"), ("global.", "-v1:0")]
CAP_FIRES = int(os.environ.get("FIRES_CAP", "380"))

FIRES = os.path.join(OUT, "fires_alias.jsonl")
STS_F = os.path.join(OUT, "fires_sts.jsonl")
CTL_F = os.path.join(OUT, "fires_ctl.jsonl")
PLAN_F = os.path.join(OUT, "plan.json")
P1_F = os.path.join(OUT, "p1.json")
P2_F = os.path.join(OUT, "p2.json")
P3_F = os.path.join(OUT, "p3.json")
P4_F = os.path.join(OUT, "p4.json")
FINAL_F = os.path.join(OUT, "FINAL.json")
PER_ACCT_F = os.path.join(OUT, "per_acct.json")
IOLOCK = threading.Lock()


def nowiso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def load_cands():
    raw = os.environ.get("ALIAS_KEYS", "")
    if not raw:
        raise SystemExit("ALIAS_KEYS missing")
    d = json.loads(raw)
    cands = d.get("cands") if isinstance(d, dict) else d
    cands = sorted(cands, key=lambda c: c["acct"])
    assert len(cands) == 59, "cands n=%d != 59" % len(cands)
    return cands


def count_file(p):
    if not os.path.exists(p):
        return 0
    with open(p) as f:
        return sum(1 for line in f if line.strip())


def count_fires():
    return count_file(FIRES)


def budget_left():
    return CAP_FIRES - count_fires()


def append_jsonl(p, rec):
    with IOLOCK:
        with open(p, "a") as f:
            f.write(json.dumps(rec) + "\n")


def _client(kind, cand, region=REGION, pool=12):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=8, read_timeout=70, max_pool_connections=pool)
    kw = dict(region_name=region, aws_access_key_id=cand["ak"],
              aws_secret_access_key=cand["sk"], config=cfg)
    return boto3.client(kind, **kw)


def classify_exc(e):
    code = None
    status = 0
    msg = str(e)[:300]
    try:
        from botocore.exceptions import ClientError
        if isinstance(e, ClientError):
            er = e.response.get("Error", {}) or {}
            code = er.get("Code") or er.get("code")
            msg = (er.get("Message") or msg)[:300]
            status = int((e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0)
    except Exception:
        pass
    if code is None:
        code = type(e).__name__
    return status, code, msg


def is_429(rec):
    return rec.get("http") == 429 or (rec.get("err_code") or "") in (
        "ThrottlingException", "TooManyRequestsException", "ServiceQuotaExceededException")


def is_200(rec):
    return rec.get("http") == 200 and (rec.get("chars") or 0) > 0


def invoke(cand, model_id, model_tag, phase, lane=0, arm="", client=None, t0=None, max_tokens=64):
    c = client or _client("bedrock-runtime", cand)
    t_start = time.time()
    rec = {"ts": nowiso(), "phase": phase, "acct": cand["acct"],
           "acct_sha12": cand.get("ak_sha12", ""), "region": REGION,
           "model_id": model_id, "model_tag": model_tag, "lane": lane, "arm": arm,
           "t0_epoch": round(t0, 3) if t0 else None,
           "t_start": round(t_start, 3),
           "off": round(t_start - t0, 3) if t0 else None}
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                       "messages": [{"role": "user",
                                     "content": [{"type": "text", "text": PROMPT}]}]}).encode()
    try:
        resp = c.invoke_model(modelId=model_id, body=body,
                              contentType="application/json", accept="application/json")
        raw = resp["body"].read()
        j = json.loads(raw.decode("utf-8", "replace"))
        txt = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
        usage = j.get("usage") or {}
        rec.update(http=200, chars=len(txt), out_tokens=usage.get("output_tokens"),
                   stop=j.get("stop_reason"),
                   reqid=(resp.get("ResponseMetadata") or {}).get("RequestId"))
    except Exception as e:
        status, code, msg = classify_exc(e)
        rec.update(http=status, err_code=code, err_msg=msg)
    rec["lat"] = round(time.time() - t_start, 2)
    append_jsonl(FIRES, rec)
    return rec


def ctl_call(cand, api, **kw):
    from boto3 import client as bclient  # noqa: F401 (import guard)
    out = {"ts": nowiso(), "acct": cand["acct"], "acct_sha12": cand.get("ak_sha12", ""),
           "api": api, "region": REGION}
    try:
        bc = _client("bedrock", cand)
        fn = getattr(bc, api)
        try:
            r = fn(**kw)
        except TypeError:
            r = fn()
        out["http"] = 200
        if api == "list_inference_profiles":
            summ = r.get("inferenceProfileSummaries") or []
            out["count"] = len(summ)
            matched = []
            for s in summ:
                blob = json.dumps(s)[:2000]
                if re.search(r"opus-5-5|fable-5-2", blob, re.I):
                    matched.append({"id": s.get("inferenceProfileId"),
                                    "arn": s.get("inferenceProfileArn"),
                                    "name": s.get("inferenceProfileName"),
                                    "status": s.get("status"), "type": s.get("type"),
                                    "models": s.get("models")})
            out["matched"] = matched[:20]
        else:
            out["summary"] = json.dumps(r)[:1500]
    except Exception as e:
        status, code, msg = classify_exc(e)
        out.update(http=status, err_code=code, err_msg=msg)
    append_jsonl(CTL_F, out)
    return out


def rate(recs, arm):
    rs = [r for r in recs if r and r.get("arm") == arm]
    n = len(rs)
    n200 = sum(1 for r in rs if is_200(r))
    n429 = sum(1 for r in rs if is_429(r))
    codes = {}
    for r in rs:
        c = "200" if is_200(r) else (r.get("err_code") or "?")
        codes[c] = codes.get(c, 0) + 1
    return {"n": n, "n200": n200, "n429": n429,
            "rate200": round(n200 / n, 3) if n else None,
            "rate429": round(n429 / n, 3) if n else None, "codes": codes}


def barrier(items, t0, phase, clients):
    res = [None] * len(items)

    def work(i, it):
        w = t0 - time.time()
        if w > 0:
            time.sleep(w)
        res[i] = invoke(it["cand"], it["model_id"], it["model_tag"], phase,
                        lane=it["lane"], arm=it["arm"],
                        client=clients[it["cand"]["acct"]], t0=t0)

    ths = [threading.Thread(target=work, args=(i, it)) for i, it in enumerate(items)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=180)
    return res


def phase_preflight():
    cands = load_cands()
    plan = {"ts": nowiso(), "intent": INTENT, "tag": TAG, "region": REGION,
            "n": len(cands), "groups": {g: sum(1 for c in cands if c.get("group") == g)
                                        for g in {c.get("group") for c in cands}},
            "models": {"opus": MODEL_OPUS, "fable": MODEL_FABLE},
            "phases": {
                "P1": "control-plane list_inference_profiles (<=4 ctl calls) + bare control "
                      "(opus+fable x1) + alias forms once each (<=12 on c0, retry <=12 on c0/c1)",
                "P2": "top6 accts x accepted forms x opus+fable, <=48",
                "P3": "3 accts same-instant 10 bare vs 10 alias (opus/fable/global) = 60",
                "P4": "10 accts x10 global vs 10 accts x10 bare = 200 (only if P3 hints independent)",
            },
            "cap_fires": CAP_FIRES, "first6": [c["acct"] for c in cands[:6]],
            "p3_accts": [c["acct"] for c in cands[6:9]],
            "p4_global_accts": [c["acct"] for c in cands[9:19]],
            "p4_bare_accts": [c["acct"] for c in cands[19:29]]}
    json.dump(plan, open(PLAN_F, "w"), indent=1)
    print("PREFLIGHT_OK n=%d groups=%s first6=%s" % (
        plan["n"], plan["groups"], plan["first6"]))
    print("p3=%s p4g=%s p4b=%s" % (plan["p3_accts"], plan["p4_global_accts"], plan["p4_bare_accts"]))


def phase_wait():
    t0 = int(float(os.environ.get("T0_EPOCH", "0") or 0))
    off = int(os.environ.get("WAIT_OFF", "0") or 0)
    target = t0 + off
    if not target:
        print("WAIT_NO_T0"); return
    deadline = time.time() + 550
    while time.time() < target and time.time() < deadline:
        time.sleep(min(20, max(1, target - time.time())))
    print("WAIT_DONE now=%s target_epoch=%d reached=%s" %
          (nowiso(), target, time.time() >= target))


def too_early():
    t0 = int(float(os.environ.get("T0_EPOCH", "0") or 0))
    return bool(t0) and time.time() < t0 - 30


def phase_sts():
    if too_early():
        print("STS_SKIP_TOO_EARLY"); return
    cands = load_cands()
    out = []
    for cand in cands[:2]:
        rec = {"ts": nowiso(), "acct": cand["acct"], "acct_sha12": cand.get("ak_sha12", "")}
        try:
            import boto3
            from botocore.config import Config
            sts = boto3.client("sts", region_name=REGION, aws_access_key_id=cand["ak"],
                               aws_secret_access_key=cand["sk"],
                               config=Config(retries={"max_attempts": 0}, connect_timeout=8,
                                             read_timeout=25))
            r = sts.get_caller_identity()
            rec.update(ok=True, account=r.get("Account"), arn=r.get("Arn"))
        except Exception as e:
            status, code, msg = classify_exc(e)
            rec.update(ok=False, http=status, err_code=code, err_msg=msg)
        append_jsonl(STS_F, rec)
        out.append(rec)
    print("STS", json.dumps([{k: r.get(k) for k in ("acct_sha12", "ok", "account", "err_code")}
                             for r in out]))


def derive_forms(matched):
    forms = []
    seen = set()
    for m in matched:
        pid = m.get("id") or m.get("arn")
        if not pid or pid in seen:
            continue
        blob = json.dumps(m).lower()
        mt = "fable" if "fable-5-2" in blob or "fable" in blob else (
            "opus" if "opus-5-5" in blob or "opus" in blob else None)
        if mt is None:
            continue
        seen.add(pid)
        forms.append({"form": pid, "model_tag": mt, "src": "list"})
        if len(forms) >= 6:
            break
    if forms:
        return forms
    for mt, base in (("opus", MODEL_OPUS), ("fable", MODEL_FABLE)):
        for pre in PREFIXES:
            forms.append({"form": pre + base, "model_tag": mt, "src": "cand"})
        for pre, suf in EXTRA_SUFFIX:
            forms.append({"form": pre + base + suf, "model_tag": mt, "src": "cand"})
    return forms


def phase_p1():
    if too_early():
        print("P1_SKIP_TOO_EARLY"); return
    cands = load_cands()
    p1 = {"ts": nowiso(), "ctl": [], "profile_detail": [], "bare": [], "forms": [],
          "accepted": [], "notes": []}
    c0, c1 = cands[0], cands[1]
    ctl0 = ctl_call(c0, "list_inference_profiles", maxResults=100)
    p1["ctl"].append(ctl0)
    matched = ctl0.get("matched") or []
    if not matched and ctl0.get("http") != 200:
        ctl1 = ctl_call(c1, "list_inference_profiles", maxResults=100)
        p1["ctl"].append(ctl1)
        matched = ctl1.get("matched") or []
    for mt in ("opus-5-5", "fable-5-2"):
        for m in matched:
            if mt in json.dumps(m).lower():
                g = ctl_call(c0, "get_inference_profile",
                             inferenceProfileIdentifier=(m.get("id") or m.get("arn")))
                p1["profile_detail"].append(g)
                break
    # bare IM control (2 fires) — attribute alias result vs account gate
    for mt, mid in (("opus", MODEL_OPUS), ("fable", MODEL_FABLE)):
        p1["bare"].append(invoke(c0, mid, mt, "P1", lane=0, arm="bare"))
    time.sleep(0.8)
    forms = derive_forms(matched)
    p1["forms_spec"] = forms
    if budget_left() < len(forms) + 2:
        p1["notes"].append("BUDGET_STOP_BEFORE_FORMS")
        json.dump(p1, open(P1_F, "w"), indent=1); print("P1_ABORT_BUDGET"); return

    def fire_forms(cand):
        recs = []
        for fdef in forms:
            if budget_left() <= 0:
                break
            rec = invoke(cand, fdef["form"], fdef["model_tag"], "P1", lane=0, arm="alias")
            rec["form_src"] = fdef["src"]
            recs.append(rec)
            time.sleep(0.6)
        return recs

    recs = fire_forms(c0)
    accepted = [r["model_id"] for r in recs if is_200(r)]
    if not accepted:
        recs2 = fire_forms(c1)
        recs.extend(recs2)
        accepted = [r["model_id"] for r in recs if is_200(r)]
        p1["notes"].append("retried_on_c1")
    p1["forms"] = recs
    p1["accepted"] = sorted(set(accepted))
    json.dump(p1, open(P1_F, "w"), indent=1)
    summary = {}
    for r in recs:
        k = "%s|%s" % (r.get("model_tag"), r.get("err_code") or ("200" if is_200(r) else "?"))
        summary[k] = summary.get(k, 0) + 1
    print("P1_DONE accepted=%s summary=%s bare=%s" % (
        p1["accepted"], summary,
        [{k: r.get(k) for k in ("model_tag", "http", "err_code", "chars")} for r in p1["bare"]]))
    for c in p1["ctl"]:
        print("CTL", {k: c.get(k) for k in ("acct_sha12", "api", "http", "count", "err_code", "err_msg")})


def p2_form_list(p1):
    accepted = p1.get("accepted") or []
    spec = {f["form"]: f for f in (p1.get("forms_spec") or [])}
    out = []
    for mid in accepted:
        src = (spec.get(mid) or {}).get("src", "cand")
        if src == "list":
            mt = (spec.get(mid) or {}).get("model_tag", "opus")
            out.append({"model_id": mid, "model_tag": mt, "pattern": mid})
            continue
        pat = mid
        for base in (MODEL_OPUS, MODEL_FABLE):
            idx = mid.find(base)
            if idx >= 0:
                pat = mid[:idx] + "{model}" + mid[idx + len(base):]
                break
        for mt, base in (("opus", MODEL_OPUS), ("fable", MODEL_FABLE)):
            m2 = pat.replace("{model}", base)
            out.append({"model_id": m2, "model_tag": mt, "pattern": pat})
    prio = {"global.": 0, "us.": 1, "eu.": 2, "apac.": 3}
    out.sort(key=lambda x: prio.get(x["model_id"].split(".")[0] + ".", 9))
    # dedupe
    seen = set(); ded = []
    for x in out:
        k = (x["model_id"], x["model_tag"])
        if k in seen:
            continue
        seen.add(k); ded.append(x)
    return ded


def phase_p2():
    if too_early():
        print("P2_SKIP_TOO_EARLY"); return
    cands = load_cands()
    p2 = {"ts": nowiso(), "tasks": [], "results": [], "notes": []}
    if not os.path.exists(P1_F):
        p2["notes"].append("NO_P1_FILE"); json.dump(p2, open(P2_F, "w")); print("P2_SKIP_NO_P1"); return
    p1 = json.load(open(P1_F))
    if not p1.get("accepted"):
        p2["notes"].append("NO_ACCEPTED_FORMS"); json.dump(p2, open(P2_F, "w"))
        print("P2_SKIP_NO_ACCEPTED"); return
    forms = p2_form_list(p1)[:8]
    tasks = []
    for cand in cands[:6]:
        for f in forms:
            tasks.append({"cand": cand, "model_id": f["model_id"], "model_tag": f["model_tag"],
                          "pattern": f["pattern"]})
    tasks = tasks[:48]
    p2["tasks"] = [{k: t[k] for k in ("model_id", "model_tag", "pattern")} for t in tasks]
    p2["accts"] = [c["acct"] for c in cands[:6]]
    for t in tasks:
        if budget_left() <= 0:
            p2["notes"].append("BUDGET_STOP")
            break
        rec = invoke(t["cand"], t["model_id"], t["model_tag"], "P2", lane=0, arm="alias")
        rec["pattern"] = t["pattern"]
        p2["results"].append(rec)
        time.sleep(0.6)
    json.dump(p2, open(P2_F, "w"), indent=1)
    summ = {}
    for r in p2["results"]:
        k = "%s|%s" % (r.get("model_tag"), r.get("err_code") or ("200" if is_200(r) else "?"))
        summ[k] = summ.get(k, 0) + 1
    print("P2_DONE n=%d accepted_now=%d summary=%s" % (
        len(p2["results"]), sum(1 for r in p2["results"] if is_200(r)), summ))


def _all_fires():
    if not os.path.exists(FIRES):
        return []
    out = []
    with open(FIRES) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                pass
    return out


def phase_p3():
    cands = load_cands()
    p3 = {"ts": nowiso(), "trials": [], "notes": [], "hints": [],
          "alias_form_opus": None, "alias_form_fable": None, "global_form_opus": None}
    fires = _all_fires()
    alias200 = [r for r in fires if r.get("arm") == "alias" and is_200(r)]
    if not alias200:
        p3["notes"].append("NO_ALIAS_200")
        json.dump(p3, open(P3_F, "w"), indent=1)
        print("P3_SKIP_NO_ALIAS_200")
        return

    def pick(model_tag, want_global=False):
        mids = [r["model_id"] for r in alias200 if r.get("model_tag") == model_tag]
        if want_global:
            mids = [m for m in mids if str(m).startswith("global.") or "global." in str(m)]
        for pref in ("global.", "us.", "eu.", "apac."):
            for m in mids:
                if str(m).startswith(pref):
                    return m
        return mids[0] if mids else None

    p3["alias_form_opus"] = pick("opus")
    p3["alias_form_fable"] = pick("fable")
    p3["global_form_opus"] = pick("opus", want_global=True)

    def run_trial(tag, cand, model_tag, bare_id, alias_id, kind):
        items = []
        for i in range(10):
            items.append({"cand": cand, "arm": "bare", "model_id": bare_id,
                          "model_tag": model_tag, "lane": i})
        for i in range(10):
            items.append({"cand": cand, "arm": "alias", "model_id": alias_id,
                          "model_tag": model_tag, "lane": 10 + i})
        cl = {cand["acct"]: _client("bedrock-runtime", cand, pool=25)}
        t0 = time.time() + 2.5
        res = barrier(items, t0, "P3", cl)
        st = {"trial": tag, "kind": kind, "acct": cand["acct"],
              "acct_sha12": cand.get("ak_sha12", ""), "model_tag": model_tag,
              "bare_model": bare_id, "alias_model": alias_id,
              "bare": rate(res, "bare"), "alias": rate(res, "alias"),
              "t0": round(t0, 3), "unfinished": sum(1 for r in res if r is None)}
        return st

    if p3["alias_form_opus"]:
        p3["trials"].append(run_trial("A", cands[6], "opus", MODEL_OPUS,
                                      p3["alias_form_opus"], "opus_bare_vs_alias"))
        time.sleep(3)
    if p3["alias_form_fable"]:
        p3["trials"].append(run_trial("B", cands[7], "fable", MODEL_FABLE,
                                      p3["alias_form_fable"], "fable_bare_vs_alias"))
        time.sleep(3)
    if p3["global_form_opus"]:
        p3["trials"].append(run_trial("C", cands[8], "opus", MODEL_OPUS,
                                      p3["global_form_opus"], "global_vs_bare"))
    else:
        p3["notes"].append("SKIP_TRIAL_C_NO_GLOBAL_ACCEPTED")
    for t in p3["trials"]:
        b, a = t["bare"], t["alias"]
        d200 = round((a["rate200"] or 0) - (b["rate200"] or 0), 3)
        d429 = round((b["rate429"] or 0) - (a["rate429"] or 0), 3)
        if d200 >= 0.3 or d429 >= 0.3:
            v = "hint_independent"
        elif abs(d200) < 0.15 and abs((a["rate429"] or 0) - (b["rate429"] or 0)) < 0.15:
            v = "consistent_same"
        else:
            v = "unclear"
        p3["hints"].append({"trial": t["trial"], "kind": t["kind"],
                            "d200": d200, "d429": d429, "verdict": v})
    json.dump(p3, open(P3_F, "w"), indent=1)
    print("P3_DONE trials=%d hints=%s forms=%s" % (
        len(p3["trials"]), p3["hints"],
        {k: p3[k] for k in ("alias_form_opus", "alias_form_fable", "global_form_opus")}))


def phase_p4():
    cands = load_cands()
    p4 = {"ts": nowiso(), "skipped": None, "comparison": None, "notes": []}
    if not os.path.exists(P3_F):
        p4["skipped"] = "NO_P3_FILE"; json.dump(p4, open(P4_F, "w")); print("P4_SKIP_NO_P3"); return
    p3 = json.load(open(P3_F))
    hints = p3.get("hints") or []
    independent = any(h.get("verdict") == "hint_independent" for h in hints)
    gform = p3.get("global_form_opus")
    if not independent:
        p4["skipped"] = "P3_NOT_INDEPENDENT"
        json.dump(p4, open(P4_F, "w"), indent=1)
        print("P4_SKIP_NOT_INDEPENDENT hints=%s" % hints)
        return
    if not gform:
        p4["skipped"] = "NO_GLOBAL_FORM"
        json.dump(p4, open(P4_F, "w"), indent=1)
        print("P4_SKIP_NO_GLOBAL"); return
    if budget_left() < 200:
        p4["skipped"] = "BUDGET left=%d" % budget_left()
        json.dump(p4, open(P4_F, "w"), indent=1)
        print("P4_SKIP_BUDGET left=%d" % budget_left()); return
    n_g = min(10, max(0, len(cands) - 9))
    n_b = min(10, max(0, len(cands) - 19))
    items = []
    for cand in cands[9:9 + n_g]:
        for lane in range(10):
            items.append({"cand": cand, "arm": "global", "model_id": gform,
                          "model_tag": "opus", "lane": lane})
    for cand in cands[19:19 + n_b]:
        for lane in range(10):
            items.append({"cand": cand, "arm": "bare", "model_id": MODEL_OPUS,
                          "model_tag": "opus", "lane": lane})
    clients = {}
    for it in items:
        a = it["cand"]["acct"]
        if a not in clients:
            clients[a] = _client("bedrock-runtime", it["cand"], pool=14)
    t0 = time.time() + 3.0
    res = barrier(items, t0, "P4", clients)
    g = rate(res, "global")
    b = rate(res, "bare")
    d200 = round((g["rate200"] or 0) - (b["rate200"] or 0), 3)
    d429 = round((b["rate429"] or 0) - (g["rate429"] or 0), 3)
    if d200 >= 0.15 or d429 >= 0.15:
        v = "independent_capacity_path"
    elif abs(d200) < 0.15 and abs((g["rate429"] or 0) - (b["rate429"] or 0)) < 0.15:
        v = "same_bucket"
    else:
        v = "partial"
    p4["comparison"] = {"global": g, "bare": b, "d200": d200, "d429": d429,
                        "verdict": v, "t0": round(t0, 3),
                        "n_global_accts": n_g, "n_bare_accts": n_b,
                        "unfinished": sum(1 for r in res if r is None)}
    json.dump(p4, open(P4_F, "w"), indent=1)
    print("P4_DONE %s" % json.dumps(p4["comparison"]))


def phase_sum():
    fires = _all_fires()
    sts = []
    if os.path.exists(STS_F):
        sts = [json.loads(l) for l in open(STS_F) if l.strip()]
    p1 = json.load(open(P1_F)) if os.path.exists(P1_F) else {}
    p2 = json.load(open(P2_F)) if os.path.exists(P2_F) else {}
    p3 = json.load(open(P3_F)) if os.path.exists(P3_F) else {}
    p4 = json.load(open(P4_F)) if os.path.exists(P4_F) else {}
    by_phase = {}
    by_model = {}
    form_stats = {}
    per_acct = {}
    for r in fires:
        ph = r.get("phase")
        by_phase[ph] = by_phase.get(ph, 0) + 1
        mt = r.get("model_tag") or "?"
        d = by_model.setdefault(mt, {"n": 0, "n200": 0, "n429": 0, "codes": {}})
        d["n"] += 1
        if is_200(r):
            d["n200"] += 1
        if is_429(r):
            d["n429"] += 1
        c = "200" if is_200(r) else (r.get("err_code") or "?")
        d["codes"][c] = d["codes"].get(c, 0) + 1
        if r.get("arm") == "alias":
            k = "%s|%s" % (r.get("model_id"), mt)
            fs = form_stats.setdefault(k, {"n": 0, "n200": 0, "n429": 0, "codes": {}})
            fs["n"] += 1
            if is_200(r):
                fs["n200"] += 1
            if is_429(r):
                fs["n429"] += 1
            fs["codes"][c] = fs["codes"].get(c, 0) + 1
        a = r.get("acct")
        pa = per_acct.setdefault(a, {"n": 0, "n200": 0, "n429": 0})
        pa["n"] += 1
        if is_200(r):
            pa["n200"] += 1
        if is_429(r):
            pa["n429"] += 1
    alias_fires = [r for r in fires if r.get("arm") == "alias"]
    alias200 = [r for r in alias_fires if is_200(r)]
    alias_codes = {}
    for r in alias_fires:
        c = "200" if is_200(r) else (r.get("err_code") or "?")
        alias_codes[c] = alias_codes.get(c, 0) + 1
    bare_ctrl = [{k: r.get(k) for k in ("model_tag", "http", "err_code", "err_msg", "chars")}
                 for r in (p1.get("bare") or [])]
    if not alias200:
        hint = "IM_ALIAS_UNSUPPORTED"
    elif p4.get("comparison") and p4["comparison"].get("verdict"):
        v = p4["comparison"]["verdict"]
        hint = {"independent_capacity_path": "IM_ALIAS_INDEPENDENT",
                "same_bucket": "IM_ALIAS_SHARED"}.get(v, "IM_ALIAS_PARTIAL")
    else:
        hv = {h.get("verdict") for h in (p3.get("hints") or [])}
        if "hint_independent" in hv:
            hint = "IM_ALIAS_INDEPENDENT_P3ONLY"
        elif hv and hv <= {"consistent_same"}:
            hint = "IM_ALIAS_SHARED_P3ONLY"
        else:
            hint = "IM_ALIAS_ACCEPTED_UNCLEAR"
    final = {"ts": nowiso(), "intent": INTENT, "tag": TAG, "region": REGION,
             "n_fires": len(fires), "by_phase": by_phase,
             "sts": [{k: r.get(k) for k in ("acct_sha12", "ok", "account", "err_code")}
                     for r in sts],
             "bare_control": bare_ctrl,
             "alias_codes": alias_codes,
             "n_alias_200": len(alias200),
             "form_stats": form_stats,
             "by_model": by_model,
             "p3": {"trials": p3.get("trials") or [], "hints": p3.get("hints") or [],
                    "notes": p3.get("notes") or [],
                    "forms": {k: p3.get(k) for k in
                              ("alias_form_opus", "alias_form_fable", "global_form_opus")}},
             "p4": p4.get("comparison") or {"skipped": p4.get("skipped")},
             "verdict_hint": hint,
             "cap_fires": CAP_FIRES}
    json.dump(final, open(FINAL_F, "w"), indent=1)
    json.dump(per_acct, open(PER_ACCT_F, "w"), indent=1)
    print("SUM_DONE n_fires=%d by_phase=%s alias_codes=%s hint=%s" % (
        len(fires), by_phase, alias_codes, hint))
    print("BARE_CTRL", json.dumps(bare_ctrl))
    if p3.get("trials"):
        print("P3_TRIALS", json.dumps([{k: t.get(k) for k in
                                        ("trial", "kind", "bare", "alias")} for t in p3["trials"]]))
    print("P4", json.dumps(p4.get("comparison") or {"skipped": p4.get("skipped")}))


def selftest():
    import shutil
    global OUT, FIRES, STS_F, CTL_F, PLAN_F, P1_F, P2_F, P3_F, P4_F, FINAL_F, PER_ACCT_F
    OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_selftest")
    if os.path.isdir(OUT):
        shutil.rmtree(OUT)
    os.makedirs(OUT)
    FIRES = os.path.join(OUT, "fires_alias.jsonl")
    STS_F = os.path.join(OUT, "fires_sts.jsonl")
    CTL_F = os.path.join(OUT, "fires_ctl.jsonl")
    PLAN_F = os.path.join(OUT, "plan.json")
    P1_F = os.path.join(OUT, "p1.json")
    P2_F = os.path.join(OUT, "p2.json")
    P3_F = os.path.join(OUT, "p3.json")
    P4_F = os.path.join(OUT, "p4.json")
    FINAL_F = os.path.join(OUT, "FINAL.json")
    PER_ACCT_F = os.path.join(OUT, "per_acct.json")
    fake = {"cands": [{"acct": "9000000000%02d" % i, "ak": "AKIA" + "X" * 16,
                       "sk": "Y" * 40, "ak_sha12": "f%011d" % i, "group": "TEST"}
                      for i in range(59)]}
    os.environ["ALIAS_KEYS"] = json.dumps(fake)

    def fake_invoke(cand, model_id, model_tag, phase, lane=0, arm="", client=None, t0=None,
                    max_tokens=64):
        rec = {"ts": nowiso(), "phase": phase, "acct": cand["acct"],
               "acct_sha12": cand["ak_sha12"], "model_id": model_id, "model_tag": model_tag,
               "lane": lane, "arm": arm, "t0_epoch": t0, "off": 0.001}
        s = str(model_id)
        ok = s.startswith(("us.", "global.")) or s in (MODEL_OPUS, MODEL_FABLE)
        if ok:
            rec.update(http=200, chars=2, reqid="fake")
            if phase == "P3" and arm == "bare" and lane >= 5:
                rec.update(http=429, err_code="ThrottlingException", err_msg="fake 429", chars=0)
        else:
            rec.update(http=400, err_code="ValidationException",
                       err_msg="The provided model identifier is invalid.", chars=0)
        append_jsonl(FIRES, rec)
        return rec

    def fake_ctl(cand, api, **kw):
        out = {"ts": nowiso(), "acct": cand["acct"], "api": api, "http": 403,
               "err_code": "AccessDeniedException", "err_msg": "not authorized (fake)"}
        append_jsonl(CTL_F, out)
        return out

    globals()["invoke"] = fake_invoke
    globals()["ctl_call"] = fake_ctl
    globals()["_client"] = lambda *a, **k: object()
    phase_preflight()
    append_jsonl(STS_F, {"ts": nowiso(), "acct": "900000000000", "acct_sha12": "f00000000000",
                         "ok": True, "account": "900000000000", "arn": "arn:aws:iam::900000000000:user/fake"})
    phase_p1()
    phase_p2()
    phase_p3()
    phase_p4()
    phase_sum()
    assert os.path.exists(FINAL_F)
    fin = json.load(open(FINAL_F))
    print("SELFTEST_FINAL", json.dumps({k: fin[k] for k in
                                        ("n_fires", "n_alias_200", "verdict_hint")}))
    print("SELFTEST_OK")


def main():
    if PHASE == "SELFTEST":
        selftest(); return
    if PHASE == "PREFLIGHT":
        phase_preflight()
    elif PHASE == "WAIT":
        phase_wait()
    elif PHASE == "STS":
        phase_sts()
    elif PHASE == "P1":
        phase_p1()
    elif PHASE == "P2":
        phase_p2()
    elif PHASE == "P3":
        phase_p3()
    elif PHASE == "P4":
        phase_p4()
    elif PHASE == "SUM":
        phase_sum()
    else:
        raise SystemExit("unknown phase " + PHASE)


if __name__ == "__main__":
    main()
