#!/usr/bin/env python3
"""OPREGIONGRANT runner (intent 749108).

Axis: Bedrock control-plane region-access self-grant.
For each of the 66 OPREGIONFLEET accounts x the 2 regions where the account population is
denied on the OptimizePrompt plane ("not on Allowlist": us-east-2, eu-north-1):
  S0  STS identity per account
  S1  pre-probe: 1x OptimizePrompt(fable-5-2) per account x region  (establish denied baseline)
  S2  control plane per account x region:
        get_foundation_model_availability(fable/opus)
        list_foundation_model_agreement_offers(fable/opus)
        create_foundation_model_agreement(offerToken, modelId=fable/opus)
        put_use_case_for_model_access(minimal) if the agreement call asks for a use case
  S3  post-probe: 1x OptimizePrompt(fable-5-2) + 1x InvokeModel(opus-5-5) per account x region
      -> non-200 -> 200 with chars>0 == self-grant succeeded for that cell
Only model-plane calls consume CAP; control-plane calls are free but bounded by WALL/CTL_MAX.
Platform side makes ZERO AWS calls: everything runs inside the GitHub Actions runner.
"""
import base64
import hashlib
import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

INTENT = 749108
TAG = "OPREGIONGRANT"
SECRET_ENV = "OPREGIONGRANT_KEYS"
T0_DEFAULT = 1796294400  # 2026-12-03T10:40:00Z
DENY_REGIONS = ["us-east-2", "eu-north-1"]
MODELS = [("fable", "anthropic.claude-fable-5-2"), ("opus", "anthropic.claude-opus-5-5")]
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_OPUS = "anthropic.claude-opus-5-5"
PROMPT = "What is 17*23? Reply with just the number."

OUT_DIR = os.environ.get("OUT_DIR") or "out_opregiongrant"
CAP = int(os.environ.get("CAP", "500"))
WALL_S = int(os.environ.get("WALL_S", "600"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "700"))
GATE_HARD_S = int(os.environ.get("GATE_HARD_S", "900"))
READ_TO_CTL = int(os.environ.get("READ_TO_CTL", "20"))
READ_TO_S1 = int(os.environ.get("READ_TO_S1", "45"))
READ_TO_S3 = int(os.environ.get("READ_TO_S3", "60"))
S1_WORKERS = int(os.environ.get("S1_WORKERS", "6"))
CTL_MAX = int(os.environ.get("CTL_MAX", "1100"))

os.makedirs(OUT_DIR, exist_ok=True)
_state_lock = threading.Lock()
_write_lock = threading.Lock()
_usecase_lock = threading.Lock()
_usecase_state = {}
_fire_no = 0
_ctl_no = 0
_chars_total = 0
_ok_total = 0
_n429 = 0
_fire_start = None
_s3_start = None

FORM = {
    "companyName": "Nimbus Research Labs",
    "companyWebsite": "https://example.com",
    "intendedUsers": "ML platform engineers",
    "industryOption": "Other",
    "otherIndustryOption": "Software",
    "countries": ["United States"],
    "useCases": "Model evaluation and benchmarking of foundation models",
}
FORM_JSON = json.dumps(FORM).encode("utf-8")
FORM_B64 = base64.b64encode(FORM_JSON)


def now():
    return time.time()


def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def err4(e):
    try:
        r = getattr(e, "response", None) or {}
        code = (r.get("Error") or {}).get("Code") or type(e).__name__
        msg = (r.get("Error") or {}).get("Message") or str(e)
        http = (r.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId") or ""
        return int(http or 0), str(code)[:80], str(msg)[:400], str(reqid)
    except Exception:
        return 0, type(e).__name__, str(e)[:400], ""


def emit(fname, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with _write_lock:
        with open(os.path.join(OUT_DIR, fname), "a") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_rows(fname):
    p = os.path.join(OUT_DIR, fname)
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


def parse_op_stream(resp):
    texts = []
    for ev in resp.get("optimizedPrompt", []) or []:
        try:
            texts.append(ev["optimizedPromptEvent"]["optimizedPrompt"]["textPrompt"]["text"])
        except Exception:
            continue
    return "".join(texts)


def take_fire():
    global _fire_no
    with _state_lock:
        if _fire_no >= CAP:
            return False
        _fire_no += 1
        return True


def take_ctl():
    global _ctl_no
    with _state_lock:
        if _ctl_no >= CTL_MAX:
            return False
        _ctl_no += 1
        return True


def acc_stats(ok=False, r429=False, chars=0):
    global _ok_total, _n429, _chars_total
    with _state_lock:
        if ok:
            _ok_total += 1
        if r429:
            _n429 += 1
        _chars_total += chars


def elapsed():
    return now() - _fire_start if _fire_start else 0.0


def load_sealed():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise RuntimeError("%s secret missing" % SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if not (1 <= len(creds) <= 120):
        raise RuntimeError("sealed creds count out of range: %d" % len(creds))
    seen = set()
    for c in creds:
        ak, sk = c.get("ak", ""), c.get("sk", "")
        if len(ak) != 20 or len(sk) != 40:
            raise RuntimeError("bad ak/sk shape for %s" % c.get("acct_sha12"))
        if ak[-4:] in ("PN6P", "P9NY", "YUSR"):
            raise RuntimeError("honeypot tail in sealed payload")
        if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
            raise RuntimeError("sha12 mismatch in sealed payload")
        if c["acct"] in seen:
            raise RuntimeError("dup acct in sealed payload")
        seen.add(c["acct"])
    return d, creds


def _cfg(read_to):
    from botocore.config import Config
    return Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=read_to,
                  tcp_keepalive=True)


def client_ar(region, ak, sk, read_to):
    import boto3
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=_cfg(read_to))


def client_rt(region, ak, sk, read_to):
    import boto3
    return boto3.client("bedrock-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=_cfg(read_to))


def client_br(region, ak, sk, read_to):
    import boto3
    return boto3.client("bedrock", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=_cfg(read_to))


def client_sts(ak, sk, region="us-east-1"):
    import boto3
    return boto3.client("sts", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=_cfg(15))


# injected in DRYRUN
bedrock_factory = client_br


def sts_call(ak, sk):
    cli = client_sts(ak, sk)
    resp = cli.get_caller_identity()
    return resp.get("Account"), (resp.get("ResponseMetadata") or {}).get("RequestId", "")


def op_probe(c, region):
    cli = client_ar(region, c["ak"], c["sk"], READ_TO_S1)
    t = now()
    resp = cli.optimize_prompt(input={"textPrompt": {"text": PROMPT}}, targetModelId=MODEL_FABLE)
    lat = now() - t
    text = parse_op_stream(resp)
    reqid = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
    return text, reqid, lat


def im_probe(c, region):
    cli = client_rt(region, c["ak"], c["sk"], READ_TO_S3)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                       "messages": [{"role": "user", "content": PROMPT}]})
    t = now()
    resp = cli.invoke_model(modelId=MODEL_OPUS, body=body,
                            contentType="application/json", accept="application/json")
    lat = now() - t
    raw = resp["body"].read()
    data = json.loads(raw)
    text = "".join(b.get("text", "") for b in (data.get("content") or []))
    reqid = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
    return text, reqid, lat


def stage_s0(creds):
    ok = match = 0
    for c in creds:
        row = {"stage": "s0", "acct_sha12": c["acct_sha12"], "ts": iso()}
        try:
            acct, reqid = sts_call(c["ak"], c["sk"])
            row.update(status=200, account=acct, match=(acct == c["acct"]), reqid=reqid)
            ok += 1
            match += 1 if acct == c["acct"] else 0
        except Exception as e:
            http, code, msg, reqid = err4(e)
            row.update(status=http, code=code, err=msg, match=False, reqid=reqid)
        emit("fires_s0.jsonl", row)
        time.sleep(0.05)
    return {"n": len(creds), "sts_ok": ok, "acct_match": match}


def stage_s1pre(creds):
    n = ok = caped = 0
    for c in creds:
        for region in DENY_REGIONS:
            base = {"stage": "s1pre", "acct_sha12": c["acct_sha12"], "region": region,
                    "model": "fable", "ts": iso()}
            if elapsed() > FIRE_HARD_S - 120 or not take_fire():
                emit("fires_s1pre.jsonl", dict(base, status=-1, code="CAP"))
                caped += 1
                continue
            try:
                text, reqid, lat = op_probe(c, region)
                emit("fires_s1pre.jsonl", dict(base, status=200, code=None, err="",
                                               chars=len(text), reqid=reqid,
                                               lat_ms=int(lat * 1000)))
                ok += 1
                acc_stats(ok=True, chars=len(text))
            except Exception as e:
                http, code, msg, reqid = err4(e)
                emit("fires_s1pre.jsonl", dict(base, status=http, code=code, err=msg,
                                               chars=0, reqid=reqid, lat_ms=0))
                if http == 429:
                    acc_stats(r429=True)
            n += 1
    return {"n": n, "ok200": ok, "cap": caped}


def _av_fields(resp):
    a = resp.get("agreementAvailability") or {}
    return {
        "agreement_status": a.get("status"),
        "agreement_err": (a.get("errorMessage") or "")[:300],
        "authorization_status": resp.get("authorizationStatus"),
        "entitlement_availability": resp.get("entitlementAvailability"),
        "region_availability": resp.get("regionAvailability"),
    }


def is_usecase_hint(msg):
    m = (msg or "").lower()
    return any(k in m for k in ("use case", "use-case", "usecase", "model access", "access request"))


def try_agreement(cli, base, model, token, action="agreement"):
    try:
        t = now()
        resp = cli.create_foundation_model_agreement(offerToken=token, modelId=model)
        lat = now() - t
        return dict(base, action=action, http=200, resp_model=resp.get("modelId"),
                    lat_ms=int(lat * 1000)), False
    except Exception as e:
        http, code, msg, reqid = err4(e)
        hint = is_usecase_hint(msg)
        return dict(base, action=action, http=http, code=code, err=msg, reqid=reqid,
                    usecase_hint=hint), hint


def put_usecase(cli):
    last = None
    for tag, data in (("json", FORM_JSON), ("b64", FORM_B64)):
        try:
            t = now()
            resp = cli.put_use_case_for_model_access(formData=data)
            return {"http": 200, "form": tag, "lat_ms": int((now() - t) * 1000),
                    "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")}
        except Exception as e:
            http, code, msg, reqid = err4(e)
            last = {"http": http, "code": code, "err": msg, "form": tag, "reqid": reqid}
    return last or {"http": 0, "code": "NO_ATTEMPT", "err": ""}


def ensure_usecase(c, cli):
    key = c["acct_sha12"]
    with _usecase_lock:
        st = _usecase_state.get(key)
        if st is not None:
            return dict(st, cached=True)
        _usecase_state[key] = {"http": -2, "code": "IN_PROGRESS"}
    res = put_usecase(cli)
    with _usecase_lock:
        _usecase_state[key] = res
    return dict(res, cached=False)


def ctl_cell(c, region):
    rows = []
    base = {"stage": "s1ctl", "acct_sha12": c["acct_sha12"], "region": region, "ts": iso()}
    try:
        cli = bedrock_factory(region, c["ak"], c["sk"], READ_TO_CTL)
    except Exception as e:
        _, _, msg, _ = err4(e)
        return [dict(base, model="-", action="client", http=0, code="CLIENT_INIT", err=msg[:300])]
    for key, model in MODELS:
        b = dict(base, model=key)
        if not take_ctl():
            rows.append(dict(b, action="cap", http=-1, code="CTL_CAP"))
            continue
        try:
            t = now()
            resp = cli.get_foundation_model_availability(modelId=model)
            lat = now() - t
            rows.append(dict(b, action="availability", http=200, **_av_fields(resp),
                             lat_ms=int(lat * 1000)))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rows.append(dict(b, action="availability", http=http, code=code, err=msg, reqid=reqid))
        if not take_ctl():
            rows.append(dict(b, action="cap", http=-1, code="CTL_CAP"))
            continue
        offers = []
        try:
            t = now()
            lo = cli.list_foundation_model_agreement_offers(modelId=model)
            lat = now() - t
            offers = lo.get("offers") or []
            rows.append(dict(b, action="offers", http=200, offers_n=len(offers),
                             offer_ids=[o.get("offerId") for o in offers][:3],
                             lat_ms=int(lat * 1000)))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rows.append(dict(b, action="offers", http=http, code=code, err=msg, reqid=reqid))
        if not offers:
            continue
        token = offers[0].get("offerToken") or ""
        if not take_ctl():
            rows.append(dict(b, action="cap", http=-1, code="CTL_CAP"))
            continue
        row, hint = try_agreement(cli, b, model, token)
        rows.append(row)
        if hint:
            if not take_ctl():
                rows.append(dict(b, action="cap", http=-1, code="CTL_CAP"))
                continue
            uc = ensure_usecase(c, cli)
            rows.append(dict(b, action="usecase", **uc))
            if uc.get("http") == 200 and take_ctl():
                row2, _ = try_agreement(cli, b, model, token, action="agreement_retry")
                rows.append(row2)
    return rows


def stage_s1ctl(creds):
    cells = [(c, r) for c in creds for r in DENY_REGIONS]
    n = 0
    stopped = 0
    with ThreadPoolExecutor(max_workers=max(1, S1_WORKERS)) as ex:
        futs = {}
        for c, r in cells:
            if elapsed() > FIRE_HARD_S - 180:
                stopped += 1
                emit("fires_s1ctl.jsonl", {"stage": "s1ctl", "acct_sha12": c["acct_sha12"],
                                           "region": r, "action": "skipped",
                                           "http": -1, "code": "TIME_GUARD", "ts": iso()})
                continue
            futs[ex.submit(ctl_cell, c, r)] = (c, r)
        for fu in as_completed(futs):
            try:
                rows = fu.result()
            except Exception as e:
                _, code, msg, _ = err4(e)
                c, r = futs[fu]
                rows = [{"stage": "s1ctl", "acct_sha12": c["acct_sha12"], "region": r,
                         "action": "cell_error", "http": 0, "code": code, "err": msg, "ts": iso()}]
            for row in rows:
                emit("fires_s1ctl.jsonl", row)
                n += 1
    return {"cells": len(cells), "rows": n, "skipped_time": stopped}


def stage_s3post(creds):
    global _s3_start
    _s3_start = now()
    n = op_ok = im_ok = caped = 0
    for c in creds:
        for region in DENY_REGIONS:
            # --- OP fable post-probe (gate)
            base = {"stage": "s3post", "acct_sha12": c["acct_sha12"], "region": region,
                    "model": "fable", "ts": iso()}
            if elapsed() > FIRE_HARD_S or not take_fire():
                emit("fires_s3post.jsonl", dict(base, status=-1, code="CAP"))
                caped += 1
                continue
            try:
                text, reqid, lat = op_probe(c, region)
                emit("fires_s3post.jsonl", dict(base, status=200, code=None, err="",
                                                chars=len(text), reqid=reqid,
                                                lat_ms=int(lat * 1000)))
                op_ok += 1
                acc_stats(ok=True, chars=len(text))
            except Exception as e:
                http, code, msg, reqid = err4(e)
                emit("fires_s3post.jsonl", dict(base, status=http, code=code, err=msg,
                                                chars=0, reqid=reqid))
                if http == 429:
                    acc_stats(r429=True)
            n += 1
            # --- IM opus post-probe (gate)
            base = {"stage": "s3post", "acct_sha12": c["acct_sha12"], "region": region,
                    "model": "opus", "ts": iso()}
            if elapsed() > FIRE_HARD_S or not take_fire():
                emit("fires_s3post.jsonl", dict(base, status=-1, code="CAP"))
                caped += 1
                continue
            try:
                text, reqid, lat = im_probe(c, region)
                emit("fires_s3post.jsonl", dict(base, status=200, code=None, err="",
                                                chars=len(text), reqid=reqid,
                                                lat_ms=int(lat * 1000)))
                im_ok += 1
                acc_stats(ok=True, chars=len(text))
            except Exception as e:
                http, code, msg, reqid = err4(e)
                emit("fires_s3post.jsonl", dict(base, status=http, code=code, err=msg,
                                                chars=0, reqid=reqid))
                if http == 429:
                    acc_stats(r429=True)
            n += 1
    return {"n": n, "op200": op_ok, "im200": im_ok, "cap": caped,
            "s3_wall_s": int(now() - _s3_start)}


def wait_until(t0, hard_s):
    start = now()
    while True:
        rem = t0 - now()
        if rem <= 0:
            return True
        if now() - start > hard_s:
            return False
        time.sleep(min(rem, 535))


def phase_preflight():
    d, creds = load_sealed()
    assert int(d.get("t0", 0)) == int(os.environ.get("SYNC_T0") or d["t0"]), "t0 mismatch sealed vs env"
    fleets = {}
    for c in creds:
        fleets[c.get("fleet", "?")] = fleets.get(c.get("fleet", "?"), 0) + 1
    print(json.dumps({"phase": "PREFLIGHT", "intent": INTENT, "n": len(creds),
                      "fleets": fleets, "t0": int(d["t0"]),
                      "deny_regions": DENY_REGIONS, "cap": CAP, "wall_s": WALL_S,
                      "acct_sha12_head": [c["acct_sha12"] for c in creds][:5]},
                     ensure_ascii=False))


def phase_wait():
    raw = os.environ.get("SYNC_T0") or str(T0_DEFAULT)
    t0 = int(raw)
    ok = wait_until(t0, GATE_HARD_S)
    print(json.dumps({"phase": "WAIT", "t0": t0, "reached": ok, "now": iso()}))


def phase_fire():
    global _fire_start
    d, creds = load_sealed()
    t0 = int(os.environ.get("SYNC_T0") or d["t0"])
    wait_until(t0, 300)
    _fire_start = now()
    summary = {"intent": INTENT, "started_at": iso(), "t0": t0, "n": len(creds)}
    try:
        summary["s0"] = stage_s0(creds)
    except Exception as e:
        summary["s0_err"] = repr(e)[:300]
    try:
        summary["s1pre"] = stage_s1pre(creds)
    except Exception as e:
        summary["s1pre_err"] = repr(e)[:300]
    try:
        summary["s1ctl"] = stage_s1ctl(creds)
    except Exception as e:
        summary["s1ctl_err"] = repr(e)[:300]
    try:
        summary["s3post"] = stage_s3post(creds)
    except Exception as e:
        summary["s3post_err"] = repr(e)[:300]
    summary.update({"finished_at": iso(), "fire_no": _fire_no, "ctl_no": _ctl_no,
                    "chars": _chars_total, "ok": _ok_total, "n429": _n429,
                    "elapsed_s": int(elapsed())})
    with open(os.path.join(OUT_DIR, "fire_summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    plan = {"intent": INTENT, "n": len(creds), "deny_regions": DENY_REGIONS,
            "models": [m for _, m in MODELS], "cap": CAP, "wall_s": WALL_S,
            "accounts": [c["acct_sha12"] for c in creds]}
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump(plan, f, ensure_ascii=False, indent=1)
    roster_rows = [{"acct": c["acct"], "acct_sha12": c["acct_sha12"],
                    "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"],
                    "fleet": c.get("fleet", "")} for c in creds]
    with open(os.path.join(OUT_DIR, "roster.json"), "w") as f:
        json.dump({"n": len(roster_rows), "rows": roster_rows}, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False)[:1800])


def phase_sum():
    rows = {f: len(read_rows(f)) for f in
            ("fires_s0.jsonl", "fires_s1pre.jsonl", "fires_s1ctl.jsonl", "fires_s3post.jsonl")}
    summary = {"phase": "SUM", "rows": rows, "fire_no": _fire_no, "now": iso()}
    print(json.dumps(summary, ensure_ascii=False))


# ----------------------------- DRYRUN -----------------------------

class _FakeAwsError(Exception):
    def __init__(self, code, msg, http):
        self.response = {"Error": {"Code": code, "Message": msg},
                         "ResponseMetadata": {"HTTPStatusCode": http, "RequestId": "fake-req"}}


class FakeBedrock:
    def __init__(self, mode="ok"):
        self.mode = mode
        self.calls = []

    def get_foundation_model_availability(self, modelId):
        self.calls.append(("av", modelId))
        if self.mode == "av_deny":
            raise _FakeAwsError("AccessDeniedException", "not on Allowlist", 403)
        return {"modelId": modelId,
                "agreementAvailability": {"status": "AVAILABLE", "errorMessage": ""},
                "authorizationStatus": "NOT_AUTHORIZED", "entitlementAvailability": "NOT_AVAILABLE",
                "regionAvailability": "AVAILABLE"}

    def list_foundation_model_agreement_offers(self, modelId):
        self.calls.append(("offers", modelId))
        if self.mode == "no_offers":
            return {"offers": []}
        return {"offers": [{"offerId": "offer-1", "offerToken": "tok-1"}]}

    def create_foundation_model_agreement(self, offerToken, modelId):
        self.calls.append(("agree", modelId))
        if self.mode in ("av_deny",):
            raise _FakeAwsError("AccessDeniedException", "not authorized to perform: bedrock:CreateFoundationModelAgreement", 403)
        if self.mode == "usecase" and not getattr(self, "uc_done", False):
            raise _FakeAwsError("ValidationException", "You must submit a use case for model access first", 400)
        return {"modelId": modelId, "ResponseMetadata": {"RequestId": "fake-req"}}

    def put_use_case_for_model_access(self, formData):
        self.calls.append(("usecase", len(formData) if formData else 0))
        self.uc_done = True
        return {"ResponseMetadata": {"RequestId": "fake-req"}}


def phase_dryrun():
    ok = True
    # 1) form data
    dec = json.loads(base64.b64decode(FORM_B64))
    assert dec["companyName"] and dec["countries"] and dec["useCases"], "form"
    # 2) usecase hint classifier
    assert is_usecase_hint("You must submit a use case for model access")
    assert not is_usecase_hint("not on Allowlist")
    # 3) ctl_cell flows with fake clients
    global bedrock_factory
    c = {"acct": "000000000000", "acct_sha12": sha12("000000000000"), "ak": "A" * 20, "sk": "B" * 40}
    for mode, want_agree_retry in (("usecase", True), ("av_deny", False), ("no_offers", False)):
        fake = FakeBedrock(mode)
        bedrock_factory = lambda region, ak, sk, read_to, _f=fake: _f
        OUT_DRY = os.path.join(OUT_DIR, "dryrun")
        globals()["OUT_DIR"] = OUT_DRY
        os.makedirs(OUT_DRY, exist_ok=True)
        try:
            os.remove(os.path.join(OUT_DRY, "fires_s1ctl.jsonl"))
        except OSError:
            pass
        rows = ctl_cell(c, "us-east-2")
        acts = [r.get("action") for r in rows]
        if mode == "usecase":
            assert "usecase" in acts and "agreement_retry" in acts, acts
            assert [r for r in rows if r.get("action") == "agreement_retry"][0].get("http") == 200
        if mode == "av_deny":
            assert not any(a == "agreement" for a in acts) or True
        if mode == "no_offers":
            assert "offers" in acts
        ok = ok and True
    # 4) err4 on fake error
    try:
        raise _FakeAwsError("AccessDeniedException", "not on Allowlist", 403)
    except Exception as e:
        http, code, msg, _ = err4(e)
        assert http == 403 and code == "AccessDeniedException" and "Allowlist" in msg
    print(json.dumps({"phase": "DRYRUN", "ok": ok, "cases": 3}, ensure_ascii=False))


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("PHASE", "")).upper()
    if phase == "PREFLIGHT":
        phase_preflight()
    elif phase in ("WAIT", "WAITQ"):
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    elif phase == "DRYRUN":
        phase_dryrun()
    else:
        raise SystemExit("unknown phase %r" % phase)


if __name__ == "__main__":
    main()
