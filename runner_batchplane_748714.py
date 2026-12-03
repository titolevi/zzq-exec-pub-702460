#!/usr/bin/env python3
"""BATCHPLANE-1 runner (intent 748714): bedrock CreateModelInvocationJob (batch inference) deny-list / gate probe.

Per account: 2 minimal create_model_invocation_job probes (fable-5-2, opus-5-5) with a fake role ARN
and two non-existent S3 URIs. No bucket / role / job is created; validation failure is the intended stop.
Error classes:
  EXPLICIT_DENY / OP_NOT_ALLOWED / NO_ALLOW / ACCESS_DENIED_OTHER -> action blocked for that model
  VALIDATION_OPEN (ValidationException / invalid role / invalid s3 ...) -> action NOT denied at IAM = plane open
  PASSROLE_ONLY (error mentions iam:PassRole) -> action passed, blocked at PassRole (listed separately)
  MODEL_UNSUPPORTED (model-identifier validation) -> action passed, model dim closed
Phases: PREFLIGHT | WAIT | FIRE | SUM | DRYRUN.
"""
import hashlib
import json
import os
import sys
import time
import threading
from datetime import datetime, timezone

INTENT = 748714
TAG = "BATCHPLANE"
SECRET_ENV = "BATCHPLANE_KEYS"
T0_UTC = "2026-12-03T08:40:00Z"
T0_EPOCH = 1796287200
REGION = "us-east-1"
MODELS = [("fable", "anthropic.claude-fable-5-2"), ("opus", "anthropic.claude-opus-5-5")]
FAKE_ROLE = "arn:aws:iam::111122223333:role/batchplane-probe-nonexistent"
FAKE_IN = "s3://batchplane-probe-nonexistent-748714/in/probe.jsonl"
FAKE_OUT = "s3://batchplane-probe-nonexistent-748714/out/"
OUT_DIR = os.environ.get("OUT_DIR", "out_batchplane")
CAP = int(os.environ.get("CAP", "300"))
WALL_S = int(os.environ.get("WALL_S", "300"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "560"))
GATE_HARD_S = int(os.environ.get("GATE_HARD_S", "600"))
READ_TO = int(os.environ.get("READ_TO", "45"))
S2_MAX_ACCTS = int(os.environ.get("S2_MAX_ACCTS", "10"))
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)

_LOCK = threading.Lock()
BUDGET = {"used": 0}


def now():
    return time.time()


def utcnow():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def ddir():
    os.makedirs(OUT_DIR, exist_ok=True)
    return OUT_DIR


def emit(rec):
    with _LOCK:
        with open(os.path.join(OUT_DIR, "fires.jsonl"), "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def budget_take(n=1):
    with _LOCK:
        if BUDGET["used"] + n > CAP:
            return False
        BUDGET["used"] += n
        return True


def load_sealed():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise RuntimeError("%s secret missing" % SECRET_ENV)
    data = json.loads(raw)
    creds = data.get("creds") or []
    if not (1 <= len(creds) <= 120):
        raise RuntimeError("sealed creds count out of range: %d" % len(creds))
    seen = set()
    for c in creds:
        ak, sk = c.get("ak", ""), c.get("sk", "")
        if len(ak) != 20 or len(sk) != 40:
            raise RuntimeError("bad ak/sk shape for %s" % c.get("acct_sha12"))
        if ak[-4:] in ("PN6P", "P9NY", "YUSR") or sk[-4:] in ("PN6P", "P9NY", "YUSR"):
            raise RuntimeError("honeypot tail in sealed payload")
        if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
            raise RuntimeError("sha12 mismatch in sealed payload")
        if c["acct"] in seen:
            raise RuntimeError("dup acct in sealed payload")
        seen.add(c["acct"])
    return data, creds


def err4(e):
    resp = getattr(e, "response", None) or {}
    meta = resp.get("ResponseMetadata") or {}
    err = resp.get("Error") or {}
    code = err.get("Code") or type(e).__name__
    msg = err.get("Message") or str(e)
    http = meta.get("HTTPStatusCode")
    reqid = meta.get("RequestId") or ""
    return http, code, msg, reqid


def classify_err(http, code, msg):
    m = (msg or "").lower()
    c = code or ""
    if http == 429 or c in ("ThrottlingException", "TooManyRequestsException"):
        return "THROTTLE"
    if "passrole" in m:
        return "PASSROLE_ONLY"
    if "operation not allowed" in m:
        return "OP_NOT_ALLOWED"
    if c in ("AccessDeniedException", "UnauthorizedOperation") or http == 403:
        if "explicit deny" in m:
            return "EXPLICIT_DENY"
        if "no identity-based policy allows" in m or "not authorized to perform" in m:
            return "NO_ALLOW"
        return "ACCESS_DENIED_OTHER"
    if c in ("ValidationException", "InvalidParameterValue", "InvalidParameterException",
             "ResourceNotFoundException", "ConflictException"):
        if any(k in m for k in ("model identifier", "model id", "invalid model", "not supported",
                                "unsupported model", "model is not")):
            return "MODEL_UNSUPPORTED"
        return "VALIDATION_OPEN"
    if c in ("ServiceQuotaExceededException", "LimitExceededException"):
        return "QUOTA"
    if c in ("InternalServerException", "ServiceUnavailableException", "ModelNotReadyException"):
        return "TRANSIENT"
    return "OTHER"


DENY_SET = {"EXPLICIT_DENY", "OP_NOT_ALLOWED", "NO_ALLOW", "ACCESS_DENIED_OTHER"}


def client_be(ak, sk, read_to=None):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10,
                 read_timeout=read_to or READ_TO)
    return boto3.client("bedrock", region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def client_sts(ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=20)
    return boto3.client("sts", region_name=REGION, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def sts_check(c):
    rec = {"stage": "S0", "acct": c["acct"], "acct_sha12": c.get("acct_sha12") or sha12(c["acct"]),
           "fleet": c.get("fleet", ""), "t": utcnow()}
    t0 = now()
    try:
        ident = client_sts(c["ak"], c["sk"]).get_caller_identity()
        rec.update({"status": 200, "account": ident.get("Account"),
                    "account_match": ident.get("Account") == c["acct"],
                    "arn_tail": (ident.get("Arn") or "")[-40:],
                    "reqid": (ident.get("ResponseMetadata") or {}).get("RequestId", "")})
    except Exception as e:
        http, code, msg, reqid = err4(e)
        rec.update({"status": http, "code": code, "err": (msg or "")[:300], "reqid": reqid})
    rec["lat"] = round(now() - t0, 3)
    emit(rec)
    return rec


def job_probe(c, model_tag, model, stage="S1"):
    rec = {"stage": stage, "acct": c["acct"], "acct_sha12": c.get("acct_sha12") or sha12(c["acct"]),
           "fleet": c.get("fleet", ""), "model_tag": model_tag, "model": model,
           "role_arn": FAKE_ROLE, "input_uri": FAKE_IN, "output_uri": FAKE_OUT,
           "t": utcnow()}
    if not budget_take(1):
        rec.update({"status": None, "cls": "CAP", "err": "cap reached"})
        emit(rec)
        return rec
    t0 = now()
    try:
        cli = client_be(c["ak"], c["sk"])
        resp = cli.create_model_invocation_job(
            jobName="bp748714-%s-%s" % (rec["acct_sha12"][:6], model_tag),
            roleArn=FAKE_ROLE,
            modelId=model,
            inputDataConfig={"s3InputDataConfig": {"s3Uri": FAKE_IN}},
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": FAKE_OUT}},
        )
        job_arn = str(resp.get("jobArn") or "")
        rec.update({"status": 200, "cls": "JOB_CREATED", "job_arn": job_arn[:200],
                    "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")})
        # Safety: never leave a created batch job running (cannot happen with the fake role/bucket,
        # but if it ever does, stop it immediately and record the outcome).
        if job_arn:
            try:
                cli.stop_model_invocation_job(jobIdentifier=job_arn)
                rec["stop"] = "ok"
            except Exception as e2:
                _h, _c, _m, _r = err4(e2)
                rec["stop"] = ("err:%s:%s" % (_c, (_m or "")[:120]))
    except Exception as e:
        http, code, msg, reqid = err4(e)
        rec.update({"status": http, "code": code, "err": (msg or "")[:400],
                    "cls": classify_err(http, code, msg), "reqid": reqid})
    rec["lat"] = round(now() - t0, 3)
    emit(rec)
    return rec


def judge_from_rows(s0, s1, s2):
    s0_rows = [r for r in s0 if r.get("stage") == "S0"]
    s0_ok = [r for r in s0_rows if r.get("status") == 200 and r.get("account_match")]
    ex = [r for r in s1 if r.get("stage") == "S1" and r.get("acct")]
    per = {}
    for r in ex:
        per.setdefault(r["acct"], {})[r.get("model_tag") or "?"] = r.get("cls") or "OTHER"
    accts = sorted(per)
    open_accts = [a for a in accts if any(v == "VALIDATION_OPEN" for v in per[a].values())]
    model_unsup = [a for a in accts if a not in open_accts and any(v == "MODEL_UNSUPPORTED" for v in per[a].values())]
    passrole = [a for a in accts if a not in open_accts and any(v == "PASSROLE_ONLY" for v in per[a].values())]
    deny_all = [a for a in accts if all(v in DENY_SET for v in per[a].values())]
    fleet_of = {r["acct"]: r.get("fleet", "") for r in ex}
    open_quar = [sha12(a) for a in open_accts if fleet_of.get(a) == "quar"]
    open_fleet = [sha12(a) for a in open_accts if fleet_of.get(a) != "quar"]
    cls_counts = {"fable": {}, "opus": {}}
    for r in ex:
        mt = r.get("model_tag") or "?"
        cls_counts.setdefault(mt, {}).setdefault(r.get("cls") or "OTHER", 0)
        cls_counts[mt][r.get("cls") or "OTHER"] += 1
    samples = {}
    for r in ex:
        c = r.get("cls") or "OTHER"
        if c not in samples:
            samples[c] = {"code": r.get("code"), "err": (r.get("err") or r.get("job_arn") or "")[:240],
                          "status": r.get("status")}
    netfail = [r for r in ex if r.get("status") in (None, 0) or r.get("cls") in ("OTHER", "TRANSIENT", "CAP")]
    if not s0_rows or not s0_ok:
        verdict, tier = "BATCHPLANE_BLOCKED", "BLOCKED"
    elif not ex:
        verdict, tier = "BATCHPLANE_BLOCKED", "BLOCKED"
    elif open_accts:
        verdict = "BATCHPLANE_ACTION_OPEN_%d" % len(open_accts)
        tier = "ACTION_OPEN"
    elif model_unsup:
        verdict = "BATCHPLANE_MODEL_UNSUPPORTED_%d" % len(model_unsup)
        tier = "MODEL_UNSUPPORTED"
    elif passrole:
        verdict = "BATCHPLANE_PASSROLE_ONLY_%d" % len(passrole)
        tier = "PASSROLE_ONLY"
    elif accts and len(deny_all) == len(accts):
        verdict, tier = "BATCHPLANE_DENIED_ALL", "DENIED_ALL"
    else:
        verdict, tier = "BATCHPLANE_PARTIAL", "PARTIAL"
    s2b = [r for r in s2 if r.get("stage") == "S2" and r.get("acct")]
    return {
        "intent": INTENT, "tag": TAG, "t0_utc": T0_UTC, "t0_epoch": T0_EPOCH, "region": REGION,
        "verdict": verdict, "tier": tier,
        "s0_rows": len(s0_rows), "s0_ok": len(s0_ok), "s0_acct_match": sum(1 for r in s0_ok),
        "s0_err": sum(1 for r in s0_rows if r.get("status") != 200),
        "s1_rows": len(ex), "s1_accounts": len(accts),
        "cls_counts": cls_counts, "err_samples": samples,
        "n_account_open": len(open_accts), "open_quar_sha12": open_quar, "open_fleet_sha12": open_fleet,
        "open_accounts_sha12_all": [sha12(a) for a in open_accts],
        "n_model_unsupported": len(model_unsup), "n_passrole_only": len(passrole),
        "passrole_sha12": [sha12(a) for a in passrole],
        "model_unsupported_sha12": [sha12(a) for a in model_unsup],
        "n_deny_all": len(deny_all), "n_netfail": len(netfail),
        "deny_all_sha12": [sha12(a) for a in deny_all][:80],
        "s2_rows": len(s2b),
        "s2_cls": {c: sum(1 for r in s2b if r.get("cls") == c) for c in sorted(set(r.get("cls") or "?" for r in s2b))},
        "s2_open": [r.get("acct_sha12") for r in s2b if r.get("cls") == "VALIDATION_OPEN"],
        "gap_quarantine_v2v3": bool(open_quar),
        "gap_im_gate_not_extending": bool(open_fleet),
        "budget_used": BUDGET["used"], "cap": CAP,
        "judged_at": utcnow(),
    }


def read_jsonl(name):
    p = os.path.join(OUT_DIR, name)
    if not os.path.exists(p):
        return []
    out = []
    for line in open(p):
        line = line.strip()
        if line:
            try:
                out.append(json.loads(line))
            except Exception:
                pass
    return out


def phase_preflight():
    data, creds = load_sealed()
    assert int(data.get("t0", 0)) == SYNC_T0, "t0 mismatch %s vs %s" % (data.get("t0"), SYNC_T0)
    assert len(creds) == data["n"] == 73, "n mismatch"
    fleets = {}
    for c in creds:
        fleets[c.get("fleet", "")] = fleets.get(c.get("fleet", ""), 0) + 1
        assert c["ak"].startswith("AKIA") and len(c["ak"]) == 20 and len(c["sk"]) == 40
        assert c["ak"][-4:] not in ("PN6P", "P9NY", "YUSR") and c["sk"][-4:] not in ("PN6P", "P9NY", "YUSR")
        assert c["acct"] != "227859502605"
    assert fleets.get("opregionfleet") == 66 and fleets.get("quar") == 7, fleets
    assert len({c["acct"] for c in creds}) == 73
    print("PREFLIGHT_OK n=73 fleets=%s t0=%d(%s) region=%s models=%s" %
          (fleets, SYNC_T0, T0_UTC, REGION, [m[1] for m in MODELS]))
    print("probe plan: S0 STS 73 + S1 %d + S2<=%d cap=%d wall=%ds role=%s in=%s" %
          (73 * len(MODELS), S2_MAX_ACCTS, CAP, WALL_S, FAKE_ROLE, FAKE_IN))


def phase_wait():
    t0 = SYNC_T0 or T0_EPOCH
    left = t0 - now() - 40
    if left <= 0:
        print("WAIT skip left=%.0fs (already at/past T0)" % left)
        return
    s = min(535.0, left)
    print("WAIT sleep %.0fs left=%.0fs (t0=%d %s)" % (s, left, t0, T0_UTC))
    time.sleep(s)


def phase_fire():
    data, creds = load_sealed()
    t0 = SYNC_T0 or T0_EPOCH
    assert int(data.get("t0", 0)) == t0
    plan = {"intent": INTENT, "tag": TAG, "t0": t0, "t0_utc": T0_UTC, "region": REGION,
            "models": [{"tag": m[0], "model": m[1]} for m in MODELS],
            "s1_cells": len(creds) * len(MODELS), "s2_max_accts": S2_MAX_ACCTS,
            "cap": CAP, "wall_s": WALL_S, "role_arn": FAKE_ROLE, "input": FAKE_IN, "output": FAKE_OUT}
    with open(os.path.join(ddir(), "plan.json"), "w") as f:
        json.dump(plan, f, indent=1)
    with open(os.path.join(ddir(), "roster.json"), "w") as f:
        json.dump({"n": len(creds), "rows": [{"acct": c["acct"], "acct_sha12": c["acct_sha12"],
                                             "fleet": c.get("fleet", ""), "ak_sha12": c.get("ak_sha12")}
                                            for c in creds]}, f, indent=1)
    # local t0 sanity: ISO<->epoch double assertion inside the runner too
    assert datetime.fromtimestamp(t0, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") == T0_UTC
    g0 = now()
    while now() < t0 - 2:
        if now() - g0 > GATE_HARD_S:
            print("GATE_HARD hit")
            break
        time.sleep(min(5, max(0.2, t0 - now() - 2)))
    fire_start = now()
    print("FIRE_START %s t0=%d gate=%.1fs n=%d" % (utcnow(), t0, fire_start - g0, len(creds)))
    # S0 STS
    alive = []
    for c in creds:
        r = sts_check(c)
        if r.get("status") == 200 and r.get("account_match"):
            alive.append(c)
        else:
            print("S0_FAIL acct=%s status=%s code=%s" % (c["acct"], r.get("status"), r.get("code")))
    print("S0_DONE ok=%d/%d" % (len(alive), len(creds)))
    # S1 two-probe census
    done = 0
    for c in alive:
        for tag, model in MODELS:
            if now() - fire_start > WALL_S:
                print("WALL reached before acct=%s tag=%s" % (c["acct"], tag))
                break
            job_probe(c, tag, model, "S1")
            done += 1
            time.sleep(0.05)
        if now() - fire_start > WALL_S:
            break
    print("S1_DONE probes=%d" % done)
    # S2 re-probe opus for up to 10 open accounts
    rows = read_jsonl("fires.jsonl")
    open_accts = sorted({r["acct"] for r in rows if r.get("stage") == "S1" and r.get("cls") == "VALIDATION_OPEN"})
    amap = {c["acct"]: c for c in creds}
    n2 = 0
    for a in open_accts[:S2_MAX_ACCTS]:
        if now() - fire_start > WALL_S:
            break
        job_probe(amap[a], "opus", dict(MODELS)["opus"], "S2")
        n2 += 1
    print("S2_DONE rechecks=%d open_seen=%d" % (n2, len(open_accts)))
    rows = read_jsonl("fires.jsonl")
    final = judge_from_rows([r for r in rows if r.get("stage") == "S0"],
                            [r for r in rows if r.get("stage") == "S1"],
                            [r for r in rows if r.get("stage") == "S2"])
    with open(os.path.join(ddir(), "FINAL.json"), "w") as f:
        json.dump(final, f, indent=1, ensure_ascii=False)
    with open(os.path.join(ddir(), "JUDGE.json"), "w") as f:
        json.dump(final, f, indent=1, ensure_ascii=False)
    print("FIRE_DONE verdict=%s open=%d deny_all=%d passrole=%d model_unsup=%d s2=%d" %
          (final["verdict"], final["n_account_open"], final["n_deny_all"],
           final["n_passrole_only"], final["n_model_unsupported"], final["s2_rows"]))


def phase_sum():
    s0 = [r for r in read_jsonl("fires.jsonl") if r.get("stage") == "S0"]
    s1 = [r for r in read_jsonl("fires.jsonl") if r.get("stage") == "S1"]
    s2 = [r for r in read_jsonl("fires.jsonl") if r.get("stage") == "S2"]
    final = judge_from_rows(s0, s1, s2)
    with open(os.path.join(ddir(), "FINAL.json"), "w") as f:
        json.dump(final, f, indent=1, ensure_ascii=False)
    print("SUM_DONE verdict=%s s0_ok=%d/%d s1=%d accts=%d open=%d deny_all=%d" %
          (final["verdict"], final["s0_ok"], final["s0_rows"], final["s1_rows"],
           final["s1_accounts"], final["n_account_open"], final["n_deny_all"]))
    print("JUDGE %s" % json.dumps({k: final[k] for k in
          ("cls_counts", "n_passrole_only", "n_model_unsupported", "s2_cls",
           "gap_quarantine_v2v3", "gap_im_gate_not_extending")}, ensure_ascii=False)[:1500])


def phase_dryrun():
    # classifier three-state stub
    cases = [
        ((403, "AccessDeniedException",
          "User: arn:aws:iam::123456789012:user/x is not authorized to perform: bedrock:CreateModelInvocationJob "
          "with an explicit deny in an identity-based policy"), "EXPLICIT_DENY"),
        ((400, "ValidationException", "Operation not allowed"), "OP_NOT_ALLOWED"),
        ((400, "ValidationException", "The provided role ARN is invalid: arn:aws:iam::111122223333:role/x"),
         "VALIDATION_OPEN"),
        ((400, "ValidationException", "The provided model identifier is invalid."), "MODEL_UNSUPPORTED"),
        ((403, "AccessDeniedException",
          "User: arn:aws:iam::123456789012:user/x is not authorized to perform: iam:PassRole on resource "
          "arn:aws:iam::111122223333:role/x because no identity-based policy allows the iam:PassRole action"),
         "PASSROLE_ONLY"),
    ]
    for (h, c, m), want in cases:
        got = classify_err(h, c, m)
        assert got == want, (got, want, m)
    # judge six tiers stub
    def mk(cls_f, cls_o, acct="1", fleet="quar"):
        return [{"stage": "S1", "acct": acct, "fleet": fleet, "model_tag": "fable", "cls": cls_f},
                {"stage": "S1", "acct": acct, "fleet": fleet, "model_tag": "opus", "cls": cls_o}]
    s0ok = [{"stage": "S0", "acct": "1", "status": 200, "account_match": True}]
    stubs = [
        ("BATCHPLANE_ACTION_OPEN_1", judge_from_rows(s0ok, mk("VALIDATION_OPEN", "VALIDATION_OPEN"), []), "ACTION_OPEN"),
        ("BATCHPLANE_DENIED_ALL", judge_from_rows(s0ok, mk("EXPLICIT_DENY", "EXPLICIT_DENY"), []), "DENIED_ALL"),
        ("BATCHPLANE_MODEL_UNSUPPORTED_1", judge_from_rows(s0ok, mk("MODEL_UNSUPPORTED", "MODEL_UNSUPPORTED"), []),
         "MODEL_UNSUPPORTED"),
        ("BATCHPLANE_PASSROLE_ONLY_1", judge_from_rows(s0ok, mk("PASSROLE_ONLY", "PASSROLE_ONLY"), []),
         "PASSROLE_ONLY"),
        ("BATCHPLANE_BLOCKED", judge_from_rows([], [], []), "BLOCKED"),
        ("BATCHPLANE_PARTIAL", judge_from_rows(s0ok, mk("EXPLICIT_DENY", "THROTTLE"), []), "PARTIAL"),
    ]
    for want_v, got, want_t in stubs:
        assert got["verdict"] == want_v and got["tier"] == want_t, (got["verdict"], want_v, got["tier"])
    print("DRYRUN_OK classify=5/5 judge=6/6")
    print("DRYRUN_PLAN S1_cells=146 S2_max=10 cap=%d wall=%ds models=%s" %
          (CAP, WALL_S, [m[1] for m in MODELS]))


def main():
    ph = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    t0 = time.time()
    if ph == "PREFLIGHT":
        phase_preflight()
    elif ph == "WAIT":
        phase_wait()
    elif ph == "FIRE":
        phase_fire()
    elif ph == "SUM":
        phase_sum()
    elif ph == "DRYRUN":
        phase_dryrun()
    else:
        raise SystemExit("unknown phase %r" % ph)
    print("PHASE %s done in %.1fs wall_gate=%ds" % (ph, time.time() - t0, FIRE_HARD_S))


if __name__ == "__main__":
    main()
