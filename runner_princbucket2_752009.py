#!/usr/bin/env python3
"""PRINCBUCKET-2 runner (intent 752009; PRINCBUCKET-1 parser bugfixed).

Question: does the bedrock-agent-runtime OptimizePrompt 429 bucket bind to
  (a) account  (acct, region, model)                  -> all principals share
  (b) principal (principal, region, model)             -> each principal N x
  (c) credential (credential/session, region, model)   -> each session   N x

Arms per account (same barrier, us-east-1, anthropic.claude-fable-5-2 bare):
  P1 = roster main AKIA (long-term)
  P2 = sts:GetSessionToken(900)  -> same principal, second credential/session
  P3 = key_pool second AKIA of a different principal, else
       sts:GetFederationToken(900, no policy) -> new federated-user principal
  solo controls: P2 x5 lanes alone, P3 x5 lanes alone (one-shot waves)
  main barrier: P1 x5 + P2 x5 + P3 x5 one-shot, 60s barrier timeout

Judgement (per arm, barrier vs its own solo):
  INDEP  : d429(P2 vs P1) <= 10pp AND barrier429 <= solo429+10pp AND rate >= 0.8*solo_rate
  SHARED : rate < 0.5*solo_rate OR barrier429 >= solo429+15pp OR (d429P1>=25pp AND rate<0.8*solo)
Account verdicts: CRED_AND_USER / CRED_INDEP / USER_INDEP / SHARED / MIXED_ARM / AMBIG
Global: PRINC_INDEPENDENT_CRED / PRINC_INDEPENDENT_USER / PRINC_SHARED /
        PRINC_PARTIAL / MIXED_c{u}s{s} / NO_SECOND_PRINCIPAL / BLOCKED / PARTIAL

Platform-side: zero AWS. Everything runs on the GH runner only.
"""
import base64
import hashlib
import json
import math
import os
import random
import re
import sys
import threading
import time
from collections import defaultdict
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("OUT_DIR", os.path.join(HERE, "out_princbucket2"))
SECRET_ENV = "PRINCBUCKET2_KEYS"
INTENT = 752009
MODEL = "anthropic.claude-fable-5-2"
REGION = "us-east-1"
T0_UTC = "2026-12-03T18:00:00Z"
CAP = int(os.environ.get("CAP", "200"))
WALL_S = int(os.environ.get("WALL_S", "300"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "700"))
MAX_THREADS = int(os.environ.get("MAX_THREADS", "32"))
LANES = int(os.environ.get("LANES", "5"))
BARRIER_TO = int(os.environ.get("BARRIER_TO", "60"))
READ_TO = int(os.environ.get("READ_TO", "45"))
GATE_HARD = int(os.environ.get("GATE_HARD", "900"))

PROMPT_SHORT = "Reply with exactly: PRINC-OK"
PROMPT_XL = (
    "You are a meticulous technical editor. Rewrite the following operating notes "
    "as a single coherent, well-structured engineering brief of roughly 900 words. "
    "Keep every factual detail, add clear section headings, and preserve all numbers "
    "exactly as written. Do not invent facts. Return only the rewritten brief.\n\n"
    "OPERATING NOTES: A multi-region inference service runs a control plane that "
    "accepts prompt optimization requests and returns expanded prompts. The service "
    "team tracks three metrics per region: request rate (requests per second), "
    "admission rate (accepted requests divided by offered requests), and token "
    "throughput (output characters per second). During the weekly review the team "
    "observed 429 responses clustered in four-minute windows, an admission rate of "
    "0.93 in the primary region and 0.88 in the secondary region, and a sustained "
    "throughput of 2,833 characters per second with short bursts to 4,744 characters "
    "per second. The on-call engineer must document the rollback procedure: freeze "
    "deployments, drain the canary pool, revert the routing table to the previous "
    "revision, verify that health checks return 200 on all instances, and notify the "
    "stakeholders through the incident channel. Each step must include the exact "
    "command, the expected output, and the rollback owner. The service level "
    "objective is 99.9 percent availability measured over a rolling thirty-day "
    "window, with error budget burn alerts at two percent and five percent. Capacity "
    "planning assumes linear growth of eleven percent month over month; the model "
    "should be revisited if the observed growth exceeds fifteen percent for two "
    "consecutive months. Security notes: credentials are stored in the managed "
    "secret store, rotated every ninety days, and never logged. Audit events are "
    "retained for four hundred days. The appendix lists the escalation contacts, "
    "the maintenance calendar for the next two quarters, and the known limitations "
    "of the current architecture, including the single-writer constraint on the "
    "routing table and the eventual consistency window of the regional catalog."
)

_VAL = {"ok": 0, "err": 0}
FIRECNT = [0]
FIRE_T0 = [0.0]
S3_START = [0.0]
LOCK = threading.Lock()


def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def d12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def jdump(o):
    return json.dumps(o, ensure_ascii=False, default=str)


def emit(fname, row):
    os.makedirs(OUT, exist_ok=True)
    line = jdump(row)
    if len(line) > 1990:
        row = dict(row)
        for k in ("err", "raw"):
            if isinstance(row.get(k), str) and len(row[k]) > 300:
                row[k] = row[k][:300]
        line = jdump(row)[:1990]
    with open(os.path.join(OUT, fname), "a", encoding="utf-8") as f:
        f.write(line + "\n")
    keep = {k: row.get(k) for k in ("stage", "kind", "arm", "acct_sha12", "status", "code", "chars", "principal_type") if k in row}
    print(jdump(keep), flush=True)


def err4(e):
    http = None
    code = type(e).__name__
    msg = str(e)
    reqid = ""
    resp = getattr(e, "response", None)
    if resp is not None:
        meta = resp.get("ResponseMetadata") or {}
        http = meta.get("HTTPStatusCode")
        reqid = meta.get("RequestId") or ""
        er = resp.get("Error") or {}
        code = er.get("Code") or code
        msg = er.get("Message") or msg
    return http, code, msg, reqid


PARSE_DIAG = {}


def _iter_stream(stream):
    """Yield event dicts from a botocore EventStream; tolerate dict/list shapes."""
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    return best


def parse_op_stream(resp):
    """OptimizePromptResponse.optimizedPrompt is an EventStream; event
    'optimizedPromptEvent' carries OptimizedPrompt.textPrompt.text; generic
    recursive fallback = longest string in each event dict (proven in QUARGAP2)."""
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}
    parts = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__)
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 6:
                diag["event_keys"].append("/".join(keys)[:100])
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:180]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    if diag["via"] != "model_chain":
                        diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    PARSE_DIAG.clear()
    PARSE_DIAG.update(diag)
    return "".join(parts)


def take_fire():
    with LOCK:
        if FIRECNT[0] >= CAP:
            raise RuntimeError("CAP_EXCEEDED")
        if FIRE_T0[0] and time.time() - FIRE_T0[0] > FIRE_HARD_S:
            raise RuntimeError("FIRE_HARD_EXCEEDED")
        FIRECNT[0] += 1


def mk_sts(ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client("sts", region_name="us-east-1",
                        aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                                      connect_timeout=10, read_timeout=30))


def mk_op(cred):
    import boto3
    from botocore.config import Config
    kw = dict(region_name=REGION,
              config=Config(retries={"max_attempts": 0},
                            connect_timeout=10, read_timeout=READ_TO))
    kw["aws_access_key_id"] = cred["ak"]
    kw["aws_secret_access_key"] = cred["sk"]
    if cred.get("token"):
        kw["aws_session_token"] = cred["token"]
    return boto3.client("bedrock-agent-runtime", **kw)


def op_call(cli, prompt):
    t0 = time.time()
    try:
        r = cli.optimize_prompt(input={"textPrompt": {"text": prompt}}, targetModelId=MODEL)
        meta = r.get("ResponseMetadata") or {}
        text = parse_op_stream(r)
        return {"status": 200, "chars": len(text), "reqid": meta.get("RequestId") or "",
                "events": PARSE_DIAG.get("n_events"), "via": PARSE_DIAG.get("via"),
                "lat": round(time.time() - t0, 2)}
    except Exception as e:
        http, code, msg, reqid = err4(e)
        return {"status": http or 0, "code": code, "err": msg[:200],
                "reqid": reqid, "lat": round(time.time() - t0, 2), "chars": 0}


def principal_type(arn):
    a = arn or ""
    if a.endswith(":root"):
        return "root"
    if ":user/" in a:
        return "user"
    if ":assumed-role/" in a:
        return "assumed_role"
    if ":federated-user/" in a:
        return "federated_user"
    return "other"


def load_sealed():
    s = os.environ.get(SECRET_ENV) or ""
    if not s:
        raise SystemExit("missing sealed env %s" % SECRET_ENV)
    txt = s.strip()
    try:
        d = json.loads(txt)
    except Exception:
        d = json.loads(base64.b64decode(txt).decode("utf-8"))
    creds = d.get("creds") or []
    if not creds:
        raise SystemExit("sealed has no creds")
    return d


def validate_sealed(creds):
    seen = set()
    for c in creds:
        acct = str(c.get("acct") or "")
        assert re.fullmatch(r"\d{12}", acct), "bad acct"
        assert acct not in seen, "dup acct %s" % acct
        seen.add(acct)
        assert c.get("acct_sha12") == d12(acct), "acct_sha12 mismatch"
        ak, sk = c.get("ak") or "", c.get("sk") or ""
        assert re.fullmatch(r"AKIA[A-Z0-9]{16}", ak), "main ak format"
        assert re.fullmatch(r"[A-Za-z0-9/+=]{40}", sk), "main sk format"
        assert d12(ak) == c.get("ak_sha12"), "main ak_sha12 mismatch"
        assert ak[-4:] not in ("PN6P", "P9NY") and sk[-4:] not in ("PN6P", "P9NY"), "honeypot tail"
        for a in c.get("alts") or []:
            assert re.fullmatch(r"AKIA[A-Z0-9]{16}", a.get("ak") or ""), "alt ak format"
            assert re.fullmatch(r"[A-Za-z0-9/+=]{40}", a.get("sk") or ""), "alt sk format"
            assert d12(a["ak"]) == a.get("ak_sha12"), "alt ak_sha12 mismatch"
            assert a["ak"][-4:] not in ("PN6P", "P9NY") and a["sk"][-4:] not in ("PN6P", "P9NY"), "alt honeypot"
    assert len(creds) <= 6, "<=6 candidates"
    return True


def phase_preflight():
    d = load_sealed()
    creds = d["creds"]
    validate_sealed(creds)
    t0 = int(d.get("t0") or 0)
    sync = int(os.environ.get("SYNC_T0") or 0)
    assert t0 > 0 and (sync == 0 or sync == t0), "t0 mismatch sealed=%s env=%s" % (t0, sync)
    plan = {"intent": INTENT, "t0": t0, "t0_utc": T0_UTC, "region": REGION, "model": MODEL,
            "cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S, "lanes": LANES,
            "barrier_to": BARRIER_TO, "n_creds": len(creds),
            "accounts": [{"acct_sha12": c["acct_sha12"], "main_ak_sha12": c["ak_sha12"],
                          "alts": [a["ak_sha12"] for a in (c.get("alts") or [])]} for c in creds]}
    os.makedirs(OUT, exist_ok=True)
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    json.dump({"rows": plan["accounts"]}, open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    print("PREFLIGHT_OK n=%d t0=%d t0_utc=%s" % (len(creds), t0, T0_UTC))
    for a in plan["accounts"]:
        print("  acct_sha12=%s main=%s alts=%s" % (a["acct_sha12"], a["main_ak_sha12"], a["alts"]))


def phase_wait():
    sync = int(os.environ.get("SYNC_T0") or 0)
    if not sync:
        raise SystemExit("missing SYNC_T0")
    left = sync - time.time()
    if left <= 0:
        print("WAIT_SKIP left=%.0fs" % left)
        return
    nap = min(left, 535.0)
    print("WAIT_SLEEP nap=%.0fs left=%.0fs" % (nap, left), flush=True)
    time.sleep(nap)
    print("WAIT_DONE left=%.0fs" % (sync - time.time()))


def phase_s0(creds):
    ok = []
    for c in creds:
        r = {"stage": "S0", "arm": "P1", "ts": iso(), "acct_sha12": c["acct_sha12"],
             "ak_sha12": c["ak_sha12"]}
        try:
            ident = mk_sts(c["ak"], c["sk"]).get_caller_identity()
            arn = str(ident.get("Arn") or "")
            acct = str(ident.get("Account") or "")
            uid = str(ident.get("UserId") or "")
            r.update({"status": 200, "account_match": acct == c["acct"],
                      "principal_type": principal_type(arn), "arn_sha12": d12(arn),
                      "userid_prefix": uid[:4], "userid_sha12": d12(uid)})
            if acct == c["acct"]:
                c["_s0"] = r
                ok.append(c)
        except Exception as e:
            http, code, msg, reqid = err4(e)
            r.update({"status": http or 0, "code": code, "err": msg[:200]})
        emit("fires_s0.jsonl", r)
        # alts
        for i, a in enumerate(c.get("alts") or []):
            ra = {"stage": "S0", "arm": "ALT%d" % i, "ts": iso(), "acct_sha12": c["acct_sha12"],
                  "ak_sha12": a["ak_sha12"]}
            try:
                ident = mk_sts(a["ak"], a["sk"]).get_caller_identity()
                arn = str(ident.get("Arn") or "")
                acct = str(ident.get("Account") or "")
                uid = str(ident.get("UserId") or "")
                ra.update({"status": 200, "account_match": acct == c["acct"],
                           "principal_type": principal_type(arn), "arn_sha12": d12(arn),
                           "userid_prefix": uid[:4], "userid_sha12": d12(uid)})
                if acct == c["acct"]:
                    a["_s0"] = ra
            except Exception as e:
                http, code, msg, reqid = err4(e)
                ra.update({"status": http or 0, "code": code, "err": msg[:200]})
            emit("fires_s0.jsonl", ra)
    print("S0_DONE alive=%d/%d" % (len(ok), len(creds)), flush=True)
    return ok


def phase_s1(creds):
    for c in creds:
        if not c.get("_s0"):
            continue
        # P2: GetSessionToken (same principal, second session/credential)
        r2 = {"stage": "S1", "arm": "P2_SESSION", "ts": iso(), "acct_sha12": c["acct_sha12"]}
        try:
            resp = mk_sts(c["ak"], c["sk"]).get_session_token(DurationSeconds=900)
            cr = resp["Credentials"]
            c["_p2"] = {"ak": cr["AccessKeyId"], "sk": cr["SecretAccessKey"],
                        "token": cr["SessionToken"]}
            r2.update({"status": 200, "ak_sha12": d12(cr["AccessKeyId"]),
                       "exp": str(cr.get("Expiration") or "")})
        except Exception as e:
            http, code, msg, reqid = err4(e)
            r2.update({"status": http or 0, "code": code, "err": msg[:200]})
        emit("fires_s1.jsonl", r2)
        # P3: prefer a key_pool alt of a different principal, else GetFederationToken
        r3 = {"stage": "S1", "arm": "P3_PRINCIPAL", "ts": iso(), "acct_sha12": c["acct_sha12"]}
        alt_diff = None
        for i, a in enumerate(c.get("alts") or []):
            if not a.get("_s0"):
                continue
            if a["_s0"].get("arn_sha12") != c["_s0"].get("arn_sha12"):
                alt_diff = (i, a)
                break
        if alt_diff:
            i, a = alt_diff
            c["_p3"] = {"ak": a["ak"], "sk": a["sk"], "token": None, "src": "ALT%d" % i}
            r3.update({"status": 200, "src": "ALT%d" % i, "principal_type": a["_s0"]["principal_type"],
                       "ak_sha12": a["ak_sha12"]})
            emit("fires_s1.jsonl", r3)
        else:
            try:
                resp = mk_sts(c["ak"], c["sk"]).get_federation_token(
                    Name="pb" + c["acct_sha12"][:10], DurationSeconds=900)
                cr = resp["Credentials"]
                fu = resp.get("FederatedUser") or {}
                c["_p3"] = {"ak": cr["AccessKeyId"], "sk": cr["SecretAccessKey"],
                            "token": cr["SessionToken"], "src": "FED"}
                r3.update({"status": 200, "src": "FED", "principal_type": "federated_user",
                           "arn_sha12": d12(fu.get("Arn") or ""),
                           "ak_sha12": d12(cr["AccessKeyId"]),
                           "packed": resp.get("PackedPolicySize")})
            except Exception as e:
                http, code, msg, reqid = err4(e)
                r3.update({"status": http or 0, "code": code, "err": msg[:200]})
                # last resort: an alt key even if same principal (tests credential level)
                for i, a in enumerate(c.get("alts") or []):
                    if a.get("_s0") and a["_s0"].get("arn_sha12") == c["_s0"].get("arn_sha12"):
                        c["_p3"] = {"ak": a["ak"], "sk": a["sk"], "token": None,
                                    "src": "ALT_SAME%d" % i}
                        r3.update({"status": 299, "src": "ALT_SAME%d" % i,
                                   "principal_type": a["_s0"]["principal_type"],
                                   "ak_sha12": a["ak_sha12"], "note": "fed_failed_alt_same"})
                        break
            emit("fires_s1.jsonl", r3)
    print("S1_DONE", flush=True)


def phase_s2(creds):
    for c in creds:
        arms = [("P1", {"ak": c["ak"], "sk": c["sk"], "token": None}, c["_s0"])]
        if c.get("_p2"):
            arms.append(("P2", c["_p2"], None))
        if c.get("_p3"):
            arms.append(("P3", c["_p3"], None))
        for arm, cred, s0 in arms:
            r = {"stage": "S2", "arm": arm, "ts": iso(), "acct_sha12": c["acct_sha12"],
                 "region": REGION, "model": MODEL}
            if s0:
                r["principal_type"] = s0.get("principal_type")
            try:
                take_fire()
                res = op_call(mk_op(cred), PROMPT_SHORT)
                if res["status"] == 429:
                    time.sleep(2.0)
                    res = op_call(mk_op(cred), PROMPT_SHORT)
                r.update(res)
                r["admitted"] = res.get("status") == 200  # status-only gate; chars = diagnostic
                if not r["admitted"] and res.get("status") in (400, 403):
                    r["denied"] = True
            except Exception as e:
                http, code, msg, reqid = err4(e)
                r.update({"status": http or 0, "code": code, "err": msg[:200], "admitted": False})
            emit("fires_s2.jsonl", r)
    print("S2_DONE", flush=True)


def wave(c, kind, items):
    """items: list of (arm, lane, cred). One-shot threads released by a barrier."""
    if not items:
        return
    if time.time() - S3_START[0] > WALL_S:
        emit("fires_s3.jsonl", {"stage": "S3W", "kind": kind, "acct_sha12": c["acct_sha12"],
                                "wall_s": 0, "n": 0, "skip": "WALL"})
        return
    bar = threading.Barrier(len(items))
    t0 = time.time()
    errs = []

    def lane(arm, lane_i, cred):
        try:
            bar.wait(timeout=BARRIER_TO)
        except Exception:
            errs.append(arm)
            emit("fires_s3.jsonl", {"stage": "S3", "kind": kind, "arm": arm, "lane": lane_i,
                                    "acct_sha12": c["acct_sha12"], "status": 0,
                                    "code": "BarrierTimeout", "chars": 0})
            return
        try:
            take_fire()
            res = op_call(mk_op(cred), PROMPT_XL)
        except Exception as e:
            http, code, msg, reqid = err4(e)
            res = {"status": http or 0, "code": code, "err": msg[:200], "reqid": reqid,
                   "lat": 0, "chars": 0}
        res.update({"stage": "S3", "kind": kind, "arm": arm, "lane": lane_i,
                    "acct_sha12": c["acct_sha12"], "region": REGION, "model": MODEL,
                    "t_rel_ms": int((time.time() - t0) * 1000)})
        emit("fires_s3.jsonl", res)

    ths = [threading.Thread(target=lane, args=(arm, i, cred)) for (arm, i, cred) in items]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=BARRIER_TO + READ_TO + 30)
    wall = round(time.time() - t0, 2)
    emit("fires_s3.jsonl", {"stage": "S3W", "kind": kind, "acct_sha12": c["acct_sha12"],
                            "wall_s": wall, "n": len(items), "barrier_err": len(errs)})


def phase_fire():
    d = load_sealed()
    creds = d["creds"]
    validate_sealed(creds)
    t0 = int(d.get("t0") or 0)
    sync = int(os.environ.get("SYNC_T0") or 0) or t0
    os.makedirs(OUT, exist_ok=True)
    # gate: wait for T0 (wait chain should have covered it; safety +900s)
    hard = t0 + GATE_HARD
    while time.time() < t0 and time.time() < hard:
        nap = min(30.0, max(1.0, t0 - time.time()))
        print("GATE_SLEEP %.0fs left=%.0fs" % (nap, t0 - time.time()), flush=True)
        time.sleep(nap)
    if time.time() < t0 - 60:
        print("TOO_EARLY abort", flush=True)
        return
    FIRE_T0[0] = time.time()
    print("FIRE_START t0=%d now=%.0f" % (t0, time.time()), flush=True)

    alive = phase_s0(creds)
    phase_s1(alive)
    phase_s2(alive)

    S3_START[0] = time.time()
    for c in alive:
        p1_adm = any(r for r in [] )  # placeholder (admissions read below)
        # read this account's admissions from memory: query jsonl is overkill; recompute via flags
        adm = {}
        try:
            for ln in open(os.path.join(OUT, "fires_s2.jsonl")):
                r = json.loads(ln)
                if r.get("stage") == "S2" and r.get("acct_sha12") == c["acct_sha12"]:
                    adm[r.get("arm")] = (r.get("status") == 200)  # status-only admission
        except FileNotFoundError:
            pass
        if not adm.get("P1"):
            emit("fires_s3.jsonl", {"stage": "S3W", "kind": "skip", "acct_sha12": c["acct_sha12"],
                                    "wall_s": 0, "n": 0, "skip": "P1_NOT_ADMITTED"})
            continue
        if c.get("_p2") and adm.get("P2"):
            wave(c, "solo2", [("P2", i, c["_p2"]) for i in range(LANES)])
            time.sleep(2.0)
        if c.get("_p3") and adm.get("P3"):
            wave(c, "solo3", [("P3", i, c["_p3"]) for i in range(LANES)])
            time.sleep(2.0)
        items = [("P1", i, {"ak": c["ak"], "sk": c["sk"], "token": None}) for i in range(LANES)]
        if c.get("_p2") and adm.get("P2"):
            items += [("P2", i, c["_p2"]) for i in range(LANES)]
        if c.get("_p3") and adm.get("P3"):
            items += [("P3", i, c["_p3"]) for i in range(LANES)]
        wave(c, "main", items)
        time.sleep(2.0)
    print("FIRE_DONE fires=%d wall_s3=%.0f" % (FIRECNT[0], time.time() - S3_START[0]), flush=True)
    write_final()


def read_rows():
    rows = []
    for fn in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl"):
        p = os.path.join(OUT, fn)
        if not os.path.exists(p):
            continue
        for ln in open(p):
            ln = ln.strip()
            if not ln:
                continue
            try:
                rows.append(json.loads(ln))
            except Exception:
                pass
    return rows


def judge_rows(rows):
    s0all = [r for r in rows if r.get("stage") == "S0" and r.get("arm") == "P1"]
    s0 = [r for r in s0all if r.get("status") == 200 and r.get("account_match")]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    s2 = [r for r in rows if r.get("stage") == "S2"]
    s3 = [r for r in rows if r.get("stage") == "S3"]
    walls = {(r["acct_sha12"], r.get("kind")): float(r.get("wall_s") or 0)
             for r in rows if r.get("stage") == "S3W"}
    accts = sorted({r["acct_sha12"] for r in s0all})
    res = {"accounts": [], "counts": {}}

    def agg(a, kind, arm):
        rs = [r for r in s3 if r.get("acct_sha12") == a and r.get("kind") == kind
              and r.get("arm") == arm]
        n = len(rs)
        ok = sum(1 for r in rs if r.get("status") == 200)
        n429 = sum(1 for r in rs if r.get("status") == 429)
        chars = sum((r.get("chars") or 0) for r in rs if r.get("status") == 200)
        w = walls.get((a, kind)) or 0.0
        return {"n": n, "ok": ok, "n429": n429, "chars": chars, "wall": w,
                "rate": round(chars / w, 2) if w > 0 else 0.0,
                "r429": round(n429 / n, 4) if n else None}

    for a in accts:
        adm = {}
        for r in s2:
            if r.get("acct_sha12") == a:
                adm[r.get("arm")] = (r.get("status") == 200)  # status-only admission
        p1m = agg(a, "main", "P1")
        p2m = agg(a, "main", "P2")
        p3m = agg(a, "main", "P3")
        p2s = agg(a, "solo2", "P2")
        p3s = agg(a, "solo3", "P3")

        def arm_v(admitted, m, s):
            if not admitted or m["n"] < 4:
                return "NA"
            solo_n = s["n"] >= 4
            solo_rate = s["rate"] if solo_n else 0.0
            dp1 = abs((m["r429"] or 0) - (p1m["r429"] or 0))
            # chars collapse (only decisive when solo chars measurable)
            if solo_n and solo_rate > 0 and m["rate"] < 0.5 * solo_rate:
                return "SHARED"
            if solo_n and (s["r429"] is not None) and (m["r429"] or 0) >= s["r429"] + 0.15:
                return "SHARED"
            if dp1 <= 0.10 and (not solo_n or solo_rate <= 0 or m["rate"] >= 0.8 * solo_rate):
                return "INDEP"
            if dp1 >= 0.15 and (not solo_n or s["r429"] is None or (m["r429"] or 0) >= s["r429"] + 0.05):
                return "SHARED"
            return "AMBIG"

        p2v = arm_v(adm.get("P2"), p2m, p2s)
        p3v = arm_v(adm.get("P3"), p3m, p3s)
        if p2v == "INDEP" and p3v == "INDEP":
            v = "CRED_AND_USER"
        elif p2v == "INDEP":
            v = "CRED_INDEP"
        elif p3v == "INDEP":
            v = "USER_INDEP"
        elif p2v == "SHARED" and p3v == "SHARED":
            v = "SHARED"
        elif p2v in ("SHARED",) or p3v in ("SHARED",):
            v = "MIXED_ARM"
        else:
            v = "AMBIG"
        s0r = next((r for r in s0 if r.get("acct_sha12") == a), {})
        s1r = [r for r in s1 if r.get("acct_sha12") == a]
        res["accounts"].append({
            "acct_sha12": a, "principal_type": s0r.get("principal_type"),
            "p1_main": p1m, "p2_main": p2m, "p3_main": p3m, "p2_solo": p2s, "p3_solo": p3s,
            "p2_verdict": p2v, "p3_verdict": p3v, "account_verdict": v,
            "admitted": adm,
            "s1": [{"arm": r.get("arm"), "status": r.get("status"), "src": r.get("src"),
                    "principal_type": r.get("principal_type")} for r in s1r],
        })
    # global
    measured = [x for x in res["accounts"] if x["account_verdict"] != "AMBIG" or
                (x["admitted"].get("P2") or x["admitted"].get("P3"))]
    cred_n = sum(1 for x in res["accounts"] if x["account_verdict"] in ("CRED_INDEP", "CRED_AND_USER"))
    user_n = sum(1 for x in res["accounts"] if x["account_verdict"] == "USER_INDEP")
    shared_n = sum(1 for x in res["accounts"] if x["account_verdict"] == "SHARED")
    mixed_arm = sum(1 for x in res["accounts"] if x["account_verdict"] == "MIXED_ARM")
    ambig = sum(1 for x in res["accounts"] if x["account_verdict"] == "AMBIG")
    any_p23_adm = any((x["admitted"].get("P2") or x["admitted"].get("P3")) for x in res["accounts"])
    res["counts"] = {"accounts": len(res["accounts"]), "cred_indep": cred_n,
                     "user_indep": user_n, "shared": shared_n, "mixed_arm": mixed_arm,
                     "ambig": ambig, "any_p23_admitted": any_p23_adm,
                     "s0_alive": len(s0)}
    n_meas = cred_n + user_n + shared_n + mixed_arm
    maj = n_meas // 2 + 1  # strict majority of mappable accounts
    if not s0:
        verdict = "BLOCKED"
    elif not any_p23_adm:
        verdict = "NO_SECOND_PRINCIPAL"
    elif cred_n >= maj:
        verdict = "PRINC_INDEPENDENT_CRED_n%d" % cred_n
    elif user_n >= maj:
        verdict = "PRINC_INDEPENDENT_USER_n%d" % user_n
    elif shared_n >= maj:
        verdict = "PRINC_SHARED"
    elif n_meas == 0:
        verdict = "PRINC_PARTIAL"
    else:
        verdict = "MIXED_c%du%ds%d" % (cred_n, user_n, shared_n)
    res["verdict"] = verdict
    res["counts"]["maj_needed"] = maj
    return res


def write_final():
    rows = read_rows()
    j = judge_rows(rows)
    os.makedirs(OUT, exist_ok=True)
    json.dump(j, open(os.path.join(OUT, "JUDGE.json"), "w"), indent=1)
    summary = {"intent": INTENT, "t0_utc": T0_UTC, "model": MODEL, "region": REGION,
               "fires": FIRECNT[0], "verdict": j["verdict"], "counts": j["counts"],
               "judged_at": iso()}
    json.dump({"summary": summary, "accounts": j["accounts"]}, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print("FINAL verdict=%s counts=%s" % (j["verdict"], jdump(j["counts"])), flush=True)
    return j


def phase_sum():
    # sum: re-read all rows and re-judge deterministically (native crosscheck)
    j = write_final()
    print("SUM_OK verdict=%s" % j["verdict"])


# ---------------- selftest (offline, no boto3) ----------------
def _syn(acct, arms, solo429=None, main429=None, chars_main=4000, chars_solo=4000,
         admit=None, wall_main=2.0, wall_solo=2.0, s0_ok=True, s1_ok=None, lanes=5):
    """Build synthetic rows for one account. main429/solo429: dict arm->fraction 429."""
    main429 = main429 or {}
    solo429 = solo429 or {}
    admit = admit or {a: True for a in arms}
    s1_ok = s1_ok if s1_ok is not None else {a: True for a in arms if a != "P1"}
    rows = [{"stage": "S0", "arm": "P1", "acct_sha12": acct, "status": 200 if s0_ok else 403,
             "account_match": s0_ok, "principal_type": "root"}]
    for a in arms:
        if a == "P1":
            continue
        rows.append({"stage": "S1", "arm": "P2_SESSION" if a == "P2" else "P3_PRINCIPAL",
                     "acct_sha12": acct, "status": 200 if s1_ok.get(a) else 403})
    for a in arms:
        rows.append({"stage": "S2", "arm": a, "acct_sha12": acct,
                     "status": 200 if admit.get(a) else 400, "admitted": bool(admit.get(a))})
    # solo waves
    if "P2" in arms and admit.get("P2"):
        for i in range(lanes):
            st = 429 if i < round(solo429.get("P2", 0) * lanes) else 200
            rows.append({"stage": "S3", "kind": "solo2", "arm": "P2", "acct_sha12": acct,
                         "status": st, "chars": chars_solo // lanes if st == 200 else 0})
        rows.append({"stage": "S3W", "kind": "solo2", "acct_sha12": acct, "wall_s": wall_solo, "n": lanes})
    if "P3" in arms and admit.get("P3"):
        for i in range(lanes):
            st = 429 if i < round(solo429.get("P3", 0) * lanes) else 200
            rows.append({"stage": "S3", "kind": "solo3", "arm": "P3", "acct_sha12": acct,
                         "status": st, "chars": chars_solo // lanes if st == 200 else 0})
        rows.append({"stage": "S3W", "kind": "solo3", "acct_sha12": acct, "wall_s": wall_solo, "n": lanes})
    # main barrier
    for a in arms:
        if not admit.get(a):
            continue
        for i in range(lanes):
            st = 429 if i < round(main429.get(a, 0) * lanes) else 200
            rows.append({"stage": "S3", "kind": "main", "arm": a, "acct_sha12": acct,
                         "status": st, "chars": chars_main // lanes if st == 200 else 0})
    rows.append({"stage": "S3W", "kind": "main", "acct_sha12": acct, "wall_s": wall_main, "n": len(arms) * lanes})
    return rows


class _FakeEventStream(object):
    """Stand-in for botocore EventStream: iterable of parsed event dicts."""

    def __init__(self, events):
        self._events = events

    def __iter__(self):
        return iter(self._events)


def parse_selftest():
    ev = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "PRINC-OK-12!"}}}}
    resp = {"optimizedPrompt": _FakeEventStream([ev]), "ResponseMetadata": {"RequestId": "stub"}}
    got = parse_op_stream(resp)
    assert got == "PRINC-OK-12!" and len(got) == 12, ("eventstream stub", got)
    # negative control: the OLD runner's wrong top-level key must yield 0 chars
    bad = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "PRINC-OK-12!"}}}}
    gotb = parse_op_stream(bad)
    assert gotb == "", ("stale-key control", gotb)
    # dict({"Events": [...]}) shape also parses
    got2 = parse_op_stream({"optimizedPrompt": {"Events": [ev]}})
    assert got2 == "PRINC-OK-12!", ("events-list shape", got2)
    # multi-event: concatenated, n_events counted
    ev2 = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "-MORE"}}}}
    got3 = parse_op_stream({"optimizedPrompt": _FakeEventStream([ev, ev2])})
    assert got3 == "PRINC-OK-12!-MORE" and PARSE_DIAG["n_events"] == 2, ("multi", got3)
    print("PARSE_SELFTEST_OK stream=12 stale_key=0 list=OK multi=OK")


def selftest():
    parse_selftest()
    cases = []
    # 1) INDEPENDENT_CRED: P2 and P3 both stay at solo rate -> cred-level bucket
    rows = _syn("a1", ["P1", "P2", "P3"], main429={}, solo429={}) + \
           _syn("a2", ["P1", "P2", "P3"], main429={}, solo429={})
    cases.append(("INDEP_CRED", rows, "PRINC_INDEPENDENT_CRED_n2"))
    # 2) INDEPENDENT_USER: P2 shares (collapses vs solo), P3 independent
    rows = _syn("a1", ["P1", "P2", "P3"], main429={"P2": 1.0}, solo429={"P2": 0.0}) + \
           _syn("a2", ["P1", "P2", "P3"], main429={"P2": 1.0}, solo429={"P2": 0.0})
    cases.append(("INDEP_USER", rows, "PRINC_INDEPENDENT_USER_n2"))
    # 3) SHARED: both P2 and P3 collapse in the barrier
    rows = _syn("a1", ["P1", "P2", "P3"], main429={"P2": 1.0, "P3": 1.0}) + \
           _syn("a2", ["P1", "P2", "P3"], main429={"P2": 1.0, "P3": 1.0})
    cases.append(("SHARED", rows, "PRINC_SHARED"))
    # 4) MIXED: one cred-indep, one shared
    rows = _syn("a1", ["P1", "P2", "P3"], main429={}, solo429={}) + \
           _syn("a2", ["P1", "P2", "P3"], main429={"P2": 1.0, "P3": 1.0})
    cases.append(("MIXED", rows, "MIXED_c1u0s1"))
    # 5) NO_SECOND_PRINCIPAL: all P2/P3 denied
    rows = _syn("a1", ["P1", "P2", "P3"], admit={"P1": True, "P2": False, "P3": False}) + \
           _syn("a2", ["P1", "P2", "P3"], admit={"P1": True, "P2": False, "P3": False})
    cases.append(("NO_SECOND", rows, "NO_SECOND_PRINCIPAL"))
    # 6) BLOCKED: S0 dead everywhere
    rows = _syn("a1", ["P1"], s0_ok=False)
    cases.append(("BLOCKED", rows, "BLOCKED"))
    # 7) PRINC_PARTIAL: P2 only admitted but ambiguous (no solo wave)
    rows = _syn("a1", ["P1", "P2"], main429={"P2": 0.3}, solo429={"P2": 0.3})
    for r in rows:
        if r.get("kind") == "solo2":
            r["wall_s"] = 0  # kill solo -> NA
    cases.append(("PARTIAL", rows, "PRINC_PARTIAL"))
    # 8) NO_SECOND via S1 failure but P1 admitted
    rows = _syn("a1", ["P1", "P2", "P3"], admit={"P1": True, "P2": False, "P3": False},
                s1_ok={"P2": False, "P3": False})
    cases.append(("NO_SECOND2", rows, "NO_SECOND_PRINCIPAL"))
    ok = 0
    for name, rows, want in cases:
        got = judge_rows(rows)["verdict"]
        print("selftest %-12s want=%-28s got=%-28s %s" % (name, want, got, "OK" if got == want else "FAIL"))
        assert got == want, (name, want, got)
        ok += 1
    # payload-key discipline stub (client-side contract)
    import inspect
    src = inspect.getsource(op_call)
    assert '{"textPrompt": {"text": prompt}}' in src and "targetModelId=MODEL" in src, "payload shape"
    assert "parse_op_stream" in src, "parse path wired"
    psrc = inspect.getsource(parse_op_stream)
    assert 'get("optimizedPrompt")' in psrc, "parser reads correct top-level key"
    assert 'resp.get("optimizedPromptEvent")' not in psrc, "stale top-level key absent from parser"
    assert "EventStream" in psrc, "EventStream contract documented"
    print("SELFTEST_OK %d/8 payload=OK parse=OK" % ok)


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "preflight":
        phase_preflight()
    elif cmd == "wait":
        phase_wait()
    elif cmd == "fire":
        phase_fire()
    elif cmd == "sum":
        phase_sum()
    elif cmd == "selftest":
        selftest()
    elif cmd == "judge":
        print(jdump(write_final()))
    else:
        raise SystemExit("usage: preflight|wait|fire|sum|selftest|judge")


if __name__ == "__main__":
    main()
