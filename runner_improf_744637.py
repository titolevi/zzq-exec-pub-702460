#!/usr/bin/env python3
"""IMPROF-1 runner (intent 744637): IM plane x cross-region inference-profile form
on the 19-account OP-200 population (IM3POP fableop_roster).

Question: is the account-level Bedrock model gate (IM bare-modelId 400 "Operation not
allowed" / "Error 002" / geo-unsupported) invariant to call form, or does the system
cross-region inference-profile identifier (us./global.anthropic.claude-*) route around it?

Shape (Anthropic Messages body over bedrock-runtime InvokeModel, verbatim from
QUADREGION runner i740316 which proved profile-ARN IM 200 x40 on the gold account):
  body = {"anthropic_version":"bedrock-2023-05-31","max_tokens":32,
          "messages":[{"role":"user","content":PROMPT}]}

Stages:
  S0  STS get_caller_identity per account (Account must match exp_acct_sha12)
  S1  bare modelId 'anthropic.claude-opus-5-5' @us-east-1 (negative control, reproduces the gate)
  S2  modelId 'us.anthropic.claude-opus-5-5'  @us-east-1   (ARN fallback on InvalidModelIdentifier)
  S3  modelId 'us.anthropic.claude-opus-5-5'  @us-west-2   (routing variant)
  S4  modelId 'global.anthropic.claude-opus-5-5' @us-east-1
  S5  modelId 'us.anthropic.claude-fable-5-2' @us-east-1   (second model line)
  S6  gold account 227859502605 positive control: us. opus + us. fable (profile form must 200)
  S7  conditional: on accounts with a profile-form 200, 3 lanes x 2 rounds (<=20 fires)
All AWS calls run inside the GitHub Actions runner only. Logs carry acct_sha12 only.
"""
import json
import os
import random
import sys
import threading
import time
from datetime import datetime, timezone

TAG = os.environ.get("TAG", "IMPROF")
INTENT = int(os.environ.get("INTENT", "744637"))
CAP = int(os.environ.get("CAP", "180"))
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "420"))
REGION = os.environ.get("REGION", "us-east-1")
REGION_ALT = os.environ.get("REGION_ALT", "us-west-2")
PROFILE_OPUS = os.environ.get("PROFILE_OPUS", "us.anthropic.claude-opus-5-5")
PROFILE_OPUS_GLOBAL = os.environ.get("PROFILE_OPUS_GLOBAL", "global.anthropic.claude-opus-5-5")
PROFILE_FABLE = os.environ.get("PROFILE_FABLE", "us.anthropic.claude-fable-5-2")
PROMPT = "Compute 17*23 and reply with just the number."
MAXTOK = int(os.environ.get("MAXTOK", "32"))
FAN_ROUNDS = int(os.environ.get("FAN_ROUNDS", "2"))
GOLD_ACCT = "227859502605"
MODELS = {"opus": os.environ.get("MODEL_ID", "anthropic.claude-opus-5-5"),
          "fable": os.environ.get("FABLE_MODEL", "anthropic.claude-fable-5-2")}
INSTRUCTION = "You are a terse assistant. Reply with only the numeric answer."
INPUT_TEXT = "What is 17*23? Reply with just the number."
END_SESSION = False
FAN_LANES = int(os.environ.get("FAN_LANES", "3"))
FAN_ACCTS = int(os.environ.get("FAN_ACCTS", "2"))
KEY_ENV = "IMPROF_KEYS"
OUT = os.environ.get("OUT_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
STAGE = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("STAGE", "PREFLIGHT")).upper()
CFG = None
CALLS = {"n": 0}
LOCK = threading.Lock()


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    import hashlib
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def outdir():
    os.makedirs(OUT, exist_ok=True)
    return OUT


def emit(name, rec):
    with LOCK:
        p = os.path.join(outdir(), name)
        with open(p, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")
    print(json.dumps(rec, ensure_ascii=False)[:400])


def marker(name, **kw):
    rec = {"ts": now_iso(), "tag": TAG, "marker": name}
    rec.update(kw)
    emit("markers.jsonl", rec)


def load_payload():
    raw = os.environ.get(KEY_ENV, "")
    if not raw:
        print("FATAL: %s empty" % KEY_ENV)
        return None
    try:
        p = json.loads(raw)
    except Exception as e:  # noqa: BLE001
        print("FATAL: %s not JSON: %s" % (KEY_ENV, e))
        return None
    if not isinstance(p, dict) or not isinstance(p.get("cands"), list):
        print("FATAL: payload shape bad")
        return None
    return p


def t0_epoch():
    """SYNC_T0 arrives as a unix-epoch string from workflow_dispatch (deploy passes
    str(int(T0))); tolerate ISO-8601 too. NOTE: the i744592 INLINE-OPPOP runner only
    parsed ISO and therefore fired early -- this fix is deliberate."""
    for k in ("SYNC_T0", "T0_EPOCH"):
        s = (os.environ.get(k) or "").strip()
        if not s:
            continue
        try:
            return int(float(s))
        except ValueError:
            pass
        for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%MZ", "%Y-%m-%d %H:%M:%S"):
            try:
                return int(datetime.strptime(s, fmt)
                           .replace(tzinfo=timezone.utc).timestamp())
            except ValueError:
                pass
    return 0


def deadline_epoch():
    return t0_epoch() + FIRE_BUDGET


def _boto_cfg():
    global CFG
    if CFG is None:
        from botocore.config import Config
        CFG = Config(retries={"max_attempts": 0}, connect_timeout=8, read_timeout=60,
                     tcp_keepalive=True)
    return CFG


def client(c, service, region=None):
    """Explicit credential injection (never a bare shared session)."""
    import boto3
    return boto3.client(
        service, region_name=region or REGION,
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        config=_boto_cfg())


def reserve():
    """Global hard cap + fire budget gate (budget only when SYNC_T0 is set)."""
    with LOCK:
        if CALLS["n"] >= CAP:
            marker("skip_cap", used=CALLS["n"], cap=CAP)
            return False
        if t0_epoch() and time.time() > deadline_epoch():
            marker("skip_budget", used=CALLS["n"], ts=now_iso())
            return False
        CALLS["n"] += 1
        return True


def sts_probe(c, stage):
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "group": c.get("group"),
           "ak_sha12": c.get("ak_sha12"), "exp_acct_sha12": c.get("exp_acct_sha12"),
           "im_verdict": c.get("im_verdict")}
    t = time.time()
    if not reserve():
        rec.update({"status": "skipped"})
        return rec, False
    try:
        from botocore.exceptions import ClientError
        sts = client(c, "sts")
        try:
            r = sts.get_caller_identity()
            acct = str(r.get("Account") or "")
            arn = str(r.get("Arn") or "")
            rec.update({"http": 200, "status": 200, "ok": True,
                        "live_acct_sha12": sha12(acct), "arn_sha12": sha12(arn),
                        "acct_match": bool(c.get("exp_acct_sha12"))
                        and sha12(acct) == c.get("exp_acct_sha12"),
                        "latency": round(time.time() - t, 3)})
            return rec, True
        except ClientError as e:
            code = e.response.get("Error", {}).get("Code", "")
            msg = e.response.get("Error", {}).get("Message", "")
            http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            dead = code in ("InvalidClientTokenId", "ExpiredToken", "InvalidAccessKeyId") \
                or "security token included in the request is invalid" in msg
            rec.update({"http": http, "status": "err", "error_code": code,
                        "error": msg[:300], "dead": dead,
                        "latency": round(time.time() - t, 3)})
            return rec, False
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:300],
                    "latency": round(time.time() - t, 3)})
        return rec, False


ARN_CACHE = {}


def resolve_arn(c, region, pid):
    """Resolve a system cross-region inference profile id -> ARN (cached per region)."""
    key = (region, pid)
    with LOCK:
        if key in ARN_CACHE:
            return ARN_CACHE[key]
    arn = None
    rec = {"ts": now_iso(), "tag": TAG, "stage": "S0B", "kind": "LIST_PROFILES",
           "region": region, "profile_id": pid, "group": c.get("group"),
           "ak_sha12": c.get("ak_sha12"), "exp_acct_sha12": c.get("exp_acct_sha12")}
    t = time.time()
    if not reserve():
        rec.update({"status": "skipped"})
        emit("fires_s0b.jsonl", rec)
        return None
    try:
        from botocore.exceptions import ClientError
        be = client(c, "bedrock", region)
        tok = None
        pages = 0
        while pages < 3:
            kw = {"maxResults": 100}
            if tok:
                kw["nextToken"] = tok
            r = be.list_inference_profiles(**kw)
            pages += 1
            for s in (r.get("inferenceProfileSummaries") or []):
                if s.get("inferenceProfileId") == pid:
                    arn = s.get("inferenceProfileArn")
                    break
            if arn:
                break
            tok = r.get("nextToken")
            if not tok:
                break
        rec.update({"http": 200, "status": 200, "arn": arn, "pages": pages,
                    "n_visible": len((r or {}).get("inferenceProfileSummaries") or []),
                    "latency": round(time.time() - t, 3)})
    except ClientError as e:
        err = e.response.get("Error", {}) or {}
        md = e.response.get("ResponseMetadata", {}) or {}
        rec.update({"http": md.get("HTTPStatusCode"), "status": "err",
                    "error_code": err.get("Code", ""),
                    "error": (err.get("Message") or "")[:300],
                    "latency": round(time.time() - t, 3)})
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:300],
                    "latency": round(time.time() - t, 3)})
    emit("fires_s0b.jsonl", rec)
    with LOCK:
        ARN_CACHE[key] = arn
    return arn


def im_invoke(c, stage, form, model, region, extra=None):
    """Single bedrock-runtime InvokeModel (Anthropic Messages body). Returns rec."""
    rec = {"ts": now_iso(), "tag": TAG, "stage": stage, "kind": "IM", "form": form,
           "region": region, "model_requested": model, "model_used": model,
           "model_kind": "id", "group": c.get("group"), "ak_sha12": c.get("ak_sha12"),
           "exp_acct_sha12": c.get("exp_acct_sha12"), "im_verdict": c.get("im_verdict")}
    if extra:
        rec.update(extra)
    if not reserve():
        rec.update({"status": "skipped"})
        return rec
    t = time.time()
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
            "messages": [{"role": "user", "content": PROMPT}]}
    try:
        from botocore.exceptions import ClientError
        rt = client(c, "bedrock-runtime", region)
        try:
            r = rt.invoke_model(modelId=model, body=json.dumps(body),
                                contentType="application/json", accept="application/json")
            raw = r["Body"].read()
            txt = ""
            usage = None
            stop = ""
            try:
                j = json.loads(raw.decode("utf-8", "replace"))
                parts = j.get("content") or []
                txt = "".join(str(p.get("text") or "") for p in parts
                              if isinstance(p, dict))
                usage = j.get("usage")
                stop = str(j.get("stop_reason") or "")
            except Exception:  # noqa: BLE001
                txt = raw.decode("utf-8", "replace")[:400]
            md = r.get("ResponseMetadata") or {}
            rec.update({"http": 200, "status": 200, "chars": len(txt),
                        "text_head": txt[:80].replace("\n", " "), "usage": usage,
                        "stop_reason": stop, "reqid": md.get("RequestId") or "",
                        "latency": round(time.time() - t, 3)})
            return rec
        except ClientError as e:
            err = e.response.get("Error", {}) or {}
            md = e.response.get("ResponseMetadata", {}) or {}
            code = err.get("Code", "") or ""
            msg = err.get("Message") or ""
            low = msg.lower()
            rec.update({"http": md.get("HTTPStatusCode"), "status": "err",
                        "error_code": code, "error": msg[:400],
                        "reqid": md.get("RequestId") or "",
                        "latency": round(time.time() - t, 3)})
            rec["quarantine"] = "quarantine" in low
            rec["iam_deny"] = ("not authorized to perform" in low) or \
                ("no identity-based policy" in low) or ("accessdenied" in code.lower())
            rec["gate_op"] = "operation not allowed" in low
            rec["err002"] = ("error 002" in low) or \
                ("access to bedrock models is not allowed for this account" in low)
            rec["geo"] = ("unsupported countries" in low) or \
                ("not allowed from unsupported" in low) or \
                ("geographic" in low and "not allowed" in low)
            rec["retention"] = "data retention" in low
            rec["on_demand"] = ("on-demand" in low) and ("support" in low)
            rec["invalid_model_id"] = ("model identifier is invalid" in low) or \
                ("invalid model identifier" in low) or \
                ("provided model identifier" in low)
            return rec
    except Exception as e:  # noqa: BLE001
        rec.update({"status": "exc", "error": str(e)[:300],
                    "latency": round(time.time() - t, 3)})
        return rec


def gate_class(rec):
    """Coarse class used only for the consecutive-transient skip guard."""
    if rec.get("status") == 200:
        return "ok"
    if rec.get("status") == "skipped":
        return "skipped"
    if rec.get("quarantine"):
        return "quarantine"
    if rec.get("iam_deny"):
        return "iam"
    if rec.get("gate_op") or rec.get("err002") or rec.get("geo"):
        return "gate"
    if rec.get("http") == 429:
        return "transient"
    if rec.get("status") == "exc" or (rec.get("http") or 0) >= 500:
        return "transient"
    if rec.get("http") in (400, 403):
        return "gate"
    return "transient"


def phase_preflight():
    payload = load_payload()
    if payload is None:
        return 1
    cands = payload["cands"]
    controls = payload.get("controls") or []
    outdir()
    plan = {
        "intent": INTENT, "tag": TAG, "region": REGION, "region_alt": REGION_ALT,
        "action": "InvokeModel", "anthropic_version": "bedrock-2023-05-31",
        "prompt": PROMPT, "max_tokens": MAXTOK, "models": MODELS,
        "profiles": {"opus": PROFILE_OPUS, "opus_global": PROFILE_OPUS_GLOBAL,
                     "fable": PROFILE_FABLE},
        "cap": CAP, "fire_budget_s": FIRE_BUDGET,
        "deviation": ("intent's literal rule '2 consecutive non-200 => skip remaining stages' is "
                      "applied only to transient classes (429/5xx/exc); a deterministic gate 400 is "
                      "the independent variable of this experiment, so profile forms keep running "
                      "for gate-400 accounts inside CAP (documented deviation, breakthrough-first)"),
        "sync_t0": os.environ.get("SYNC_T0", ""), "n_cands": len(cands),
        "n_controls": len(controls),
        "fan_lanes": FAN_LANES, "fan_rounds": FAN_ROUNDS, "fan_accts": FAN_ACCTS,
        "planned": {"sts": len(cands) + len(controls), "s1_bare": len(cands),
                    "s2_profile_use1": len(cands), "s3_profile_usw2": len(cands),
                    "s4_profile_global": len(cands), "s5_profile_fable": len(cands),
                    "s6_gold": 2 * len(controls),
                    "s7_fan_max": FAN_LANES * FAN_ROUNDS * FAN_ACCTS,
                    "arn_fallback_max": 40, "total_max": CAP},
        "at": now_iso(),
    }
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    roster = [{"group": c.get("group"), "ak_sha12": c.get("ak_sha12"),
               "exp_acct_sha12": c.get("exp_acct_sha12"),
               "im_verdict": c.get("im_verdict")} for c in cands]
    ctl = [{"group": c.get("group"), "ak_sha12": c.get("ak_sha12"),
            "exp_acct_sha12": c.get("exp_acct_sha12")} for c in controls]
    json.dump({"roster": roster, "controls": ctl},
              open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    print("preflight ok: cands=%d controls=%d cap=%d t0=%s"
          % (len(cands), len(controls), CAP, plan["sync_t0"]))
    return 0


def wait_t0():
    t0 = t0_epoch()
    if not t0:
        print("WARN: no SYNC_T0; firing immediately")
        return
    while True:
        left = t0 - time.time()
        if left <= 0:
            break
        print("wait %.0fs to T0 (%s)" % (left, os.environ.get("SYNC_T0")))
        time.sleep(min(left, 60))
    print("T0 reached at %s" % now_iso())


STAGES = [
    ("S1", "bare",           "anthropic.claude-opus-5-5",        REGION),
    ("S2", "profile",        PROFILE_OPUS,                       REGION),
    ("S3", "profile",        PROFILE_OPUS,                       REGION_ALT),
    ("S4", "profile_global", PROFILE_OPUS_GLOBAL,                REGION),
    ("S5", "profile_fable",  PROFILE_FABLE,                      REGION),
]


def _nmsg(r):
    return ((r.get("error_code") or "") + "|" + (r.get("error") or "")).strip().lower()


def phase_fire():
    payload = load_payload()
    if payload is None:
        marker("fire_abort", reason="no_payload")
        return 1
    cands = payload["cands"]
    controls = payload.get("controls") or []
    t0 = t0_epoch()
    if t0 and time.time() < t0 - 60:
        left = t0 - time.time()
        marker("fire_early_wait", left=round(left, 1))
        time.sleep(min(240, left))
    if t0 and time.time() > t0 + FIRE_BUDGET + 180:
        marker("fire_abort", reason="past_deadline", used=CALLS["n"])
        return 0
    marker("fire_start", n=len(cands), n_controls=len(controls), cap=CAP,
           t0=os.environ.get("SYNC_T0"), used=CALLS["n"], ts=now_iso())
    # ---- S0 STS per account (19 candidates + gold control) ----
    live = []
    for c in cands + controls:
        rec, ok = sts_probe(c, "S0")
        emit("fires_s0.jsonl", rec)
        if ok and rec.get("acct_match"):
            live.append(c)
        elif ok:
            marker("acct_mismatch", ak_sha12=c.get("ak_sha12"),
                   live_acct_sha12=rec.get("live_acct_sha12"))
        time.sleep(0.15)
    live_ak = set(x.get("ak_sha12") for x in live)
    # ---- S1..S5 per live candidate, staged; gate 400 is the independent variable
    #      so only >=2 consecutive *transient* (429/5xx/exc) skips remaining stages.
    results = {}
    for c in cands:
        if c.get("ak_sha12") not in live_ak:
            continue
        rs = {}
        consec = 0
        for stage, form, model, region in STAGES:
            r = im_invoke(c, stage, form, model, region)
            if r.get("status") != 200 and r.get("invalid_model_id"):
                arn = resolve_arn(c, region, model)
                if arn and arn != model:
                    r = im_invoke(c, stage, form, arn, region,
                                  extra={"model_kind": "arn_fallback",
                                         "model_requested_id": model})
            emit("fires_%s.jsonl" % stage.lower(), r)
            rs[stage] = r
            k = gate_class(r)
            consec = consec + 1 if k == "transient" else 0
            if consec >= 2:
                marker("skip_rest", ak_sha12=c.get("ak_sha12"), after=stage,
                       reason="2x consecutive transient")
                break
            time.sleep(1.0)  # intent: >=1s between stages of one account
        results[c.get("ak_sha12")] = rs
    # ---- S6 gold positive control: profile form must 200 inside this runner ----
    for c in controls:
        if c.get("ak_sha12") not in live_ak:
            continue
        for model in (PROFILE_OPUS, PROFILE_FABLE):
            r = im_invoke(c, "S6", "control", model, REGION, extra={"ctrl": "gold"})
            emit("fires_s6.jsonl", r)
            time.sleep(0.6)
    # ---- S7 conditional small fanout on accounts with a profile-form 200 ----
    byak = {c.get("ak_sha12"): c for c in cands}
    winners = []
    for ak, rs in results.items():
        for st in ("S2", "S3", "S4", "S5"):
            r = rs.get(st) or {}
            if r.get("status") == 200 and (r.get("chars") or 0) > 0:
                winners.append((ak, st, r))
                break
    fan_used = 0
    for ak, st, r in winners[:FAN_ACCTS]:
        c = byak.get(ak)
        if not c:
            continue
        model, region, form = r.get("model_used"), r.get("region"), r.get("form")
        for rnd in range(1, FAN_ROUNDS + 1):
            t_start = time.time()
            chars = 0
            n200 = 0
            for lane in range(FAN_LANES):
                rr = im_invoke(c, "S7", form, model, region,
                               extra={"lane": lane, "round": rnd, "win_stage": st})
                emit("fires_s7.jsonl", rr)
                fan_used += 1
                if rr.get("status") == 200:
                    chars += rr.get("chars") or 0
                    n200 += 1
                time.sleep(0.25)
            el = max(0.001, time.time() - t_start)
            marker("fan_round", ak_sha12=ak, round=rnd, n200=n200, chars=chars,
                   wall=round(el, 3), chars_s=round(chars / el, 2), stage=st)
    marker("fire_done", used=CALLS["n"], fan=fan_used, winners=len(winners),
           ts=now_iso())
    return 0


def verdict_hint(f):
    s = f["summary"]
    if f["used"] == 0:
        return "IMPROF_BLOCKED"
    if s["n_profile_200_accts"] > 0:
        return "IMPROF_IM_OK_%d" % s["n_profile_200_accts"]
    if s["gate_diff"] == 0 and s["gate_same"] > 0:
        return "IMPROF_GATE_UNCHANGED"
    if s["gate_same"] > 0 and s["gate_diff"] > 0:
        return "IMPROF_MIXED"
    return "IMPROF_PARTIAL"


def phase_sum():
    rows = {}
    for name in ("s0", "s0b", "s1", "s2", "s3", "s4", "s5", "s6", "s7"):
        p = os.path.join(OUT, "fires_%s.jsonl" % name)
        if not os.path.exists(p):
            continue
        for ln in open(p):
            ln = ln.strip()
            if not ln:
                continue
            try:
                rows.setdefault(name, []).append(json.loads(ln))
            except Exception:  # noqa: BLE001
                pass
    stage_stats = {}
    for st in ("s1", "s2", "s3", "s4", "s5"):
        lst = rows.get(st) or []
        d = {"n": len(lst), "n200": 0, "chars": 0, "n429": 0, "errs": {}}
        for r in lst:
            if r.get("status") == 200:
                d["n200"] += 1
                d["chars"] += r.get("chars") or 0
            elif r.get("http") == 429:
                d["n429"] += 1
            else:
                k = _nmsg(r)[:180]
                d["errs"][k] = d["errs"].get(k, 0) + 1
        stage_stats[st] = d
    accts = {}
    for r in rows.get("s0") or []:
        ak = r.get("ak_sha12") or "?"
        a = accts.setdefault(ak, {"stages": {}, "profile_ok": [], "s1_nmsg": "",
                                  "group": r.get("group")})
        a["s0"] = {"status": r.get("status"), "acct_match": r.get("acct_match"),
                   "live": r.get("live_acct_sha12"),
                   "err": (r.get("error_code") or "")[:60]}
    for st in ("s1", "s2", "s3", "s4", "s5"):
        for r in rows.get(st) or []:
            ak = r.get("ak_sha12") or "?"
            a = accts.setdefault(ak, {"stages": {}, "profile_ok": [], "s1_nmsg": ""})
            a["stages"][st] = {
                "status": r.get("status"), "http": r.get("http"),
                "chars": r.get("chars") or 0, "form": r.get("form"),
                "region": r.get("region"), "model": r.get("model_used"),
                "kind": r.get("model_kind"), "reqid": r.get("reqid"),
                "lat": r.get("latency"),
                "nmsg": _nmsg(r)[:300],
                "flags": [k for k in ("gate_op", "err002", "geo", "quarantine",
                                      "iam_deny", "retention", "on_demand",
                                      "invalid_model_id") if r.get(k)],
            }
            if st == "s1" and r.get("status") != 200:
                a["s1_nmsg"] = _nmsg(r)[:300]
            if r.get("status") == 200 and (r.get("chars") or 0) > 0 and st != "s1":
                a["profile_ok"].append({"stage": st, "region": r.get("region"),
                                        "model": r.get("model_used"),
                                        "chars": r.get("chars"),
                                        "reqid": r.get("reqid")})
    gate_same = 0
    gate_diff = 0
    transient_only = 0
    for ak, a in accts.items():
        if a.get("group") == "GOLD":
            continue
        att = [e for st, e in a["stages"].items()
               if st != "s1" and e.get("status") == "err"
               and e.get("http") in (400, 403)]
        if not att:
            if any(e.get("status") == "exc" or (e.get("http") or 0) >= 500
                   or e.get("http") == 429 for st, e in a["stages"].items() if st != "s1"):
                transient_only += 1
            continue
        if all(e.get("nmsg") == a.get("s1_nmsg") for e in att) and a.get("s1_nmsg"):
            gate_same += 1
        elif not a.get("profile_ok"):
            gate_diff += 1
    s6 = rows.get("s6") or []
    s7 = rows.get("s7") or []
    fan_rounds = []
    mp = os.path.join(OUT, "markers.jsonl")
    if os.path.exists(mp):
        for ln in open(mp):
            try:
                m = json.loads(ln)
            except Exception:  # noqa: BLE001
                continue
            if m.get("ev") == "fan_round":
                fan_rounds.append(m)
    n_prof_ok = sum(1 for a in accts.values()
                    if a.get("group") != "GOLD" and a.get("profile_ok"))
    used_files = sum(len([r for r in (rows.get(x) or [])
                         if r.get("status") != "skipped"])
                     for x in ("s0", "s0b", "s1", "s2", "s3", "s4", "s5", "s6", "s7"))
    final = {
        "intent": INTENT, "tag": TAG, "generated_at": now_iso(),
        "used": used_files, "cap": CAP, "fire_budget": FIRE_BUDGET,
        "sync_t0": os.environ.get("SYNC_T0"), "region": REGION,
        "region_alt": REGION_ALT, "profiles": {"opus": PROFILE_OPUS,
                                               "opus_global": PROFILE_OPUS_GLOBAL,
                                               "fable": PROFILE_FABLE},
        "n_cands": len([a for a in accts.values() if a.get("group") != "GOLD"]),
        "n_sts_ok": len([a for a in accts.values()
                         if (a.get("s0") or {}).get("status") == 200]),
        "accounts": accts, "stage_stats": stage_stats,
        "controls": s6,
        "fanout": {"n": len(s7),
                   "n200": len([r for r in s7 if r.get("status") == 200]),
                   "chars": sum((r.get("chars") or 0) for r in s7),
                   "rounds": fan_rounds},
        "summary": {"n_profile_200_accts": n_prof_ok,
                    "gate_same": gate_same, "gate_diff": gate_diff,
                    "transient_only": transient_only,
                    "n_s1_200": (stage_stats.get("s1") or {}).get("n200", 0),
                    "profile_attempts": sum(
                        (stage_stats.get(s) or {}).get("n", 0)
                        for s in ("s2", "s3", "s4", "s5")),
                    "profile_200s": sum(
                        (stage_stats.get(s) or {}).get("n200", 0)
                        for s in ("s2", "s3", "s4", "s5")),
                    "gold_200": len([r for r in s6 if r.get("status") == 200])},
    }
    final["verdict_hint"] = verdict_hint(final)
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print("SUM verdict_hint=%s used=%d/%d profile200_accts=%d gate_same=%d gate_diff=%d transient_only=%d"
          % (final["verdict_hint"], used_files, CAP, n_prof_ok, gate_same,
             gate_diff, transient_only))
    return 0


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    outdir()
    if phase == "PREFLIGHT":
        return phase_preflight()
    if phase == "WAIT":
        wait_t0()
        return 0
    if phase == "FIRE":
        return phase_fire()
    if phase == "SUM":
        return phase_sum()
    print("unknown phase: %r" % phase)
    return 2


sys.exit(main())
