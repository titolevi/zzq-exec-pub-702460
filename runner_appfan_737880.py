#!/usr/bin/env python3
"""APPFAN runner — intent 737880 (application inference profile resource-axis probe).

Runs ONLY inside the GitHub Actions runner (zero platform-side AWS).
Stages (FIRE):
  S0  STS self-check (1 call)
  S1  CreateInferenceProfile x2: copyFrom system profile
      arn:aws:bedrock:us-east-1:079049956654:inference-profile/us.anthropic.claude-{opus-5-5,fable-5-2}
      (fallback foundation-model ARN each 1 if system-profile copy is rejected)
  S2  InvokeModel with returned application profile ARN, 1 fire per model (T-A 200 body verbatim)
  S3  only if >=1 S2 200: T-A 10 lane system profile / T-B 10 lane app profile /
      T-C 10+10 t=0 barrier; trials >=90s start-to-start
  S4  DeleteInferenceProfile for every profile created by this run (always, only self-created)
No retries (botocore max_attempts=1). Logs carry ak_sha12 only (never AK/SK).
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback

import boto3
from botocore.config import Config

INTENT = os.environ.get("INTENT", "737880")
TAG = os.environ.get("TAG", "APPFAN")
CAP = int(os.environ.get("CAP", "60"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = int(os.environ.get("MARGIN", "120"))
REGION = os.environ.get("REGION", "us-east-1")
IM_MAXTOK = int(os.environ.get("IM_MAXTOK", "4096"))
TIER_SPACING = int(os.environ.get("TIER_SPACING", "90"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "450"))  # secs from step start for stage fires

SYS_IDS = {"opus": "us.anthropic.claude-opus-5-5",
           "fable": "us.anthropic.claude-fable-5-2"}
BARE = {"opus": "anthropic.claude-opus-5-5",
        "fable": "anthropic.claude-fable-5-2"}
COPY_TPL = "arn:aws:bedrock:us-east-1:079049956654:inference-profile/%s"
FB_TPL = "arn:aws:bedrock:us-east-1::foundation-model/%s"
BIG_PROFILE_TOKENS_EXPECT = 10532

PROBE_IM_TEXT = "Compute 17*23 and reply with just the number."

# ---- XL framing (verbatim from i736614 runner / fact#727078; len=24148 sha12=3f464b405e7f) --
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
assert len(PROMPT) == 24148, "XL framing len mismatch: %d" % len(PROMPT)


def sha12_str(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


if sha12_str(PROMPT) != "3f464b405e7f":
    raise SystemExit("XL framing sha12 mismatch: %s" % sha12_str(PROMPT))

_LOCK = threading.Lock()
BUDGET = {"n": 0}


def log(msg):
    print(time.strftime("%H:%M:%SZ", time.gmtime()), str(msg)[:400], flush=True)


def outdir():
    d = os.environ.get("APPFAN_OUT", os.path.join(os.path.dirname(os.path.abspath(__file__)), "out"))
    os.makedirs(d, exist_ok=True)
    return d


def _write(rel, rec):
    p = os.path.join(outdir(), rel)
    with _LOCK:
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False, sort_keys=True) + "\n")


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t is not None else time.time()))


def t0_epoch():
    v = os.environ.get("SYNC_T0") or os.environ.get("SYNC_T0_EPOCH") or ""
    if v:
        try:
            return float(v)
        except Exception:  # noqa: BLE001
            raise SystemExit("bad SYNC_T0: %r" % v)
    return time.time()


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF


def read_roster():
    """Roster from APPFAN_KEYS env (or local test file). Never writes plaintext to disk."""
    raw = os.environ.get("APPFAN_KEYS", "")
    if not raw.strip():
        local = os.environ.get("APPFAN_ROSTER_LOCAL", "")
        if local and os.path.exists(local):
            raw = open(local, encoding="utf-8").read()
        else:
            raise SystemExit("empty roster source")
    try:
        d = json.loads(raw)
    except Exception:
        raise SystemExit("roster is not valid json")
    cs = d.get("cands") or []
    if not cs:
        raise SystemExit("no cands in roster")
    return cs


def _client(c, service="bedrock-runtime", region=None):
    return boto3.client(
        service,
        region_name=region or REGION,
        aws_access_key_id=c["ak"],
        aws_secret_access_key=c["sk"],
        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                      connect_timeout=15, read_timeout=150),
    )


def _count_call():
    with _LOCK:
        BUDGET["n"] += 1
        return BUDGET["n"]


def _cap_left():
    with _LOCK:
        return CAP - BUDGET["n"]


def _http_of(exc):
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        return (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode")
    return None


def _err_of(exc):
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        e = resp.get("Error") or {}
        return e.get("Code") or "?", (e.get("Message") or str(exc))[:300]
    return "?", str(exc)[:300]


def sts_check(c):
    if _cap_left() <= 0:
        rec = {"tag": TAG, "stage": "S0", "acct": c.get("acct"), "acct_sha12": c.get("ak_sha12"),
               "http": None, "err": "CAP_SKIP"}
        _write("fires_sts.jsonl", rec)
        return rec
    _count_call()
    rec = {"tag": TAG, "stage": "S0", "acct": c.get("acct"), "acct_sha12": c.get("ak_sha12")}
    try:
        cl = _client(c, "sts", REGION)
        r = cl.get_caller_identity()
        rec.update({"http": 200, "account": r.get("Account"), "arn": r.get("Arn")})
    except Exception as exc:  # noqa: BLE001
        rec.update({"http": _http_of(exc), "err_code": _err_of(exc)[0], "err": _err_of(exc)[1]})
    _write("fires_sts.jsonl", rec)
    log("S0 STS http=%s arn=%s err=%s" % (rec.get("http"), (rec.get("arn") or "")[:60], rec.get("err")))
    return rec


def create_profile(c, mk, copy_from, src_kind):
    """CreateInferenceProfile once (no retry). Returns record with arn on success."""
    rec = {"tag": TAG, "stage": "S1", "acct": c.get("acct"), "acct_sha12": c.get("ak_sha12"),
           "model_key": mk, "copy_from": copy_from, "src_kind": src_kind,
           "name": "appfan-%s-%s" % (mk, INTENT)}
    if _cap_left() <= 0:
        rec.update({"http": None, "err": "CAP_SKIP"})
        _write("fires_s1.jsonl", rec)
        return rec
    _count_call()
    t = time.time()
    try:
        cl = _client(c, "bedrock", REGION)
        r = cl.create_inference_profile(
            inferenceProfileName=rec["name"],
            description="APPFAN resource-axis probe intent=%s" % INTENT,
            modelSource={"copyFrom": copy_from},
        )
        rec.update({"http": 200, "status": r.get("status"),
                    "arn": r.get("inferenceProfileArn")})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        rec.update({"http": _http_of(exc), "err_code": code, "err": err})
    rec["lat"] = round(time.time() - t, 3)
    _write("fires_s1.jsonl", rec)
    log("S1 create %s src=%s http=%s status=%s arn=%s err=%s/%s" % (
        mk, src_kind, rec.get("http"), rec.get("status"), (rec.get("arn") or "")[-42:],
        rec.get("err_code"), (rec.get("err") or "")[:80]))
    return rec


def ensure_active(c, mk, rec, max_polls=2):
    """Poll GetInferenceProfile only if create status is not ACTIVE (max 2 calls)."""
    if not rec.get("arn") or rec.get("status") == "ACTIVE":
        return rec
    cl = _client(c, "bedrock", REGION)
    for _ in range(max_polls):
        if _cap_left() <= 0:
            rec["poll_err"] = "CAP_SKIP"
            break
        _count_call()
        try:
            r = cl.get_inference_profile(inferenceProfileIdentifier=rec["arn"])
            rec["status"] = r.get("status")
            log("S1 poll %s status=%s" % (mk, rec.get("status")))
        except Exception as exc:  # noqa: BLE001
            rec["poll_err"] = "%s:%s" % (_err_of(exc)[0], _err_of(exc)[1][:120])
            log("S1 poll %s err=%s" % (mk, rec["poll_err"][:160]))
            break
        if rec.get("status") == "ACTIVE":
            break
        time.sleep(3)
    _write("fires_s1.jsonl", {"tag": TAG, "stage": "S1", "acct": c.get("acct"),
                              "acct_sha12": c.get("ak_sha12"), "model_key": mk,
                              "event": "poll", "status": rec.get("status"),
                              "poll_err": rec.get("poll_err")})
    return rec


def fire_im(c, model_id, kind, stage, lane=0, trial=None, target=None, form=None):
    """InvokeModel fire (no retry). kind: im_big | im_small."""
    rec = {"tag": TAG, "stage": stage, "trial": trial, "acct": c.get("acct"),
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group"), "region": REGION,
           "lane": lane, "kind": kind, "model": model_id, "form": form}
    if _cap_left() <= 0:
        rec.update({"http": None, "err": "CAP_SKIP"})
        _write("fires_%s.jsonl" % stage.lower(), rec)
        return rec
    _count_call()
    t_start = time.time()
    try:
        cl = _client(c, "bedrock-runtime", REGION)
        if target is not None:
            d = target - time.time()
            if d > 0:
                time.sleep(d)
        t_start = time.time()
        rec.update({"t_start": iso(t_start), "t_epoch": round(t_start, 3)})
        if target is not None:
            rec["t0_off"] = round(t_start - target, 3)
        content = PROMPT if kind == "im_big" else PROBE_IM_TEXT
        mt = IM_MAXTOK if kind == "im_big" else 16
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                           "max_tokens": mt,
                           "messages": [{"role": "user", "content": content}]})
        resp = cl.invoke_model(modelId=model_id, body=body,
                               contentType="application/json", accept="application/json")
        raw = resp["body"].read()
        j = json.loads(raw)
        text = "".join(b.get("text", "") for b in (j.get("content") or []))
        usage = j.get("usage") or {}
        rid = ((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
        rec.update({"http": 200, "chars": len(text), "reqid": rid,
                    "in_tok": usage.get("input_tokens"), "out_tok": usage.get("output_tokens"),
                    "text_sha12": sha12_str(text), "lat": round(time.time() - t_start, 3)})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        rec.update({"http": _http_of(exc), "err_code": code, "err": err,
                    "lat": round(time.time() - t_start, 3)})
    _write("fires_%s.jsonl" % stage.lower(), rec)
    log("IM %-4s %-11s %-6s lane=%-2s %-46s http=%s chars=%s err=%s" % (
        stage, c.get("acct_sha12"), (form or ""), lane, (model_id or "")[-46:],
        rec.get("http"), rec.get("chars"), (rec.get("err") or "")[:90]))
    return rec


def delete_profile(c, mk, rec):
    """S4: delete a profile created by THIS run (never system profiles)."""
    rec2 = {"tag": TAG, "stage": "S4", "acct": c.get("acct"), "acct_sha12": c.get("ak_sha12"),
            "model_key": mk, "arn": rec.get("arn")}
    if not rec.get("arn"):
        rec2.update({"http": None, "err": "NO_ARN"})
        _write("fires_del.jsonl", rec2)
        return rec2
    if _cap_left() <= 0:
        rec2.update({"http": None, "err": "CAP_SKIP"})
        _write("fires_del.jsonl", rec2)
        return rec2
    _count_call()
    try:
        cl = _client(c, "bedrock", REGION)
        cl.delete_inference_profile(inferenceProfileIdentifier=rec["arn"])
        rec2.update({"http": 200})
    except Exception as exc:  # noqa: BLE001
        rec2.update({"http": _http_of(exc), "err_code": _err_of(exc)[0], "err": _err_of(exc)[1]})
    _write("fires_del.jsonl", rec2)
    log("S4 delete %s http=%s err=%s" % (mk, rec2.get("http"), (rec2.get("err") or "")[:100]))
    return rec2


def _trial(c, n_lanes, forms, trial, target=None, deadline=None):
    """Run n_lanes fires concurrently. forms: list of (form, model_id)."""
    threads = []
    for i in range(n_lanes):
        form, mid = forms[i % len(forms)]
        if deadline is not None and time.time() > deadline:
            _write("fires_s3.jsonl", {"tag": TAG, "stage": "S3", "trial": trial, "lane": i,
                                      "form": form, "acct_sha12": c.get("ak_sha12"),
                                      "http": None, "err": "DEADLINE_SKIP"})
            continue
        th = threading.Thread(target=fire_im,
                              args=(c, mid, "im_big", "S3", i, trial, target, form))
        th.daemon = True
        th.start()
        threads.append(th)
    for th in threads:
        th.join(timeout=200)
    log("trial %s done lanes=%d" % (trial, len(threads)))


def phase_preflight():
    cs = read_roster()
    assert len(cs) == 1, "expected 1 account, got %d" % len(cs)
    c = cs[0]
    assert c.get("ak", "").startswith("AKIA") and len(c["ak"]) == 20, "bad ak"
    assert len(c.get("sk", "")) == 40, "bad sk len"
    assert sha12_str(c["ak"]) == c.get("ak_sha12"), "ak sha12 mismatch"
    assert sha12_str(c["sk"]) == c.get("sk_sha12"), "sk sha12 mismatch"
    assert len(PROMPT) == 24148 and sha12_str(PROMPT) == "3f464b405e7f"
    plan = {
        "intent": INTENT, "tag": TAG, "region": REGION,
        "t0_epoch": t0_epoch(), "t0_iso": iso(t0_epoch()),
        "deadline_off": DEADLINE_OFF, "deadline_iso": iso(deadline_epoch()),
        "cap": CAP, "fire_budget": FIRE_BUDGET, "tier_spacing": TIER_SPACING,
        "stages": ["S0_sts", "S1_create_x2(+-fallback)", "S2_invoke_app_arn",
                   "S3_barrier_TA_sys_TB_app_TC_sys+app", "S4_delete_created"],
        "planned_calls": {"sts": 1, "create": 2, "create_fallback": 2, "get_poll": 4,
                          "s2": 2, "barrier": 40, "delete": 2, "worst_total": 53},
        "models": {"system_profile": SYS_IDS, "bare": BARE,
                   "copy_from_tpl": COPY_TPL, "fallback_tpl": FB_TPL},
        "framing": {"len": len(PROMPT), "sha12": sha12_str(PROMPT)},
    }
    json.dump(plan, open(os.path.join(outdir(), "plan.json"), "w"), indent=1)
    roster = [{"acct": c.get("acct"), "ak_sha12": c.get("ak_sha12"),
               "sk_sha12": c.get("sk_sha12"), "group": c.get("group")}]
    json.dump({"n": len(roster), "cands": roster},
              open(os.path.join(outdir(), "roster.json"), "w"), indent=1)
    json.dump({"preflight_ok": True, "at": iso()}, open(os.path.join(outdir(), "markers.json"), "w"))
    log("PREFLIGHT ok n=1 acct_sha12=%s t0=%s cap=%d" % (
        c.get("ak_sha12"), iso(t0_epoch()), CAP))


def phase_wait():
    t0 = t0_epoch()
    end = min(t0 - MARGIN, time.time() + 500)
    while time.time() < end:
        time.sleep(min(20, max(0.2, end - time.time())))
    log("WAIT done at %s (t0=%s margin=%d)" % (iso(), iso(t0), MARGIN))


def phase_fire():
    step_start = time.time()
    cs = read_roster()
    c = cs[0]
    t0 = t0_epoch()
    now = time.time()
    if now < t0:
        time.sleep(min(t0 - now, 480))
    if time.time() > t0 + DEADLINE_OFF:
        json.dump({"freeze_miss": True, "at": iso(), "t0": iso(t0),
                   "deadline": iso(t0 + DEADLINE_OFF)},
                  open(os.path.join(outdir(), "skip.json"), "w"))
        log("FREEZE_MISS at=%s deadline=%s — zero AWS" % (iso(), iso(t0 + DEADLINE_OFF)))
        return
    inv_deadline = step_start + FIRE_BUDGET
    created = {}
    try:
        sts_check(c)
        # S1 create x2 (+1 fallback each)
        for mk in ("opus", "fable"):
            rec = create_profile(c, mk, COPY_TPL % SYS_IDS[mk], "system_profile")
            if not rec.get("arn") and rec.get("http") is not None:
                rec = create_profile(c, mk, FB_TPL % BARE[mk], "foundation_model")
            if rec.get("arn"):
                created[mk] = rec
        for mk, rec in list(created.items()):
            ensure_active(c, mk, rec)
        # S2 invoke app ARN 1 each
        s2_ok = False
        for mk, rec in created.items():
            if time.time() > inv_deadline:
                _write("fires_s2.jsonl", {"tag": TAG, "stage": "S2", "model_key": mk,
                                          "acct_sha12": c.get("ak_sha12"),
                                          "http": None, "err": "DEADLINE_SKIP"})
                continue
            r = fire_im(c, rec["arn"], "im_big", "S2", lane=0, trial="APP-" + mk, form="app")
            if r.get("http") == 200:
                s2_ok = True
        # S3 barrier only if >=1 app-form 200
        if s2_ok and "opus" in created:
            app_arn = created["opus"]["arn"]
            ta_start = time.time()
            if ta_start < inv_deadline - 90:
                _trial(c, 10, [("sys", SYS_IDS["opus"])], "T-A", deadline=inv_deadline)
                wait = TIER_SPACING - (time.time() - ta_start)
                if wait > 0:
                    time.sleep(wait)
                tb_start = time.time()
                if tb_start < inv_deadline - 90:
                    _trial(c, 10, [("app", app_arn)], "T-B", deadline=inv_deadline)
                    wait = TIER_SPACING - (time.time() - tb_start)
                    if wait > 0:
                        time.sleep(wait)
                    if time.time() < inv_deadline - 60:
                        target = time.time() + 2
                        _trial(c, 20, [("sys", SYS_IDS["opus"]), ("app", app_arn)],
                               "T-C", target=target, deadline=inv_deadline)
                    else:
                        _write("fires_s3.jsonl", {"tag": TAG, "stage": "S3", "trial": "T-C",
                                                  "acct_sha12": c.get("ak_sha12"),
                                                  "http": None, "err": "DEADLINE_SKIP"})
                else:
                    _write("fires_s3.jsonl", {"tag": TAG, "stage": "S3", "trial": "T-B",
                                              "acct_sha12": c.get("ak_sha12"),
                                              "http": None, "err": "DEADLINE_SKIP"})
            else:
                _write("fires_s3.jsonl", {"tag": TAG, "stage": "S3", "trial": "T-A",
                                          "acct_sha12": c.get("ak_sha12"),
                                          "http": None, "err": "DEADLINE_SKIP"})
        else:
            if not s2_ok:
                _write("fires_s3.jsonl", {"tag": TAG, "stage": "S3", "trial": "S3-SKIP",
                                          "acct_sha12": c.get("ak_sha12"),
                                          "http": None, "err": "S2_NO_200"})
            else:
                _write("fires_s3.jsonl", {"tag": TAG, "stage": "S3", "trial": "S3-SKIP",
                                          "acct_sha12": c.get("ak_sha12"),
                                          "http": None, "err": "NO_OPUS_APP_PROFILE"})
    except Exception:  # noqa: BLE001
        traceback.print_exc()
        log("FIRE exception")
    finally:
        # S4 always: delete ONLY profiles created by this run
        for mk, rec in created.items():
            try:
                delete_profile(c, mk, rec)
            except Exception:  # noqa: BLE001
                traceback.print_exc()
    json.dump({"fire_done": True, "at": iso(), "budget_used": BUDGET["n"],
               "cap": CAP, "inv_deadline": iso(inv_deadline)},
              open(os.path.join(outdir(), "fire_done.json"), "w"))


def load_jsonl(p):
    rows = []
    if not os.path.exists(p):
        return rows
    for line in open(p, encoding="utf-8"):
        line = line.strip()
        if line:
            try:
                rows.append(json.loads(line))
            except Exception:  # noqa: BLE001
                pass
    return rows


def _rate(rows):
    if not rows:
        return None
    return round(sum(1 for r in rows if r.get("http") == 429) / float(len(rows)), 4)


def phase_sum():
    od = outdir()
    fires = []
    for fn in ("fires_sts.jsonl", "fires_s1.jsonl", "fires_s2.jsonl",
               "fires_s3.jsonl", "fires_del.jsonl"):
        fires.extend(load_jsonl(os.path.join(od, fn)))
    sts = [r for r in fires if r.get("stage") == "S0"]
    s1 = [r for r in fires if r.get("stage") == "S1" and r.get("event") != "poll"]
    s1_poll = [r for r in fires if r.get("stage") == "S1" and r.get("event") == "poll"]
    s2 = [r for r in fires if r.get("stage") == "S2"]
    s3 = [r for r in fires if r.get("stage") == "S3"]
    dels = [r for r in fires if r.get("stage") == "S4"]
    created = [r for r in s1 if r.get("arn")]
    denied = [r for r in s1 if not r.get("arn") and r.get("http") is not None]
    s2_ok = [r for r in s2 if r.get("http") == 200]

    def trial_rows(t, form=None):
        return [r for r in s3 if r.get("trial") == t and (form is None or r.get("form") == form)
                and r.get("http") is not None]

    ta, tb = trial_rows("T-A"), trial_rows("T-B")
    tc_sys, tc_app = trial_rows("T-C", "sys"), trial_rows("T-C", "app")
    rates = {"T-A": _rate(ta), "T-B": _rate(tb), "T-C_sys": _rate(tc_sys), "T-C_app": _rate(tc_app)}
    deltas = {}
    if rates["T-C_sys"] is not None and rates["T-A"] is not None:
        deltas["TC_sys_minus_TA_pp"] = round((rates["T-C_sys"] - rates["T-A"]) * 100, 2)
    if rates["T-C_app"] is not None and rates["T-B"] is not None:
        deltas["TC_app_minus_TB_pp"] = round((rates["T-C_app"] - rates["T-B"]) * 100, 2)

    pre = "PARTIAL"
    reason = ""
    if not sts and not s1 and not s2:
        pre, reason = "BLOCKED", "no fires recorded (freeze-miss or crash)"
    elif not created and denied:
        pre, reason = "APPFAN_DENIED", "CreateInferenceProfile rejected (verbatim in s1)"
    elif created and not s2_ok:
        pre, reason = "APPFAN_UNSUPPORTED", "app profile created but InvokeModel all non-200"
    elif s2_ok and ta and tb and tc_sys and tc_app:
        d_sys = deltas.get("TC_sys_minus_TA_pp", 0.0)
        d_app = deltas.get("TC_app_minus_TB_pp", 0.0)
        if d_sys <= 10.0 and d_app <= 10.0:
            pre, reason = "APPFAN_INDEPENDENT", "T-C 429 rise <=10pp vs T-A/T-B (independent bucket)"
        elif d_sys > 15.0 or d_app > 15.0:
            pre, reason = "APPFAN_SHARED", "T-C 429 rise >15pp (shared bucket)"
        else:
            pre, reason = "PARTIAL", "edge: 10pp<rise<=15pp"
    elif s2_ok:
        pre, reason = "PARTIAL", "app-form 200 but barrier incomplete"

    final = {
        "tag": TAG, "intent": INTENT, "at": iso(),
        "pre_verdict": pre, "reason": reason,
        "sts": sts, "s1": s1, "s1_poll": s1_poll, "s2": s2,
        "s3_trials": {t: {"n": len(trial_rows(t)),
                          "200": len([r for r in trial_rows(t) if r.get("http") == 200]),
                          "429": len([r for r in trial_rows(t) if r.get("http") == 429]),
                          "other": len([r for r in trial_rows(t) if r.get("http") not in (200, 429)]),
                          "429_rate": _rate(trial_rows(t))}
                      for t in ("T-A", "T-B", "T-C")},
        "s3_forms": {"T-C_sys": {"n": len(tc_sys), "429_rate": rates["T-C_sys"]},
                     "T-C_app": {"n": len(tc_app), "429_rate": rates["T-C_app"]}},
        "deltas_pp": deltas,
        "s4": {"deleted": len([r for r in dels if r.get("http") == 200]),
               "errors": [{"model_key": r.get("model_key"), "http": r.get("http"),
                           "err": (r.get("err") or "")[:200]}
                          for r in dels if r.get("http") != 200]},
        "budget_used": BUDGET["n"], "cap": CAP,
        "n_records": len(fires),
    }
    json.dump(final, open(os.path.join(od, "FINAL.json"), "w"), indent=1)
    log("SUM pre_verdict=%s reason=%s budget=%d/%d trials=%s deltas=%s" % (
        pre, reason, BUDGET["n"], CAP, final["s3_trials"], deltas))
    log("SUM s2: %s" % [(r.get("model_key"), r.get("http"), r.get("chars")) for r in s2][:4])
    log("SUM s4: %s" % [(r.get("model_key"), r.get("http")) for r in dels][:4])


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    log("APPFAN runner mode=%s intent=%s" % (mode, INTENT))
    if mode == "PREFLIGHT":
        phase_preflight()
    elif mode == "WAIT":
        phase_wait()
    elif mode == "FIRE":
        phase_fire()
    elif mode == "SUM":
        phase_sum()
    else:
        raise SystemExit("unknown mode %s" % mode)


if __name__ == "__main__":
    main()
