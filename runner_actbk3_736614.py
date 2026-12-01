#!/usr/bin/env python3
"""ACTBK-3 DUAL-MAX runner (intent 736614).

Question: the single profile-required account (IM 400 "on-demand throughput isn't
supported, retry with an inference profile") -- once invoked through a real
inference-profile form, does IM return 200?  If yes (dual-plane: IM 200 + OP 200),
do OptimizePrompt (OP) and InvokeModel (IM) share the same per-account TPM/RPM
bucket (action-axis amplification)?

Phases (inside GitHub Actions runner, us-east-1 only, no retries, budget <= 240):
  STS   <=2  get_caller_identity self-check
  P1    per profile-required account:
          bare IM opus (positive control, expect same needs-inference-profile 400)
          control-plane ListInferenceProfiles (read-only) -> real profile IDs
          IM with profile ID (1 fire); on ValidationException also
          us.anthropic.claude-opus-5-5 / global.anthropic.claude-opus-5-5 (each <=1)
  P2    any P1 IM-200 account x 1 optimize_prompt (XL framing, opus)  [bidirectional]
  P3    dual-plane accounts (IM200 & OP200), <=2, same-instant barrier trials:
          T-A 10 lanes IM (accepted profile form) big-body at t=0
          T-B 10 lanes OP XL at t=0
          T-C 10 IM + 10 OP at t=0
          >=95 s start-to-start between trials
        criteria: C_im429 - A_im429 <= 10pp AND C_op429 - B_op429 <= 10pp => INDEPENDENT
                  either delta > 15pp                                 => SHARED
                  otherwise                                           => PARTIAL

Logs carry acct_sha12 only, never plaintext keys.
"""
import hashlib
import json
import os
import threading
import time

import boto3
from botocore.config import Config

MODEL_OPUS = "anthropic.claude-opus-5-5"
FALLBACK_FORMS = ["us.anthropic.claude-opus-5-5", "global.anthropic.claude-opus-5-5"]
REGION = "us-east-1"
TAG = "ACTBK3"
INTENT = 736614
P3_LANES = int(os.environ.get("P3_LANES", "10"))
TRIAL_SPACING = float(os.environ.get("TRIAL_SPACING", "95"))
MAX_DUAL = int(os.environ.get("MAX_DUAL", "2"))
IM_MAXTOK = int(os.environ.get("IM_MAXTOK", "4096"))
CAP = int(os.environ.get("CAP", "240"))
EXPECT_N = int(os.environ.get("EXPECT_N", "1"))
P1_MAX_IM = int(os.environ.get("P1_MAX_IM", "4"))
HERE = os.path.dirname(os.path.abspath(__file__))

PROBE_IM_TEXT = "Reply with exactly: ACTBK3-IM"

# ---- XL framing (fact#727078) len=24148 sha12=3f464b405e7f (verbatim from RORATE-2/USDUAL) --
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


def sha12(s):
    return hashlib.sha256(s.encode("utf-8", "replace")).hexdigest()[:12]


PROMPT = _build_xl()
assert len(PROMPT) == 24148, "XL prompt len=%d" % len(PROMPT)
assert sha12(PROMPT) == "3f464b405e7f", "XL prompt sha12=%s" % sha12(PROMPT)


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t else time.time()))


def log(msg):
    print(msg, flush=True)


def outdir():
    p = os.environ.get("OUT_DIR") or os.path.join(HERE, "out")
    os.makedirs(p, exist_ok=True)
    return p


def cands():
    raw = os.environ.get("ACTBK3_KEYS") or ""
    if not raw:
        p = os.path.join(HERE, "accounts_actbk3_736614.json")
        if os.path.exists(p):
            raw = open(p).read()
    d = json.loads(raw)
    return d["cands"] if isinstance(d, dict) else d


def t0_epoch():
    return float(os.environ["T0_EPOCH"])


def deadline_epoch():
    return t0_epoch() + float(os.environ.get("DEADLINE_OFF", "900"))


_clients = {}
_clients_lock = threading.Lock()


def _client(c, service="bedrock-runtime"):
    k = (service, c["acct"])
    cl = _clients.get(k)
    if cl is not None:
        return cl
    with _clients_lock:
        cl = _clients.get(k)
        if cl is not None:
            return cl
        ro = 110 if service == "bedrock-runtime" else 95
        cl = boto3.client(
            service, region_name=REGION,
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 0}, connect_timeout=15,
                          read_timeout=ro, max_pool_connections=32))
        _clients[k] = cl
        return cl


_fire_lock = threading.Lock()
_fire_n = [0]


def _count_fire():
    with _fire_lock:
        _fire_n[0] += 1
        return _fire_n[0]


def _write(rel, rec):
    with _fire_lock:
        with open(os.path.join(outdir(), rel), "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _extract_op(resp):
    text = ""
    for ev in resp.get("optimizedPrompt", []) or []:
        if isinstance(ev, dict):
            e = ev.get("optimizedPromptEvent") or {}
            p = (e.get("optimizedPrompt") or {}).get("textPrompt") or {}
            if p.get("text"):
                text += p["text"]
        elif isinstance(ev, (bytes, bytearray)):
            text += ev.decode("utf-8", "replace")
    return text


def _err_of(exc):
    err = str(exc)
    code = ""
    resp = getattr(exc, "response", None)
    if isinstance(resp, dict):
        code = ((resp.get("Error") or {}).get("Code") or "")
        msg = ((resp.get("Error") or {}).get("Message") or "")
        if msg:
            err = msg
        status = ((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode"))
        if status:
            code = code or ("HTTP%d" % status)
    return code, err[:600]


def fire_im(c, model_id, kind, stage, lane=0, trial=None, target=None, form=None,
            max_tokens=None):
    """IM fire. kind: im_small | im_big. Returns record (never raises)."""
    n = _count_fire()
    rec = {"tag": TAG, "stage": stage, "trial": trial, "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group"), "region": REGION,
           "lane": lane, "kind": kind, "model": model_id, "form": form, "fire_n": n}
    t_start = time.time()
    try:
        cl = _client(c)
        if target is not None:
            d = target - time.time()
            if d > 0:
                time.sleep(d)
        t_start = time.time()
        rec.update({"t_start": iso(t_start), "t_epoch": round(t_start, 3)})
        if target is not None:
            rec["t0_off"] = round(t_start - target, 3)
        content = PROMPT if kind == "im_big" else PROBE_IM_TEXT
        mt = max_tokens if max_tokens is not None else (IM_MAXTOK if kind == "im_big" else 16)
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
                    "text_sha12": sha12(text), "lat": round(time.time() - t_start, 3)})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        http = None
        resp = getattr(exc, "response", None)
        if isinstance(resp, dict):
            http = ((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode"))
        rec.update({"http": http, "err_code": code, "err": err,
                    "lat": round(time.time() - t_start, 3)})
    _write("fires_im.jsonl", rec)
    log("IM %-7s %-10s %s %-40s http=%s err=%s" % (
        stage, c.get("acct_sha12"), kind, (model_id or "")[:40],
        rec.get("http"), (rec.get("err") or "")[:110]))
    return rec


def fire_op(c, stage, lane=0, trial=None, target=None):
    n = _count_fire()
    rec = {"tag": TAG, "stage": stage, "trial": trial, "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group"), "region": REGION,
           "lane": lane, "kind": "op", "model": MODEL_OPUS, "fire_n": n}
    t_start = time.time()
    try:
        cl = _client(c, "bedrock-agent-runtime")
        if target is not None:
            d = target - time.time()
            if d > 0:
                time.sleep(d)
        t_start = time.time()
        rec.update({"t_start": iso(t_start), "t_epoch": round(t_start, 3)})
        if target is not None:
            rec["t0_off"] = round(t_start - target, 3)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                  targetModelId=MODEL_OPUS)
        text = _extract_op(resp)
        rid = ((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
        rec.update({"http": 200, "chars": len(text), "reqid": rid,
                    "text_sha12": sha12(text), "lat": round(time.time() - t_start, 3)})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        http = None
        resp = getattr(exc, "response", None)
        if isinstance(resp, dict):
            http = ((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode"))
        rec.update({"http": http, "err_code": code, "err": err,
                    "lat": round(time.time() - t_start, 3)})
    _write("fires_op.jsonl", rec)
    log("OP %-7s %-10s http=%s chars=%s err=%s" % (
        stage, c.get("acct_sha12"), rec.get("http"), rec.get("chars"),
        (rec.get("err") or "")[:110]))
    return rec


def ctl_call(c, api, **kw):
    """Bedrock control-plane read-only call. Returns record with matched profiles."""
    n = _count_fire()
    rec = {"tag": TAG, "stage": "CTL", "acct": c["acct"], "acct_sha12": c.get("ak_sha12"),
           "api": api, "fire_n": n}
    t_start = time.time()
    try:
        cl = _client(c, "bedrock")
        fn = getattr(cl, api)
        resp = fn(**kw)
        profs = []
        for p in (resp.get("inferenceProfileSummaries") or []):
            models = (((p.get("models") or [{}])[0]) or {}).get("modelArn", "")
            pid = p.get("inferenceProfileId", "")
            profs.append({"id": pid, "name": p.get("inferenceProfileName"),
                          "type": p.get("type"), "status": p.get("status"),
                          "model": models[-60:] if models else ""})
        rec.update({"http": 200, "n_profiles": len(profs), "profiles": profs[:60],
                    "lat": round(time.time() - t_start, 3)})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        http = None
        resp = getattr(exc, "response", None)
        if isinstance(resp, dict):
            http = ((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode"))
        rec.update({"http": http, "err_code": code, "err": err,
                    "lat": round(time.time() - t_start, 3)})
    _write("fires_ctl.jsonl", rec)
    log("CTL %-10s %-24s http=%s n=%s err=%s" % (
        c.get("acct_sha12"), api, rec.get("http"), rec.get("n_profiles"),
        (rec.get("err") or "")[:110]))
    return rec


def sts_check(c):
    rec = {"tag": "STS", "stage": "STS", "acct": c["acct"], "acct_sha12": c.get("ak_sha12")}
    try:
        cl = _client(c, "sts")
        ident = cl.get_caller_identity()
        rec.update({"ok": True, "account": ident.get("Account"),
                    "arn_tail": (ident.get("Arn") or "")[-40:]})
    except Exception as exc:  # noqa: BLE001
        code, err = _err_of(exc)
        rec.update({"ok": False, "err_code": code, "err": err})
    _write("fires_sts.jsonl", rec)
    log("STS %s ok=%s %s" % (c.get("acct_sha12"), rec.get("ok"), (rec.get("err") or "")[:100]))
    return rec


def wait_until(target):
    while True:
        d = target - time.time()
        if d <= 0:
            return
        time.sleep(min(d, 60))


def phase_preflight():
    cs = cands()
    assert 1 <= len(cs) <= 4, "roster size %d" % len(cs)
    for c in cs:
        assert c.get("ak", "").startswith(("AKIA", "ASIA")), "bad ak prefix"
        assert len(c.get("sk", "")) == 40, "bad sk len"
        assert c.get("ak_sha12"), "missing ak_sha12"
    plan = {"tag": TAG, "intent": INTENT, "region": REGION, "model_opus": MODEL_OPUS,
            "t0": iso(t0_epoch()), "t0_epoch": t0_epoch(),
            "deadline_off": deadline_epoch() - t0_epoch(),
            "roster": [{"acct": c["acct"], "ak_sha12": c.get("ak_sha12"),
                        "group": c.get("group")} for c in cs],
            "framing_len": len(PROMPT), "framing_sha12": sha12(PROMPT),
            "p3_lanes": P3_LANES, "trial_spacing": TRIAL_SPACING, "cap": CAP}
    json.dump(plan, open(os.path.join(outdir(), "plan.json"), "w"), indent=1)
    log("PREFLIGHT_OK n=%d T0=%s" % (len(cs), iso(t0_epoch())))
    return cs


def phase_p1(cs):
    """IM diagnostics per profile-required account."""
    p1 = {}
    for c in cs:
        acct = c.get("acct")
        if time.time() > deadline_epoch():
            log("P1 deadline reached, skip %s" % c.get("ak_sha12"))
            break
        row = {"acct": acct, "acct_sha12": c.get("ak_sha12"),
               "steps": [], "im_200": None, "accepted_form": None}
        # 1) bare model id -- positive control (expect 400 needs-inference-profile)
        r0 = fire_im(c, MODEL_OPUS, "im_small", "P1", lane=0, form="bare")
        row["steps"].append({"step": "bare", "http": r0.get("http"),
                             "err_code": r0.get("err_code"), "err": (r0.get("err") or "")[:400]})
        # 2) control plane: list real inference profiles (read-only)
        ctl = ctl_call(c, "list_inference_profiles", maxResults=100)
        matched = []
        if ctl.get("http") == 200:
            for p in ctl.get("profiles") or []:
                blob = (p.get("id", "") + " " + (p.get("name") or "") + " " + (p.get("model") or "")).lower()
                if "opus-5-5" in blob or "fable-5-2" in blob:
                    matched.append(p["id"])
        row["ctl_http"] = ctl.get("http")
        row["ctl_err"] = (ctl.get("err") or "")[:300]
        row["ctl_profiles_total"] = ctl.get("n_profiles")
        row["matched_profiles"] = matched[:10]
        # 3) candidate profile forms: matched ids first, then us./global. fallback (each <=1)
        forms = []
        seen = set()
        for mid in matched:
            if mid and mid not in seen:
                forms.append(("profile_id", mid))
                seen.add(mid)
        for f in FALLBACK_FORMS:
            if f not in seen:
                forms.append(("prefix", f))
                seen.add(f)
        n_im = 0
        for tagf, mid in forms:
            if n_im >= P1_MAX_IM:
                break
            if time.time() > deadline_epoch():
                break
            r = fire_im(c, mid, "im_small", "P1", lane=0, form=tagf + ":" + mid)
            n_im += 1
            row["steps"].append({"step": tagf, "model": mid, "http": r.get("http"),
                                 "err_code": r.get("err_code"), "err": (r.get("err") or "")[:400],
                                 "chars": r.get("chars")})
            if r.get("http") == 200:
                row["im_200"] = mid
                row["accepted_form"] = tagf
                break
            if r.get("err_code") not in ("ValidationException", ""):
                # e.g. AccessDenied / Throttling: do not burn further forms
                break
        p1[acct] = row
        log("P1 %s im_200=%s forms_tried=%d" % (c.get("ak_sha12"), row["im_200"], n_im))
    json.dump(p1, open(os.path.join(outdir(), "p1_result.json"), "w"), indent=1)
    return p1


def phase_p2(p1):
    """Bidirectional control: any IM-200 account x 1 OP."""
    p2 = {}
    cs = {c["acct"]: c for c in cands()}
    for acct, row in p1.items():
        if not row.get("im_200"):
            continue
        c = cs[acct]
        if time.time() > deadline_epoch():
            log("P2 deadline reached")
            break
        r = fire_op(c, "P2", lane=0)
        p2[acct] = {"http": r.get("http"), "chars": r.get("chars"),
                    "err_code": r.get("err_code"), "err": (r.get("err") or "")[:400],
                    "reqid": r.get("reqid")}
    json.dump(p2, open(os.path.join(outdir(), "p2_result.json"), "w"), indent=1)
    return p2


def phase_p3(p1, p2):
    """Same-instant barrier trials on dual-plane accounts (<=MAX_DUAL)."""
    cs = {c["acct"]: c for c in cands()}
    dual = [a for a in p1 if p1[a].get("im_200") and (p2.get(a) or {}).get("http") == 200]
    dual = dual[:MAX_DUAL]
    p3plan = {"dual": dual, "lanes": P3_LANES, "spacing": TRIAL_SPACING}
    json.dump(p3plan, open(os.path.join(outdir(), "p3_plan.json"), "w"), indent=1)
    log("P3 dual=%s" % dual)
    if not dual:
        return p3plan

    def run_trial(c, trial, im_n, op_n, t0):
        threads = []
        for i in range(im_n):
            th = threading.Thread(target=fire_im, args=(
                c, p1[c["acct"]]["im_200"], "im_big", "P3", i, trial), kwargs={"target": t0})
            threads.append(th)
        for i in range(op_n):
            th = threading.Thread(target=fire_op, args=(c, "P3", i, trial), kwargs={"target": t0})
            threads.append(th)
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=150)
        log("P3 %s %s done im=%d op=%d" % (c.get("acct_sha12"), trial, im_n, op_n))
        return t0

    for acct in dual:
        c = cs[acct]
        prev_start = None
        for trial, im_n, op_n in (("T-A", P3_LANES, 0), ("T-B", 0, P3_LANES),
                                  ("T-C", P3_LANES, P3_LANES)):
            if time.time() > deadline_epoch():
                log("P3 deadline reached before %s" % trial)
                break
            if prev_start is not None:
                d = prev_start + TRIAL_SPACING - time.time()
                if d > 0:
                    time.sleep(d)
            t0 = time.time() + 4.0
            prev_start = run_trial(c, trial, im_n, op_n, t0)
    return p3plan


def load_jsonl(p):
    rows = []
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    return rows


def phase_sum():
    d = outdir()
    im = load_jsonl(os.path.join(d, "fires_im.jsonl"))
    op = load_jsonl(os.path.join(d, "fires_op.jsonl"))
    ctl = load_jsonl(os.path.join(d, "fires_ctl.jsonl"))
    sts = load_jsonl(os.path.join(d, "fires_sts.jsonl"))
    p1 = json.load(open(os.path.join(d, "p1_result.json"))) if os.path.exists(
        os.path.join(d, "p1_result.json")) else {}
    p2 = json.load(open(os.path.join(d, "p2_result.json"))) if os.path.exists(
        os.path.join(d, "p2_result.json")) else {}

    def cnt(rows, pred):
        return sum(1 for r in rows if pred(r))

    im_by = {}
    for r in im:
        im_by.setdefault((r.get("stage"), r.get("trial")), []).append(r)
    stats = {}
    for k, v in im_by.items():
        stats["IM:%s:%s" % k] = {
            "n": len(v), "200": cnt(v, lambda r: str(r.get("http")) == "200"),
            "429": cnt(v, lambda r: str(r.get("http")) == "429"),
            "chars": sum(int(r.get("chars") or 0) for r in v)}
    op_by = {}
    for r in op:
        op_by.setdefault((r.get("stage"), r.get("trial")), []).append(r)
    for k, v in op_by.items():
        stats["OP:%s:%s" % k] = {
            "n": len(v), "200": cnt(v, lambda r: str(r.get("http")) == "200"),
            "429": cnt(v, lambda r: str(r.get("http")) == "429"),
            "chars": sum(int(r.get("chars") or 0) for r in v)}
    im200 = [a for a, x in p1.items() if x.get("im_200")]
    dual = [a for a in im200 if (p2.get(a) or {}).get("http") == 200]
    if not p1:
        pre = "BLOCKED"
    elif not im200:
        pre = "NO_PROFILE_PATH"
    elif not dual:
        pre = "PARTIAL"
    else:
        pre = "PENDING_TRIALS"
    final = {"tag": TAG, "intent": INTENT, "pre_verdict": pre,
             "im200": im200, "dual": dual, "stats": stats,
             "total_fires": len(im) + len(op) + len(ctl) + len(sts),
             "im_fires": len(im), "op_fires": len(op), "ctl_fires": len(ctl),
             "sts_fires": len(sts), "finished_at": iso(),
             "p1": p1, "p2": p2}
    json.dump(final, open(os.path.join(d, "FINAL.json"), "w"), ensure_ascii=False, indent=1)
    log("SUM pre=%s im200=%s dual=%s total=%d" % (
        pre, len(im200), len(dual), final["total_fires"]))
    return final


def main():
    import sys
    phase = os.environ.get("PHASE") or (sys.argv[1] if len(sys.argv) > 1 else "all")
    phase = phase.lower()
    if phase in ("preflight", "all"):
        cs = phase_preflight()
    elif phase != "preflight":
        cs = cands()
    if phase == "preflight":
        return
    if phase in ("wait", "all"):
        wait_until(t0_epoch() - float(os.environ.get("MARGIN", "120")))
        log("WAIT_DONE %s" % iso())
    if phase in ("sts", "all"):
        for c in cs[:2]:
            sts_check(c)
    if phase in ("p1", "all"):
        p1 = phase_p1(cs)
    else:
        d = outdir()
        p1 = json.load(open(os.path.join(d, "p1_result.json"))) if os.path.exists(
            os.path.join(d, "p1_result.json")) else {}
    if phase in ("p2", "all"):
        p2 = phase_p2(p1)
    else:
        d = outdir()
        p2 = json.load(open(os.path.join(d, "p2_result.json"))) if os.path.exists(
            os.path.join(d, "p2_result.json")) else {}
    if phase in ("p3", "all"):
        phase_p3(p1, p2)
    if phase in ("sum", "all"):
        phase_sum()


if __name__ == "__main__":
    main()
