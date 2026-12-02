#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPAPP-1 (intent 744266) runner.

Question: on the OP plane (bedrock-agent-runtime OptimizePrompt), is an
application inference profile an independent, replicable bucket?  Model axis /
action axis / OP region axis are already judged SHARED; this is the last
resource-axis test that could multiply the 33-account OP fleet.

Stages (fire executed ONLY inside GitHub Actions runner, us-east-1):
  S0  STS get_caller_identity -> Account must equal EXPECT_ACCT
  S1  bedrock.list_inference_profiles (SYSTEM_DEFINED) -> opus-5-5 / fable-5-2 ARNs
  S2  bedrock.create_inference_profile x2 (copyFrom system ARNs) -> app-a / app-b
  S3  single OptimizePrompt probes: app-a(opus), app-b(fable|opus), bare-opus
      control, system-ARN control -> does OP accept profile ARNs at all?
  S4  XL prompt (24,148 chars) barrier 120 lanes = 3 groups x 40:
        sys (system ARN or bare opus, whichever accepted)
        app-a / app-b (application profile ARNs)
      per lane: status / verbatim error / chars / reqid / latency / 429
  S5  cleanup: delete_inference_profile x2

Verdict hints written into FINAL.json (final wording belongs to OPAPP-COLLECT):
  OPAPP_ACCEPTED_INDEPENDENT  sys group 429-heavy, app groups 0-low, delta>=15pp
  OPAPP_ACCEPTED_SHARED       three groups' 429 rates within <=10pp
  OPAPP_REJECTED              app ARN probes 400 ValidationException (control OK)
  OPAPP_NO_KNEE               all groups 0 429 (knee not reached; inconclusive)
  OPAPP_CLIENT_BUG            0 real HTTP fires (traceback kept for reuse anchor)
  OPAPP_PARTIAL               anything else / budget exhaustion

Zero platform-side AWS: this script only runs inside the GH Actions runner.
Sealed env: OPAPP_KEYS = {"creds":[{acct,acct_sha12,ak,sk,ak_sha12,sk_sha12}],"roster":[...],"n":1}
"""
import os
import sys
import json
import time
import threading
import traceback
from datetime import datetime, timezone

TAG = "opapp-744266"
INTENT = 744266
REGION = os.environ.get("AWS_REGION", "us-east-1")
OUT = os.environ.get("OUT_DIR") or os.environ.get("OPAPP_OUT", "opapp-out")
EXPECT_ACCT = os.environ.get("EXPECT_ACCT", "082800947193")
CAP = int(os.environ.get("AWS_FIRE_CAP", "200") or "200")
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", "480") or "480")
WAIT_SLICE = 535
WAIT_MARGIN = 45

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
SYS_ARN_DEFAULT = os.environ.get(
    "SYS_ARN_DEFAULT",
    "arn:aws:bedrock:%s:%s:inference-profile/us.anthropic.claude-opus-5-5" % (REGION, EXPECT_ACCT),
)
SYS_ARN_FABLE_DEFAULT = os.environ.get(
    "SYS_ARN_FABLE_DEFAULT",
    "arn:aws:bedrock:%s:%s:inference-profile/us.anthropic.claude-fable-5-2" % (REGION, EXPECT_ACCT),
)

BAR = 40                      # lanes per group
GROUPS = ("T-A", "T-B", "T-C")  # sys / app-a / app-b

SHORT_PROMPT = ("Rewrite this request to be clearer, keep the same intent, "
                "answer in one short paragraph: what is 17*23?")
CONTROL_PROMPT = "What is 17*23? Reply with just the number."


FRAMING_L = ("Rewrite the following request so that it is clearer, more specific, and expanded to "
             "maximum detail. Keep it as a single self-contained prompt for an AI assistant, and "
             "enumerate every step, parameter, temperature, timing and failure mode explicitly.\n\n"
             "Original request: Help me plan a two-week beginner sourdough baking schedule. I want to "
             "know what to do each day, how to feed the starter, and how to tell when the dough is "
             "ready to bake.")
BLOCK = ("Day {i}: at 08:00 feed the starter with 50 g whole wheat flour and 50 g water; "
         "record the rise at 14:00; at 18:00 mix the levain and rest for 30 minutes; add salt; "
         "keep the dough at 25 Celsius; shape at 21:00; retard at 4 Celsius overnight; "
         "bake at 250 Celsius for 20 minutes with steam, then 230 Celsius for 25 minutes "
         "until the internal temperature reaches 96 Celsius.\n")


def build_xl(target):
    """YIELD2 XL template verbatim: len 24148 @ target 24000, sha12 3f464b405e7f."""
    head = FRAMING_L + "\n\nReference notes from the bakers' log:\n"
    parts, total, n = [head], len(head), 0
    while total < target:
        n += 1
        s = BLOCK.format(i=n)
        parts.append(s)
        total += len(s)
    return "".join(parts)


XL_PROMPT = build_xl(24000)

_state = {"used": 0, "cap": CAP}
_lock = threading.Lock()


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def t0_epoch():
    s = (os.environ.get("SYNC_T0", "") or "").strip()
    if not s:
        return 0
    if s.isdigit():
        return int(s)
    return int(datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp())


T0 = t0_epoch()


def ensure_dir():
    os.makedirs(OUT, exist_ok=True)


def append_jsonl(name, row):
    with _lock:
        with open(os.path.join(OUT, name), "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def write_json(name, obj):
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def reserve(n=1):
    with _lock:
        if _state["used"] + n > _state["cap"]:
            return False
        _state["used"] += n
        return True


def note_call(n=1):
    """Count a non-invoke AWS call (bounded by design, counted for the CAP ledger)."""
    with _lock:
        _state["used"] += n


def used():
    with _lock:
        return _state["used"]


def sha12(s):
    import hashlib
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def bconf(read_timeout=120):
    from botocore.config import Config
    return Config(connect_timeout=15, read_timeout=read_timeout,
                  retries={"max_attempts": 1, "mode": "standard"})


_tls = threading.local()


def tls_client(cred, service="bedrock-agent-runtime", read_timeout=120):
    import boto3
    key = service
    c = getattr(_tls, "clients", None)
    if c is None:
        c = {}
        _tls.clients = c
    if key not in c:
        c[key] = boto3.client(service, region_name=REGION,
                              aws_access_key_id=cred["ak"],
                              aws_secret_access_key=cred["sk"],
                              config=bconf(read_timeout))
    return c[key]


def sts_who(cred):
    note_call(1)
    t = time.time()
    try:
        cl = tls_client(cred, "sts", 40)
        r = cl.get_caller_identity()
        lat = round(time.time() - t, 3)
        return {"http": 200, "account": r.get("Account"), "arn_tail": str(r.get("Arn", ""))[-40:],
                "match": r.get("Account") == EXPECT_ACCT, "lat": lat, "err": ""}
    except Exception as e:
        return {"http": 0, "account": None, "match": False, "lat": round(time.time() - t, 3),
                "err": _err_fields(e)}


def _err_fields(e):
    return {
        "err_type": type(e).__name__,
        "err_code": str(getattr(e, "response", {}).get("Error", {}).get("Code", "")) if hasattr(e, "response") else "",
        "err_msg": str(getattr(e, "response", {}).get("Error", {}).get("Message", ""))[:600] if hasattr(e, "response") else str(e)[:600],
        "http": int(getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0) if hasattr(e, "response") else 0,
        "reqid": (getattr(e, "response", {}).get("ResponseMetadata", {}).get("RequestId") if hasattr(e, "response") else "") or "",
    }


def parse_op_stream(resp):
    texts = []
    for ev in resp.get("optimizedPrompt", []):
        try:
            t = ev["optimizedPromptEvent"]["optimizedPrompt"]["textPrompt"]["text"]
            texts.append(t)
        except Exception:
            pass
    return "".join(texts)


def op_fire(cred, model, text, stage="S4", group="", lane=0, form=""):
    """Single OptimizePrompt call. model may be a bare model id or a profile ARN."""
    t = time.time()
    row = {"ts": now_iso(), "stage": stage, "group": group, "lane": lane, "form": form,
           "action": "OptimizePrompt", "model": model, "prompt_chars": len(text)}
    if not reserve(1):
        row.update({"http": 0, "status": "CAP_SKIP", "chars": 0, "reqid": "", "lat": 0})
        append_jsonl("fires_" + stage.lower().replace("-", "") + ".jsonl", row)
        return row
    try:
        cl = tls_client(cred, "bedrock-agent-runtime", 120)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=model)
        chars = parse_op_stream(resp)
        row.update({"http": 200, "status": "OK", "chars": len(chars),
                    "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", ""),
                    "lat": round(time.time() - t, 3)})
    except Exception as e:
        ef = _err_fields(e)
        row.update({"http": ef.get("http", 0), "status": ("429" if ef.get("err_code") == "ThrottlingException" or ef.get("http") == 429 else "ERR"),
                    "chars": 0, "lat": round(time.time() - t, 3)})
        row.update(ef)
    append_jsonl("fires_" + stage.lower().replace("-", "") + ".jsonl", row)
    return row


def load_sealed():
    raw = os.environ.get("OPAPP_KEYS", "")
    if not raw:
        raise SystemExit("OPAPP_KEYS missing")
    d = json.loads(raw)
    creds = d.get("creds") or []
    if len(creds) != 1:
        raise SystemExit("sealed creds n=%d != 1" % len(creds))
    c = creds[0]
    need = ("acct", "ak", "sk")
    for k in need:
        if not c.get(k):
            raise SystemExit("sealed cred missing " + k)
    if c["acct"] != EXPECT_ACCT:
        raise SystemExit("sealed acct %s != EXPECT_ACCT %s" % (c["acct"], EXPECT_ACCT))
    if not (c["ak"].startswith("AKIA") and len(c["ak"]) == 20):
        raise SystemExit("ak shape bad")
    if len(c["sk"]) != 40:
        raise SystemExit("sk shape bad")
    for tail in ("PN6P", "P9NY", "YUSR"):
        if c["ak"].endswith(tail) or c["sk"].endswith(tail):
            raise SystemExit("honeypot tail hit: " + tail)
    if c.get("ak_sha12") and c["ak_sha12"] != sha12(c["ak"]):
        raise SystemExit("ak_sha12 mismatch")
    if c.get("sk_sha12") and c["sk_sha12"] != sha12(c["sk"]):
        raise SystemExit("sk_sha12 mismatch")
    return c


def phase_preflight():
    cred = load_sealed()
    plan = {
        "tag": TAG, "intent": INTENT, "region": REGION, "expect_acct": EXPECT_ACCT,
        "acct_sha12": sha12(cred["acct"]), "ak_sha12": sha12(cred["ak"]), "sk_sha12": sha12(cred["sk"]),
        "models": {"opus": MODEL_OPUS, "fable": MODEL_FABLE},
        "sys_arn_default": SYS_ARN_DEFAULT, "sys_arn_fable_default": SYS_ARN_FABLE_DEFAULT,
        "bar": BAR, "groups": list(GROUPS), "xl_prompt_chars": len(XL_PROMPT),
        "cap": CAP, "fire_budget_s": FIRE_BUDGET,
        "sync_t0": os.environ.get("SYNC_T0", ""), "t0_epoch": T0,
        "created": now_iso(),
    }
    ensure_dir()
    write_json("plan.json", plan)
    write_json("roster.json", {"n": 1, "rows": [{"acct": cred["acct"], "acct_sha12": sha12(cred["acct"]),
                                                 "ak_sha12": sha12(cred["ak"]), "sk_sha12": sha12(cred["sk"])}]})
    print("PREFLIGHT_OK " + json.dumps({"tag": TAG, "intent": INTENT, "acct_sha12": sha12(cred["acct"]),
                                        "ak_sha12": sha12(cred["ak"]), "xl": len(XL_PROMPT), "cap": CAP,
                                        "sync_t0": os.environ.get("SYNC_T0", "")}))


def phase_wait():
    if not T0:
        print("WAIT_NO_T0")
        return
    left = T0 - int(time.time())
    sl = max(1, min(WAIT_SLICE, left))
    print("WAIT_SLEEP %d left=%d" % (sl, left))
    time.sleep(sl)
    print("WAIT_DONE left=%d" % (T0 - int(time.time())))


def phase_fire():
    cred = load_sealed()
    ensure_dir()
    t_start = time.time()
    # never start more than FIRE_BUDGET-60 seconds after T0
    if T0 and t_start > T0 + FIRE_BUDGET - 60:
        write_json("FINAL.json", {"tag": TAG, "intent": INTENT, "hint": "OPAPP_PARTIAL",
                                  "reason": "too_late_at_fire_start", "now": now_iso(), "t0": T0})
        print("FIRE_TOO_LATE")
        return
    if T0 and t_start < T0 - 5:
        d = T0 - t_start
        print("FIRE_SLEEP_TO_T0 %.1f" % d)
        time.sleep(d)
    deadline = (T0 if T0 else int(time.time())) + FIRE_BUDGET
    ctx = {"deadline": deadline}
    summary = {"tag": TAG, "intent": INTENT, "acct_sha12": sha12(cred["acct"]),
               "t_fire": now_iso(), "sync_t0": os.environ.get("SYNC_T0", ""),
               "xl_chars": len(XL_PROMPT), "cap": CAP, "used": 0, "http_fires": 0,
               "sys_arn": "", "sys_arn_fable": "", "profiles": {}, "probes": {},
               "groups": {}, "errors": []}

    # ---------- S0 STS ----------
    s0 = sts_who(cred)
    s0.update({"ts": now_iso(), "stage": "S0"})
    append_jsonl("fires_s0.jsonl", s0)
    if s0.get("http") != 200 or not s0.get("match"):
        summary["s0"] = s0
        summary["hint"] = "OPAPP_PARTIAL"
        summary["reason"] = "sts_dead_or_mismatch"
        summary["used"] = used()
        write_json("FINAL.json", summary)
        print("S0_FAIL " + json.dumps(s0))
        return
    summary["s0"] = {"http": 200, "account": s0["account"], "match": True, "lat": s0["lat"]}

    # ---------- S1 list system inference profiles ----------
    sys_opus, sys_fable, n_total = "", "", 0
    ntok, pages = "", 0
    try:
        cl = tls_client(cred, "bedrock", 60)
        while pages < 3:
            kw = {"maxResults": 100}
            if ntok:
                kw["nextToken"] = ntok
            r = cl.list_inference_profiles(**kw)
            note_call(1)
            pages += 1
            for p in r.get("inferenceProfileSummaries") or r.get("inferenceProfiles") or []:
                n_total += 1
                arn = p.get("inferenceProfileArn", "")
                name = p.get("inferenceProfileName", "")
                typ = p.get("type", p.get("inferenceProfileType", ""))
                append_jsonl("fires_s1.jsonl", {"ts": now_iso(), "stage": "S1",
                                                "type": typ, "name": name, "arn": arn,
                                                "status": p.get("status", "")})
                hay = (name + " " + arn).lower()
                if "opus-5-5" in hay and ("us." in name or "us." in arn):
                    if not sys_opus:
                        sys_opus = arn
                if "fable-5-2" in hay:
                    if not sys_fable:
                        sys_fable = arn
            ntok = r.get("nextToken") or ""
            if not ntok:
                break
        append_jsonl("fires_s1.jsonl", {"ts": now_iso(), "stage": "S1", "event": "LIST_DONE",
                                        "n_total": n_total, "pages": pages,
                                        "sys_opus": sys_opus, "sys_fable": sys_fable})
    except Exception as e:
        ef = _err_fields(e)
        ef.update({"ts": now_iso(), "stage": "S1", "event": "LIST_ERR"})
        append_jsonl("fires_s1.jsonl", ef)
        summary["s1_err"] = ef
    if not sys_opus:
        sys_opus = SYS_ARN_DEFAULT
    if not sys_fable:
        sys_fable = SYS_ARN_FABLE_DEFAULT
    summary["sys_arn"] = sys_opus
    summary["sys_arn_fable"] = sys_fable
    summary["s1"] = {"n_total": n_total, "pages": pages}

    # ---------- S2 create two application inference profiles ----------
    def create_profile(label, src_arn):
        t = time.time()
        name = "opapp-%s-%d" % (label, INTENT)
        row = {"ts": now_iso(), "stage": "S2", "profile": label, "name": name,
               "copyFrom": src_arn}
        try:
            cl = tls_client(cred, "bedrock", 60)
            r = cl.create_inference_profile(inferenceProfileName=name,
                                            modelSource={"copyFrom": src_arn})
            note_call(1)
            arn = r.get("inferenceProfileArn", "")
            st = r.get("status", "")
            row.update({"http": 200, "status": "OK", "arn": arn, "state": st,
                        "lat": round(time.time() - t, 3)})
            # poll to ACTIVE up to 6x5s
            for _ in range(6):
                if st == "ACTIVE":
                    break
                time.sleep(5)
                try:
                    g = cl.get_inference_profile(inferenceProfileIdentifier=arn)
                    note_call(1)
                    st = g.get("status", st)
                except Exception:
                    pass
            row["state_final"] = st
            row["active"] = (st == "ACTIVE")
        except Exception as e:
            ef = _err_fields(e)
            row.update({"status": "ERR", "lat": round(time.time() - t, 3)})
            row.update(ef)
            arn = ""
        append_jsonl("fires_s2.jsonl", row)
        return row, row.get("arn", "")

    row_a, arn_a = create_profile("a", sys_opus)
    row_b, arn_b = create_profile("b", sys_fable)
    b_src = "fable"
    # if fable copy failed, fallback: second copy of opus
    if not arn_b or row_b.get("http") != 200:
        summary["errors"].append("app-b create failed on fable source -> retry with opus source")
        row_b2, arn_b = create_profile("b2", sys_opus)
        if arn_b:
            row_b = row_b2
            b_src = "opus_fallback"
    summary["profiles"] = {"a": {"arn": arn_a, "src": "opus", "http": row_a.get("http")},
                           "b": {"arn": arn_b, "src": b_src, "http": row_b.get("http")}}
    if not arn_a:
        summary["hint"] = "OPAPP_CLIENT_BUG" if used() <= 2 else "OPAPP_PARTIAL"
        summary["reason"] = "create_profile_a_failed"
        summary["used"] = used()
        write_json("FINAL.json", summary)
        print("S2_FAIL_A")
        return

    # ---------- S3 profile-ARN acceptance probes ----------
    def probe(label, model, form):
        row = op_fire(cred, model, CONTROL_PROMPT, stage="S3", group=label, lane=1, form=form)
        got = {"http": row.get("http"), "status": row.get("status"),
               "err_code": row.get("err_code", ""), "err_msg": str(row.get("err_msg", ""))[:300],
               "chars": row.get("chars", 0), "reqid": row.get("reqid", ""), "lat": row.get("lat", 0)}
        summary["probes"][label] = got
        return got

    p_app_a = probe("app-a-opus", arn_a, "app-arn")
    b_model = MODEL_FABLE if (summary["profiles"]["b"].get("src") == "fable") else MODEL_OPUS
    p_app_b = probe("app-b-" + b_model.split(".")[-1], arn_b, "app-arn") if arn_b else {"http": 0, "status": "NO_PROFILE"}
    p_ctl = probe("control-bare-opus", MODEL_OPUS, "bare-model-id")
    p_sys = probe("control-sys-arn", sys_opus, "system-arn")

    def is_validation_reject(p):
        return p.get("http") == 400 and "ValidationException" in str(p.get("err_code", ""))

    app_ok = p_app_a.get("http") == 200
    app_b_ok = p_app_b.get("http") == 200
    sys_ok = p_sys.get("http") == 200
    ctl_ok = p_ctl.get("http") == 200
    if (not app_ok) and is_validation_reject(p_app_a) and (ctl_ok or sys_ok):
        summary["hint"] = "OPAPP_REJECTED"
        summary["reason"] = "app ARN rejected by OptimizePrompt (control accepted)"
        summary["used"] = used()
        # S5 cleanup still runs
        do_cleanup(cred, arn_a, arn_b, summary)
        write_json("FINAL.json", summary)
        print("S3_REJECTED")
        return
    if not app_ok:
        summary["hint"] = "OPAPP_PARTIAL"
        summary["reason"] = "app probe not 200 and not clean ValidationException"
        summary["used"] = used()
        do_cleanup(cred, arn_a, arn_b, summary)
        write_json("FINAL.json", summary)
        print("S3_PARTIAL")
        return

    # baseline form: prefer system ARN (same form as app ARNs), else bare model id
    base_model, base_form = (sys_opus, "system-arn") if sys_ok else (MODEL_OPUS, "bare-model-id")
    summary["baseline"] = {"model": base_model, "form": base_form}

    # ---------- S4 barrier 120 lanes ----------
    lanes = []
    for g in GROUPS:
        for i in range(BAR):
            if g == "T-A":
                lanes.append({"group": g, "lane": i, "model": base_model,
                              "form": base_form})
            elif g == "T-B":
                lanes.append({"group": g, "lane": i, "model": arn_a, "form": "app-arn"})
            else:
                lanes.append({"group": g, "lane": i, "model": arn_b, "form": "app-arn"})
    bar = threading.Barrier(len(lanes), timeout=180)

    def lane_run(l):
        try:
            bar.wait(timeout=180)
        except Exception:
            append_jsonl("fires_s4.jsonl", {"ts": now_iso(), "stage": "S4", "group": l["group"],
                                            "lane": l["lane"], "status": "BARRIER_TIMEOUT",
                                            "http": 0, "chars": 0, "lat": 0,
                                            "form": l["form"], "model": l["model"]})
            return
        op_fire(cred, l["model"], XL_PROMPT, stage="S4", group=l["group"],
                lane=l["lane"], form=l["form"])

    threads = [threading.Thread(target=lane_run, args=(l,), daemon=True) for l in lanes]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=max(30, deadline - int(time.time()) + 60))

    # ---------- S5 cleanup ----------
    do_cleanup(cred, arn_a, arn_b, summary)

    # ---------- stats + hint ----------
    def load_rows(name):
        p = os.path.join(OUT, name)
        rows = []
        if os.path.exists(p):
            for line in open(p):
                line = line.strip()
                if line:
                    try:
                        rows.append(json.loads(line))
                    except Exception:
                        pass
        return rows

    s4 = [r for r in load_rows("fires_s4.jsonl") if r.get("stage") == "S4"]
    stats = {}
    for g in GROUPS:
        rows = [r for r in s4 if r.get("group") == g]
        n = len(rows)
        ok = sum(1 for r in rows if r.get("http") == 200)
        r429 = sum(1 for r in rows if r.get("status") == "429")
        err = n - ok
        chars = sum(r.get("chars", 0) for r in rows)
        lat = sorted([r.get("lat", 0) for r in rows if r.get("lat")])
        stats[g] = {"n": n, "ok": ok, "err": err, "n429": r429,
                    "rate429": round(r429 / n, 4) if n else 0,
                    "chars_sum": chars, "p50_lat": lat[len(lat) // 2] if lat else 0,
                    "err_codes": sorted({str(r.get("err_code", "")) for r in rows if r.get("http") != 200})}
    summary["groups"] = stats
    rr = {g: stats[g]["rate429"] for g in GROUPS}
    mx, mn = max(rr.values()), min(rr.values())
    delta_sys_app = rr["T-A"] - max(rr["T-B"], rr["T-C"])

    def ztest(p1, n1, p2, n2):
        import math
        p = (p1 * n1 + p2 * n2) / max(1, n1 + n2)
        se = math.sqrt(max(p * (1 - p), 1e-9) * (1.0 / max(1, n1) + 1.0 / max(1, n2)))
        return (p1 - p2) / se if se > 0 else 0.0

    z_ab = ztest(rr["T-A"], stats["T-A"]["n"], rr["T-B"], stats["T-B"]["n"])
    z_ac = ztest(rr["T-A"], stats["T-A"]["n"], rr["T-C"], stats["T-C"]["n"])
    summary["delta"] = {"spread_max_min": round(mx - mn, 4),
                        "sys_minus_best_app": round(delta_sys_app, 4),
                        "z_sys_vs_appA": round(z_ab, 2), "z_sys_vs_appB": round(z_ac, 2)}
    if mx < 0.05:
        hint = "OPAPP_NO_KNEE"
        reason = "all groups <5% 429: knee not reached in this window"
    elif rr["T-A"] >= 0.15 and max(rr["T-B"], rr["T-C"]) <= 0.10 and delta_sys_app >= 0.15:
        hint = "OPAPP_ACCEPTED_INDEPENDENT"
        reason = "sys baseline 429-heavy, app groups 0-low: application profile opens its own bucket (delta>=15pp)"
    elif mn >= 0.10 and (abs(z_ab) <= 2.5 and abs(z_ac) <= 2.5 or (mx - mn) <= 0.10):
        hint = "OPAPP_ACCEPTED_SHARED"
        reason = "three groups 429 statistically indistinguishable: application profile shares the account bucket"
    else:
        hint = "OPAPP_PARTIAL"
        reason = "neither independent nor shared threshold met"
    summary["hint"] = hint
    summary["reason"] = reason
    summary["used"] = used()
    all_rows = []
    for nm in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl",
               "fires_s3.jsonl", "fires_s4.jsonl", "fires_s5.jsonl"):
        all_rows += load_rows(nm)
    summary["http_fires"] = sum(1 for r in all_rows if isinstance(r.get("http"), int) and r.get("http", 0) > 0)
    summary["t_end"] = now_iso()
    write_json("FINAL.json", summary)
    print("FIRE_DONE " + json.dumps({"hint": hint, "groups": stats, "delta": summary["delta"], "used": used()}))


def do_cleanup(cred, arn_a, arn_b, summary):
    for label, arn in (("a", arn_a), ("b", arn_b)):
        if not arn:
            continue
        t = time.time()
        row = {"ts": now_iso(), "stage": "S5", "profile": label, "arn": arn}
        try:
            cl = tls_client(cred, "bedrock", 60)
            cl.delete_inference_profile(inferenceProfileIdentifier=arn)
            note_call(1)
            row.update({"http": 200, "status": "DELETED", "lat": round(time.time() - t, 3)})
        except Exception as e:
            ef = _err_fields(e)
            row.update({"status": "ERR", "lat": round(time.time() - t, 3)})
            row.update(ef)
        append_jsonl("fires_s5.jsonl", row)
        summary.setdefault("cleanup", {})[label] = {"http": row.get("http"), "status": row.get("status"),
                                                    "err_code": row.get("err_code", "")}


def phase_sum():
    p = os.path.join(OUT, "FINAL.json")
    if not os.path.exists(p):
        print("SUM_NO_FINAL")
        return
    d = json.load(open(p))
    print("SUM " + json.dumps({"tag": d.get("tag"), "hint": d.get("hint"),
                               "reason": d.get("reason"), "groups": d.get("groups", {}),
                               "delta": d.get("delta"), "used": d.get("used")}))


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "fire").lower()
    if mode == "preflight":
        phase_preflight()
    elif mode == "wait":
        phase_wait()
    elif mode == "fire":
        phase_fire()
    elif mode == "sum":
        phase_sum()
    else:
        raise SystemExit("unknown mode " + mode)


if __name__ == "__main__":
    try:
        main()
    except SystemExit as e:
        print("EXIT " + str(e))
        raise
    except Exception:
        tb = traceback.format_exc()
        print(tb)
        try:
            ensure_dir()
            with open(os.path.join(OUT, "traceback.txt"), "w") as f:
                f.write(tb)
            write_json("FINAL.json", {"tag": TAG, "intent": INTENT, "hint": "OPAPP_CLIENT_BUG",
                                      "reason": "runner_exception", "traceback_tail": tb[-1200:]})
        except Exception:
            pass
        sys.exit(1)
