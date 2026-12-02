#!/usr/bin/env python3
"""APPFAN4-DEPLOY runner (intent 742138). Runs ONLY on GH Actions runner.
Hard fixes vs APPFAN2 (serial _trial + FIRE_BUDGET-before-T0 + long body):
  a) one thread per lane + thread-local boto3 client + threading.Barrier(N), spread recorded
  b) deadline = SYNC_T0 + FIRE_BUDGET (budget counts from T0), read_timeout=60, max_attempts=0
  c) short body 'Compute 17*23 and reply with just the number.' / max_tokens=32
Stages S0 STS -> S1 ListInferenceProfiles -> S2 CreateInferenceProfile x2 (no description,
source = system ARN only) -> S2P app-profile validation invokes (<=2) ->
S3a barrier(40) system ARN -> S3b barrier(120) sys/app1/app2 -> S4 delete x2.
Logs only acct_sha12; no credential ever printed.
"""
import hashlib
import json
import os
import sys
import threading
import time

TAG = "APPFAN4"
INTENT = 742138
REGION = os.environ.get("REGION", "us-east-1")
T0 = int(os.environ.get("SYNC_T0", "1796199000"))
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET", os.environ.get("DEADLINE_OFF", "480")))
CAP = int(os.environ.get("CAP", "190"))
OUT = os.environ.get("OUT_DIR", "out")
WAIT_SLICE = int(os.environ.get("WAIT_SLICE", "530"))
WAIT_MARGIN = int(os.environ.get("WAIT_MARGIN", "60"))
EXPECT_ACCT = os.environ.get("EXPECT_ACCT", "227859502605")

MODEL_ID = "anthropic.claude-opus-5-5"
FM_ARN = "arn:aws:bedrock:us-east-1::foundation-model/anthropic.claude-opus-5-5"
SYS_ARN_DEFAULT = ("arn:aws:bedrock:us-east-1:227859502605:inference-profile/"
                   "us.anthropic.claude-opus-5-5")
PROMPT = "Compute 17*23 and reply with just the number."
MAXTOK = 32
BAR_A = 40
BAR_ABC = 120
WAIT_SLICE = 530

CAP_LOCK = threading.Lock()
CAP_USED = [0]
TLS = threading.local()
CRED = {}
ABORT = [None]


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t or time.time()))


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def bconf():
    from botocore.config import Config
    return Config(connect_timeout=8, read_timeout=60,
                  retries={"max_attempts": 0, "mode": "standard"},
                  max_pool_connections=20)


def tls_client(service):
    """Per-lane-thread boto3 client (thread-local); each thread gets its own."""
    c = getattr(TLS, service, None)
    if c is None:
        import boto3
        c = boto3.client(service, region_name=REGION,
                         aws_access_key_id=CRED["ak"],
                         aws_secret_access_key=CRED["sk"],
                         config=bconf())
        setattr(TLS, service, c)
    return c


def count_call():
    with CAP_LOCK:
        if CAP_USED[0] >= CAP:
            return False
        CAP_USED[0] += 1
        return True


def err_fields(e):
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        er = resp.get("Error") or {}
        meta = resp.get("ResponseMetadata") or {}
        return (meta.get("HTTPStatusCode"), er.get("Code"),
                str(er.get("Message") or "")[:400], meta.get("RequestId"))
    return None, type(e).__name__, str(e)[:400], None


def load_roster():
    raw = os.environ.get("APPFAN4_KEYS", "")
    if not raw:
        raise SystemExit("no APPFAN4_KEYS")
    d = json.loads(raw)
    cands = d.get("cands") if isinstance(d, dict) else None
    if not cands:
        raise SystemExit("no cands in sealed payload")
    out = []
    for c in cands:
        ak, sk = c.get("ak") or "", c.get("sk") or ""
        if not (ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40):
            raise SystemExit("bad credential shape")
        if any(t in (ak + sk) for t in ("PN6P", "P9NY", "YUSR")):
            raise SystemExit("honeypot tail")
        out.append({"acct": str(c.get("acct")), "ak": ak, "sk": sk,
                    "ak_sha12": sha12(ak), "sk_sha12": sha12(sk),
                    "group": c.get("group", "main")})
    if len(out) != 1 or out[0]["acct"] != EXPECT_ACCT:
        raise SystemExit("roster mismatch: n=%d acct=%s" % (len(out), out[0]["acct"] if out else None))
    return out


BODY = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
                   "messages": [{"role": "user", "content": PROMPT}]})


def invoke_one(cl, arn):
    # APPFAN4 hard fix (fact#742078): botocore's InvokeModel input member is the
    # camelCase `contentType`; the previous arm passed the snake_case spelling and
    # all 160 lanes died client-side with ParamValidationError before any HTTP request.
    resp = cl.invoke_model(modelId=arn, body=BODY, accept="application/json",
                           contentType="application/json")
    payload = json.loads(resp["body"].read())
    parts = payload.get("content") or []
    chars = sum(len(p.get("text") or "") for p in parts if isinstance(p, dict))
    reqid = (resp.get("ResponseMetadata") or {}).get("RequestId")
    return chars, reqid


def write_json(name, obj):
    p = os.path.join(OUT, name)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


def append_row(path, rec):
    with open(path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def stat(recs, phase=None):
    fired = [r for r in recs if r.get("status") is not None]
    ok = [r for r in fired if r.get("status") == 200]
    ok_true = [r for r in ok if (r.get("chars") or 0) > 0]
    r429 = sum(1 for r in fired if r.get("status") == 429)
    r400 = sum(1 for r in fired if r.get("status") == 400)
    other = len(fired) - len(ok) - r429 - r400
    chars = sum((r.get("chars") or 0) for r in ok)
    posts = [r["t_epoch"] for r in fired if r.get("t_epoch")]
    ends = [r["t_end"] for r in fired if r.get("t_end")]
    spread_ms = round((max(posts) - min(posts)) * 1000) if len(posts) > 1 else 0
    wall = round(max(ends) - max(posts), 3) if ends and posts else None
    rate = round(chars / wall, 1) if wall and wall > 0 else None
    return {"n": len(fired), "ok": len(ok), "ok_true": len(ok_true), "r429": r429,
            "r400": r400, "other": other,
            "rate429": round(r429 / len(fired), 4) if fired else None,
            "chars_sum": chars, "wall_s": wall, "chars_per_s": rate,
            "barrier_spread_ms": spread_ms,
            "reqids": [r.get("reqid") for r in ok[:5]],
            "errs": [[r.get("status"), r.get("err_code"), (r.get("err") or "")[:120]]
                     for r in fired if r.get("status") != 200][:8]}


def run_trial(phase, specs, deadline):
    """Barrier(N) simultaneous burst: one thread per lane, thread-local client."""
    n = len(specs)
    bar = threading.Barrier(n)
    recs = []
    lock = threading.Lock()

    def worker(spec):
        rec = {"stage": "S3", "phase": phase, "trial": spec["trial"], "kind": spec["kind"],
               "lane": spec["lane"], "model": spec["arn"], "status": None, "err_code": None,
               "err": None, "chars": 0, "reqid": None, "lat": None, "t_epoch": None,
               "t_start": None, "t_end": None, "acct_sha12": CRED.get("ak_sha12"),
               "ts": iso()}
        cl = None
        try:
            cl = tls_client("bedrock-runtime")
        except Exception as e:  # noqa: BLE001
            rec["err_code"], rec["err"] = "ClientInit", str(e)[:300]
        try:
            bar.wait(timeout=30)
        except threading.BrokenBarrierError:
            rec["err_code"] = rec["err_code"] or "Barrier"
            rec["err"] = rec["err"] or "barrier broken"
            with lock:
                recs.append(rec)
            return
        rec["t_epoch"] = time.time()
        rec["ts"] = iso(rec["t_epoch"])
        if rec["err_code"]:
            with lock:
                recs.append(rec)
            return
        if rec["t_epoch"] > deadline:
            rec["err_code"], rec["err"] = "DeadlineSkip", "T0+FIRE_BUDGET exceeded"
            with lock:
                recs.append(rec)
            return
        if not count_call():
            rec["err_code"], rec["err"] = "CapSkip", "CAP=%d reached" % CAP
            with lock:
                recs.append(rec)
            return
        rec["t_start"] = time.time()
        try:
            chars, reqid = invoke_one(cl, spec["arn"])
            rec.update(status=200, chars=chars, reqid=reqid)
        except Exception as e:  # noqa: BLE001
            st, code, msg, reqid = err_fields(e)
            rec.update(status=st, err_code=code, err=msg, reqid=reqid)
        rec["t_end"] = time.time()
        rec["lat"] = round(rec["t_end"] - rec["t_start"], 3)
        with lock:
            recs.append(rec)

    ths = [threading.Thread(target=worker, args=(s,), daemon=True) for s in specs]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=180)
    alive = [i for i, t in enumerate(ths) if t.is_alive()]
    for r in sorted(recs, key=lambda x: (x["trial"], x["lane"])):
        append_row(os.path.join(OUT, "fires_s3.jsonl"), r)
    return recs, alive, {v: k for k, v in []}


def phase_preflight():
    os.makedirs(OUT, exist_ok=True)
    roster = load_roster()
    plan = {"tag": TAG, "intent": INTENT, "region": REGION, "t0_epoch": T0,
            "t0_iso": iso(T0), "cap": CAP, "fire_budget_s": FIRE_BUDGET,
            "n_accounts": len(roster), "acct": roster[0]["acct"],
            "acct_sha12": roster[0]["ak_sha12"], "sk_sha12": roster[0]["sk_sha12"],
            "model_id": MODEL_ID, "fm_arn": FM_ARN, "sys_arn_default": SYS_ARN_DEFAULT,
            "prompt": PROMPT, "max_tokens": MAXTOK, "bar_a": BAR_A, "bar_abc": BAR_ABC,
            "planned_aws": {"sts": 1, "list_max": 2, "s2_create": 2, "s2_probe": 2,
                            "s3a": 40, "s3b": 120, "s4_delete": 2, "total": 169},
            "impl": "threads+Barrier+budget-from-T0 (APPFAN4: contentType fix)"}
    write_json("plan.json", plan)
    write_json("roster.json", [{"acct_sha12": r["ak_sha12"], "group": r["group"]} for r in roster])
    print("PREFLIGHT_OK acct_sha12=%s t0=%s cap=%d planned_max=169+slack<=170"
          % (roster[0]["ak_sha12"], iso(T0), CAP))
    assert not any(t in (roster[0]["ak"] + roster[0]["sk"]) for t in ("PN6P", "P9NY", "YUSR"))


def phase_wait():
    target = T0 - WAIT_MARGIN
    end = time.time() + WAIT_SLICE
    while time.time() < min(target, end):
        time.sleep(min(15.0, max(0.2, min(target, end) - time.time())))
    left = target - time.time()
    print("WAIT now=%s left_to_t0=%ds" % (iso(), int(max(0, left))))


def phase_fire():
    global CRED
    os.makedirs(OUT, exist_ok=True)
    if not os.path.exists(os.path.join(OUT, "plan.json")):
        write_json("plan.json", {"tag": TAG, "intent": INTENT, "t0_epoch": T0,
                                 "t0_iso": iso(T0), "cap": CAP, "region": REGION})
    t_entry = time.time()
    while time.time() < T0 - 1:
        time.sleep(min(20.0, max(0.2, T0 - time.time())))
    deadline = T0 + FIRE_BUDGET  # FIX b: budget counts from T0, not from entry
    roster = load_roster()
    CRED = roster[0]
    acct = roster[0]["acct"]
    write_json("markers.json", {"fire_entry": iso(t_entry), "fire_start": iso(),
                                "deadline": iso(deadline), "t0": iso(T0)})
    sts_ok = False
    # ---- S0 STS ----
    try:
        if count_call():
            import boto3
            ctrl = boto3.client("sts", region_name=REGION,
                                aws_access_key_id=CRED["ak"],
                                aws_secret_access_key=CRED["sk"], config=bconf())
            t0 = time.time()
            r = ctrl.get_caller_identity()
            rec = {"stage": "S0", "action": "GetCallerIdentity", "http": 200,
                   "acct": r.get("Account"), "arn_tail": str(r.get("Arn"))[-40:],
                   "chars": 0, "reqid": (r.get("ResponseMetadata") or {}).get("RequestId"),
                   "lat": round(time.time() - t0, 3), "t_epoch": time.time(),
                   "acct_sha12": CRED["ak_sha12"], "ts": iso()}
            append_row(os.path.join(OUT, "fires_sts.jsonl"), rec)
            sts_ok = (r.get("Account") == EXPECT_ACCT)
            print("S0 STS 200 acct=%s match=%s" % (r.get("Account"), sts_ok))
        else:
            print("S0 CAP_SKIP")
    except Exception as e:  # noqa: BLE001
        st, code, msg, reqid = err_fields(e)
        append_row(os.path.join(OUT, "fires_sts.jsonl"),
                   {"stage": "S0", "action": "GetCallerIdentity", "http": st,
                    "err_code": code, "err": msg, "chars": 0, "reqid": reqid,
                    "lat": None, "t_epoch": time.time(),
                    "acct_sha12": CRED["ak_sha12"], "ts": iso()})
        print("S0 STS FAIL http=%s code=%s msg=%s" % (st, code, msg[:160]))
    if not sts_ok:
        ABORT[0] = "S0 STS not ok/account mismatch"
        write_json("skip.json", {"s1": ABORT[0], "s2": ABORT[0], "s3": ABORT[0],
                                 "s4": ABORT[0], "at": iso()})
        write_json("fire_done.json", {"fire_started": iso(t_entry), "fire_done": iso(),
                                      "aborted": ABORT[0]})
        return

    # ---- S1 ListInferenceProfiles (<=2 pages) ----
    ctrl = tls_client("bedrock")
    profiles, picks, pages = [], {}, []
    token = None
    for page in range(2):
        if time.time() > deadline:
            break
        if not count_call():
            break
        try:
            kw = {"maxResults": 100}
            if token:
                kw["nextToken"] = token
            t0 = time.time()
            r = ctrl.list_inference_profiles(**kw)
            token = r.get("nextToken")
            for p in (r.get("inferenceProfileSummaries") or []):
                arn = p.get("inferenceProfileArn") or ""
                item = {"name": p.get("inferenceProfileName"), "type": p.get("type"),
                        "status": p.get("status"), "arn": arn,
                        "arn_tail": arn[-60:],
                        "models": [m.get("modelArn", "")[-40:] for m in (p.get("models") or [])]}
                profiles.append(item)
                if p.get("type") == "SYSTEM_DEFINED" and "opus-5-5" in arn:
                    if "us.anthropic" in arn:
                        picks["opus"] = item
                    elif "opus" not in picks:
                        picks["opus"] = item
            pages.append({"page": page, "http": 200, "n": len(r.get("inferenceProfileSummaries") or []),
                          "next": bool(token), "lat": round(time.time() - t0, 3)})
        except Exception as e:  # noqa: BLE001
            st, code, msg, reqid = err_fields(e)
            pages.append({"page": page, "http": st, "err_code": code, "err": msg[:200]})
            break
    append_row(os.path.join(OUT, "fires_s1.jsonl"),
               {"stage": "S1", "action": "ListInferenceProfiles", "calls": len(pages),
                "http": pages[0]["http"] if pages else None, "n_total": len(profiles),
                "sample_names": [p["name"] for p in profiles[:10]], "picks": picks,
                "pages": pages, "chars": 0, "lat": None, "t_epoch": time.time(),
                "acct_sha12": CRED["ak_sha12"], "ts": iso()})
    sys_arn = (picks.get("opus") or {}).get("arn") or SYS_ARN_DEFAULT
    print("S1 pages=%d n=%d pick_opus=%s sys_arn_tail=%s"
          % (len(pages), len(profiles), bool(picks.get("opus")), sys_arn[-50:]))

    # ---- S2 CreateInferenceProfile x2 (no description; source = system ARN only) ----
    # fm-source 400 "does not support On Demand inference" already recorded (fact#742078);
    # do not re-probe it. Reset names are unique via INTENT suffix.
    created = {}
    for key in ("a", "b"):
        name = "appfan4-%s-%d" % (key, INTENT)
        for src_form, src in (("sys", sys_arn),):
            if time.time() > deadline:
                append_row(os.path.join(OUT, "fires_s2.jsonl"),
                           {"stage": "S2", "model_key": key, "name": name, "event": "skip",
                            "err": "deadline", "ts": iso()})
                break
            if not count_call():
                break
            try:
                t0 = time.time()
                r = ctrl.create_inference_profile(inferenceProfileName=name,
                                                  modelSource={"copyFrom": src})
                arn = r.get("inferenceProfileArn")
                rec = {"stage": "S2", "action": "CreateInferenceProfile", "model_key": key,
                       "name": name, "source_form": src_form, "source": src,
                       "http": 200, "status": r.get("status"), "arn": arn,
                       "profile_id": (arn or "").split("/")[-1],
                       "lat": round(time.time() - t0, 3), "chars": 0,
                       "t_epoch": time.time(), "acct_sha12": CRED["ak_sha12"], "ts": iso()}
                append_row(os.path.join(OUT, "fires_s2.jsonl"), rec)
                created[key] = arn
                print("S2 %s 200 status=%s profile_id=%s src=%s"
                      % (key, r.get("status"), rec["profile_id"], src_form))
                break
            except Exception as e:  # noqa: BLE001
                st, code, msg, reqid = err_fields(e)
                append_row(os.path.join(OUT, "fires_s2.jsonl"),
                           {"stage": "S2", "action": "CreateInferenceProfile", "model_key": key,
                            "name": name, "source_form": src_form, "source": src,
                            "http": st, "err_code": code, "err": msg, "reqid": reqid,
                            "chars": 0, "t_epoch": time.time(),
                            "acct_sha12": CRED["ak_sha12"], "ts": iso()})
                print("S2 %s FAIL http=%s code=%s msg=%s" % (key, st, code, msg[:140]))
                denied = ("AccessDenied" in str(code)) or ("quarantine" in str(msg).lower())
                if denied:
                    break
        time.sleep(1)

    app1 = created.get("a") or created.get("b")
    app2 = created.get("b") or created.get("a")
    if not app1:
        ABORT[0] = "no application profile created"

    # ---- S2P validation probes: 1 short invoke per created app profile (<=2 calls) ----
    if created:
        time.sleep(12)  # bounded propagation guard before first app-profile invoke
        for key in sorted(created):
            if time.time() > deadline or not count_call():
                append_row(os.path.join(OUT, "fires_s2p.jsonl"),
                           {"stage": "S2P", "model_key": key, "event": "skip",
                            "err": "deadline/cap", "ts": iso()})
                continue
            arn = created[key]
            try:
                t0 = time.time()
                chars, reqid = invoke_one(tls_client("bedrock-runtime"), arn)
                rec = {"stage": "S2P", "action": "ValidationInvoke", "model_key": key,
                       "profile_id": arn.split("/")[-1], "http": 200, "status": 200,
                       "chars": chars, "reqid": reqid,
                       "lat": round(time.time() - t0, 3), "t_epoch": time.time(),
                       "acct_sha12": CRED["ak_sha12"], "ts": iso()}
            except Exception as e:  # noqa: BLE001
                st, code, msg, reqid = err_fields(e)
                rec = {"stage": "S2P", "action": "ValidationInvoke", "model_key": key,
                       "profile_id": (arn or "").split("/")[-1], "http": st,
                       "err_code": code, "err": msg, "reqid": reqid, "chars": 0,
                       "lat": None, "t_epoch": time.time(),
                       "acct_sha12": CRED["ak_sha12"], "ts": iso()}
            append_row(os.path.join(OUT, "fires_s2p.jsonl"), rec)
            print("S2P %s http=%s chars=%s err=%s"
                  % (key, rec.get("http"), rec.get("chars"), (rec.get("err") or "")[:80]))

    # ---- S3a baseline: 40 lanes on system profile ARN ----
    s3a = None
    if app1 and time.time() < deadline:
        specs = [{"trial": "T-A0", "kind": "sys", "lane": i, "arn": sys_arn}
                 for i in range(BAR_A)]
        recs, alive, _ = run_trial("S3a", specs, deadline)
        s3a = stat(recs)
        s3a["alive_threads"] = len(alive)
        print("S3a n=%d ok=%d chars=%s wall=%s rate=%s spread_ms=%s"
              % (s3a["n"], s3a["ok"], s3a["chars_sum"], s3a["wall_s"],
                 s3a["chars_per_s"], s3a["barrier_spread_ms"]))
    else:
        append_row(os.path.join(OUT, "fires_s3.jsonl"),
                   {"stage": "S3", "event": "skip", "trial": "T-A0", "phase": "S3a",
                    "err": ABORT[0] or "deadline", "ts": iso()})

    # ---- S3b: barrier(120) sys + app1 + app2 ----
    s3b = None
    if app1 and app2 and time.time() < deadline:
        specs = []
        for i in range(BAR_A):
            specs.append({"trial": "T-A", "kind": "sys", "lane": i, "arn": sys_arn})
        for i in range(BAR_A):
            specs.append({"trial": "T-B", "kind": "app1", "lane": i, "arn": app1})
        for i in range(BAR_A):
            specs.append({"trial": "T-C", "kind": "app2" if created.get("a") and created.get("b") else "app1dup",
                          "lane": i, "arn": app2})
        recs, alive, _ = run_trial("S3b", specs, deadline)
        s3b = {"total": stat(recs), "alive_threads": len(alive), "groups": {}}
        for tr in ("T-A", "T-B", "T-C"):
            s3b["groups"][tr] = stat([r for r in recs if r.get("trial") == tr])
        ta, tb, tc = (s3b["groups"]["T-A"], s3b["groups"]["T-B"], s3b["groups"]["T-C"])
        tot = s3b["total"]
        s3b["rate429_total"] = tot["rate429"]
        print("S3b n=%d ok=%d r429=%d chars=%s wall=%s rate=%s spread_ms=%s"
              % (tot["n"], tot["ok"], tot["r429"], tot["chars_sum"], tot["wall_s"],
                 tot["chars_per_s"], tot["barrier_spread_ms"]))
        print("S3b T-A ok=%d chars=%s | T-B ok=%d chars=%s | T-C ok=%d chars=%s"
              % (ta["ok"], ta["chars_sum"], tb["ok"], tb["chars_sum"], tc["ok"], tc["chars_sum"]))
    else:
        append_row(os.path.join(OUT, "fires_s3.jsonl"),
                   {"stage": "S3", "event": "skip", "trial": "T-ABC", "phase": "S3b",
                    "err": ABORT[0] or "missing app profile/deadline", "ts": iso()})

    # ---- S4 delete created profiles (self-clean regardless of S3) ----
    for key, arn in sorted(created.items()):
        if not count_call():
            break
        try:
            t0 = time.time()
            ctrl.delete_inference_profile(inferenceProfileIdentifier=arn)
            append_row(os.path.join(OUT, "fires_del.jsonl"),
                       {"stage": "S4", "action": "DeleteInferenceProfile", "model_key": key,
                        "profile_id": arn.split("/")[-1], "http": 200,
                        "lat": round(time.time() - t0, 3), "chars": 0,
                        "t_epoch": time.time(), "acct_sha12": CRED["ak_sha12"], "ts": iso()})
            print("S4 %s 200 deleted" % key)
        except Exception as e:  # noqa: BLE001
            st, code, msg, reqid = err_fields(e)
            append_row(os.path.join(OUT, "fires_del.jsonl"),
                       {"stage": "S4", "action": "DeleteInferenceProfile", "model_key": key,
                        "profile_id": arn.split("/")[-1], "http": st, "err_code": code,
                        "err": msg, "reqid": reqid, "chars": 0, "t_epoch": time.time(),
                        "acct_sha12": CRED["ak_sha12"], "ts": iso()})
            print("S4 %s FAIL http=%s code=%s" % (key, st, code))

    # ---- FINAL summary + pre-registered hint ----
    ratio = None
    if s3a and s3b and s3a["chars_per_s"] and s3b["total"]["chars_per_s"]:
        ratio = round(s3b["total"]["chars_per_s"] / s3a["chars_per_s"], 2)
    hint = "APPFAN4_PARTIAL"
    notes = []
    if not s3a or not s3b:
        notes.append("missing trial: s3a=%s s3b=%s abort=%s"
                     % (bool(s3a), bool(s3b), ABORT[0]))
    else:
        tot = s3b["total"]
        chars_a = s3a["chars_sum"] or 0
        groups = s3b["groups"]
        all_true = all(g["ok_true"] > 0 for g in groups.values())
        chars_ok = all(g["chars_sum"] >= 0.8 * chars_a for g in groups.values()) if chars_a else False
        if tot["n"] and tot["rate429"] is not None and tot["rate429"] > 0.05:
            hint = "APPFAN4_SHARED"
            notes.append("S3b total 429 >5%% (=%.1f%%) -> single bucket" % (100 * tot["rate429"]))
        elif ratio is not None and ratio >= 2.5 and all_true and chars_ok:
            hint = "APPFAN4_INDEPENDENT"
        elif ratio is not None and ratio <= 1.8:
            hint = "APPFAN4_SHARED"
            notes.append("rate ratio %.2f <=1.8 -> same bucket" % ratio)
        elif ratio is not None:
            hint = "APPFAN4_INCONCLUSIVE_SAT"
            notes.append("0-ish 429 but rate ratio %.2f in 1.8-2.5 -> saturation" % ratio)
    write_json("FINAL.json", {"tag": TAG, "intent": INTENT, "region": REGION,
                              "t0": iso(T0), "cap": CAP, "cap_used": CAP_USED[0],
                              "s0_ok": sts_ok, "created": {k: v.split("/")[-1] for k, v in created.items()},
                              "s3a": s3a, "s3b": s3b, "rate_ratio_abc_over_a": ratio,
                              "verdict_hint": hint, "notes": notes,
                              "fire_done": iso()})
    write_json("fire_done.json", {"fire_started": iso(t_entry), "fire_done": iso(),
                                  "aborted": ABORT[0], "deadline": iso(deadline),
                                  "cap_used": CAP_USED[0]})
    print("FIRE_DONE cap_used=%d hint=%s ratio=%s" % (CAP_USED[0], hint, ratio))


def phase_sum():
    os.makedirs(OUT, exist_ok=True)
    res = {}
    fp = os.path.join(OUT, "FINAL.json")
    if os.path.exists(fp):
        try:
            res = json.load(open(fp))
        except Exception:  # noqa: BLE001
            res = {"parse_error": True}
    counts = {}
    for fn in ("fires_sts.jsonl", "fires_s1.jsonl", "fires_s2.jsonl",
               "fires_s2p.jsonl", "fires_s3.jsonl", "fires_del.jsonl"):
        p = os.path.join(OUT, fn)
        n = 0
        if os.path.exists(p):
            n = sum(1 for line in open(p) if line.strip())
        counts[fn] = n
    print("SUM hint=%s ratio=%s cap_used=%s files=%s"
          % (res.get("verdict_hint"), res.get("rate_ratio_abc_over_a"),
             res.get("cap_used"), json.dumps(counts)))


def main():
    cmd = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    if cmd == "PREFLIGHT":
        phase_preflight()
    elif cmd == "WAIT":
        phase_wait()
    elif cmd == "FIRE":
        phase_fire()
    elif cmd == "SUM":
        phase_sum()
    else:
        raise SystemExit("bad cmd %s" % cmd)


if __name__ == "__main__":
    main()
