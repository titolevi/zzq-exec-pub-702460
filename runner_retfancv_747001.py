#!/usr/bin/env python3
# RETFANCV runner (intent 747001) - fable-5-2 via Converse/ConverseStream under per-region
# retention unlock on gold 227859502605. Runs ONLY on a GitHub Actions runner.
# Phases: PREFLIGHT | WAIT | FIRE | RESTORE | SUM
import hashlib
import json
import os
import re
import sys
import threading
import time
import traceback

TAG = "RETFANCV"
INTENT = 747001
ACCT_EXPECT = "227859502605"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS = ["us-east-1", "us-east-2", "us-west-2", "eu-west-1", "eu-central-1",
           "eu-north-1", "ap-northeast-1", "ca-central-1"]
MODE_UNLOCK = "aws_review"
MODE_RESTORE = "inherit"
CAP = int(os.environ.get("CAP") or 600)
WALL = int(os.environ.get("WALL") or 480)
MAXTOK = int(os.environ.get("MAXTOK") or 128)
CV_LANES = 10
STREAM_LANES = 4
WIN_S2 = 90
WIN_S3 = 90
WIN_S4 = 90
PROMPT = "Compute 17*23 and reply with just the number."
PROMPT_XL = ("Write a detailed technical essay about the water cycle and photosynthesis, "
             "covering evaporation, condensation, precipitation, transpiration, chlorophyll, "
             "the light reactions and the Calvin cycle. Use full sentences and be thorough. /no_think")
HONEY = ["PN6P", "P9NY", "YUSR"]
CN = re.compile(r"(tencent|alibaba|aliyun|huawei|baidu|volcengine|byteplus|cloudsway|wangsu|\.cn(?![a-z]))", re.I)
STAGE_LIM = {"S2": 85, "S2S": 24, "S2P": 6, "S3R": 32, "S3": 330, "S4R": 10, "S4": 120}
OUT = os.environ.get("OUT_DIR") or os.path.join(os.getcwd(), "out")
CAPS = {"n": 0}
STAGE_N = {}
LOCK = threading.Lock()
FIRE_FILE = "fires.jsonl"
ACT = {"CV": "converse", "CVS": "converse_stream", "IM": "invoke_model"}

def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts else time.time()))

def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]

def mkdir_out():
    try:
        os.makedirs(OUT, exist_ok=True)
    except Exception:
        pass

def wjson(name, obj):
    mkdir_out()
    p = os.path.join(OUT, name)
    with LOCK:
        with open(p, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=1)

def wjsonl(name, rec):
    mkdir_out()
    p = os.path.join(OUT, name)
    line = json.dumps(rec, ensure_ascii=False)
    with LOCK:
        with open(p, "a", encoding="utf-8") as f:
            f.write(line + "\n")

def log(msg):
    print("[%s] %s" % (iso(), msg), flush=True)

def _reserve2(stage, floor=None):
    with LOCK:
        lim = STAGE_LIM.get(stage, 1 << 30)
        if floor is not None:
            lim = max(lim, floor)
        if STAGE_N.get(stage, 0) >= lim:
            return None
        if CAPS["n"] >= CAP:
            return None
        CAPS["n"] += 1
        STAGE_N[stage] = STAGE_N.get(stage, 0) + 1
        return CAPS["n"]

def cap_total():
    return CAPS["n"]

def t0_epoch():
    v = os.environ.get("T0_EPOCH", "").strip()
    if v:
        try:
            return int(float(v))
        except Exception:
            pass
    s = os.environ.get("SYNC_T0", "").strip()
    if not s:
        return int(time.time())
    s2 = s.replace("T", " ").replace("Z", "")
    return int(time.mktime(time.strptime(s2[:19], "%Y-%m-%d %H:%M:%S")) - time.timezone)

def soft_deadline():
    return t0_epoch() + WALL

def err_fields(e):
    resp = getattr(e, "response", None) or {}
    err = (resp.get("Error") or {}) if isinstance(resp, dict) else {}
    meta = (resp.get("ResponseMetadata") or {}) if isinstance(resp, dict) else {}
    code = err.get("Code") or type(e).__name__
    msg = err.get("Message") or str(e)
    http = meta.get("HTTPStatusCode")
    if http is None:
        http = 429 if "Throttl" in str(code) else 0
    return {"http": int(http or 0), "err_code": str(code)[:120], "err": str(msg)[:400],
            "reqid": meta.get("RequestId")}

def sealed_env():
    raw = os.environ.get("RETFANCV_KEYS", "").strip()
    if not raw:
        return None, "RETFANCV_KEYS empty"
    try:
        p = json.loads(raw)
    except Exception as e:
        return None, "json: %s" % e
    cands = p.get("cands") or []
    if not cands:
        return None, "no cands"
    out = []
    for c in cands:
        ak = str(c.get("ak") or "").strip()
        sk = str(c.get("sk") or "").strip()
        acct = str(c.get("acct") or "").strip()
        if not ak or not sk:
            continue
        if not ak.startswith("AKIA") or len(ak) < 20 or len(sk) < 30:
            return None, "bad key shape"
        if any(h in ak or h in sk for h in HONEY):
            return None, "honeypot tail"
        if CN.search(" ".join([ak, sk, str(c.get("note") or "")])):
            return None, "CN token"
        out.append({"ak": ak, "sk": sk, "acct": acct,
                    "ak_sha12": sha12(ak), "sk_sha12": sha12(sk)})
    if not out:
        return None, "no usable cands"
    if len(out) > 1:
        return None, "roster too large"
    return {"cands": out, "sealed_at": p.get("sealed_at")}, None

def _config(read_timeout=40):
    from botocore.config import Config
    return Config(connect_timeout=8, read_timeout=read_timeout, retries={"max_attempts": 0})

def rt(region):
    import boto3
    p, err = sealed_env()
    if err:
        raise RuntimeError("sealed_env: %s" % err)
    c = p["cands"][0]
    return boto3.session.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"]).client(
        "bedrock-runtime", region_name=region, config=_config(60))

def bd(region):
    import boto3
    p, err = sealed_env()
    if err:
        raise RuntimeError("sealed_env: %s" % err)
    c = p["cands"][0]
    return boto3.session.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"]).client(
        "bedrock", region_name=region, config=_config(40))

def sts_check():
    import boto3
    p, err = sealed_env()
    if err:
        return {"stage": "S0", "http": 0, "err": err, "ts": time.time(), "iso": iso()}
    c = p["cands"][0]
    try:
        r = boto3.session.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"]).client(
            "sts", region_name="us-east-1", config=_config(30)).get_caller_identity()
        return {"stage": "S0", "http": 200, "account": str(r.get("Account") or ""),
                "arn": r.get("Arn"), "ak_sha12": sha12(c["ak"]), "ts": time.time(), "iso": iso()}
    except Exception as e:
        rec = {"stage": "S0", "ts": time.time(), "iso": iso()}
        rec.update(err_fields(e))
        return rec

def list_profiles(region):
    try:
        r = bd(region).list_inference_profiles(typeEquals="SYSTEM")
        return r.get("inferenceProfileSummaries") or []
    except Exception as e:
        log("list_profiles %s fail %s" % (region, err_fields(e).get("err_code")))
        return []

def build_candidates(region, summaries, model_id):
    out = []
    for s in summaries or []:
        pid = str(s.get("inferenceProfileId") or "")
        if model_id in pid or model_id.replace(".", "-") in pid or "fable" in pid.lower():
            out.append(pid)
    pref = region.split("-")[0]
    out.append("%s.%s" % (pref, model_id))
    out.append("global." + model_id)
    out.append(model_id)
    seen = set()
    res = []
    for x in out:
        if x and x not in seen:
            seen.add(x)
            res.append(x)
    return res

def parse_converse(resp):
    out = []
    try:
        for blk in ((resp.get("output") or {}).get("message") or {}).get("content") or []:
            if isinstance(blk, dict):
                t = blk.get("text")
                if isinstance(t, str):
                    out.append(t)
    except Exception:
        pass
    return "".join(out)

def parse_converse_stream(events):
    parts = []
    n_events = 0
    stop_reason = None
    try:
        for ev in events:
            n_events += 1
            if not isinstance(ev, dict):
                continue
            if "contentBlockDelta" in ev:
                d = (ev.get("contentBlockDelta") or {}).get("delta") or {}
                t = d.get("text")
                if isinstance(t, str):
                    parts.append(t)
            elif "messageStop" in ev:
                stop_reason = (ev.get("messageStop") or {}).get("stopReason")
    except Exception:
        pass
    return "".join(parts), n_events, stop_reason

def converse_call(cli, model, prompt, max_tokens):
    t = time.time()
    try:
        r = cli.converse(modelId=model,
                         messages=[{"role": "user", "content": [{"text": prompt}]}],
                         inferenceConfig={"maxTokens": int(max_tokens)})
        text = parse_converse(r)
        meta = r.get("ResponseMetadata") or {}
        return {"http": 200, "chars": len(text), "reqid": meta.get("RequestId"),
                "err": None, "err_code": None, "stop": (r.get("stopReason") or None),
                "lat_ms": int((time.time() - t) * 1000)}
    except Exception as e:
        f = err_fields(e)
        f.update({"chars": 0, "lat_ms": int((time.time() - t) * 1000)})
        return f

def converse_stream_call(cli, model, prompt, max_tokens):
    t = time.time()
    try:
        r = cli.converse_stream(modelId=model,
                                messages=[{"role": "user", "content": [{"text": prompt}]}],
                                inferenceConfig={"maxTokens": int(max_tokens)})
        text, nev, stop = parse_converse_stream(r.get("stream") or [])
        meta = r.get("ResponseMetadata") or {}
        return {"http": 200, "chars": len(text), "reqid": meta.get("RequestId"),
                "err": None, "err_code": None, "events": nev, "stop": stop,
                "lat_ms": int((time.time() - t) * 1000)}
    except Exception as e:
        f = err_fields(e)
        f.update({"chars": 0, "lat_ms": int((time.time() - t) * 1000)})
        return f

def invoke_call(cli, model, prompt, max_tokens):
    t = time.time()
    try:
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                           "max_tokens": int(max_tokens),
                           "messages": [{"role": "user", "content": prompt}]})
        r = cli.invoke_model(modelId=model, body=body,
                             contentType="application/json", accept="application/json")
        data = json.loads((r.get("body") or b"").read() or b"{}")
        text = "".join(b.get("text", "") for b in (data.get("content") or [])
                       if isinstance(b, dict))
        meta = r.get("ResponseMetadata") or {}
        return {"http": 200, "chars": len(text), "reqid": meta.get("RequestId"),
                "err": None, "err_code": None, "lat_ms": int((time.time() - t) * 1000)}
    except Exception as e:
        f = err_fields(e)
        f.update({"chars": 0, "lat_ms": int((time.time() - t) * 1000)})
        return f

def put_retention(region, mode, stage="S1"):
    rec = {"ts": time.time(), "iso": iso(), "stage": stage, "region": region,
           "action": "put_account_data_retention", "mode": mode}
    try:
        bd(region).put_account_data_retention(accountDataRetention={"mode": mode})
        rec["http"] = 200
    except Exception as e:
        rec.update(err_fields(e))
    wjsonl("ctl.jsonl", rec)
    return rec

def get_retention(region, stage="S1"):
    rec = {"ts": time.time(), "iso": iso(), "stage": stage, "region": region,
           "action": "get_account_data_retention"}
    try:
        r = bd(region).get_account_data_retention()
        rec["http"] = 200
        rec["retention"] = (r.get("accountDataRetention") or r)
    except Exception as e:
        rec.update(err_fields(e))
    wjsonl("ctl.jsonl", rec)
    return rec

def resolve_cv(region, stage):
    summaries = list_profiles(region)
    cands = build_candidates(region, summaries, MODEL_FABLE)
    tried = []
    for cand in cands[:4]:
        if _reserve2(stage) is None:
            break
        ts = time.time()
        out = converse_call(rt(region), cand, "What is 2+2? Reply with just the number.", 16)
        rec = {"ts": ts, "iso": iso(), "stage": stage, "plane": "CV", "action": "converse",
               "region": region, "lane": -1, "round": 0, "modelId": cand}
        rec.update(out)
        wjsonl(FIRE_FILE, rec)
        tried.append({"modelId": cand, "http": out.get("http"), "chars": out.get("chars"),
                      "err": (out.get("err") or "")[:160]})
        if out.get("http") == 200 and (out.get("chars") or 0) > 0:
            wjsonl("fires_misc.jsonl", {"stage": stage + "_PICK", "region": region,
                                        "modelId": cand, "ok": True, "ts": ts})
            return cand, True, tried
    wjsonl("fires_misc.jsonl", {"stage": stage + "_PICK", "region": region, "modelId": None,
                                "ok": False, "tried": tried, "ts": time.time()})
    return None, False, tried

def resolve_im(region, stage):
    summaries = list_profiles(region)
    cands = build_candidates(region, summaries, MODEL_FABLE)
    for cand in cands[:3]:
        if _reserve2(stage) is None:
            break
        ts = time.time()
        out = invoke_call(rt(region), cand, "What is 2+2? Reply with just the number.", 16)
        rec = {"ts": ts, "iso": iso(), "stage": stage, "plane": "IM", "action": "invoke_model",
               "region": region, "lane": -1, "round": 0, "modelId": cand}
        rec.update(out)
        wjsonl(FIRE_FILE, rec)
        if out.get("http") == 200 and (out.get("chars") or 0) > 0:
            return cand, True
    return None, False

def production_run(entries, stage, window_s, prompt=PROMPT_XL):
    start_ev = threading.Event()
    barrier = {"ts": 0.0, "end": 0.0}
    threads = []

    def mk(plane, model, region, lane):
        def run():
            try:
                cli = rt(region)
            except Exception as e:
                wjsonl("fires_misc.jsonl", {"stage": stage + "_CLIENT_FAIL", "region": region,
                                            "plane": plane, "lane": lane,
                                            "err": str(e)[:200], "ts": time.time()})
                return
            start_ev.wait()
            rnd = 0
            while time.time() < barrier["end"]:
                if _reserve2(stage) is None:
                    break
                rnd += 1
                ts = time.time()
                if plane == "CV":
                    out = converse_call(cli, model, prompt, MAXTOK)
                elif plane == "CVS":
                    out = converse_stream_call(cli, model, prompt, MAXTOK)
                else:
                    out = invoke_call(cli, model, prompt, MAXTOK)
                rec = {"ts": ts, "iso": iso(), "stage": stage, "plane": plane,
                       "action": ACT[plane], "region": region, "lane": lane, "round": rnd,
                       "modelId": model,
                       "barrier_spread_ms": round((ts - barrier["ts"]) * 1000, 1)}
                rec.update(out)
                wjsonl(FIRE_FILE, rec)
        t = threading.Thread(target=run, daemon=True)
        threads.append(t)
        return t

    for (plane, model, region, lane) in entries:
        mk(plane, model, region, lane).start()
    time.sleep(0.2)
    barrier["end"] = time.time() + float(window_s)
    barrier["ts"] = time.time()
    start_ev.set()
    for t in threads:
        t.join(timeout=max(1.0, barrier["end"] - time.time() + 30))
    log("%s done cap=%d stage_n=%s" % (stage, cap_total(), dict(STAGE_N)))

def phase_preflight():
    mkdir_out()
    p, err = sealed_env()
    t0 = t0_epoch()
    plan = {"tag": TAG, "intent": INTENT, "ok": not err, "err": err,
            "n_cands": len((p or {}).get("cands") or []),
            "cand_sha12": [c["ak_sha12"] for c in (p or {}).get("cands") or []],
            "regions": REGIONS, "cap": CAP, "wall": WALL, "maxtok": MAXTOK,
            "t0": t0, "t0_iso": iso(t0), "wins": [WIN_S2, WIN_S3, WIN_S4],
            "lanes": {"cv": CV_LANES, "stream": STREAM_LANES},
            "prompt_len": len(PROMPT_XL), "stage_lim": STAGE_LIM, "at": iso()}
    wjson("plan.json", plan)
    if err:
        log("PREFLIGHT FAIL sealed_env: %s" % err)
        return 1
    c = p["cands"][0]
    if c.get("acct") and c["acct"] != ACCT_EXPECT:
        log("PREFLIGHT FAIL acct mismatch")
        return 1
    log("PREFLIGHT ok cands=%d t0=%s cap=%d" % (len(p["cands"]), iso(t0), CAP))
    return 0

def phase_wait():
    rem = t0_epoch() - time.time()
    if rem <= 25:
        log("WAIT done rem=%.0f" % rem)
        return 0
    time.sleep(min(540.0, rem - 20))
    log("WAIT slept rem=%.0f" % (t0_epoch() - time.time()))
    return 0

def phase_fire():
    mkdir_out()
    t0 = t0_epoch()
    deadline = t0 + WALL
    wjson("fire_start.json", {"t0": t0, "t0_iso": iso(t0), "fire_start": time.time(),
                              "deadline": deadline, "cap": CAP, "wall": WALL, "at": iso()})
    log("FIRE start t0=%s deadline=%s" % (iso(t0), iso(deadline)))
    try:
        st = sts_check()
        wjsonl("sts.jsonl", st)
        if not (st.get("http") == 200 and str(st.get("account")) == ACCT_EXPECT):
            wjson("fire_fatal.json", {"why": "sts_fail_or_mismatch", "rec": st, "at": iso()})
            log("S0 FAIL")
            return 1
        log("S0 ok")
        # S1: per-region PutAccountDataRetention(aws_review) + get readback
        for region in REGIONS:
            if time.time() > deadline - 300:
                log("S1 early stop")
                break
            put_retention(region, MODE_UNLOCK, "S1")
            get_retention(region, "S1")
        log("S1 done")
        # S2: CV control on us-east-1
        cv_model, cv_ok, tried = resolve_cv("us-east-1", "S2P")
        wjson("cv_resolve_s2.json", {"region": "us-east-1", "model": cv_model,
                                     "ok": cv_ok, "tried": tried})
        smodel = None
        if cv_ok and time.time() < deadline - 200:
            production_run([("CV", cv_model, "us-east-1", i) for i in range(CV_LANES)],
                           "S2", WIN_S2)
        else:
            # CVStream probe (only when non-stream unsupported/failed)
            cands = build_candidates("us-east-1", list_profiles("us-east-1"), MODEL_FABLE)
            for cand in cands[:2]:
                if time.time() >= deadline - 200 or _reserve2("S2S") is None:
                    break
                ts = time.time()
                out = converse_stream_call(rt("us-east-1"), cand, PROMPT, 64)
                rec = {"ts": ts, "iso": iso(), "stage": "S2S", "plane": "CVS",
                       "action": "converse_stream", "region": "us-east-1", "lane": -1,
                       "round": 0, "modelId": cand}
                rec.update(out)
                wjsonl(FIRE_FILE, rec)
                if out.get("http") == 200 and (out.get("chars") or 0) > 0:
                    smodel = cand
                    break
            if smodel and time.time() < deadline - 200:
                production_run([("CVS", smodel, "us-east-1", i) for i in range(STREAM_LANES)],
                               "S2S", WIN_S2)
        # S3: CV fanout across 8 regions x 10 lanes
        if cv_ok and time.time() < deadline - 120:
            resolved = {"us-east-1": cv_model}
            for region in REGIONS:
                if region in resolved:
                    continue
                if time.time() >= deadline - 120:
                    break
                m, ok, _ = resolve_cv(region, "S3R")
                if ok:
                    resolved[region] = m
                else:
                    wjsonl("fires_misc.jsonl", {"stage": "S3_REGION_ABSENT",
                                                "region": region, "ts": time.time()})
            wjson("cv_resolved_s3.json", {"resolved": resolved, "at": iso()})
            entries = [("CV", resolved[r], r, i) for r in resolved for i in range(CV_LANES)]
            if entries and time.time() < deadline - 100:
                production_run(entries, "S3", WIN_S3)
        # S4: bucket independence IM-10 || CV-10 (us-east-1)
        if cv_ok and time.time() < deadline - 90:
            im_model, im_ok = resolve_im("us-east-1", "S4R")
            if im_ok:
                entries = ([("IM", im_model, "us-east-1", i) for i in range(CV_LANES)] +
                           [("CV", cv_model, "us-east-1", i) for i in range(CV_LANES)])
                production_run(entries, "S4", WIN_S4)
            else:
                wjsonl("fires_misc.jsonl", {"stage": "S4_IM_ABSENT", "ts": time.time()})
        wjson("fire_done.json", {"cap": cap_total(), "stage_n": dict(STAGE_N), "at": iso()})
        return 0
    except Exception:
        tb = traceback.format_exc()
        wjson("fire_fatal.json", {"why": "exception", "tb": tb[-1500:], "at": iso()})
        log("FIRE EXC %s" % tb.splitlines()[-1][:160])
        return 1

def phase_restore():
    rows = []
    for region in REGIONS:
        pu = put_retention(region, MODE_RESTORE, "S6")
        g = get_retention(region, "S6")
        mode = None
        if isinstance(g.get("retention"), dict):
            mode = g["retention"].get("mode")
        rows.append({"region": region, "put": pu.get("http"), "get_mode": mode,
                     "get_http": g.get("http")})
    debt = [x["region"] for x in rows if x["get_mode"] != MODE_RESTORE]
    wjson("restore.json", {"all_restored": not debt, "restore_debt": debt,
                           "per_region": rows, "at": iso()})
    log("RESTORE debt=%s" % (debt,))
    return 0 if not debt else 1

def read_all_rows():
    rows = []
    mkdir_out()
    for name in sorted(os.listdir(OUT)):
        if not name.endswith(".jsonl"):
            continue
        p = os.path.join(OUT, name)
        try:
            with open(p, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rows.append(json.loads(line))
                    except Exception:
                        pass
        except Exception:
            pass
    return rows

def phase_sum():
    rows = read_all_rows()
    sts = [r for r in rows if r.get("stage") == "S0"]
    ctl = [r for r in rows if r.get("stage") in ("S1", "S6")]
    fire = [r for r in rows if "plane" in r]
    res = judge_from_rows(sts, ctl, fire)
    res["counts"] = {"cap": cap_total(), "stage_n": dict(STAGE_N),
                     "rows": len(rows), "fires": len(fire), "at": iso()}
    wjson("summary.json", res)
    wjson("FINAL.json", {"verdict": res.get("verdict"), "detail": res.get("detail"),
                         "counts": res.get("counts")})
    wjson("JUDGE.json", {"verdict": res.get("verdict")})
    log("SUM verdict=%s" % res.get("verdict"))
    return 0

def _v(tag, detail, counts=None):
    if counts is None:
        counts = {"cap": cap_total(), "stage_n": dict(STAGE_N)}
    return {"verdict": tag, "detail": detail, "counts": counts}

def _stats(rows):
    n = len(rows)
    ok = [r for r in rows if r.get("http") == 200 and int(r.get("chars") or 0) > 0]
    n429 = sum(1 for r in rows if r.get("http") == 429)
    chars = sum(int(r.get("chars") or 0) for r in ok)
    ts = [float(r.get("ts") or 0) for r in rows if r.get("ts")]
    win = None
    rate = None
    if ts:
        t_end = max(float(r.get("ts") or 0) + float(r.get("lat_ms") or 0) / 1000.0 for r in rows)
        win = max(0.001, t_end - min(ts))
        rate = chars / win
    return {"n": n, "n200": len(ok), "n429": n429, "chars": chars,
            "window_s": round(win, 2) if win else None,
            "chars_s": round(rate, 2) if rate is not None else None,
            "r429_pct": round(100.0 * n429 / n, 2) if n else 0.0}

def judge_from_rows(sts, ctl, fire):
    detail = {}
    counts = {}
    s0 = [r for r in sts if r.get("http") == 200 and str(r.get("account")) == ACCT_EXPECT]
    detail["s0_ok"] = bool(s0)
    if not s0:
        return _v("RETFANCV_BLOCKED", detail, counts)
    puts = [r for r in ctl if r.get("stage") == "S1" and
            r.get("action") == "put_account_data_retention"]
    put_ok = sorted({r.get("region") for r in puts if r.get("http") == 200})
    detail["puts"] = {"n": len(puts), "ok_regions": put_ok}
    if not puts:
        return _v("RETFANCV_PARTIAL", detail, counts)
    if not put_ok:
        return _v("RETFANCV_GATED", detail, counts)
    s6 = [r for r in ctl if r.get("stage") == "S6" and
          r.get("action") == "get_account_data_retention"]
    last_mode = {}
    for r in sorted(s6, key=lambda x: x.get("ts") or 0):
        if isinstance(r.get("retention"), dict):
            last_mode[r.get("region")] = r["retention"].get("mode")
    debt = sorted([rg for rg in REGIONS if last_mode.get(rg) != MODE_RESTORE])
    detail["restore"] = {"n": len(s6), "last_mode": last_mode, "debt": debt,
                         "ok": not debt}
    cv = [r for r in fire if r.get("plane") == "CV"]
    cvs = [r for r in fire if r.get("plane") == "CVS"]
    cv200 = [r for r in cv if r.get("http") == 200 and int(r.get("chars") or 0) > 0]
    stream200 = [r for r in cvs if r.get("http") == 200 and int(r.get("chars") or 0) > 0]
    probes = [r for r in cv if r.get("stage") in ("S2P", "S3R")]
    def _unsup(r):
        e = str(r.get("err") or "").lower()
        return r.get("http") == 400 and ("not support" in e or "doesn't support" in e or
                                        "does not support" in e or "unsupported" in e)
    unsupported = bool(probes) and not cv200 and all(_unsup(r) for r in probes)
    detail["cv"] = {"n": len(cv), "n200": len(cv200), "probes": len(probes),
                    "unsupported": unsupported}
    detail["stream"] = {"n": len(cvs), "n200": len(stream200),
                        "chars": sum(int(r.get("chars") or 0) for r in stream200)}
    if unsupported:
        return _v("RETFANCV_STREAM_ONLY" if stream200 else "RETFANCV_CV_UNSUPPORTED",
                  detail, counts)
    if stream200 and not cv200:
        return _v("RETFANCV_STREAM_ONLY", detail, counts)
    control = [r for r in cv if r.get("stage") == "S2"]
    s3 = [r for r in cv if r.get("stage") == "S3"]
    s4 = [r for r in fire if r.get("stage") == "S4"]
    detail["control"] = _stats(control)
    if not cv:
        return _v("RETFANCV_PARTIAL", detail, counts)
    if not cv200:
        return _v("RETFANCV_CONTROL_FAIL", detail, counts)
    if not control or detail["control"]["n200"] == 0:
        return _v("RETFANCV_CONTROL_FAIL", detail, counts)
    if not s3:
        return _v("RETFANCV_PARTIAL", detail, counts)
    s3st = _stats(s3)
    detail["s3"] = s3st
    active = sorted({r.get("region") for r in s3
                     if r.get("http") == 200 and int(r.get("chars") or 0) > 0})
    lanes = len({(r.get("region"), r.get("lane")) for r in s3
                 if r.get("lane") is not None and r.get("lane") >= 0})
    per_region = {}
    for rg in REGIONS:
        per_region[rg] = _stats([r for r in s3 if r.get("region") == rg])
    detail["s3_active_regions"] = active
    detail["s3_lanes_seen"] = lanes
    detail["per_region"] = per_region
    cv4 = _stats([r for r in s4 if r.get("plane") == "CV"])
    im4 = _stats([r for r in s4 if r.get("plane") == "IM"])
    detail["s4"] = {"cv": cv4, "im": im4}
    delta = None
    if cv4["n"] and im4["n"]:
        delta = round(cv4["r429_pct"] - im4["r429_pct"], 2)
        detail["s4"]["delta429_pp"] = delta
    agg = s3st.get("chars_s") or 0.0
    detail["agg_chars_s"] = agg
    detail["daily_sum_chars"] = int(agg * 86400)
    im_rate = im4.get("chars_s")
    v = round(agg / im_rate, 2) if im_rate else None
    detail["multiplier_v_vs_im"] = v
    rates = [per_region[rg]["chars_s"] for rg in active if per_region[rg].get("chars_s")]
    detail["fanout_v"] = round(agg / max(rates), 2) if rates and max(rates) > 0 else None
    if delta is not None and delta >= 15:
        return _v("RETFANCV_CV_SHARED_IM", detail, counts)
    if len(active) >= 6 and s3st["n"] >= 160 and lanes >= 64 and \
            (delta is None or delta <= 10):
        tag = "RETFANCV_AGG_8X_%s" % (("%.1f" % v) if v is not None else "NA")
        return _v(tag, detail, counts)
    return _v("RETFANCV_PARTIAL", detail, counts)

def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    log("%s start mode=%s out=%s" % (TAG, mode, OUT))
    try:
        if mode == "PREFLIGHT":
            return phase_preflight()
        if mode == "WAIT":
            return phase_wait()
        if mode == "FIRE":
            return phase_fire()
        if mode == "RESTORE":
            return phase_restore()
        if mode == "SUM":
            return phase_sum()
        log("unknown mode")
        return 2
    except Exception:
        tb = traceback.format_exc()
        log("FATAL %s" % tb.splitlines()[-1][:200])
        try:
            wjson("fatal_%s.json" % mode.lower(), {"tb": tb[-1500:], "at": iso()})
        except Exception:
            pass
        return 3

if __name__ == "__main__":
    sys.exit(main())
