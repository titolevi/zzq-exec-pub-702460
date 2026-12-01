#!/usr/bin/env python3
"""EUFAN runner — intent 737781 (IM-PROFILE-EUFAN-1).

IM profile eu./global. acceptance + us+eu same-instant bucket barrier.
Runs ONLY inside the GitHub Actions runner (no platform-side AWS, no relay).

Stages (planned AWS calls, hard cap CAP=60):
  S0  STS 1
  S1  census: bedrock ListInferenceProfiles x 4 regions (us-east-1, us-west-2,
      eu-west-1, eu-central-1), <=2 pages each -> all system-defined profile ids
  S2  acceptance: <=1 fire per listed non-us opus form
      (eu.@eu-west-1, eu.@eu-central-1, global.@us-east-1 if listed);
      body = T-A 200 original (XL framing len=24148 sha12=3f464b405e7f, max_tokens=4096)
  S3  barrier (only if >=1 non-us 200): T-A us. 10 lanes via us-east-1,
      T-B eu. 10 lanes via accepted eu region, T-C 10 us + 10 eu all t=0;
      trial starts spaced >= TRIAL_SPACING (95 s)
  S4  eu.anthropic.claude-fable-5-2 1 fire if eu opus 200

Pre-verdict:
  IM_EUFAN_INDEPENDENT  eu 200 and barrier rise <=10pp on both axes
  IM_EUFAN_SHARED       eu 200 and any rise >15pp
  IM_EUFAN_UNSUPPORTED  no non-us form 200 (verbatim 4xx)
  IM_EUFAN_PARTIAL      middle state
  BLOCKED               traceback / zero fires
"""
import hashlib
import json
import os
import threading
import time

import boto3
from botocore.config import Config

TAG = os.environ.get("TAG", "EUFAN")
INTENT = int(os.environ.get("INTENT", "737781"))
CAP = int(os.environ.get("CAP", "60"))
DEADLINE_OFF = float(os.environ.get("DEADLINE_OFF", "1200"))
MARGIN = float(os.environ.get("MARGIN", "60"))
TRIAL_SPACING = float(os.environ.get("TRIAL_SPACING", "95"))
TRIAL_CAP_OFF = float(os.environ.get("TRIAL_CAP_OFF", "480"))
P3_LANES = int(os.environ.get("P3_LANES", "10"))
IM_MAXTOK = int(os.environ.get("IM_MAXTOK", "4096"))
HERE = os.path.dirname(os.path.abspath(__file__))

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
CTL_MAX_PAGES = 2
CTL_MAX_RESULTS = 100

MODEL_US_PROFILE = "us.anthropic.claude-opus-5-5"
MODEL_EU_PROFILE = "eu.anthropic.claude-opus-5-5"
MODEL_GLOBAL_PROFILE = "global.anthropic.claude-opus-5-5"
MODEL_FABLE_EU = "eu.anthropic.claude-fable-5-2"

PROBE_IM_TEXT = "Reply with exactly: EUFAN-IM"
FABLE_TEXT = "Reply with exactly: EUFAN-FABLE"

# ---- XL framing (fact#727078) len=24148 sha12=3f464b405e7f (verbatim from ACTBK-3) --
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
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t or time.time()))


def log(msg):
    print("[%s] %s" % (iso(), msg))


def outdir():
    d = os.environ.get("OUT_DIR") or os.path.join(HERE, "out")
    os.makedirs(d, exist_ok=True)
    return d


def cands():
    raw = os.environ.get("EUFAN_KEYS", "")
    if not raw:
        p = os.path.join(HERE, "eufan_keys.json")
        if os.path.exists(p):
            raw = open(p).read()
    d = json.loads(raw) if raw else {}
    return d.get("cands") or []


def t0_epoch():
    for k in ("SYNC_T0", "T0_EPOCH"):
        v = os.environ.get(k)
        if v:
            return float(v)
    raise SystemExit("missing SYNC_T0")


def deadline_epoch():
    return t0_epoch() + DEADLINE_OFF


def trial_cap_epoch():
    return t0_epoch() + TRIAL_CAP_OFF


def wait_until(target):
    while True:
        d = target - time.time()
        if d <= 0:
            return
        time.sleep(min(d, 30))


_CLI = {}
_CLK = threading.Lock()


def _client(c, service, region):
    key = (service, region, c.get("acct"))
    with _CLK:
        cl = _CLI.get(key)
        if cl is None:
            s = boto3.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                              region_name=region)
            cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                         connect_timeout=8, read_timeout=150,
                         max_pool_connections=64)
            cl = s.client(service, config=cfg)
            _CLI[key] = cl
        return cl


_fire_n = 0
_fire_lock = threading.Lock()
_wlock = threading.Lock()


def _reserve():
    global _fire_n
    with _fire_lock:
        _fire_n += 1
        return _fire_n


def _write(name, rec):
    p = os.path.join(outdir(), name)
    with _wlock:
        with open(p, "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _marker(ev, **kw):
    rec = {"ev": ev, "ts": iso()}
    rec.update(kw)
    _write("markers.json", rec)


def _err_of(e):
    d = {"err_type": type(e).__name__, "err": str(e)[:600]}
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        err = resp.get("Error") or {}
        d["err_code"] = err.get("Code")
        d["err_msg"] = str(err.get("Message"))[:600]
        md = resp.get("ResponseMetadata") or {}
        d["http"] = md.get("HTTPStatusCode")
        d["reqid"] = md.get("RequestId")
    return d


def sts_check(c):
    rec = {"tag": TAG, "intent": INTENT, "stage": "S0", "acct": c.get("acct"),
           "acct_sha12": c.get("ak_sha12"), "ts": iso()}
    if time.time() > deadline_epoch():
        rec.update({"http": None, "err": "DEADLINE_SKIP"})
        _write("fires_sts.jsonl", rec)
        return rec
    if _reserve() > CAP:
        rec.update({"http": None, "err": "CAP_SKIP"})
        _write("fires_sts.jsonl", rec)
        return rec
    t = time.time()
    try:
        r = _client(c, "sts", "us-east-1").get_caller_identity()
        rec.update({"http": 200, "account": r.get("Account"),
                    "arn_sha12": sha12(r.get("Arn", "")), "uid_sha12": sha12(r.get("UserId", ""))})
    except Exception as e:
        rec.update(_err_of(e))
    rec["lat"] = round(time.time() - t, 2)
    _write("fires_sts.jsonl", rec)
    return rec


def ctl_census(c):
    census = {}
    for region in REGIONS:
        allp = []
        token = None
        for page in range(CTL_MAX_PAGES):
            rec = {"tag": TAG, "intent": INTENT, "stage": "S1", "region": region,
                   "page": page + 1, "acct": c.get("acct"),
                   "acct_sha12": c.get("ak_sha12"), "ts": iso()}
            if time.time() > deadline_epoch():
                rec.update({"http": None, "err": "DEADLINE_SKIP"})
                _write("fires_ctl.jsonl", rec)
                break
            if _reserve() > CAP:
                rec.update({"http": None, "err": "CAP_SKIP"})
                _write("fires_ctl.jsonl", rec)
                break
            t = time.time()
            try:
                kw = {"maxResults": CTL_MAX_RESULTS}
                if token:
                    kw["nextToken"] = token
                r = _client(c, "bedrock", region).list_inference_profiles(**kw)
                profs = []
                for p in (r.get("inferenceProfileSummaries") or []):
                    models = [m.get("modelArn") or "" for m in (p.get("models") or [])]
                    profs.append({"id": p.get("inferenceProfileId"),
                                  "arn": p.get("inferenceProfileArn"),
                                  "name": p.get("inferenceProfileName"),
                                  "type": p.get("type"),
                                  "status": p.get("status"),
                                  "models": models[:2]})
                rec.update({"http": 200, "n": len(profs), "next": bool(r.get("nextToken"))})
                token = r.get("nextToken")
                allp.extend(profs)
            except Exception as e:
                rec.update(_err_of(e))
                token = None
            rec["lat"] = round(time.time() - t, 2)
            _write("fires_ctl.jsonl", rec)
            if rec.get("http") != 200 or not token:
                break
        census[region] = allp
        _marker("census_region", region=region, n=len(allp))
    json.dump(census, open(os.path.join(outdir(), "census.json"), "w"), indent=1)
    return census


def pick(profs, prefix=None, needle=None):
    for p in profs or []:
        pid = p.get("id") or ""
        if prefix and not pid.startswith(prefix):
            continue
        hay = (pid + " " + (p.get("name") or "")).lower()
        if needle and needle not in hay:
            continue
        return p
    return None


def fire_im(c, region, model_id, kind, stage, lane=0, trial=None, axis=None, form=None,
            bucket=None):
    rec = {"tag": TAG, "intent": INTENT, "stage": stage, "trial": trial, "lane": lane,
           "axis": axis, "form": form, "region": region, "model": model_id, "kind": kind,
           "acct": c.get("acct"), "acct_sha12": c.get("ak_sha12"), "ts": iso(),
           "t_start": round(time.time(), 3)}
    if time.time() > deadline_epoch():
        rec.update({"http": None, "err": "DEADLINE_SKIP"})
        _write(bucket or "fires_im.jsonl", rec)
        return rec
    if _reserve() > CAP:
        rec.update({"http": None, "err": "CAP_SKIP"})
        _write(bucket or "fires_im.jsonl", rec)
        return rec
    if kind == "im_big":
        mt, content = IM_MAXTOK, PROMPT
    elif kind == "fable":
        mt, content = 64, FABLE_TEXT
    else:
        mt, content = 16, PROBE_IM_TEXT
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                       "max_tokens": mt,
                       "messages": [{"role": "user", "content": content}]})
    t = time.time()
    try:
        r = _client(c, "bedrock-runtime", region).invoke_model(
            modelId=model_id, body=body,
            accept="application/json", contentType="application/json")
        raw = r["body"].read().decode("utf-8", "replace")
        j = json.loads(raw)
        txt = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
        u = j.get("usage") or {}
        rec.update({"http": 200, "chars": len(txt), "in_tok": u.get("input_tokens"),
                    "out_tok": u.get("output_tokens"), "stop": j.get("stop_reason"),
                    "reqid": (r.get("ResponseMetadata") or {}).get("RequestId")})
    except Exception as e:
        rec.update(_err_of(e))
        if not rec.get("err"):
            rec["err"] = str(e)[:600]
    rec["lat"] = round(time.time() - t, 2)
    _write(bucket or "fires_im.jsonl", rec)
    return rec


def run_trial(c, spec, name):
    n = len(spec)
    bar = threading.Barrier(n)
    out = []
    lock = threading.Lock()

    def w(i):
        region, mid, ax = spec[i]
        try:
            bar.wait(timeout=120)
        except Exception:
            pass
        rec = fire_im(c, region, mid, "im_big", "S3", lane=i, trial=name, axis=ax,
                      bucket="fires_s3.jsonl")
        with lock:
            out.append(rec)

    ths = [threading.Thread(target=w, args=(i,), daemon=True) for i in range(n)]
    for t in ths:
        t.start()
    end = time.time() + 240
    for t in ths:
        t.join(timeout=max(1.0, end - time.time()))
    with lock:
        return list(out)


def trial_stats(recs, by_axis=False):
    def core(rs):
        n = len(rs)
        h200 = sum(1 for r in rs if r.get("http") == 200)
        h429 = sum(1 for r in rs if r.get("http") == 429)
        chars = sum(int(r.get("chars") or 0) for r in rs)
        starts = [float(r.get("t_start") or 0) for r in rs] or [0.0]
        ends = [float(r.get("t_start") or 0) + float(r.get("lat") or 0) for r in rs] or [0.0]
        wall = max(ends) - min(starts)
        return {"n": n, "http200": h200, "http429": h429,
                "rate429": round(h429 / n, 4) if n else None,
                "chars": chars, "wall_s": round(wall, 2),
                "chars_s": round(chars / wall, 1) if wall > 0 else None}

    d = core(recs)
    if by_axis:
        for ax in ("us", "eu"):
            d[ax] = core([r for r in recs if r.get("axis") == ax])
    return d


def phase_s2(c, census):
    forms = []
    for region in ("eu-west-1", "eu-central-1"):
        p = pick(census.get(region), prefix="eu.", needle="opus-5-5")
        if p:
            forms.append({"form": "eu.", "region": region, "model_id": p.get("id"),
                          "ctl_arn": p.get("arn"), "ctl_status": p.get("status")})
        else:
            forms.append({"form": "eu.", "region": region, "model_id": None,
                          "skipped": "not_listed"})
    p = pick(census.get("us-east-1"), prefix="global.", needle="opus-5-5")
    if p:
        forms.append({"form": "global.", "region": "us-east-1", "model_id": p.get("id"),
                      "ctl_arn": p.get("arn"), "ctl_status": p.get("status")})
    else:
        forms.append({"form": "global.", "region": "us-east-1", "model_id": None,
                      "skipped": "not_listed"})
    out = []
    for f in forms:
        f = dict(f)
        if not f.get("model_id"):
            _marker("s2_skip", form=f.get("form"), region=f.get("region"),
                    why=f.get("skipped"))
            out.append(f)
            continue
        rec = fire_im(c, f["region"], f["model_id"], "im_big", "S2",
                      form="%s@%s" % (f["form"], f["region"]), bucket="fires_s2.jsonl")
        f.update({"sent": True, "http": rec.get("http"), "chars": rec.get("chars"),
                  "err": rec.get("err"), "err_code": rec.get("err_code"),
                  "reqid": rec.get("reqid"), "lat": rec.get("lat"),
                  "t_start": rec.get("t_start")})
        out.append(f)
    res = {"forms": out,
           "accepted_any": any(x.get("http") == 200 for x in out),
           "accepted_eu": [x for x in out if x.get("http") == 200 and x.get("form") == "eu."]}
    json.dump(res, open(os.path.join(outdir(), "s2_result.json"), "w"), indent=1)
    return res


def phase_s3(c, census, s2):
    s3 = {"trials": {}, "skipped": None}
    accepted = [x for x in s2["forms"] if x.get("http") == 200]
    if not accepted:
        s3["skipped"] = "no_nonus_200"
        _marker("s3_skip", why="no_nonus_200")
        json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
        return s3
    acc_eu = [x for x in accepted if x.get("form") == "eu."]
    if not acc_eu:
        s3["skipped"] = "only_global_200_no_eu_axis"
        _marker("s3_skip", why="only_global_200_no_eu_axis")
        json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
        return s3
    us_p = pick(census.get("us-east-1"), prefix="us.", needle="opus-5-5")
    us_model = (us_p or {}).get("id") or MODEL_US_PROFILE
    eu_acc = None
    for x in acc_eu:
        if x.get("region") == "eu-west-1":
            eu_acc = x
            break
    if eu_acc is None:
        eu_acc = acc_eu[0]
    eu_model = eu_acc.get("model_id")
    eu_region = eu_acc.get("region")
    s3.update({"us_model": us_model, "eu_model": eu_model, "eu_region": eu_region})
    spec_a = [("us-east-1", us_model, "us")] * P3_LANES
    spec_b = [(eu_region, eu_model, "eu")] * P3_LANES
    spec_c = spec_a + spec_b
    prev_start = None
    for name, spec in (("T-A", spec_a), ("T-B", spec_b), ("T-C", spec_c)):
        if time.time() > trial_cap_epoch():
            s3["trials"][name] = {"skipped": "TRIAL_CAP", "n": 0}
            _marker("trial_skip", trial=name, why="TRIAL_CAP")
            break
        if prev_start is not None:
            d = prev_start + TRIAL_SPACING - time.time()
            if d > 0:
                time.sleep(d)
        recs = run_trial(c, spec, name)
        st = trial_stats(recs, by_axis=(name == "T-C"))
        s3["trials"][name] = st
        prev_start = min(float(r.get("t_start") or time.time()) for r in recs) if recs else time.time()
        _marker("trial_done", trial=name, n=st.get("n"), h200=st.get("http200"),
                h429=st.get("http429"))
        json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
    ta = s3["trials"].get("T-A") or {}
    tb = s3["trials"].get("T-B") or {}
    tc = s3["trials"].get("T-C") or {}
    if isinstance(tc.get("us"), dict) and ta.get("rate429") is not None:
        s3["delta_us_pp"] = round((tc["us"]["rate429"] - ta["rate429"]) * 100, 1)
    if isinstance(tc.get("eu"), dict) and tb.get("rate429") is not None:
        s3["delta_eu_pp"] = round((tc["eu"]["rate429"] - tb["rate429"]) * 100, 1)
    json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
    return s3


def phase_s4(c, census, s2):
    acc_eu = [x for x in s2["forms"] if x.get("http") == 200 and x.get("form") == "eu."]
    if not acc_eu:
        _marker("s4_skip", why="no_eu_200")
        return None
    eu_acc = None
    for x in acc_eu:
        if x.get("region") == "eu-west-1":
            eu_acc = x
            break
    if eu_acc is None:
        eu_acc = acc_eu[0]
    region = eu_acc.get("region")
    p = pick(census.get(region), prefix="eu.", needle="fable") or \
        pick(census.get("eu-west-1"), prefix="eu.", needle="fable")
    model = (p or {}).get("id") or MODEL_FABLE_EU
    if time.time() > trial_cap_epoch():
        _marker("s4_skip", why="TRIAL_CAP")
        return None
    return fire_im(c, region, model, "fable", "S4", form="eu.fable",
                   bucket="fires_s2.jsonl")


def phase_preflight():
    cs = cands()
    assert 1 <= len(cs) <= 4, "roster size %d" % len(cs)
    for c in cs:
        ak, sk = c["ak"], c["sk"]
        assert ak.startswith("AKIA") and len(ak) == 20, "bad ak"
        assert len(sk) == 40, "bad sk len"
        assert c.get("ak_sha12"), "missing ak_sha12"
    plan = {"tag": TAG, "intent": INTENT, "ts": iso(), "t0": iso(t0_epoch()),
            "t0_epoch": t0_epoch(), "deadline": iso(deadline_epoch()),
            "regions": REGIONS, "framing_len": len(PROMPT),
            "framing_sha12": sha12(PROMPT), "n_accounts": len(cs), "cap": CAP,
            "trial_spacing": TRIAL_SPACING, "lanes": P3_LANES,
            "planned_max_calls": 1 + 2 * len(REGIONS) + 3 + 4 * P3_LANES + 1}
    json.dump(plan, open(os.path.join(outdir(), "plan.json"), "w"), indent=1)
    json.dump([{"acct": c.get("acct"), "acct_sha12": c.get("ak_sha12")} for c in cs],
              open(os.path.join(outdir(), "roster.json"), "w"), indent=1)
    _marker("preflight", n=len(cs))
    log("PREFLIGHT ok n=%d t0=%s cap=%d" % (len(cs), iso(t0_epoch()), CAP))


def phase_wait():
    target = t0_epoch() - MARGIN
    d = target - time.time()
    if d <= 0:
        log("WAIT skip (already within margin)")
        return
    time.sleep(min(d, 540))
    log("WAIT done")


def phase_fire():
    cs = cands()
    c = cs[0]
    wait_until(t0_epoch())
    _marker("fire_start", acct=c.get("acct"), acct_sha12=c.get("ak_sha12"))
    sts_check(c)
    census = ctl_census(c)
    s2 = phase_s2(c, census)
    phase_s3(c, census, s2)
    phase_s4(c, census, s2)
    _marker("fire_end")


def _read_jsonl(name):
    p = os.path.join(outdir(), name)
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def _load(name):
    p = os.path.join(outdir(), name)
    if not os.path.exists(p):
        return {}
    try:
        return json.load(open(p))
    except Exception:
        return {}


def phase_sum():
    sts = _read_jsonl("fires_sts.jsonl")
    ctl = _read_jsonl("fires_ctl.jsonl")
    s2rows = _read_jsonl("fires_s2.jsonl")
    s3rows = _read_jsonl("fires_s3.jsonl")
    s2 = _load("s2_result.json")
    s3 = _load("s3_result.json")
    census = _load("census.json")
    allf = sts + ctl + s2rows + s3rows
    calls = len([r for r in allf if not str(r.get("err") or "").endswith("SKIP")])
    by = {}
    for r in allf:
        k = str(r.get("http"))
        by[k] = by.get(k, 0) + 1
    forms = s2.get("forms") or []
    nonus = [f for f in forms if f.get("form") in ("eu.", "global.")]
    tested = [f for f in nonus if f.get("sent")]
    nonus200 = [f for f in nonus if f.get("http") == 200]
    eu200 = [f for f in nonus if f.get("form") == "eu." and f.get("http") == 200]
    verdict = None
    notes = []
    sts200 = any(r.get("http") == 200 for r in sts)
    if not allf:
        verdict = "BLOCKED"
        notes.append("zero fire records")
    elif not sts200:
        verdict = "BLOCKED"
        notes.append("STS not 200")
    elif not tested:
        verdict = "IM_EUFAN_UNSUPPORTED"
        notes.append("no non-us opus profile listed in any region")
    elif not nonus200:
        verdict = "IM_EUFAN_UNSUPPORTED"
        notes.append("all non-us forms rejected (verbatim 4xx)")
    elif not eu200:
        verdict = "IM_EUFAN_PARTIAL"
        notes.append("global. accepted but no eu. acceptance")
    else:
        tc = (s3.get("trials") or {}).get("T-C") or {}
        du = s3.get("delta_us_pp")
        de = s3.get("delta_eu_pp")
        if tc.get("skipped") or du is None or de is None:
            verdict = "IM_EUFAN_PARTIAL"
            notes.append("barrier incomplete")
        elif max(du, de) > 15.0:
            verdict = "IM_EUFAN_SHARED"
        elif max(du, de) <= 10.0:
            verdict = "IM_EUFAN_INDEPENDENT"
        else:
            verdict = "IM_EUFAN_PARTIAL"
            notes.append("delta in (10,15]pp grey zone")
    final = {"tag": TAG, "intent": INTENT, "ts": iso(),
             "t0": iso(t0_epoch()) if t0_epoch() else None,
             "counts": {"calls": calls, "by_http": by, "cap": CAP},
             "sts": sts, "s2_forms": forms,
             "census_n": {k: len(v) for k, v in census.items()},
             "s3": s3, "pre_verdict": verdict, "notes": notes}
    json.dump(final, open(os.path.join(outdir(), "FINAL.json"), "w"), indent=1)
    log("EUFAN PREVERDICT=%s calls=%d by_http=%s" % (verdict, calls, by))


def main():
    mode = (os.sys.argv[1] if len(os.sys.argv) > 1 else "SUM").upper()
    if mode == "PREFLIGHT":
        phase_preflight()
    elif mode == "WAIT":
        phase_wait()
    elif mode == "FIRE":
        phase_fire()
    elif mode == "SUM":
        phase_sum()
    else:
        raise SystemExit("bad mode: %s" % mode)


if __name__ == "__main__":
    main()
