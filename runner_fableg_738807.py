#!/usr/bin/env python3
"""FABLEG runner — intent 738807 (FABLE-GLOBAL-1, research line #2 fable half).

global.anthropic.claude-fable-5-2 cross-region acceptance matrix (4 regions) +
same-key cross-region bucket barrier. Runs ONLY inside the GitHub Actions runner
(no platform-side AWS, no relay).

Stages (planned AWS calls, hard cap CAP=60, planned max 53):
  S0  STS 1
  S1  census: bedrock ListInferenceProfiles x 4 regions (us-east-1, us-west-2,
      eu-west-1, eu-central-1), <=2 pages each -> fable-5-2 profile forms/ARNs
      (baseline: eu.* fable empty, global. fable listed in all 4 regions)
  S2  acceptance: 1 fire per region (4 total), InvokeModel
      global.anthropic.claude-fable-5-2 (ARN from that region's census when
      listed, else literal modelId), small body max_tokens=32 17*23
  S3  only if >=2 regions 200: same-key cross-region barrier —
      T-A 10 lanes first accepted region (us-east-1 priority) XL framing,
      T-B 10 lanes second accepted region (eu-central-1 priority),
      T-C 10+10 all t=0; trial starts spaced >= TRIAL_SPACING (95 s)
      deltas: T-C half rate429 vs its T-A/T-B baseline (<=10pp independent,
      any >15pp shared) == EUFAN opus protocol (口径双模型补齐)
  S4  optional (only if S3+S4 budget <=40 allows it AND a region lists both
      global. and regional (us./eu.) fable profile): same-region 10 global vs
      10 regional same-instant. With S3=40 fires it is skipped by budget.

Pre-verdict:
  FABLEG_INDEPENDENT   >=2 regions 200 and max(delta) <=10pp
  FABLEG_SHARED        >=2 regions 200 and any delta >15pp
  FABLEG_SINGLE_REGION exactly 1 region 200 (barrier not runnable)
  FABLEG_PROFILE_ABSENT no global. fable profile listed and all invokes
                        rejected with invalid model identifier
  FABLEG_GATED          all S2 reject Operation not allowed / AccessDenied
  FABLEG_PARTIAL        middle state / barrier incomplete
  BLOCKED               traceback / zero fires / STS not 200
"""
import hashlib
import json
import os
import threading
import time

import boto3
from botocore.config import Config

TAG = os.environ.get("TAG", "FABLEG")
INTENT = int(os.environ.get("INTENT", "738807"))
CAP = int(os.environ.get("CAP", "60"))
DEADLINE_OFF = float(os.environ.get("DEADLINE_OFF", "1200"))
MARGIN = float(os.environ.get("MARGIN", "60"))
TRIAL_SPACING = float(os.environ.get("TRIAL_SPACING", "95"))
TRIAL_CAP_OFF = float(os.environ.get("TRIAL_CAP_OFF", "480"))
P3_LANES = int(os.environ.get("P3_LANES", "10"))
IM_MAXTOK = int(os.environ.get("IM_MAXTOK", "4096"))
S34_BUDGET = int(os.environ.get("S34_BUDGET", "40"))
HERE = os.path.dirname(os.path.abspath(__file__))

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
CTL_MAX_PAGES = 2
CTL_MAX_RESULTS = 100

MODEL_FABLE_GLOBAL = "global.anthropic.claude-fable-5-2"
MODEL_FABLE_US = "us.anthropic.claude-fable-5-2"
MODEL_FABLE_EU = "eu.anthropic.claude-fable-5-2"

S2_TEXT = "What is 17*23? Reply with just the number."
S2_MAXTOK = 32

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
    raw = os.environ.get("FABLEG_KEYS", "")
    if not raw:
        p = os.path.join(HERE, "fableg_keys.json")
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
        fab = [p["id"] for p in allp if "fable-5-2" in (p.get("id") or "").lower()]
        _marker("census_region", region=region, n=len(allp), n_fable=len(fab))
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
    elif kind == "im_small":
        mt, content = S2_MAXTOK, S2_TEXT
    else:
        mt, content = 64, S2_TEXT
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
                    "head": txt[:80],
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
        axes = sorted({r.get("axis") for r in recs if r.get("axis")})
        for ax in axes:
            d[ax] = core([r for r in recs if r.get("axis") == ax])
    return d


def model_for_region(census, region, s2=None):
    p = pick(census.get(region), prefix="global.", needle="fable-5-2")
    if p:
        return p.get("arn") or p.get("id")
    for f in (s2 or {}).get("forms") or []:
        if f.get("region") == region and f.get("http") == 200 and f.get("model_id"):
            return f["model_id"]
    return MODEL_FABLE_GLOBAL


def phase_s2(c, census):
    forms = []
    for region in REGIONS:
        p = pick(census.get(region), prefix="global.", needle="fable-5-2")
        if p:
            mid = p.get("arn") or p.get("id")
            forms.append({"form": "global.", "region": region, "model_id": mid,
                          "profile_id": p.get("id"), "ctl_arn": p.get("arn"),
                          "ctl_status": p.get("status")})
        else:
            forms.append({"form": "global.", "region": region,
                          "model_id": MODEL_FABLE_GLOBAL,
                          "fallback": "literal_not_listed"})
    out = []
    for f in forms:
        rec = fire_im(c, f["region"], f["model_id"], "im_small", "S2",
                      form="global.@%s" % f["region"], bucket="fires_s2.jsonl")
        f.update({"sent": True, "http": rec.get("http"), "chars": rec.get("chars"),
                  "err": rec.get("err"), "err_code": rec.get("err_code"),
                  "err_msg": rec.get("err_msg"),
                  "reqid": rec.get("reqid"), "lat": rec.get("lat"),
                  "t_start": rec.get("t_start")})
        out.append(f)
    res = {"forms": out,
           "accepted_regions": [x["region"] for x in out if x.get("http") == 200],
           "accepted_any": any(x.get("http") == 200 for x in out)}
    json.dump(res, open(os.path.join(outdir(), "s2_result.json"), "w"), indent=1)
    return res


def phase_s3(c, census, s2):
    s3 = {"trials": {}, "skipped": None, "regions": {}}
    acc = s2.get("accepted_regions") or []
    if len(acc) < 2:
        s3["skipped"] = "lt2_regions_200"
        _marker("s3_skip", why="lt2_regions_200", accepted=acc)
        json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
        return s3
    if "us-east-1" in acc:
        pref_a = "us-east-1"
    else:
        pref_a = acc[0]
    pref_b = None
    for r in ("eu-central-1", "eu-west-1", "us-west-2", "us-east-1"):
        if r in acc and r != pref_a:
            pref_b = r
            break
    if pref_b is None:
        pref_b = [r for r in acc if r != pref_a][0]
    ax_a = "us" if pref_a == "us-east-1" else "A"
    ax_b = "eu" if pref_b in ("eu-central-1", "eu-west-1") else "B"
    ma = model_for_region(census, pref_a, s2)
    mb = model_for_region(census, pref_b, s2)
    s3["regions"] = {"A": {"region": pref_a, "model": ma, "axis": ax_a},
                     "B": {"region": pref_b, "model": mb, "axis": ax_b}}
    spec_a = [(pref_a, ma, ax_a)] * P3_LANES
    spec_b = [(pref_b, mb, ax_b)] * P3_LANES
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
    if isinstance(tc.get(ax_a), dict) and ta.get("rate429") is not None:
        s3["delta_a_pp"] = round((tc[ax_a]["rate429"] - ta["rate429"]) * 100, 1)
    if isinstance(tc.get(ax_b), dict) and tb.get("rate429") is not None:
        s3["delta_b_pp"] = round((tc[ax_b]["rate429"] - tb["rate429"]) * 100, 1)
    if ax_a == "us":
        s3["delta_us_pp"] = s3.get("delta_a_pp")
    if ax_b == "eu":
        s3["delta_eu_pp"] = s3.get("delta_b_pp")
    json.dump(s3, open(os.path.join(outdir(), "s3_result.json"), "w"), indent=1)
    return s3


def phase_s4(c, census, s2, s3):
    used = sum(int((t or {}).get("n") or 0) for t in (s3.get("trials") or {}).values())
    if used + 2 * P3_LANES > S34_BUDGET:
        _marker("s4_skip", why="s34_budget", used=used, budget=S34_BUDGET)
        return None
    target = None
    for region in ("us-east-1", "us-west-2", "eu-west-1", "eu-central-1"):
        g = pick(census.get(region), prefix="global.", needle="fable-5-2")
        r = pick(census.get(region), prefix="us.", needle="fable-5-2") or \
            pick(census.get(region), prefix="eu.", needle="fable-5-2")
        if g and r:
            target = {"region": region,
                      "global_model": g.get("arn") or g.get("id"),
                      "regional_model": r.get("arn") or r.get("id"),
                      "regional_id": r.get("id")}
            break
    if not target:
        _marker("s4_skip", why="no_regional_profile")
        return None
    if time.time() > trial_cap_epoch():
        _marker("s4_skip", why="TRIAL_CAP")
        return None
    region = target["region"]
    spec = [(region, target["global_model"], "global")] * P3_LANES + \
           [(region, target["regional_model"], "regional")] * P3_LANES
    recs = run_trial(c, spec, "T-G")
    st = trial_stats(recs, by_axis=True)
    res = {"target": target, "trial": st}
    json.dump(res, open(os.path.join(outdir(), "s4_result.json"), "w"), indent=1)
    _marker("s4_done", region=region, n=st.get("n"), h200=st.get("http200"),
            h429=st.get("http429"))
    return res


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
            "s34_budget": S34_BUDGET,
            "s2_model": MODEL_FABLE_GLOBAL,
            "planned_max_calls": 1 + 2 * len(REGIONS) + len(REGIONS) + 4 * P3_LANES}
    json.dump(plan, open(os.path.join(outdir(), "plan.json"), "w"), indent=1)
    json.dump([{"acct": c.get("acct"), "acct_sha12": c.get("ak_sha12")} for c in cs],
              open(os.path.join(outdir(), "roster.json"), "w"), indent=1)
    _marker("preflight", n=len(cs))
    log("PREFLIGHT ok n=%d t0=%s cap=%d model=%s" % (len(cs), iso(t0_epoch()), CAP,
                                                    MODEL_FABLE_GLOBAL))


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
    s3 = phase_s3(c, census, s2)
    phase_s4(c, census, s2, s3)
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
    s4rows = _read_jsonl("fires_s4.jsonl")
    s2 = _load("s2_result.json")
    s3 = _load("s3_result.json")
    s4 = _load("s4_result.json")
    census = _load("census.json")
    allf = sts + ctl + s2rows + s3rows + s4rows
    calls = len([r for r in allf if not str(r.get("err") or "").endswith("SKIP")])
    by = {}
    for r in allf:
        k = str(r.get("http"))
        by[k] = by.get(k, 0) + 1
    forms = s2.get("forms") or []
    tested = [f for f in forms if f.get("sent")]
    acc = s2.get("accepted_regions") or []
    errs = " ".join((str(f.get("err") or "") + " " + str(f.get("err_msg") or ""))
                    for f in tested).lower()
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
        verdict = "FABLEG_PARTIAL"
        notes.append("no S2 records")
    elif not acc:
        if ("operation not allowed" in errs or "accessdenied" in errs
                or "not authorized" in errs or "maintenance" in errs):
            verdict = "FABLEG_GATED"
            notes.append("all regions rejected by account gate (verbatim)")
        elif "invalid model identifier" in errs or "model identifier is invalid" in errs:
            verdict = "FABLEG_PROFILE_ABSENT"
            notes.append("no global. fable profile and literal modelId rejected")
        else:
            verdict = "FABLEG_PARTIAL"
            notes.append("all S2 rejected, mixed/unclassified errors")
    elif len(acc) == 1:
        verdict = "FABLEG_SINGLE_REGION"
        notes.append("only %s accepted; cross-region barrier not runnable" % acc[0])
    else:
        tc = (s3.get("trials") or {}).get("T-C") or {}
        da = s3.get("delta_a_pp")
        db = s3.get("delta_b_pp")
        if tc.get("skipped") or da is None or db is None:
            verdict = "FABLEG_PARTIAL"
            notes.append("barrier incomplete (accepted=%s)" % acc)
        elif max(da, db) > 15.0:
            verdict = "FABLEG_SHARED"
            notes.append("delta_a=%.1fpp delta_b=%.1fpp" % (da, db))
        elif max(da, db) <= 10.0:
            verdict = "FABLEG_INDEPENDENT"
            notes.append("delta_a=%.1fpp delta_b=%.1fpp" % (da, db))
        else:
            verdict = "FABLEG_PARTIAL"
            notes.append("delta in (10,15]pp grey zone (a=%.1f b=%.1f)" % (da, db))
    final = {"tag": TAG, "intent": INTENT, "ts": iso(),
             "t0": iso(t0_epoch()) if t0_epoch() else None,
             "counts": {"calls": calls, "by_http": by, "cap": CAP},
             "sts": sts, "s2_forms": forms,
             "census_n": {k: len(v) for k, v in census.items()},
             "s2_accepted_regions": acc,
             "s3": s3, "s4": s4, "pre_verdict": verdict, "notes": notes}
    json.dump(final, open(os.path.join(outdir(), "FINAL.json"), "w"), indent=1)
    log("FABLEG PREVERDICT=%s calls=%d by_http=%s acc=%s" % (verdict, calls, by, acc))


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
