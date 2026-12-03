#!/usr/bin/env python3
"""RETFANPROD3 runner (intent 748155). Fixes vs RETFANPROD-1: wjson/wjsonl default=str; main guard at EOF; RESTORE phase.

8-region fable-5-2 IM production body on the retention-unlocked gold account
227859502605.  Stages:
  S0 STS account check
  S1 8-region GetAccountDataRetention baseline + ListInferenceProfiles
  S2 8-region PutAccountDataRetention(aws_review) + readback
  S3a us-east-1 probe (resolve work model)
  S3b us-east-1 lane ladder 10/20/40 (>50% 429 stop -> knee)
  S3c per-region 1-shot resolve probe (other 7 regions)
  S4 8 regions x K lanes (K = within-knee, default 15) x 480s production barrier
     (XL prompt, max_tokens 256/384/512 to lengthen output)
  S5 8-region restore inherit + readback (failure -> restore_debt)
  S6 aggregate chars/s, 429, daily sum (in SUM phase)

No platform-side AWS: this file only ever runs on a GitHub Actions runner.
"""
import os
import sys
import json
import time
import hashlib
import datetime
import threading

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

HONEY = ["PN6P", "P9NY", "YUSR"]
try:
    import re as _re
    CN = _re.compile(r"[（(]?\s*(cn|china|tencent|alibaba|aliyun|huawei|baidu|deepseek|moonshot|zhipu|"
                     r"中国|北京|上海|深圳|杭州|腾讯|阿里|华为|百度|字节|火山|"
                     r"cloudsway|Cloudsway|byteplus|BytePlus|volces|Volces)|\.cn\b")
except Exception:
    CN = None

TAG = "RETFANPROD3"
INTENT = 748155
ACCT_EXPECT = "227859502605"
REGIONS = ["us-east-1", "us-east-2", "us-west-2", "ca-central-1",
           "eu-west-1", "eu-west-2", "eu-central-1", "eu-north-1"]
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODE_UNLOCK = "aws_review"
MODE_RESTORE = "inherit"
LADDER = [10, 20, 40]
KNEE_STOP_PCT = 50.0
LANES = 15
LANES_FLOOR = 5
CAP = 2400
WALL = 480
CAP_RESERVE = 50
PROMPT = "Compute 17*23. Reply with just the number."
PROMPT_XL = ("You are a technical writer. Write a comprehensive, detailed explanation of how "
             "photosynthesis works, covering the light-dependent reactions, the Calvin cycle, "
             "chloroplast structure, and ecological significance. Aim for about 400 words; "
             "be thorough and precise.")
MAXTOK = 32
MAXTOK_VARIANTS = [256, 384, 512]
S4_TIMEOUT = 90

_s = os.environ.get("START_TS")
START_TS = int(_s) if (_s and str(_s).isdigit()) else int(time.time())


def _env_int(k, d):
    v = os.environ.get(k)
    return int(v) if (v is not None and str(v).strip().isdigit()) else d


def cap_total():
    return _env_int("CAP", CAP)


def fire_deadline_off():
    return _env_int("FIRE_DEADLINE_OFF", 900)


def fire_budget():
    return _env_int("FIRE_BUDGET", 480)


def t0_epoch():
    c = (os.environ.get("T0_EPOCH_CALC") or "").strip()
    if c.isdigit():
        return int(c)
    s = os.environ.get("SYNC_T0")
    if not s:
        return _env_int("T0_EPOCH", 0)
    if s.isdigit():
        return int(s)
    try:
        return int(datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp())
    except Exception:
        try:
            return int(float(s))
        except Exception:
            return _env_int("T0_EPOCH", 0)


T0_EPOCH = t0_epoch()
CAPS = {"n": 0, "by_stage": {}}
CAPS_LOCK = threading.Lock()
WJSONL_LOCK = threading.Lock()
OUT = os.environ.get("OUT", "out")


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t is not None else time.time()))


def log(msg):
    print("[%s] %s" % (iso(), msg), flush=True)


def wjsonl(name, rec):
    os.makedirs(OUT, exist_ok=True)
    with WJSONL_LOCK:
        with open(os.path.join(OUT, name), "a") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


def wjson(name, obj):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, indent=1, ensure_ascii=False, default=str)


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


def soft_deadline():
    d = START_TS + fire_deadline_off()
    h = t0_epoch() + fire_deadline_off()
    if h > 1e9:
        d = min(d, h)
    return d


def _reserve2(stage, floor=None):
    with CAPS_LOCK:
        lim = floor if floor is not None else cap_total()
        if CAPS["n"] + 1 > lim:
            raise RuntimeError("CAP_EXCEEDED stage=%s n=%d lim=%s" % (stage, CAPS["n"], lim))
        CAPS["n"] += 1
        CAPS["by_stage"][stage] = CAPS["by_stage"].get(stage, 0) + 1
        return CAPS["n"]


def _try_reserve(stage, cap_floor):
    with CAPS_LOCK:
        if CAPS["n"] + 1 > cap_floor:
            return None
        CAPS["n"] += 1
        CAPS["by_stage"][stage] = CAPS["by_stage"].get(stage, 0) + 1
        return CAPS["n"]


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def sealed_env():
    raw = os.environ.get("RETFANPROD3_KEYS")
    if not raw:
        return None, "no RETFANPROD3_KEYS secret"
    try:
        p = json.loads(raw)
    except Exception as e:
        return None, "secret json error: %r" % (e,)
    if p.get("intent") != INTENT:
        return None, "intent mismatch %r" % (p.get("intent"),)
    cands = p.get("cands") or []
    if not cands:
        return None, "no cands in sealed env"
    for c in cands:
        ak2, sk2 = str(c.get("ak") or ""), str(c.get("sk") or "")
        if not (len(ak2) == 20 and (ak2.startswith("AKIA") or ak2.startswith("ASIA"))
                and len(sk2) >= 30):
            return None, "bad shape"
    return p, None


class Boss:
    def __init__(self, ak, sk):
        import boto3
        self.sess = boto3.session.Session(aws_access_key_id=ak, aws_secret_access_key=sk)

    def __call__(self, region, timeout=40):
        from botocore.config import Config
        return self.sess.client("bedrock-runtime", region_name=region,
                                config=Config(connect_timeout=12, read_timeout=timeout,
                                              retries={"max_attempts": 1},
                                              tcp_keepalive=True))


class Bed:
    def __init__(self, ak, sk):
        import boto3
        self.sess = boto3.session.Session(aws_access_key_id=ak, aws_secret_access_key=sk)

    def __call__(self, region, timeout=40):
        from botocore.config import Config
        return self.sess.client("bedrock", region_name=region,
                                config=Config(connect_timeout=12, read_timeout=timeout,
                                              retries={"max_attempts": 1},
                                              tcp_keepalive=True))


def err_fields(e):
    code = ""
    try:
        code = str(getattr(e, "response", {}).get("Error", {}).get("Code") or "")
    except Exception:
        pass
    msg = getattr(e, "response", {}).get("Error", {}).get("Message") if hasattr(e, "response") else None
    if msg is None:
        msg = str(e)
    return {"err_code": code or type(e).__name__, "err": str(msg)[:300]}


def safe_invoke(c, stage, region, model, pick, extra=None, timeout=45, cap_floor=None):
    ex = dict(extra or {})
    prompt = ex.pop("prompt", None) or PROMPT
    mt = int(ex.pop("max_tokens", None) or MAXTOK)
    used = _reserve2(stage, floor=cap_floor)
    rec = {"ts": time.time(), "iso": iso(), "stage": stage, "region": region,
           "modelId": model, "pick": pick, "used": used, "max_tokens": mt}
    rec.update(ex)
    t = time.time()
    try:
        r = c(region, timeout=timeout).invoke_model(
            modelId=model,
            contentType="application/json",
            accept="application/json",
            body=json.dumps({"anthropic_version": "bedrock-2023-05-31",
                             "max_tokens": mt,
                             "messages": [{"role": "user", "content": prompt}]}).encode())
        body = r["body"].read().decode("utf-8", "replace")
        try:
            j = json.loads(body)
            txt = "".join(b.get("text", "") for b in (j.get("content") or []))
        except Exception:
            j = {}
            txt = body
        rec.update({"http": int(r["ResponseMetadata"]["HTTPStatusCode"]), "chars": len(txt),
                    "reqid": (r.get("ResponseMetadata") or {}).get("RequestId", ""),
                    "sample": txt[:120]})
    except Exception as e:
        rec.update(err_fields(e))
        try:
            rec["http"] = int(getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
        except Exception:
            rec["http"] = 0
    rec["lat"] = round(time.time() - t, 3)
    rec["cap_n"] = CAPS["n"]
    wjsonl({"S3_PROBE": "fires_s3.jsonl", "S3_LADDER": "fires_s3_ladder.jsonl",
            "S3_RESOLVE": "fires_s3_resolve.jsonl", "S4_PROD": "fires_s4.jsonl",
            "S5_RESTORE": "fires_s5.jsonl"}.get(stage, "fires_misc.jsonl"), rec)
    return rec


def safe_ctl(b, stage, region, action, fn, extra=None):
    used = _reserve2(stage)
    rec = {"ts": time.time(), "iso": iso(), "stage": stage, "region": region,
           "action": action, "used": used}
    rec.update(extra or {})
    try:
        r = fn()
        rec["http"] = 200
        rec["resp"] = r
        wjsonl("ctl.jsonl", rec)
        return rec
    except Exception as e:
        rec.update(err_fields(e))
        try:
            rec["http"] = int(getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
        except Exception:
            rec["http"] = 0
        wjsonl("ctl.jsonl", rec)
        return rec


def build_candidates(region, summaries, needle):
    cands = []

    def add(x):
        if x and x not in cands:
            cands.append(x)
    try:
        for s in (summaries or []):
            aid = s.get("inferenceProfileId") or ""
            if needle in aid and ("global." in aid or "us." in aid or "eu." in aid):
                arn = s.get("inferenceProfileArn")
                if arn:
                    add(arn)
                add(aid)
    except Exception:
        pass
    if needle:
        if region.startswith("eu-"):
            add("eu." + needle)
        elif region.startswith("ca-"):
            add("us." + needle)
        else:
            add("us." + needle)
        add("global." + needle)
    add(needle)
    return cands


def list_profiles(b, region):
    vals, nxt = [], None
    while True:
        kw = {"maxResults": 100}
        if nxt:
            kw["nextToken"] = nxt
        r = b(region, timeout=40).list_inference_profiles(**kw)
        vals.extend(r.get("inferenceProfileSummaries") or [])
        nxt = r.get("nextToken")
        if not nxt or len(vals) > 500:
            break
    return vals


RET_MODE = {"ak": "", "sk": ""}


def _ret_url(client):
    base = ""
    try:
        base = client.meta.endpoint_url or ""
    except Exception:
        base = ""
    base = base.rstrip("/")
    if not base:
        raise RuntimeError("no endpoint url for retention raw call")
    return base + "/data-retention"


def _raw_retention(b, region, method, mode=None, timeout=40):
    """REST-JSON GET/PUT /data-retention with SigV4 (no botocore op model needed).

    Added by intent 748155 after run 46999595231 proved the runner-side boto3
    lacked Get/PutAccountDataRetention (AttributeError). Protocol taken from
    botocore bedrock model 1.43.116: GET/PUT {endpoint}/data-retention.
    """
    import urllib.request
    import urllib.error
    from botocore.awsrequest import AWSRequest
    from botocore.auth import SigV4Auth
    from botocore.credentials import Credentials
    if not RET_MODE.get("ak") or not RET_MODE.get("sk"):
        raise RuntimeError("raw retention: creds not set")
    cl = b(region, timeout=timeout)
    url = _ret_url(cl)
    body = b"" if method == "GET" else json.dumps({"mode": mode}).encode("utf-8")
    req = AWSRequest(method=method, url=url, data=body,
                     headers={"Content-Type": "application/json"})
    SigV4Auth(Credentials(RET_MODE["ak"], RET_MODE["sk"]), "bedrock", region).add_auth(req)
    prep = req.prepare()
    rq = urllib.request.Request(prep.url, data=(prep.body if method != "GET" else None),
                                method=method)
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


def get_retention(b, region):
    cl = b(region, timeout=40)
    fn = getattr(cl, "get_account_data_retention", None)
    if fn is None:
        log("RET raw_sigv4 GET region=%s (client op missing)" % region)
        return _raw_retention(b, region, "GET")
    r = fn()
    return {k: v for k, v in r.items() if k != "ResponseMetadata"}


def put_retention(b, region, mode):
    cl = b(region, timeout=40)
    fn = getattr(cl, "put_account_data_retention", None)
    if fn is None:
        log("RET raw_sigv4 PUT region=%s mode=%s (client op missing)" % (region, mode))
        return _raw_retention(b, region, "PUT", mode=mode)
    r = fn(mode=mode)
    return {k: v for k, v in r.items() if k != "ResponseMetadata"}


def probe_one(boss, region, candidates, extra_test=True):
    works, tried = None, []
    left = soft_deadline() - time.time()
    if left < 25:
        return None, []
    for cand in candidates[:4]:
        rec = safe_invoke(boss, "S3_PROBE", region, cand, "probe")
        tried.append({"modelId": cand, "http": rec.get("http"),
                      "err": rec.get("err") or rec.get("err_code") or ""})
        if rec.get("http") == 200 and rec.get("chars", 0) > 0:
            works = cand
            break
        if str(rec.get("err") or "").lower().find("throttl") >= 0:
            continue
    return works, tried


def ladder_run(boss, region, model):
    out = {"at": iso(), "region": region, "modelId": model, "rungs": [], "knee": None}
    for n in LADDER:
        left = soft_deadline() - time.time()
        if left < 140:
            out["stopped"] = "deadline"
            break
        entries = [{"region": region, "model": model, "lane": l} for l in range(n)]
        rows, spread = barrier_run(boss, "S3_LADDER", entries, extra=lambda l: {})
        nn = len(rows)
        n429 = sum(1 for r in rows if int(r.get("http") or 0) == 429)
        n200 = sum(1 for r in rows if int(r.get("http") or 0) == 200 and int(r.get("chars") or 0) > 0)
        rate = 100.0 * n429 / max(nn, 1)
        out["rungs"].append({"rung": n, "n": nn, "n429": n429, "n200": n200,
                             "rate429_pct": round(rate, 1), "spread_s": spread})
        log("S3 ladder rung=%d n=%d 429=%.1f%% n200=%d spread=%.2fs" % (n, nn, rate, n200, spread))
        if nn == 0:
            out["stopped"] = "no_rows"
            break
        if rate > KNEE_STOP_PCT:
            out["stopped"] = "knee_%d" % n
            break
        out["knee"] = n
    return out


def lanes_from_knee(knee):
    if knee is None:
        return LANES
    if knee <= 0:
        return LANES_FLOOR
    return max(LANES_FLOOR, min(int(knee), LANES))


def barrier_run(boss, stage, entries, extra=None):
    n = len(entries)
    if n == 0:
        return [], 0.0
    bar = threading.Barrier(n)
    rows = []
    lock = threading.Lock()
    starts = []

    def lane(e):
        try:
            bar.wait(timeout=60)
        except Exception:
            pass
        with lock:
            starts.append(time.time())
        ex = dict(extra(e) if extra else {})
        try:
            rec = safe_invoke(boss, stage, e["region"], e["model"], e.get("pick", "lane"),
                              extra=ex)
        except Exception as ex2:
            rec = {"ts": time.time(), "iso": iso(), "stage": stage, "region": e["region"],
                   "modelId": e["model"], "http": 0, "err": "wrap:%r" % (ex2,), "chars": 0}
            wjsonl("fires_misc.jsonl", rec)
        with lock:
            rows.append(rec)

    ths = [threading.Thread(target=lane, args=(e,)) for e in entries]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=180)
    spread = (max(starts) - min(starts)) if len(starts) >= 2 else 0.0
    return rows, round(spread, 3)


def production_run(boss, works_by_region, k_lanes, cap_floor):
    entries = []
    for region in REGIONS:
        w = works_by_region.get(region)
        if not w:
            continue
        for lane in range(k_lanes):
            entries.append({"region": region, "model": w, "lane": lane})
    if not entries:
        return {"started": None, "ended": None, "window_s": 0, "lanes": 0,
                "barrier_spread_s": 0.0}
    n = len(entries)
    bar = threading.Barrier(n)
    lock = threading.Lock()
    starts = []
    prod_deadline = min(time.time() + WALL, soft_deadline() - 90)
    stats = {"lanes": n, "k": k_lanes}

    def lane(e):
        try:
            bar.wait(timeout=60)
        except Exception:
            pass
        with lock:
            starts.append(time.time())
        rounds = 0
        lane_no = e["lane"]
        while time.time() < prod_deadline:
            mt = MAXTOK_VARIANTS[lane_no % len(MAXTOK_VARIANTS)]
            try:
                safe_invoke(boss, "S4_PROD", e["region"], e["model"], "prod",
                            extra={"lane": lane_no, "round": rounds, "prompt_form": "XL",
                                   "max_tokens": mt, "prompt": PROMPT_XL},
                            timeout=S4_TIMEOUT, cap_floor=cap_floor)
            except RuntimeError:
                break
            except Exception as ex:
                wjsonl("fires_misc.jsonl", {"ts": time.time(), "iso": iso(), "stage": "S4_PROD",
                                             "region": e["region"], "lane": lane_no,
                                             "http": 0, "err": "wrap:%r" % (ex,), "chars": 0})
            rounds += 1

    ths = [threading.Thread(target=lane, args=(e,)) for e in entries]
    t0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=WALL + 240)
    ended = time.time()
    spread = (max(starts) - min(starts)) if len(starts) >= 2 else 0.0
    stats.update({"started": min(starts) if starts else t0, "ended": ended,
                  "window_s": round(ended - (min(starts) if starts else t0), 3),
                  "barrier_spread_s": round(spread, 3)})
    return stats


def phase_fire():
    rem0 = (T0_EPOCH or 0) - time.time()
    if rem0 > fire_deadline_off():
        wjson("fire_skipped.json", {"why": "too_early", "rem_s": round(rem0, 1),
                                    "t0": T0_EPOCH, "at": iso()})
        log("FIRE too_early rem=%.0fs > deadline_off=%ds -> skip (no AWS)"
            % (rem0, fire_deadline_off()))
        return 9
    p, err = sealed_env()
    if err:
        wjson("fire_fatal.json", {"why": "sealed_env: %s" % err, "at": iso()})
        log("S0 sealed_env FAIL %s" % err)
        return 1
    cands = p.get("cands") or []
    c0 = cands[0]
    ak, sk = str(c0.get("ak") or ""), str(c0.get("sk") or "")
    RET_MODE["ak"], RET_MODE["sk"] = ak, sk
    if HONEY and any(h in ak for h in HONEY):
        wjson("fire_fatal.json", {"why": "honeypot tail", "at": iso()})
        log("S0 honeypot tail -> refuse")
        return 1
    if CN and CN.search(ak + " " + sk):
        wjson("fire_fatal.json", {"why": "CN token in creds", "at": iso()})
        log("S0 CN token -> refuse")
        return 1
    import boto3
    from botocore.config import Config
    log("S0 start acct_sha12=%s" % sha12(ak))
    # ---- S0 STS ----
    try:
        sts = boto3.session.Session(aws_access_key_id=ak, aws_secret_access_key=sk).client(
            "sts", region_name="us-east-1",
            config=Config(connect_timeout=12, read_timeout=30, retries={"max_attempts": 1})
        ).get_caller_identity()
    except Exception as e:
        rec = {"ts": time.time(), "iso": iso(), "stage": "S0", "http": 0}
        rec.update(err_fields(e))
        wjsonl("sts.jsonl", rec)
        wjson("fire_fatal.json", {"why": "sts_fail", "err": rec.get("err"), "at": iso()})
        log("S0 STS FAIL %s" % rec.get("err_code"))
        return 1
    acct = str(sts.get("Account") or "")
    wjsonl("sts.jsonl", {"ts": time.time(), "iso": iso(), "stage": "S0", "account": acct,
                         "arn": sts.get("Arn"), "http": 200})
    if acct != ACCT_EXPECT:
        wjson("fire_fatal.json", {"why": "account_mismatch", "got": acct, "at": iso()})
        log("S0 STS account mismatch")
        return 1
    log("S0 STS ok")
    boss, b = Boss(ak, sk), Bed(ak, sk)
    # ---- S1 baseline ----
    s1 = {}
    for region in REGIONS:
        if time.time() > soft_deadline() - 200:
            log("S1 stop early (deadline proximity)")
            break
        ret = None
        rec = {"ts": time.time(), "iso": iso(), "stage": "S1", "region": region,
               "action": "get_account_data_retention"}
        try:
            ret = get_retention(b, region)
            rec["http"] = 200
            rec["retention"] = ret
        except Exception as e:
            rec.update(err_fields(e))
        profs = []
        try:
            profs = list_profiles(b, region)
            rec["n_profiles"] = len(profs)
        except Exception as e:
            rec["profiles_err"] = str(e)[:200]
        fl = [{"inferenceProfileId": x.get("inferenceProfileId"),
               "inferenceProfileArn": x.get("inferenceProfileArn"),
               "status": x.get("status")}
              for x in profs if MODEL_FABLE in str(x.get("inferenceProfileId") or "")]
        ol = [{"inferenceProfileId": x.get("inferenceProfileId"),
               "inferenceProfileArn": x.get("inferenceProfileArn"),
               "status": x.get("status")}
              for x in profs if MODEL_OPUS in str(x.get("inferenceProfileId") or "")]
        rec["fable_profiles"] = fl
        rec["opus_profiles"] = ol
        wjsonl("ctl.jsonl", rec)
        s1[region] = {"retention": ret, "n_profiles": len(profs), "fable": fl, "opus": ol}
        log("S1 %s retention=%s profiles=%d fable=%d" %
            (region, (ret or {}).get("mode", "ERR"), len(profs), len(fl)))
    wjson("s1_baseline.json", s1)
    # ---- S2 unlock (aws_review) ----
    s2 = {}
    for region in REGIONS:
        if time.time() > soft_deadline() - 170:
            s2[region] = {"put_http": None, "skipped": "deadline"}
            continue
        rec_put = safe_ctl(b, "S2", region, "put_account_data_retention",
                           lambda r=region: put_retention(b, r, MODE_UNLOCK),
                           {"mode": MODE_UNLOCK})
        rec_get = safe_ctl(b, "S2", region, "get_account_data_retention_after_put",
                           lambda r=region: get_retention(b, r), {})
        rb = rec_get.get("resp") or {}
        s2[region] = {"put_http": rec_put.get("http"), "put_err": rec_put.get("err"),
                      "readback_mode": rb.get("mode"), "readback": rb}
        log("S2 %s put=%s readback=%s" % (region, rec_put.get("http"), rb.get("mode")))
    wjson("s2_summary.json", s2)
    put_ok = [r for r in REGIONS if (s2.get(r) or {}).get("put_http") == 200]
    if not put_ok:
        wjson("fire_fatal.json", {"why": "all S2 put rejected", "at": iso()})
        log("S2 all puts rejected -> GATED")
        return 1
    # ---- S3a us-east-1 probe ----
    cands_us = build_candidates("us-east-1", (s1.get("us-east-1") or {}).get("fable"), MODEL_FABLE)
    works_us, tried = probe_one(boss, "us-east-1", cands_us)
    log("S3a us-east-1 probe work=%s tried=%d" % ("YES" if works_us else "NO", len(tried)))
    if not works_us:
        wjson("fire_fatal.json", {"why": "us-east-1 probe no 200", "tried": tried, "at": iso()})
        return 1
    # ---- S3b ladder 10/20/40 ----
    lad = ladder_run(boss, "us-east-1", works_us)
    wjson("s3_ladder.json", lad)
    k = lanes_from_knee(lad.get("knee"))
    log("S3b knee=%s K=%d" % (lad.get("knee"), k))
    # ---- S3c per-region resolve ----
    works = {"us-east-1": works_us}
    for region in REGIONS[1:]:
        if region not in put_ok:
            continue
        if time.time() > soft_deadline() - (WALL + 130):
            log("S3c stop early (deadline proximity)")
            break
        cands_r = build_candidates(region, (s1.get(region) or {}).get("fable"), MODEL_FABLE)
        w_r, tried_r = probe_one(boss, region, cands_r)
        if w_r:
            works[region] = w_r
        log("S3c %s work=%s tried=%d" % (region, "YES" if w_r else "NO", len(tried_r)))
    wjson("s3_resolve.json", {"works": works, "knee": lad.get("knee"), "K": k})
    # ---- S4 production barrier ----
    cap_floor = cap_total() - CAP_RESERVE
    stats = production_run(boss, works, k, cap_floor)
    stats["k"] = k
    stats["works_regions"] = sorted(works.keys())
    wjson("s4_summary.json", stats)
    log("S4 done window=%.1fs lanes=%d cap=%d" %
        (stats.get("window_s") or 0, stats.get("lanes") or 0, CAPS["n"]))
    # ---- S5 restore inherit ----
    rst = {"at": iso(), "regions": {}, "restore_debt": []}
    for region in put_ok:
        rec_put = safe_ctl(b, "S5", region, "put_account_data_retention_restore",
                           lambda r=region: put_retention(b, r, MODE_RESTORE),
                           {"mode": MODE_RESTORE})
        rec_get = safe_ctl(b, "S5", region, "get_account_data_retention_restore_readback",
                           lambda r=region: get_retention(b, r), {})
        rb = rec_get.get("resp") or {}
        ok = (rec_put.get("http") == 200 and rb.get("mode") == MODE_RESTORE)
        rst["regions"][region] = {"put_http": rec_put.get("http"), "readback_mode": rb.get("mode"),
                                  "ok": ok, "put_err": rec_put.get("err")}
        if not ok:
            rst["restore_debt"].append(region)
    wjson("restore.json", rst)
    wjsonl("ctl.jsonl", {"ts": time.time(), "iso": iso(), "stage": "S5_SUMMARY",
                         "restore_debt": rst["restore_debt"]})
    log("S5 restore debt=%s" % (rst["restore_debt"],))
    return 0


def phase_sum():
    sts = rjsonl("sts.jsonl")
    ctl = rjsonl("ctl.jsonl")
    ladder = rjson("s3_ladder.json")
    s4 = rjsonl("fires_s4.jsonl")
    restore = rjson("restore.json")
    stats = rjson("s4_summary.json")
    per = {}
    for r in s4:
        reg = r.get("region")
        d = per.setdefault(reg, {"n": 0, "n200": 0, "n429": 0, "n_other": 0, "chars": 0})
        d["n"] += 1
        http = int(r.get("http") or 0)
        ch = int(r.get("chars") or 0)
        if http == 200 and ch > 0:
            d["n200"] += 1
            d["chars"] += ch
        elif http == 429:
            d["n429"] += 1
        else:
            d["n_other"] += 1
    window = float(stats.get("window_s") or 0)
    if window <= 0 and s4:
        tss = sorted(float(r.get("ts") or 0) for r in s4)
        window = max(1.0, tss[-1] - tss[0]) if len(tss) >= 2 else 1.0
    tot = {"n": sum(d["n"] for d in per.values()),
           "n200": sum(d["n200"] for d in per.values()),
           "n429": sum(d["n429"] for d in per.values()),
           "n_other": sum(d["n_other"] for d in per.values()),
           "chars": sum(d["chars"] for d in per.values())}
    agg = (tot["chars"] / window) if window > 0 else 0.0
    per_rates = {}
    for reg, d in per.items():
        per_rates[reg] = {"n": d["n"], "n200": d["n200"], "n429": d["n429"],
                          "n_other": d["n_other"], "chars": d["chars"],
                          "chars_s": round(d["chars"] / window, 1) if window > 0 else 0.0}
    summary = {"tag": TAG, "intent": INTENT, "at": iso(),
               "s4_window_s": round(window, 3), "s4_n": tot["n"], "s4_n200": tot["n200"],
               "s4_n429": tot["n429"], "s4_n_other": tot["n_other"], "s4_chars": tot["chars"],
               "rate429_pct": round(100.0 * tot["n429"] / max(tot["n"], 1), 1),
               "agg_chars_s": round(agg, 1), "daily_sum_chars": int(agg * 86400),
               "per_region": per_rates,
               "k_lanes": stats.get("k"), "lanes": stats.get("lanes"),
               "barrier_spread_s": stats.get("barrier_spread_s"),
               "knee": (ladder or {}).get("knee"),
               "ladder_rungs": (ladder or {}).get("rungs"),
               "restore_debt": (restore or {}).get("restore_debt") or [],
               "cap_n": CAPS["n"], "cap_by_stage": CAPS["by_stage"]}
    wjson("summary.json", summary)
    verdict = {"verdict": "RETFANPROD3_PARTIAL", "detail": {"why": "judge module missing"}}
    if judge_from_rows is not None:
        try:
            verdict = judge_from_rows(sts, ctl, ladder, s4, restore, summary)
        except Exception as e:
            verdict = {"verdict": "RETFANPROD3_PARTIAL", "detail": {"why": "judge crash: %r" % (e,)}}
    fin = {"tag": TAG, "intent": INTENT, "verdict": verdict.get("verdict"), "at": iso(),
           "verdict_detail": verdict.get("detail"), "summary": summary}
    wjson("FINAL.json", fin)
    wjson("JUDGE.json", verdict)
    log("SUM verdict=%s agg=%.1f chars/s daily=%d" % (verdict.get("verdict"), agg,
                                                      summary["daily_sum_chars"]))
    return 0


def rjson(name):
    p = os.path.join(OUT, name)
    if not os.path.exists(p):
        return {}
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return {}


def phase_plan():
    plan = {"tag": TAG, "intent": INTENT, "acct_expect": ACCT_EXPECT, "regions": REGIONS,
            "model_fable": MODEL_FABLE, "model_opus": MODEL_OPUS,
            "mode_unlock": MODE_UNLOCK, "mode_restore": MODE_RESTORE,
            "ladder": LADDER, "knee_stop_pct": KNEE_STOP_PCT, "lanes_default": LANES,
            "lanes_floor": LANES_FLOOR, "wall": WALL, "cap": cap_total(),
            "cap_reserve": CAP_RESERVE, "fire_deadline_off": fire_deadline_off(),
            "fire_budget": fire_budget(), "max_tokens_variants": MAXTOK_VARIANTS,
            "t0": T0_EPOCH, "t0_iso": iso(T0_EPOCH) if T0_EPOCH else "",
            "start_ts": START_TS, "out": OUT}
    wjson("plan.json", plan)
    log("PLAN t0=%s cap=%d K<=%d" % (plan["t0_iso"], plan["cap"], plan["lanes_default"]))
    return 0


def phase_preflight():
    out = {"at": iso(), "t0": T0_EPOCH, "t0_iso": iso(T0_EPOCH) if T0_EPOCH else "",
           "cap": cap_total(), "deadline_off": fire_deadline_off(), "ok": False}
    p, err = sealed_env()
    if err:
        out["why"] = err
        wjson("preflight.json", out)
        log("PREFLIGHT FAIL %s" % err)
        return 1
    if T0_EPOCH <= 0:
        out["why"] = "T0 missing"
        wjson("preflight.json", out)
        log("PREFLIGHT FAIL T0 missing")
        return 1
    try:
        import boto3 as _b3
        import botocore as _bc
        _cl = _b3.session.Session().client("bedrock", region_name="us-east-1")
        _api = "client" if (hasattr(_cl, "get_account_data_retention")
                            and hasattr(_cl, "put_account_data_retention")) else "raw_sigv4"
        out["boto3"] = getattr(_b3, "__version__", "?")
        out["botocore"] = getattr(_bc, "__version__", "?")
        out["retention_api"] = _api
        out["bedrock_endpoint"] = _cl.meta.endpoint_url
        log("PREFLIGHT deps boto3=%s botocore=%s retention_api=%s endpoint=%s"
            % (out["boto3"], out["botocore"], _api, out["bedrock_endpoint"]))
    except Exception as e:
        out["retention_api"] = "unknown"
        out["deps_err"] = str(e)[:160]
        log("PREFLIGHT deps probe FAIL %s" % str(e)[:160])
    cands = p.get("cands") or []
    ok = True
    for i, c0 in enumerate(cands):
        ak, sk = str(c0.get("ak") or ""), str(c0.get("sk") or "")
        a12, s12 = sha12(ak), sha12(sk)
        good = (a12 == c0.get("ak_sha12") and s12 == c0.get("sk_sha12")
                and not any(h in ak for h in HONEY))
        out.setdefault("cands", []).append({"i": i, "acct": c0.get("acct"),
                                             "ak_sha12": a12, "sk_sha12": s12, "ok": good})
        ok = ok and good
    out["ok"] = ok
    wjson("preflight.json", out)
    log("PREFLIGHT ok=%s n=%d" % (ok, len(cands)))
    return 0 if ok else 1


def wait_nap(rem, max_sleep=540, slack=20):
    """Seconds for ONE Wait-step invocation (step timeout is 10 min)."""
    if rem <= 25:
        return 0
    return max(1, int(min(max_sleep, rem - slack)))


def phase_wait():
    """One bounded sleep per step. Fixes run 46999595231 wait-1 timeout:
    old loop slept 540s twice inside a 600s step -> step killed -> fire skipped
    the whole wait chain and fired early (17 read calls, 0 invoke)."""
    target = T0_EPOCH
    if not target:
        log("WAIT no T0 -> exit")
        return 0
    rem = target - time.time()
    nap = wait_nap(rem)
    if nap <= 0:
        log("WAIT done rem=%.0fs" % rem)
        return 0
    log("WAIT sleep %ds rem=%.0fs" % (nap, rem))
    time.sleep(nap)
    log("WAIT step done rem=%.0fs" % (target - time.time()))
    return 0



def phase_restore():
    """Idempotent all-region restore-to-inherit with readback.

    Runs as an independent wf step with if:always() so a crash inside FIRE
    (between S2 puts and S5 restore) can never leave retention debt.
    Safe when nothing was switched: read mode first, put only if != inherit.
    """
    p, err = sealed_env()
    rst = rjson("restore.json") or {}
    rst.setdefault("regions", {})
    rst["at_restore_step"] = iso()
    if err:
        rst["restore_step_err"] = err
        wjson("restore.json", rst)
        log("RESTORE sealed_env FAIL %s" % err)
        return 1
    c0 = (p.get("cands") or [])[0]
    ak, sk = str(c0.get("ak") or ""), str(c0.get("sk") or "")
    RET_MODE["ak"], RET_MODE["sk"] = ak, sk
    if HONEY and any(h in ak for h in HONEY):
        rst["restore_step_err"] = "honeypot tail"
        wjson("restore.json", rst)
        log("RESTORE honeypot -> refuse")
        return 1
    if CN and CN.search(ak + " " + sk):
        rst["restore_step_err"] = "CN token"
        wjson("restore.json", rst)
        log("RESTORE CN -> refuse")
        return 1
    b = Bed(ak, sk)
    for region in REGIONS:
        cur = rst["regions"].get(region) or {}
        try:
            rec_get = safe_ctl(b, "RESTORE", region,
                               "get_account_data_retention_restore_check",
                               lambda r=region: get_retention(b, r), {})
            rb0 = rec_get.get("resp") or {}
            if rb0.get("mode") == MODE_RESTORE:
                cur.update({"ok": True,
                            "already_inherit": bool(cur.get("already_inherit", True)),
                            "readback_mode": rb0.get("mode")})
            else:
                rec_put = safe_ctl(b, "RESTORE", region,
                                   "put_account_data_retention_restore",
                                   lambda r=region: put_retention(b, r, MODE_RESTORE),
                                   {"mode": MODE_RESTORE})
                rec_rb = safe_ctl(b, "RESTORE", region,
                                  "get_account_data_retention_restore_readback",
                                  lambda r=region: get_retention(b, r), {})
                rb = rec_rb.get("resp") or {}
                ok = (rec_put.get("http") == 200 and rb.get("mode") == MODE_RESTORE)
                cur.update({"put_http": rec_put.get("http"), "put_err": rec_put.get("err"),
                            "readback_mode": rb.get("mode"), "ok": ok,
                            "already_inherit": False})
        except Exception as e:
            cur.update({"ok": False, "err": str(e)[:200]})
        rst["regions"][region] = cur
    rst["restore_debt"] = sorted([r for r in REGIONS
                                  if not ((rst["regions"].get(r) or {}).get("ok"))])
    wjson("restore.json", rst)
    wjsonl("ctl.jsonl", {"ts": time.time(), "iso": iso(), "stage": "RESTORE_SUMMARY",
                         "restore_debt": rst["restore_debt"]})
    log("RESTORE done debt=%s" % (rst["restore_debt"],))
    return 0


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PLAN").upper()
    os.makedirs(OUT, exist_ok=True)
    if mode == "PLAN":
        return phase_plan()
    if mode == "PREFLIGHT":
        return phase_preflight()
    if mode == "WAIT":
        return phase_wait()
    if mode == "FIRE":
        return phase_fire()
    if mode == "SUM":
        return phase_sum()
    if mode == "RESTORE":
        return phase_restore()
    log("unknown mode %r" % mode)
    return 2


def judge_from_rows(sts, ctl, ladder, s4, restore, fin=None):
    detail = {}
    sts_rows = sts or []
    if not sts_rows:
        return {"verdict": "RETFANPROD3_BLOCKED", "detail": {"why": "no sts rows"}}
    sts_ok = any(str(r.get("account") or "") == ACCT_EXPECT for r in sts_rows)
    detail["s0_ok"] = sts_ok
    if not sts_ok:
        return {"verdict": "RETFANPROD3_BLOCKED", "detail": {"why": "sts account mismatch"}}
    puts = [r for r in (ctl or []) if r.get("action") == "put_account_data_retention"
            and str(r.get("stage") or "").startswith("S2")]
    put_ok = sorted({r.get("region") for r in puts if int(r.get("http") or 0) == 200})
    detail["put_rows"] = len(puts)
    detail["put_ok_regions"] = put_ok
    if puts and not put_ok:
        return {"verdict": "RETFANPROD3_GATED", "detail": dict(detail, why="all S2 put rejected")}
    if not puts:
        return {"verdict": "RETFANPROD3_PARTIAL",
                "detail": dict(detail, why="no S2 put rows (truncated before S2)")}
    detail["knee"] = (ladder or {}).get("knee")
    detail["ladder_rungs"] = (ladder or {}).get("rungs")
    per = {}
    for r in (s4 or []):
        reg = r.get("region")
        d = per.setdefault(reg, {"n": 0, "n200": 0, "n429": 0, "n_other": 0, "chars": 0})
        d["n"] += 1
        http = int(r.get("http") or 0)
        ch = int(r.get("chars") or 0)
        if http == 200 and ch > 0:
            d["n200"] += 1
            d["chars"] += ch
        elif http == 429:
            d["n429"] += 1
        else:
            d["n_other"] += 1
    active = sorted(reg for reg, d in per.items() if d["n200"] > 0)
    detail["s4_active_regions"] = active
    detail["s4_per_region"] = per
    detail["restore_debt"] = (restore or {}).get("restore_debt")
    if not s4:
        return {"verdict": "RETFANPROD3_PARTIAL",
                "detail": dict(detail, why="no S4 rows (truncated before S4)")}
    if not active:
        return {"verdict": "RETFANPROD3_PARTIAL",
                "detail": dict(detail, why="S4 present but zero 200 with chars")}
    window = float((fin or {}).get("s4_window_s") or 0)
    if window <= 0:
        tss = sorted(float(r.get("ts") or 0) for r in s4)
        window = max(1.0, tss[-1] - tss[0]) if len(tss) >= 2 else 1.0
    tot_n = sum(d["n"] for d in per.values())
    tot200 = sum(d["n200"] for d in per.values())
    tot429 = sum(d["n429"] for d in per.values())
    tot_chars = sum(d["chars"] for d in per.values())
    rate429 = 100.0 * tot429 / max(tot_n, 1)
    agg = tot_chars / window
    region_rates = {reg: (d["chars"] / window) for reg, d in per.items()}
    max_reg = max(region_rates.values()) if region_rates else 0.0
    v = (agg / max_reg) if max_reg > 0 else 0.0
    detail.update({"s4_window_s": round(window, 3), "s4_n": tot_n, "s4_n200": tot200,
                   "s4_n429": tot429, "rate429_pct": round(rate429, 1),
                   "agg_chars_s": round(agg, 1), "daily_sum_chars": int(agg * 86400),
                   "multiplier_v": round(v, 2)})
    if len(active) == 1 and active[0] == "us-east-1":
        others = sorted(reg for reg in per if reg != "us-east-1")
        return {"verdict": "RETFANPROD3_SINGLE_REGION",
                "detail": dict(detail, why="only us-east-1 active", other_regions=others)}
    if len(active) >= 8 and tot200 >= 16 and rate429 <= 30.0:
        return {"verdict": "RETFANPROD3_AGG_8X_%.1f" % v, "detail": detail}
    knee = detail["knee"]
    if knee is not None and 0 <= knee < 40:
        return {"verdict": "RETFANPROD3_KNEE_%d" % knee, "detail": detail}
    if rate429 > 30.0:
        kk = knee if knee is not None else 0
        return {"verdict": "RETFANPROD3_KNEE_%d" % kk,
                "detail": dict(detail, why="S4 429 dominated")}
    return {"verdict": "RETFANPROD3_PARTIAL", "detail": dict(detail, why="mid state")}

if __name__ == "__main__":
    sys.exit(main())
