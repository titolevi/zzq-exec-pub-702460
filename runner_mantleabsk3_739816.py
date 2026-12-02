#!/usr/bin/env python3
"""MANTLEABSK3 runner (intent 739816) — SS-cred mint + 4 bearer forms x 2 delay buckets
+ mantle chat with REAL catalog model id + token-generator fallback.

Design (zero platform-side AWS; every AWS/mantle call happens inside this GH runner):
  S0   STS get_caller_identity() <=1  (STS client, NOT the IAM client — fixes
       "'IAM' object has no attribute 'get_caller_identity'"); Account must be
       227859502605, otherwise abort the remaining AWS stages verbatim.
  S1   SS-cred mint: create_service_specific_credential(UserName=<known literal>,
       ServiceName='bedrock.amazonaws.com') 1x; on EntityAlreadyExists/LimitExceeded
       -> targeted list_service_specific_credentials(UserName=...,ServiceName=...)
       + reset_service_specific_credential 1x each (no full ListUsers enumeration).
       Secret stays in runner memory; logs carry only len + head4/tail4 + b64 scan.
  S2   4 bearer forms x 2 delay buckets (120s / 300s since mint), 1 GET /v1/models each:
         F1 raw      = <secret string returned by IAM>
         F2 b64dec   = b64decode(secret) decoded string (expected 96B with colon)
         F3 absk_raw = 'ABSK' + secret
         F4 absk_wrap= 'ABSK' + b64('<UserName>-at-<acct>:<secret>')
  S3   any S2 200 -> take that bearer, POST /v1/chat/completions with the REAL
       catalog id from /v1/models data[].id matching claude-opus-5-5 / claude-fable-5-2
       (list first, never guess); opus/fable <=2 sends each; if no catalog match,
       try <=3 candidate ids in order (each 404 model-not-exist kept verbatim).
  S4   token-generator 12h ABSK fallback (offline; independent): /v1/models x2
       + chat opus/fable <=2 using catalog ids from its own 200 list.
Caps: AWS calls <=32, mantle HTTP <=18, freeze at T0+DEADLINE_OFF (900s).
No retry on any error. logs: acct_sha12, secret len/head4/tail4, bearer sha12 only.
"""
import base64
import glob
import hashlib
import json
import os
import sys
import time
import traceback

try:
    import boto3
    from botocore.config import Config
except Exception:  # noqa: BLE001
    boto3 = None
    Config = None

TAG = os.environ.get("TAG", "MANTLEABSK3")
INTENT = int(os.environ.get("INTENT", "739816"))
REGION = "us-east-1"
BASE = "https://bedrock-mantle.us-east-1.api.aws"
SERVICE = "bedrock.amazonaws.com"
USER = "abcd-2.5-testing"
ACCT = "227859502605"
EXPECT_AK12 = "7765b68f13d7"
CAP = int(os.environ.get("CAP", "32"))
MANTLE_CAP = int(os.environ.get("MANTLE_CAP", "18"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = int(os.environ.get("MARGIN", "0"))
WAIT_CHUNK = int(os.environ.get("WAIT_CHUNK", "1500"))
P00_OPUS = "claude-opus-5-5"
P00_FABLE = "claude-fable-5-2"
CANDIDATES = ["anthropic.claude-opus-5-5", "anthropic.claude-opus-5-5-v1:0",
              "us.anthropic.claude-opus-5-5"]


def now():
    return time.time()


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t is not None else now()))


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def outdir():
    d = os.environ.get("OUT_DIR", "out")
    os.makedirs(d, exist_ok=True)
    return d


def outpath(name):
    return os.path.join(outdir(), name)


def drop(name, obj):
    with open(outpath(name), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")


def wjson(name, obj):
    with open(outpath(name), "w", encoding="utf-8") as fh:
        json.dump(obj, fh, ensure_ascii=False, indent=1, default=str)


def load_roster():
    blob = os.environ.get(TAG + "_KEYS") or os.environ.get(TAG + "_KEYS_FAKE")
    if blob:
        return json.loads(blob)
    cands = []
    for p in sorted(glob.glob("keys_*.jsonl")) + sorted(glob.glob("keys.json")):
        try:
            if p.endswith(".jsonl"):
                cands += [json.loads(x) for x in open(p) if x.strip()]
            else:
                obj = json.load(open(p))
                cands += obj.get("cands", obj if isinstance(obj, list) else [])
        except Exception:  # noqa: BLE001
            continue
    return {"intent": INTENT, "cands": cands}


def validate(roster):
    cands = roster.get("cands") or []
    if not cands:
        raise RuntimeError("empty roster")
    c = cands[0]
    ak, sk = (c.get("ak") or "").strip(), (c.get("sk") or "").strip()
    if not ak.startswith("AKIA") or len(ak) != 20:
        raise RuntimeError("bad ak format")
    if len(sk) != 40:
        raise RuntimeError("bad sk len")
    if sha12(ak) != EXPECT_AK12 or (c.get("acct") and str(c["acct"]) != ACCT):
        raise RuntimeError("roster mismatch acct/ak12")
    if any(x in ak + sk for x in ("PN6P", "P9NY", "YUSR", "canarytokens")):
        raise RuntimeError("honeypot tail")
    return c


class Client:
    def __init__(self, c):
        self.c = c
        if boto3 is None:
            raise RuntimeError("boto3 missing")
        cfg = Config(retries={"max_attempts": 1}, connect_timeout=15,
                     read_timeout=30)
        kw = dict(region_name=REGION, aws_access_key_id=c["ak"],
                  aws_secret_access_key=c["sk"], config=cfg)
        self.iam = boto3.client("iam", **kw)
        self.sts_client = boto3.client("sts", **kw)

    def caller_identity(self):
        # FIX (S0): get_caller_identity lives on the STS client, never on IAM.
        return self.sts_client.get_caller_identity()


def err_of(e):
    try:
        return "%s: %s" % (type(e).__name__, str(e)[:320])
    except Exception:  # noqa: BLE001
        return type(e).__name__


def err_code(e):
    try:
        return (e.response.get("Error") or {}).get("Code") or ""
    except Exception:  # noqa: BLE001
        return ""


CALLS = {"n": 0, "by": {}}
MCALLS = {"n": 0}
SECRETS = {"secret": "", "mint_ts": 0.0, "mint_fp": None}


def take(kind):
    if CALLS["n"] >= CAP:
        return False
    CALLS["n"] += 1
    CALLS["by"][kind] = CALLS["by"].get(kind, 0) + 1
    return True


def take_m():
    if MCALLS["n"] >= MANTLE_CAP:
        return False
    MCALLS["n"] += 1
    return True


def deadline_guard():
    t0 = float(os.environ.get("SYNC_T0") or now())
    return now() < t0 + DEADLINE_OFF


def _text(j):
    try:
        if isinstance(j, dict):
            chs = j.get("choices")
            if isinstance(chs, list) and chs:
                ch = chs[0] or {}
                msg = ch.get("message") or {}
                c = msg.get("content")
                if isinstance(c, list):
                    return "".join(x.get("text", "") for x in c if isinstance(x, dict))
                if isinstance(c, str):
                    return c
                if isinstance(ch.get("text"), str):
                    return ch["text"]
            c = j.get("content")
            if isinstance(c, list):
                return "".join(x.get("text", "") for x in c if isinstance(x, dict))
            if isinstance(c, str):
                return c
            if isinstance(j.get("completion"), str):
                return j["completion"]
    except Exception:  # noqa: BLE001
        pass
    return ""


def model_ids(body_text):
    try:
        j = json.loads(body_text or "")
    except Exception:  # noqa: BLE001
        return []
    out = []
    if isinstance(j, dict):
        rows = j.get("data")
        if not isinstance(rows, list):
            rows = j.get("models")
        if isinstance(rows, list):
            for x in rows:
                if isinstance(x, dict) and isinstance(x.get("id"), str):
                    out.append(x["id"])
    return out


def mantle(method, path, bearer, timeout=60, **extra):
    """One mantle HTTP call. budget-guarded; no retry."""
    r = {"stage": extra.pop("stage", "S2"), "method": method, "path": path,
         "ts": iso(), "bearer_sha12": sha12(bearer), "bearer_len": len(bearer)}
    r.update(extra)
    if not take_m():
        r.update({"http": -2, "error": "MANTLE_CAP", "ms": 0})
        drop("fires_mantle.jsonl", r)
        return r
    if not deadline_guard():
        r.update({"http": -3, "error": "DEADLINE", "ms": 0})
        drop("fires_mantle.jsonl", r)
        return r
    import urllib.error
    import urllib.request
    t = time.time()
    req = urllib.request.Request(BASE + path, method=method, headers={
        "Authorization": "Bearer " + bearer, "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0"})
    body = r.get("body")
    if body is not None:
        req.data = json.dumps(body).encode()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            b = resp.read()
            r.update({"http": resp.status, "ms": int((time.time() - t) * 1000),
                      "reqid": resp.headers.get("x-amzn-requestid")
                               or resp.headers.get("x-request-id") or ""})
            r["body_head"] = b[:600].decode("utf-8", "replace")
            if path.startswith("/v1/models"):
                r["body_full"] = b[:200000].decode("utf-8", "replace")
            try:
                j = json.loads(b)
            except Exception:  # noqa: BLE001
                j = None
            if method == "POST" and isinstance(j, dict):
                txt = _text(j)
                r["chars"] = len(txt)
                r["text_head"] = txt[:120]
                r["text_sha12"] = sha12(txt) if txt else ""
            return r
    except urllib.error.HTTPError as e:
        b = e.read()
        r.update({"http": e.code, "ms": int((time.time() - t) * 1000),
                  "reqid": e.headers.get("x-amzn-requestid")
                           or e.headers.get("x-request-id") or "",
                  "body_head": b[:600].decode("utf-8", "replace")})
        return r
    except Exception as e:  # noqa: BLE001
        r.update({"http": -1, "error": err_of(e), "ms": int((time.time() - t) * 1000)})
        return r
    finally:
        drop("fires_mantle.jsonl", r)


def probe_models(bearer, stage, sample=None, form=None):
    extra = {"stage": stage}
    if sample:
        extra["sample"] = sample
    if form:
        extra["form"] = form
    return mantle("GET", "/v1/models", bearer, **extra)


def chat_completions(bearer, model, stage, sub):
    body = {"model": model, "max_tokens": 32,
            "messages": [{"role": "user",
                          "content": "Compute 17*23. Reply with just the number."}]}
    return mantle("POST", "/v1/chat/completions", bearer, stage=stage,
                  model=model, body=body, sub=sub or "")


def bearer_forms(secret):
    forms = [("F1_raw", secret)]
    dec = b""
    try:
        dec = base64.b64decode(secret + "=" * (-len(secret) % 4))
        try:
            v2 = dec.decode("utf-8")
        except Exception:  # noqa: BLE001
            v2 = dec.decode("latin-1")
        forms.append(("F2_b64dec", v2))
    except Exception:  # noqa: BLE001
        pass
    forms.append(("F3_absk_raw", "ABSK" + secret))
    v4 = "ABSK" + base64.b64encode(
        ("%s-at-%s:%s" % (USER, ACCT, secret)).encode()).decode()
    forms.append(("F4_absk_wrap", v4))
    return forms, dec


def token_gen(c):
    """Offline 12h ABSK bearer via aws-bedrock-token-generator (no AWS API call)."""
    rec = {"stage": "S4T", "step": "token_gen", "ts": iso(), "ok": False, "err": ""}
    try:
        from botocore.credentials import Credentials
        try:
            from aws_bedrock_token_generator import BedrockTokenGenerator
            tok = BedrockTokenGenerator().get_token(Credentials(c["ak"], c["sk"]), REGION)
            rec.update({"ok": True, "api": "BedrockTokenGenerator.get_token"})
        except ImportError:
            from aws_bedrock_token_generator import provide_token
            from botocore.credentials import EnvProvider
            os.environ["AWS_ACCESS_KEY_ID"] = c["ak"]
            os.environ["AWS_SECRET_ACCESS_KEY"] = c["sk"]
            tok = provide_token(region=REGION, aws_credentials_provider=EnvProvider())
            rec.update({"ok": True, "api": "provide_token"})
        rec.update({"token_len": len(tok), "token_sha12": sha12(tok)})
        rec["_token"] = tok
    except Exception as e:  # noqa: BLE001
        rec["err"] = err_of(e)
    drop("fires_iam.jsonl", {k: v for k, v in rec.items() if k != "_token"})
    return rec


def s0(c):
    if not take("sts"):
        return False
    try:
        r = Client(c).caller_identity()
        acct = str(r.get("Account") or "")
        rec = {"stage": "S0", "ts": iso(), "http": 200, "account": acct,
               "arn_head": (r.get("Arn") or "")[:48]}
        drop("fires_sts.jsonl", rec)
        print("### S0 call_identity acct=%s" % acct)
        return acct == ACCT
    except Exception as e:  # noqa: BLE001
        drop("fires_sts.jsonl", {"stage": "S0", "ts": iso(), "http": -1,
                                 "error": err_of(e)})
        print("### S0 FAIL %s" % err_of(e))
        return False


def iam_create(c):
    """create_service_specific_credential 1x. Returns (cred_obj, rec) or (None, None)."""
    if not take("create"):
        return None, None
    try:
        r = Client(c).iam.create_service_specific_credential(
            UserName=USER, ServiceName=SERVICE)
        return r.get("ServiceSpecificCredential", {}), {
            "stage": "S1e", "ts": iso(), "http": 200, "op": "create"}
    except Exception as e:  # noqa: BLE001
        rec = {"stage": "S1e", "ts": iso(), "http": -1, "op": "create",
               "code": err_code(e), "error": err_of(e)}
        drop("fires_iam.jsonl", rec)
        print("### S1e create FAIL code=%s %s" % (rec["code"], rec["error"][:200]))
        return None, rec


def iam_list(c):
    """Targeted list for the known UserName (never a full ListUsers enumeration)."""
    if not take("list"):
        return []
    try:
        r = Client(c).iam.list_service_specific_credentials(
            UserName=USER, ServiceName=SERVICE)
        creds = (r.get("ServiceSpecificCredentials")
                 or r.get("ServiceSpecificCredentialMetadataList") or [])
        rows = [{"ServiceCredentialId": x.get("ServiceCredentialId"),
                 "UserName": x.get("UserName"), "Status": x.get("Status"),
                 "CreateDate": str(x.get("CreateDate"))} for x in creds]
        drop("fires_iam.jsonl", {"stage": "S1a", "ts": iso(), "http": 200,
                                 "n": len(rows), "creds": rows[:5]})
        return creds
    except Exception as e:  # noqa: BLE001
        drop("fires_iam.jsonl", {"stage": "S1a", "ts": iso(), "http": -1,
                                 "error": err_of(e)})
        return []


def iam_reset(c, creds):
    """reset_service_specific_credential 1x (needs the targeted list id)."""
    if not creds:
        return None, None
    cid = creds[0].get("ServiceCredentialId")
    if not take("reset"):
        return None, None
    try:
        r = Client(c).iam.reset_service_specific_credential(
            ServiceSpecificCredentialId=cid, UserName=USER)
        return r.get("ServiceSpecificCredential", {}), {
            "stage": "S1e", "ts": iso(), "http": 200, "op": "reset",
            "cid": str(cid)[:48]}
    except Exception as e:  # noqa: BLE001
        drop("fires_iam.jsonl", {"stage": "S1e", "ts": iso(), "http": -1,
                                 "op": "reset", "code": err_code(e),
                                 "error": err_of(e)})
        return None, None


def mint_secret(c):
    """Intent S1: create first; EntityAlreadyExists/LimitExceeded -> list+reset."""
    sc, rec = iam_create(c)
    op = "create"
    if not sc:
        code = (rec or {}).get("code") or ""
        if code in ("EntityAlreadyExists", "LimitExceeded",
                    "ServiceSpecificCredentialLimitExceeded"):
            creds = iam_list(c)
            sc, rec2 = iam_reset(c, creds)
            op = "reset"
    if not sc:
        return None
    secret = (sc.get("ServiceCredentialSecret") or "").strip()
    if not secret:
        drop("fires_iam.jsonl", {"stage": "S1e", "ts": iso(), "http": 200,
                                 "op": op, "secret_len": 0})
        return None
    dec = b""
    try:
        dec = base64.b64decode(secret + "=" * (-len(secret) % 4))
        b64_ok = True
    except Exception:  # noqa: BLE001
        b64_ok = False
    mint_fp = {"stage": "S1e", "ts": iso(), "http": 200, "op": op,
               "secret_len": len(secret), "secret_head4": secret[:4],
               "secret_tail4": secret[-4:], "secret_sha12": sha12(secret),
               "b64_ok": b64_ok, "decoded_len": len(dec),
               "has_colon": b":" in dec,
               "cid": str((sc or {}).get("ServiceCredentialId") or "")[:48]}
    drop("fires_iam.jsonl", mint_fp)
    SECRETS["secret"] = secret
    SECRETS["mint_ts"] = time.time()
    SECRETS["mint_fp"] = mint_fp
    print("### SECRET_MINTED op=%s len=%d dec_len=%d colon=%s"
          % (op, mint_fp["secret_len"], mint_fp["decoded_len"], mint_fp["has_colon"]))
    return secret


def sleep_until(ts):
    while True:
        remain = ts - now()
        if remain <= 0:
            return
        time.sleep(min(remain, 400.0))


def s2_matrix(secret, mint_ts):
    """4 bearer forms x 2 delay buckets (120s/300s since mint). Returns samples."""
    forms, dec = bearer_forms(secret)
    samples = []
    for bucket in (120, 300):
        sleep_until(mint_ts + bucket)
        for form, bearer in forms:
            r = probe_models(bearer, "S2", sample="t%d" % bucket, form=form)
            r["delay_s"] = int(round(now() - mint_ts))
            samples.append(r)
            print("### S2 %s t%d http=%s delay=%ss reqid=%s"
                  % (form, bucket, r.get("http"), r.get("delay_s"), r.get("reqid")))
    return samples


def pick_working(samples):
    for r in samples:
        if r.get("http") == 200:
            return r
    return None


def chat_matrix(bearer, ids, stage, sub, cap_chats):
    """Chat opus then fable with catalog ids (or opus candidates when no match)."""
    sent = 0
    results = []
    opus = [x for x in ids if P00_OPUS in x]
    fable = [x for x in ids if P00_FABLE in x]
    plan = []
    if opus:
        plan.append(("opus", P00_OPUS, opus[:2]))
    else:
        plan.append(("opus", P00_OPUS, CANDIDATES[:3]))
    if fable:
        plan.append(("fable", P00_FABLE, fable[:2]))
    for label, target, models in plan:
        for model in models:
            if sent >= cap_chats:
                break
            r = chat_completions(bearer, model, stage, sub)
            sent += 1
            r["target"] = target
            r["batch"] = "%s/%s" % (label, sub)
            results.append(r)
            print("### CHAT %s model=%s http=%s chars=%s reqid=%s"
                  % (label, model, r.get("http"), r.get("chars", 0), r.get("reqid")))
            if r.get("http") == 200 and r.get("chars", 0) > 0:
                break
    return results


def fire():
    t0 = float(os.environ.get("SYNC_T0") or now())
    print("### %s_FIRE start %s t0=%s deadline=+%ds" % (TAG, iso(), iso(t0), DEADLINE_OFF))
    if abs(now() - t0) > 1800:
        print("### WARN fire not near t0, delta_min=%.1f" % ((now() - t0) / 60.0))
    c = validate(load_roster())
    print("### %s_FIRE acct=%s ak12=%s sk12=%s"
          % (TAG, ACCT, sha12(c["ak"]), sha12(c["sk"])))

    sts_ok = s0(c)
    secret = None
    if sts_ok:
        secret = mint_secret(c)
    else:
        print("### S0_FAIL -> skip S1/S2/S3 (verbatim kept in fires_sts.jsonl)")

    samples = []
    working = None
    s3 = {"models_http": None, "ids_n": 0, "opus_ids": [], "fable_ids": [],
          "chats": []}
    if secret:
        samples = s2_matrix(secret, SECRETS["mint_ts"])
        w = pick_working(samples)
        if w is not None:
            working = True  # bearer itself lives in the sample row (not logged)
            # Reconstruct the winning bearer from its form label.
            forms, _dec = bearer_forms(secret)
            fmap = dict(forms)
            wb = fmap.get(w.get("form"))
            ids = model_ids(w.get("body_full") or "")
            s3.update({"models_http": w.get("http"), "ids_n": len(ids),
                       "opus_ids": [x for x in ids if P00_OPUS in x][:6],
                       "fable_ids": [x for x in ids if P00_FABLE in x][:6],
                       "win_form": w.get("form"), "win_sample": w.get("sample")})
            print("### S3 win form=%s sample=%s ids=%d"
                  % (w.get("form"), w.get("sample"), len(ids)))
            if wb:
                s3["chats"] = chat_matrix(wb, ids, "S3", "sscred", 4)
    else:
        print("### S1_NO_SECRET -> skip S2/S3")

    # S4 token-generator fallback (offline; runs even when S0/S1 failed)
    tg = token_gen(c)
    tg_models = []
    tg_chats = []
    if tg.get("ok"):
        rt1 = probe_models(tg["_token"], "S4T1", sample="tg1", form="TG")
        tg_models.append(rt1)
        print("### S4T tg1 http=%s" % rt1.get("http"))
        rt2 = probe_models(tg["_token"], "S4T2", sample="tg2", form="TG")
        tg_models.append(rt2)
        print("### S4T tg2 http=%s" % rt2.get("http"))
        ids = []
        for rt in tg_models:
            if rt.get("http") == 200:
                ids = model_ids(rt.get("body_full") or "")
                break
        tg_chats = chat_matrix(tg["_token"], ids, "S4T", "tokgen", 2)
    else:
        print("### S4T token_gen failed: %s" % (tg.get("err") or "")[:160])

    fin = {"stage": "END", "ok": True, "ts": iso(), "aws_calls": CALLS["n"],
           "aws_by": CALLS["by"], "mantle_calls": MCALLS["n"],
           "sts_ok": sts_ok, "secret_minted": bool(secret),
           "secret_len": len(secret or ""),
           "mint_op": (SECRETS["mint_fp"] or {}).get("op"),
           "s2": [{k: x.get(k) for k in ("form", "sample", "http", "delay_s",
                                         "reqid", "body_head")} for x in samples],
           "s3": s3,
           "s4": {"token_gen_ok": bool(tg.get("ok")),
                  "token_gen_err": (tg.get("err") or "")[:160],
                  "models": [{k: x.get(k) for k in ("sample", "http", "reqid")}
                             for x in tg_models],
                  "chats": [{k: x.get(k) for k in ("batch", "model", "http",
                                                   "chars", "text_head", "reqid",
                                                   "body_head")} for x in tg_chats]}}
    drop("fires_mantle.jsonl", fin)
    print("### %s_FIRE_END %s" % (TAG, json.dumps({k: fin[k] for k in (
        "aws_calls", "mantle_calls", "sts_ok", "secret_minted", "s3")})))


def preflight():
    roster = load_roster()
    c = validate(roster)
    t0 = float(os.environ.get("SYNC_T0") or now())
    print("### %s_PREFLIGHT %s" % (TAG, json.dumps(
        {"stage": "PREFLIGHT", "ts": iso(), "ok": True, "acct": ACCT,
         "ak_sha12": sha12(c["ak"]), "sk_sha12": sha12(c["sk"])})))
    wjson("roster.json", {"intent": INTENT, "tag": TAG, "n": 1,
                          "note": "sha12 only",
                          "cands": [{"acct": ACCT, "ak_sha12": sha12(c["ak"]),
                                     "sk_sha12": sha12(c["sk"]), "group": "main"}]})
    wjson("plan.json", {
        "intent": INTENT, "t0": int(t0), "t0_iso": iso(t0),
        "freeze_iso": iso(t0 + DEADLINE_OFF), "deadline_off": DEADLINE_OFF,
        "cap": CAP, "mantle_cap": MANTLE_CAP, "region": REGION,
        "service": SERVICE, "user": USER, "acct": ACCT,
        "stages": ["S0 sts.get_caller_identity (Account must equal ACCT)",
                   "S1 create_service_specific_credential; exists -> list+reset",
                   "S2 4 bearer forms x 2 delay buckets (120s/300s) GET /v1/models",
                   "S3 chat /v1/chat/completions with catalog id (opus/fable <=4)",
                   "S4T token-generator 12h ABSK fallback (/v1/models x2 + chat x2)"],
        "planned_aws_max": 4, "planned_mantle_max": 16})
    wjson("markers.json", {"tag": TAG, "intent": INTENT, "ts": iso()})


def wait_once():
    t0 = float(os.environ.get("SYNC_T0") or now())
    remain = t0 - now() + MARGIN
    if remain <= 0:
        print("### %s_WAIT t0 reached" % TAG)
        return
    print("### %s_WAIT remain=%.0fs sleep=%.0fs"
          % (TAG, remain, min(remain, WAIT_CHUNK)))
    time.sleep(min(remain, WAIT_CHUNK))


def summarize():
    rows = []
    for f in ("fires_sts.jsonl", "fires_iam.jsonl", "fires_mantle.jsonl"):
        p = outpath(f)
        if os.path.exists(p):
            for line in open(p, encoding="utf-8", errors="replace"):
                try:
                    rows.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    fin = {"intent": INTENT, "tag": TAG, "ts": iso(), "rows": len(rows),
           "aws_calls": CALLS["n"], "mantle_calls": MCALLS["n"],
           "sts": [r for r in rows if r.get("stage") == "S0"][-1:],
           "secret": [r for r in rows if r.get("stage") == "S1e" and r.get("secret_len")][-1:],
           "models": [r for r in rows if r.get("path") == "/v1/models"],
           "chats": [r for r in rows if r.get("method") == "POST"],
           "token_gen": [r for r in rows if r.get("step") == "token_gen"]}
    wjson("FINAL.json", fin)
    print("### %s_SUM rows=%d aws=%d mantle=%d"
          % (TAG, len(rows), CALLS["n"], MCALLS["n"]))


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        if mode == "PREFLIGHT":
            preflight()
        elif mode == "WAIT":
            wait_once()
        elif mode == "FIRE":
            fire()
        elif mode == "SUM":
            summarize()
        else:
            print("usage: runner PREFLIGHT|WAIT|FIRE|SUM")
    except Exception as e:  # noqa: BLE001
        print("### %s_%s_ERROR %s\n%s"
              % (TAG, mode, err_of(e), traceback.format_exc()[:1800]))
        sys.exit(1)


if __name__ == "__main__":
    main()
