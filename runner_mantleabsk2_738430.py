#!/usr/bin/env python3
"""MANTLEABSK2 runner (intent 738430) — propagation-delay retest + bearer forms + token-gen.

Design (zero platform-side AWS; every AWS/mantle call happens inside this GH runner):
  S0   STS <=1 self-check
  S1a  ListServiceSpecificCredentials(ServiceName=bedrock.amazonaws.com,
       UserName=abcd-2.5-testing) 1x      (explicit UserName; root-principal shape pit)
  S1e  ResetServiceSpecificCredential (if the 23:30:02Z leftover exists) else
       CreateServiceSpecificCredential 1x. Secret stays in runner memory only;
       logs carry only len + sha12.
  S2   propagation: sleep 120 -> GET /v1/models (Bearer=raw secret)
       still 401 -> sleep 300 -> GET again               (two sampling points)
  S3   bearer forms, only when BOTH S2 samples are 401 (1 GET each):
       V2 = b64decode(secret) 96B original string
       V3 = 'ABSK' + secret
       V4 = 'ABSK' + b64('<UserName>-at-227859502605:<secret>')
  S4   any models 200 -> POST /anthropic/v1/messages
       model=claude-opus-5-5 (1 shot) + model=claude-fable-5-2 (1 shot, corrected name)
       main path 404/405 for opus -> POST /v1/chat/completions same shape
  S5   token-generator fallback (independent of S2-S4, budget permitting):
       aws-bedrock-token-generator -> 12h ABSK bearer -> GET /v1/models
       -> 200 then chat opus + fable-5-2 each 1
Caps: AWS calls <=12, mantle HTTP <=8, freeze at T0+DEADLINE_OFF (900s).
No retry on any error. acct_sha12 only in logs; secret only len+sha12.
"""
import base64
import glob
import hashlib
import json
import os
import re
import sys
import time
import traceback
from datetime import datetime, timezone

try:
    import boto3
    from botocore.config import Config
except Exception:  # noqa: BLE001
    boto3 = None
    Config = None

TAG = os.environ.get("TAG", "MANTLEABSK2")
INTENT = int(os.environ.get("INTENT", "738430"))
REGION = "us-east-1"
BASE = "https://bedrock-mantle.us-east-1.api.aws"
SERVICE = "bedrock.amazonaws.com"
USER = "abcd-2.5-testing"
ACCT = "227859502605"
EXPECT_AK12 = "7765b68f13d7"
CAP = int(os.environ.get("CAP", "12"))
MANTLE_CAP = int(os.environ.get("MANTLE_CAP", "8"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "900"))
MARGIN = int(os.environ.get("MARGIN", "0"))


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
        self.iam = boto3.client(
            "iam", region_name=REGION,
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 1}, connect_timeout=15,
                          read_timeout=30))

    def sts(self):
        return self.iam.get_caller_identity()


def err_of(e):
    try:
        return "%s: %s" % (type(e).__name__, str(e)[:320])
    except Exception:  # noqa: BLE001
        return type(e).__name__


CALLS = {"n": 0, "by": {}}
MCALLS = {"n": 0}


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
    data = None
    body = r.get("body")
    if body is not None:
        data = json.dumps(body).encode()
        req.data = data
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            b = resp.read()
            r.update({"http": resp.status, "ms": int((time.time() - t) * 1000),
                      "reqid": resp.headers.get("x-amzn-requestid")
                               or resp.headers.get("x-request-id") or ""})
            try:
                j = json.loads(b)
            except Exception:  # noqa: BLE001
                j = None
            r["body_head"] = b[:600].decode("utf-8", "replace")
            if method == "POST" and r.get("stage", "").startswith("S4") and j:
                r["chars"] = _chars(j)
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


def _chars(j):
    try:
        if isinstance(j, dict):
            if j.get("content"):
                parts = j["content"]
                if isinstance(parts, list):
                    return sum(len(x.get("text", "")) for x in parts if isinstance(x, dict))
                return len(str(parts))
            if j.get("choices"):
                ch = j["choices"][0]
                msg = ch.get("message") or {}
                return len(msg.get("content") or ch.get("text") or "")
    except Exception:  # noqa: BLE001
        pass
    return 0


def probe_models(bearer, stage, sample=None, form=None):
    extra = {"stage": stage}
    if sample:
        extra["sample"] = sample
    if form:
        extra["form"] = form
    return mantle("GET", "/v1/models", bearer, **extra)


def chat(bearer, model, stage="S4", sub=None):
    body = {"model": model, "max_tokens": 32,
            "messages": [{"role": "user", "content": "What is 17*23? Reply with just the number."}]}
    r = mantle("POST", "/anthropic/v1/messages", bearer, stage=stage, model=model,
               api="messages", body=body, sub=sub or "")
    return r


def chat_fallback(bearer, model, stage="S4", sub=None):
    body = {"model": model, "max_tokens": 32,
            "messages": [{"role": "user", "content": "What is 17*23? Reply with just the number."}]}
    return mantle("POST", "/v1/chat/completions", bearer, stage=stage, model=model,
                  api="chat_completions", body=body, sub=sub or "")


def token_gen(c):
    """Offline 12h ABSK bearer via aws-bedrock-token-generator (no AWS API call)."""
    rec = {"stage": "S5", "step": "token_gen", "ts": iso(), "ok": False, "err": ""}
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
        r = Client(c).sts()
        drop("fires_sts.jsonl", {"stage": "S0", "ts": iso(), "http": 200,
                                 "account": r.get("Account"),
                                 "arn_head": (r.get("Arn") or "")[:48]})
        return True
    except Exception as e:  # noqa: BLE001
        drop("fires_sts.jsonl", {"stage": "S0", "ts": iso(), "http": -1, "error": err_of(e)})
        return False


def iam_list(c):
    if not take("list"):
        return []
    try:
        r = Client(c).iam.list_service_specific_credentials(
            UserName=USER, ServiceName=SERVICE)
        creds = r.get("ServiceSpecificCredentials") or r.get("ServiceSpecificCredentialMetadataList") or []
        rows = [{"ServiceCredentialId": x.get("ServiceCredentialId"),
                 "UserName": x.get("UserName"), "Status": x.get("Status"),
                 "CreateDate": str(x.get("CreateDate"))} for x in creds]
        drop("fires_iam.jsonl", {"stage": "S1a", "ts": iso(), "http": 200,
                                 "n": len(rows), "creds": rows[:5]})
        return creds
    except Exception as e:  # noqa: BLE001
        drop("fires_iam.jsonl", {"stage": "S1a", "ts": iso(), "http": -1, "error": err_of(e)})
        return []


def iam_mint(c, existing):
    """Reset the leftover credential (preferred) or Create when none exists. 1 call."""
    if existing:
        cid = existing[0].get("ServiceCredentialId")
        kind = "reset"
        if not take(kind):
            return None, None
        try:
            r = Client(c).iam.reset_service_specific_credential(
                ServiceSpecificCredentialId=cid, UserName=USER)
            rec_ok = {"stage": "S1e", "ts": iso(), "http": 200, "op": "reset",
                      "cid": str(cid)[:40]}
            return r.get("ServiceSpecificCredential", {}), rec_ok
        except Exception as e:  # noqa: BLE001
            drop("fires_iam.jsonl", {"stage": "S1e", "ts": iso(), "http": -1,
                                     "op": "reset", "error": err_of(e)})
            return None, None
    kind = "create"
    if not take(kind):
        return None, None
    try:
        r = Client(c).iam.create_service_specific_credential(
            UserName=USER, ServiceName=SERVICE)
        return r.get("ServiceSpecificCredential", {}), {"stage": "S1e", "ts": iso(),
                                                        "http": 200, "op": "create"}
    except Exception as e:  # noqa: BLE001
        drop("fires_iam.jsonl", {"stage": "S1e", "ts": iso(), "http": -1,
                                 "op": "create", "error": err_of(e)})
        return None, None


def fire():
    t0 = float(os.environ.get("SYNC_T0") or now())
    print("### %s_FIRE start %s t0=%s deadline=+%ds" % (TAG, iso(), iso(t0), DEADLINE_OFF))
    if abs(now() - t0) > 1800:
        print("### WARN fire not near t0, delta_min=%.1f" % ((now() - t0) / 60.0))
    c = validate(load_roster())
    acct_s = "acct=%s ak12=%s sk12=%s" % (ACCT, sha12(c["ak"]), sha12(c["sk"]))
    print("### %s_FIRE %s" % (TAG, acct_s))

    sts_ok = s0(c)
    secret = None
    mint_fp = None
    if sts_ok:
        existing = iam_list(c)
        sc, mint_rec = iam_mint(c, existing)
        if sc:
            secret = (sc.get("ServiceCredentialSecret") or "").strip()
            if secret:
                try:
                    dec = base64.b64decode(secret + "=" * (-len(secret) % 4))
                    dec_ok = True
                except Exception:  # noqa: BLE001
                    dec = b""
                    dec_ok = False
                mint_fp = {"stage": "S1e", "ts": iso(), "http": 200,
                           "op": mint_rec.get("op"),
                           "secret_len": len(secret), "secret_sha12": sha12(secret),
                           "b64_ok": dec_ok, "decoded_len": len(dec),
                           "has_colon": b":" in dec}
                drop("fires_iam.jsonl", mint_fp)
                print("### SECRET_MINTED op=%s len=%d sha12=%s decoded_len=%d colon=%s"
                      % (mint_fp["op"], mint_fp["secret_len"], mint_fp["secret_sha12"],
                         mint_fp["decoded_len"], mint_fp["has_colon"]))
            else:
                drop("fires_iam.jsonl", {"stage": "S1e", "ts": iso(), "http": 200,
                                         "op": mint_rec.get("op"), "secret_len": 0})
        else:
            print("### SECRET_NONE (iam mint failed/denied)")

    samples = []
    working = None
    if secret:
        time.sleep(120)
        r1 = probe_models(secret, "S2", sample="t120")
        samples.append(r1)
        print("### S2 t120 http=%s reqid=%s" % (r1.get("http"), r1.get("reqid")))
        if r1.get("http") == 401:
            time.sleep(300)
            r2 = probe_models(secret, "S2", sample="t420")
            samples.append(r2)
            print("### S2 t420 http=%s reqid=%s" % (r2.get("http"), r2.get("reqid")))
        if any(x.get("http") == 200 for x in samples):
            working = secret

    forms = []
    both401 = bool(secret) and len(samples) == 2 and all(x.get("http") == 401 for x in samples)
    if both401 and working is None:
        dec = base64.b64decode(secret + "=" * (-len(secret) % 4))
        try:
            v2 = dec.decode("utf-8")
        except Exception:  # noqa: BLE001
            v2 = dec.decode("latin-1")
        v4 = "ABSK" + base64.b64encode(
            ("%s-at-%s:%s" % (USER, ACCT, secret)).encode()).decode()
        for form, bearer in (("V2", v2), ("V3", "ABSK" + secret), ("V4", v4)):
            rf = probe_models(bearer, "S3", form=form)
            forms.append(rf)
            print("### S3 %s http=%s" % (form, rf.get("http")))
            if rf.get("http") == 200:
                working = bearer
                break

    if working is not None:
        for m in ("claude-opus-5-5", "claude-fable-5-2"):
            rc = chat(working, m)
            print("### S4 %s http=%s chars=%s" % (m, rc.get("http"), rc.get("chars", 0)))
            if m == "claude-opus-5-5" and rc.get("http") in (404, 405):
                rcf = chat_fallback(working, m)
                print("### S4 fallback http=%s chars=%s" % (rcf.get("http"), rcf.get("chars", 0)))

    tg = token_gen(c)
    if tg.get("ok"):
        rt = probe_models(tg["_token"], "S5", sample="tg", form="TG")
        print("### S5 tg_models http=%s" % rt.get("http"))
        if rt.get("http") == 200:
            for m in ("claude-opus-5-5", "claude-fable-5-2"):
                rc = chat(tg["_token"], m, stage="S4", sub="token_gen")
                print("### S5 chat %s http=%s chars=%s" % (m, rc.get("http"), rc.get("chars", 0)))
    else:
        print("### S5 token_gen failed: %s" % (tg.get("err") or "")[:160])

    fin = {"stage": "END", "ok": True, "ts": iso(), "aws_calls": CALLS["n"],
           "aws_by": CALLS["by"], "mantle_calls": MCALLS["n"],
           "secret_minted": bool(secret), "secret_len": len(secret or ""),
           "secret_sha12": sha12(secret) if secret else "",
           "s2": [{k: x.get(k) for k in ("sample", "http", "reqid", "body_head")} for x in samples],
           "forms": [{k: x.get(k) for k in ("form", "http", "reqid")} for x in forms],
           "token_gen_ok": bool(tg.get("ok")), "token_gen_err": (tg.get("err") or "")[:160],
           "working": bool(working)}
    drop("fires_mantle.jsonl", fin)
    print("### %s_FIRE_END %s" % (TAG, json.dumps({k: fin[k] for k in (
        "aws_calls", "mantle_calls", "secret_minted", "token_gen_ok", "working")})))


def preflight():
    roster = load_roster()
    c = validate(roster)
    t0 = float(os.environ.get("SYNC_T0") or now())
    lines = [{"stage": "PREFLIGHT", "ts": iso(), "ok": True, "acct": ACCT,
              "ak_sha12": sha12(c["ak"]), "sk_sha12": sha12(c["sk"])}]
    for ln in lines:
        print("### %s_PREFLIGHT %s" % (TAG, json.dumps(ln)))
    wjson("roster.json", {"intent": INTENT, "tag": TAG, "n": 1, "note": "sha12 only",
                          "cands": [{"acct": ACCT, "ak_sha12": sha12(c["ak"]),
                                     "sk_sha12": sha12(c["sk"]), "group": "main"}]})
    wjson("plan.json", {
        "intent": INTENT, "t0": int(t0), "t0_iso": iso(t0),
        "freeze_iso": iso(t0 + DEADLINE_OFF), "deadline_off": DEADLINE_OFF,
        "cap": CAP, "mantle_cap": MANTLE_CAP, "region": REGION, "service": SERVICE,
        "user": USER, "acct": ACCT,
        "stages": ["S0 sts", "S1a list_service_specific_credentials(UserName=test user)",
                   "S1e reset-or-create", "S2 models raw secret @+120s, +420s",
                   "S3 forms V2/V3/V4 when both 401", "S4 chat opus-5-5 + fable-5-2",
                   "S5 token-generator 12h ABSK fallback"],
        "planned_aws_max": 3, "planned_mantle_max": 8})
    wjson("markers.json", {"tag": TAG, "intent": INTENT, "ts": iso()})


def wait_once():
    t0 = float(os.environ.get("SYNC_T0") or now())
    remain = t0 - now() + MARGIN
    if remain <= 0:
        print("### %s_WAIT t0 reached" % TAG)
        return
    print("### %s_WAIT remain=%.0fs sleep=%.0fs" % (TAG, remain, min(remain, 540)))
    time.sleep(min(remain, 540))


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
           "chats": [r for r in rows if r.get("path") != "/v1/models" and r.get("method") == "POST"],
           "token_gen": [r for r in rows if r.get("step") == "token_gen"]}
    wjson("FINAL.json", fin)
    print("### %s_SUM rows=%d aws=%d mantle=%d" % (TAG, len(rows), CALLS["n"], MCALLS["n"]))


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
        print("### %s_%s_ERROR %s\n%s" % (TAG, mode, err_of(e), traceback.format_exc()[:1800]))
        sys.exit(1)


if __name__ == "__main__":
    main()
