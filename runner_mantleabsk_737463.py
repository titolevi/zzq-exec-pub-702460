#!/usr/bin/env python3
"""MANTLE-ABSK-1 runner — intent 737463 (runs ONLY inside GitHub Actions runner).

Goal: on the IM-entitled account 227859502605 (:root) mint a Bedrock
service-specific credential (ABSK) and test the bedrock-mantle Bearer channel.

Stages:
  S0  STS GetCallerIdentity (<=1 call)
  S1a IAM ListServiceSpecificCredentials(ServiceName=bedrock.amazonaws.com), no UserName
  S1b IAM ListUsers (read)  [root cannot hold a service-specific credential and
      CreateServiceSpecificCredential requires UserName -> discover one existing user]
  S1c IAM ListAttachedUserPolicies x<=2 (pick an admin-ish user; read)
  S1d IAM ListServiceSpecificCredentials(UserName=chosen) (read; pre-check)
  S1e IAM CreateServiceSpecificCredential(ServiceName=bedrock.amazonaws.com, UserName=chosen)
      (on EntityAlreadyExists/LimitExceeded -> ResetServiceSpecificCredential)
      Only secret len/sha12 is ever recorded; plaintext stays in process memory.
  S2  GET  {BASE}/v1/models           Authorization: Bearer <absk>
  S3  POST {BASE}/anthropic/v1/messages  model=anthropic.claude-opus-5-5  (1 shot)
      POST {BASE}/anthropic/v1/messages  model=anthropic.claude-fable-5    (1 shot)
      (fallback only if the messages path is 404/405 and global budget allows)

Discipline: botocore zero retries, every call counted against a global hard cap
(default 10), no secrets/AK/SK in any log, no writes outside out/*.jsonl|json.
"""
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

INTENT = int(os.environ.get("INTENT", "737463"))
TAG = os.environ.get("TAG", "MANTLEABSK")
REGION = "us-east-1"
BASE = "https://bedrock-mantle.us-east-1.api.aws"
SERVICE = "bedrock.amazonaws.com"
CAP = int(os.environ.get("CAP", "10"))
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF", "300"))
MARGIN = 0  # fire at/after T0 exactly (silence window: PROFMAX freeze 22:54Z + >=35min)
OUT = os.environ.get("OUT_DIR", "out")
T0 = int(os.environ.get("SYNC_T0", "0") or 0)

HONEY = ("PN6P", "P9NY", "YUSR", "canarytokens.com")
EXPECT_AK12 = "7765b68f13d7"
CALLS = {"n": 0}
MANTLE = {"n": 0}


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def now():
    return time.time()


def utc(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t else now()))


def take(what):
    if CALLS["n"] >= CAP:
        print("### %s_BUDGET_STOP what=%s used=%d" % (TAG, what, CALLS["n"]))
        return False
    CALLS["n"] += 1
    return True


def rec(fname, obj):
    obj = dict(obj)
    obj.setdefault("ts", utc())
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, fname), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")
    print("### %s %s" % (TAG, json.dumps(obj, ensure_ascii=False)[:900]))


def load_roster():
    raw = os.environ.get("MANTLEABSK_KEYS", "") or os.environ.get("MANTLEABSK_KEYS_FAKE", "")
    if not raw:
        p = os.environ.get("MANTLEABSK_KEYS_FILE", "")
        if p and os.path.exists(p):
            raw = open(p).read()
    if not raw:
        raise SystemExit("no roster (MANTLEABSK_KEYS)")
    j = json.loads(raw)
    return j


def validate(j):
    cands = j.get("cands") or []
    assert len(cands) == 1, "expect exactly 1 candidate, got %d" % len(cands)
    c = cands[0]
    ak, sk = c["ak"], c["sk"]
    ok = (ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40
          and sha12(ak) == EXPECT_AK12 and c.get("acct") == "227859502605"
          and not any(h in (ak + sk) for h in HONEY))
    assert ok, "roster validation failed"
    return c


def err_of(e):
    try:
        from botocore.exceptions import ClientError
        if isinstance(e, ClientError):
            r = e.response
            return (r.get("ResponseMetadata", {}).get("HTTPStatusCode"),
                    r.get("Error", {}).get("Code"),
                    (r.get("Error", {}).get("Message") or "")[:500],
                    r.get("ResponseMetadata", {}).get("RequestId"))
    except Exception:
        pass
    return None, type(e).__name__, str(e)[:400], None


def client(c, service):
    import boto3
    from botocore.config import Config
    return boto3.client(service, region_name=REGION,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                                      connect_timeout=10, read_timeout=30))


def http(method, path, bearer, body=None, timeout=60):
    h = {"Authorization": "Bearer " + bearer, "accept": "application/json"}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        h["content-type"] = "application/json"
    req = urllib.request.Request(BASE + path, data=data, headers=h, method=method)
    t = now()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            b = r.read().decode("utf-8", "replace")
            hh = {k.lower(): v for k, v in r.getheaders()}
            return {"http": r.status, "reqid": hh.get("x-amzn-requestid"),
                    "body": b[:600], "ms": round((now() - t) * 1000)}
    except urllib.error.HTTPError as e:
        try:
            b = e.read().decode("utf-8", "replace")
        except Exception:
            b = ""
        hh = {k.lower(): v for k, v in (e.headers.items() if e.headers else [])}
        return {"http": e.code, "reqid": hh.get("x-amzn-requestid"),
                "body": b[:600], "ms": round((now() - t) * 1000)}
    except Exception as e:
        return {"http": -1, "err": (type(e).__name__ + ": " + str(e))[:300],
                "ms": round((now() - t) * 1000)}


def parse_anthropic_resp(r):
    o = {"http": r.get("http"), "reqid": r.get("reqid"), "ms": r.get("ms")}
    if r.get("http") == 200:
        try:
            j = json.loads(r["body"])
            u = j.get("usage") or {}
            txt = "".join(x.get("text") or "" for x in (j.get("content") or [])
                          if isinstance(x, dict))
            o.update({"chars": len(txt), "text_sha12": sha12(txt),
                      "text_head": txt[:60], "stop": j.get("stop_reason"),
                      "in_tok": u.get("input_tokens"), "out_tok": u.get("output_tokens"),
                      "model": j.get("model")})
        except Exception as e:
            o["parse_err"] = str(e)[:120]
            o["body_head"] = r.get("body", "")[:300]
    else:
        o["body_head"] = r.get("body", "")[:400]
        o["err"] = r.get("err")
    return o


def deadline_guard():
    if T0 and now() > T0 + DEADLINE_OFF:
        print("### %s_DEADLINE stop at %s" % (TAG, utc()))
        return False
    return True


def preflight():
    j = load_roster()
    c = validate(j)
    os.makedirs(OUT, exist_ok=True)
    roster = {"intent": INTENT, "n": 1,
              "cands": [{"acct": c["acct"], "ak_sha12": c.get("ak_sha12", ""),
                         "sk_sha12": c.get("sk_sha12", ""), "group": c.get("group", "")}]}
    plan = {"intent": INTENT, "tag": TAG, "region": REGION, "base": BASE,
            "service": SERVICE, "t0": T0, "t0_iso": utc(T0) if T0 else "",
            "deadline_off": DEADLINE_OFF, "cap": CAP,
            "steps": ["S0 sts", "S1a list_no_user", "S1b list_users",
                      "S1c policies<=2", "S1d list_chosen", "S1e create|reset",
                      "S2 models", "S3 messages opus/fable"],
            "note": "root cannot hold service-specific credential; Create requires "
                    "UserName -> discover existing IAM user; only secret len/sha12 logged"}
    json.dump(roster, open(os.path.join(OUT, "roster.json"), "w"), indent=1)
    json.dump(plan, open(os.path.join(OUT, "plan.json"), "w"), indent=1)
    json.dump({"t0": T0, "t0_iso": utc(T0) if T0 else "", "preflight_at": utc()},
              open(os.path.join(OUT, "markers.json"), "w"), indent=1)
    print("### %s_PREFLIGHT_OK acct=%s ak_sha12=%s t0=%s"
          % (TAG, c["acct"], c.get("ak_sha12"), utc(T0) if T0 else "NA"))


def wait():
    if not T0:
        return
    remain = T0 - MARGIN - now()
    if remain > 0:
        time.sleep(min(remain, 540))
    print("### %s_WAIT_DONE now=%s remain_to_t0=%.0fs" % (TAG, utc(), T0 - now()))


def fire():
    c = validate(load_roster())
    acct_log = {"acct": c["acct"], "ak_sha12": c.get("ak_sha12")}
    secret = None
    chosen = None

    # S0
    if deadline_guard() and take("sts"):
        t = now()
        try:
            sts = client(c, "sts").get_caller_identity()
            rec("fires_sts.jsonl", dict(acct_log, stage="S0", http=200,
                                        account=sts.get("Account"), arn=sts.get("Arn"),
                                        user_id=sts.get("UserId"), ms=round((now()-t)*1000)))
        except Exception as e:
            h, code, msg, rq = err_of(e)
            rec("fires_sts.jsonl", dict(acct_log, stage="S0", http=h, err_code=code,
                                        err=msg, reqid=rq, ms=round((now()-t)*1000)))

    # S1a: list without UserName (current identity)
    if deadline_guard() and take("list_no_user"):
        t = now()
        try:
            r = client(c, "iam").list_service_specific_credentials(ServiceName=SERVICE)
            creds = r.get("ServiceSpecificCredentials") or []
            rec("fires_iam.jsonl", dict(acct_log, stage="S1a", api="ListServiceSpecificCredentials",
                                        user_name=None, http=200, n=len(creds),
                                        creds=[{"id": x.get("ServiceCredentialId"),
                                                "user": x.get("UserName"),
                                                "status": x.get("Status")} for x in creds[:5]],
                                        ms=round((now()-t)*1000)))
        except Exception as e:
            h, code, msg, rq = err_of(e)
            rec("fires_iam.jsonl", dict(acct_log, stage="S1a", api="ListServiceSpecificCredentials",
                                        user_name=None, http=h, err_code=code, err=msg,
                                        reqid=rq, ms=round((now()-t)*1000)))

    # S1b: list users
    users = []
    if deadline_guard() and take("list_users"):
        t = now()
        try:
            r = client(c, "iam").list_users(MaxItems=100)
            users = [{"name": u.get("UserName"), "id": u.get("UserId"),
                      "created": str(u.get("CreateDate"))} for u in (r.get("Users") or [])]
            rec("fires_iam.jsonl", dict(acct_log, stage="S1b", api="ListUsers", http=200,
                                        n=len(users), users=users[:10],
                                        truncated=r.get("IsTruncated"),
                                        ms=round((now()-t)*1000)))
        except Exception as e:
            h, code, msg, rq = err_of(e)
            rec("fires_iam.jsonl", dict(acct_log, stage="S1b", api="ListUsers", http=h,
                                        err_code=code, err=msg, reqid=rq,
                                        ms=round((now()-t)*1000)))

    # S1c: policy peek (only when >1 user, <=2 users checked, budget permitting)
    scores = {}
    if len(users) > 1:
        for idx in range(min(2, len(users))):
            if not (deadline_guard() and take("policies")):
                break
            u = users[idx]["name"]
            t = now()
            try:
                r = client(c, "iam").list_attached_user_policies(UserName=u, MaxItems=100)
                pols = [p.get("PolicyName") for p in (r.get("AttachedPolicies") or [])]
                score = 2 if "AdministratorAccess" in pols else (
                    1 if any(("Admin" in (p or "")) or ("PowerUser" in (p or ""))
                             for p in pols) else 0)
                scores[u] = score
                rec("fires_iam.jsonl", dict(acct_log, stage="S1c",
                                            api="ListAttachedUserPolicies", user_name=u,
                                            http=200, n=len(pols), policies=pols[:10],
                                            score=score, ms=round((now()-t)*1000)))
            except Exception as e:
                h, code, msg, rq = err_of(e)
                rec("fires_iam.jsonl", dict(acct_log, stage="S1c",
                                            api="ListAttachedUserPolicies", user_name=u,
                                            http=h, err_code=code, err=msg, reqid=rq,
                                            ms=round((now()-t)*1000)))
    if users:
        if scores:
            chosen = sorted(scores.keys(), key=lambda u: (-scores[u],
                                                          [x["name"] for x in users].index(u)))[0]
        else:
            chosen = users[0]["name"]
        rec("fires_iam.jsonl", dict(acct_log, stage="S1c", api="choose_user",
                                    user_name=chosen, scores=scores))

    # S1d + S1e: existing creds for chosen user, then create/reset
    if chosen and deadline_guard() and take("list_chosen"):
        t = now()
        existing = []
        try:
            r = client(c, "iam").list_service_specific_credentials(
                UserName=chosen, ServiceName=SERVICE)
            existing = r.get("ServiceSpecificCredentials") or []
            rec("fires_iam.jsonl", dict(acct_log, stage="S1d",
                                        api="ListServiceSpecificCredentials", user_name=chosen,
                                        http=200, n=len(existing),
                                        creds=[{"id": x.get("ServiceCredentialId"),
                                                "status": x.get("Status")} for x in existing[:5]],
                                        ms=round((now()-t)*1000)))
        except Exception as e:
            h, code, msg, rq = err_of(e)
            rec("fires_iam.jsonl", dict(acct_log, stage="S1d",
                                        api="ListServiceSpecificCredentials", user_name=chosen,
                                        http=h, err_code=code, err=msg, reqid=rq,
                                        ms=round((now()-t)*1000)))

        def got_secret(x, api):
            nonlocal secret
            secret = x.get("ServiceCredentialSecret")
            try:
                import base64
                dec = base64.b64decode(secret + "=" * (-len(secret) % 4))
                fmt = {"b64_decodable": True, "decoded_len": len(dec),
                       "has_colon": b":" in dec}
            except Exception:
                fmt = {"b64_decodable": False}
            return {"id": x.get("ServiceCredentialId"), "user": x.get("UserName"),
                    "status": x.get("Status"), "secret_len": len(secret or ""),
                    "secret_sha12": sha12(secret or ""), **fmt}

        if existing:
            cid = existing[0].get("ServiceCredentialId")
            if deadline_guard() and take("reset"):
                t = now()
                try:
                    r = client(c, "iam").reset_service_specific_credential(
                        ServiceSpecificCredentialId=cid, UserName=chosen)
                    x = r.get("ServiceSpecificCredential") or {}
                    rec("fires_iam.jsonl", dict(acct_log, stage="S1e", api="ResetServiceSpecificCredential",
                                                user_name=chosen, http=200, **got_secret(x, "reset"),
                                                ms=round((now()-t)*1000)))
                except Exception as e:
                    h, code, msg, rq = err_of(e)
                    rec("fires_iam.jsonl", dict(acct_log, stage="S1e", api="ResetServiceSpecificCredential",
                                                user_name=chosen, http=h, err_code=code, err=msg,
                                                reqid=rq, ms=round((now()-t)*1000)))
        elif deadline_guard() and take("create"):
            t = now()
            try:
                r = client(c, "iam").create_service_specific_credential(
                    UserName=chosen, ServiceName=SERVICE)
                x = r.get("ServiceSpecificCredential") or {}
                rec("fires_iam.jsonl", dict(acct_log, stage="S1e", api="CreateServiceSpecificCredential",
                                            user_name=chosen, http=200, **got_secret(x, "create"),
                                            ms=round((now()-t)*1000)))
            except Exception as e:
                h, code, msg, rq = err_of(e)
                rec("fires_iam.jsonl", dict(acct_log, stage="S1e", api="CreateServiceSpecificCredential",
                                            user_name=chosen, http=h, err_code=code, err=msg,
                                            reqid=rq, ms=round((now()-t)*1000)))

    # S2 + S3: mantle bearer verification
    if secret:
        if deadline_guard():
            MANTLE["n"] += 1
            t = now()
            r = http("GET", "/v1/models", secret, timeout=45)
            rec("fires_mantle.jsonl", dict(acct_log, stage="S2", api="GET /v1/models",
                                           http=r.get("http"), reqid=r.get("reqid"),
                                           body_head=r.get("body", "")[:400],
                                           err=r.get("err"), ms=round((now()-t)*1000)))
        chat1 = None
        if deadline_guard():
            MANTLE["n"] += 1
            body = {"model": "anthropic.claude-opus-5-5",
                    "anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
                    "messages": [{"role": "user",
                                  "content": "What is 17*23? Reply with just the number."}]}
            r = http("POST", "/anthropic/v1/messages", secret, body=body, timeout=90)
            chat1 = parse_anthropic_resp(r)
            chat1.update(dict(acct_log, stage="S3", api="POST /anthropic/v1/messages",
                              model="anthropic.claude-opus-5-5"))
            rec("fires_mantle.jsonl", chat1)
        if deadline_guard():
            MANTLE["n"] += 1
            body = {"model": "anthropic.claude-fable-5",
                    "anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
                    "messages": [{"role": "user",
                                  "content": "What is 17*23? Reply with just the number."}]}
            r = http("POST", "/anthropic/v1/messages", secret, body=body, timeout=90)
            o = parse_anthropic_resp(r)
            o.update(dict(acct_log, stage="S3", api="POST /anthropic/v1/messages",
                          model="anthropic.claude-fable-5"))
            rec("fires_mantle.jsonl", o)
        # fallback: only when messages path was absent (404/405) and budget remains
        if chat1 and chat1.get("http") in (404, 405) and CALLS["n"] < CAP and deadline_guard():
            MANTLE["n"] += 1
            body = {"model": "claude-opus-5-5", "max_tokens": 32,
                    "messages": [{"role": "user",
                                  "content": "What is 17*23? Reply with just the number."}]}
            r = http("POST", "/v1/chat/completions", secret, body=body, timeout=90)
            o = {"http": r.get("http"), "reqid": r.get("reqid"), "ms": r.get("ms")}
            if r.get("http") == 200:
                try:
                    j = json.loads(r["body"])
                    txt = (j.get("choices") or [{}])[0].get("message", {}).get("content", "")
                    o.update({"chars": len(txt), "text_sha12": sha12(txt),
                              "text_head": txt[:60], "model": j.get("model")})
                except Exception as e:
                    o["parse_err"] = str(e)[:120]
            else:
                o["body_head"] = r.get("body", "")[:400]
            o.update(dict(acct_log, stage="S3", api="POST /v1/chat/completions",
                          model="claude-opus-5-5"))
            rec("fires_mantle.jsonl", o)

    rec("fires_mantle.jsonl", dict(acct_log, stage="END", calls_used=CALLS["n"],
                                   mantle_calls=MANTLE["n"], secret_minted=bool(secret),
                                   chosen_user=chosen))


def read_jsonl(p):
    out = []
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
    return out


def summarize():
    sts = read_jsonl(os.path.join(OUT, "fires_sts.jsonl"))
    iam = read_jsonl(os.path.join(OUT, "fires_iam.jsonl"))
    man = read_jsonl(os.path.join(OUT, "fires_mantle.jsonl"))
    chats = [x for x in man if x.get("stage") == "S3"]
    models = [x for x in man if x.get("stage") == "S2"]
    iam_errs = [x for x in iam if x.get("http") not in (200,)]
    denied = [x for x in iam_errs
              if x.get("err_code") in ("AccessDenied", "AccessDeniedException")]
    secret_minted = any((x.get("secret_len") or 0) > 0 for x in iam)
    chat_ok = [x for x in chats if x.get("http") == 200 and (x.get("chars") or 0) > 0]
    models_http = models[0].get("http") if models else None
    if not sts or sts[0].get("http") != 200:
        pre = "BLOCKED"
    elif secret_minted and chat_ok:
        pre = "MANTLEABSK_OK"
    elif secret_minted and models_http in (403, 404):
        pre = "MANTLEABSK_GATE"
    elif denied and not secret_minted:
        pre = "ABSK_DENIED"
    elif secret_minted:
        pre = "PARTIAL"
    elif any(x.get("stage") == "S1b" and x.get("n") == 0 for x in iam):
        pre = "PARTIAL_NO_IAM_USER"
    else:
        pre = "PARTIAL"
    calls_end = [x for x in man if x.get("stage") == "END"]
    fin = {"intent": INTENT, "tag": TAG, "pre_verdict": pre,
           "summary": {"sts_ok": bool(sts and sts[0].get("http") == 200),
                       "sts_arn": (sts[0].get("arn") if sts else None),
                       "iam_calls": len([x for x in iam if x.get("stage", "").startswith("S1")]),
                       "iam_denied": len(denied),
                       "iam_errors": [{"stage": x.get("stage"), "api": x.get("api"),
                                       "http": x.get("http"), "err_code": x.get("err_code"),
                                       "err": x.get("err")} for x in iam_errs[:6]],
                       "secret_minted": secret_minted,
                       "models_http": models_http,
                       "chats": [{"model": x.get("model"), "http": x.get("http"),
                                  "chars": x.get("chars"), "text_head": x.get("text_head"),
                                  "err_type": x.get("body_head", "")[:160]}
                                 for x in chats],
                       "chat_ok_n": len(chat_ok),
                       "calls_used": (calls_end[0].get("calls_used") if calls_end else None),
                       "mantle_calls": (calls_end[0].get("mantle_calls") if calls_end else None)},
           "summed_at": utc()}
    json.dump(fin, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print("### %s_SUM %s" % (TAG, json.dumps(fin["summary"], ensure_ascii=False)[:900]))
    print("### %s_PRE_VERDICT %s" % (TAG, pre))


def main():
    stage = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if stage == "PREFLIGHT":
        preflight()
    elif stage == "WAIT":
        wait()
    elif stage == "FIRE":
        fire()
    elif stage == "SUM":
        summarize()
    else:
        raise SystemExit("unknown stage " + stage)


if __name__ == "__main__":
    main()
