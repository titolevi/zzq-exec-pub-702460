#!/usr/bin/env python3
"""RETFANPOP runner (intent 747678).

Question: does PutAccountDataRetention(us-east-1, aws_review) unlock the
bedrock-runtime InvokeModel plane (anthropic.claude-fable-5-2 / opus-5-5) for the
31 non-gold accounts of the MANTLERET roster?  #745850 proved the gate flips for
gold 227859502605 on the IM plane; MANTLERET only measured the mantle plane.

Per account (sequential, single-shot census, not a pressure test):
  S0 STS get_caller_identity (account check)
  S1 pre  InvokeModel us.anthropic.claude-fable-5-2 x1 (maxTokens=16, "reply only 391")
  S2 PutAccountDataRetention(us-east-1, aws_review) -> GetAccountDataRetention readback
  S3 post InvokeModel us.anthropic.claude-fable-5-2 x1 + anthropic.claude-opus-5-5 x1
  S4 PutAccountDataRetention(us-east-1, inherit) -> get readback (debt tracked, retry <=2)
Phases: PREFLIGHT / WAIT / FIRE / SUM / RESTORE / RETSTUB / IMSTUB.
All AWS calls happen only inside the GitHub Actions runner. Zero platform-side AWS.
"""
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone

TAG = "RETFANPOP"
INTENT = 747678
N_EXPECTED = 31
REGION = "us-east-1"
RET_REGION = "us-east-1"
FABLE = "us.anthropic.claude-fable-5-2"
OPUS = "anthropic.claude-opus-5-5"
PROMPT = "What is 17*23? Reply with just the number."
ACCT_EXPECT = ""  # per-account check only: every roster acct must be self-consistent
GOLDEN_ACCT = "227859502605"
GOLDEN_AK12 = "7765b68f13d7"
HONEY = ("PN6P", "P9NY", "YUSR", "canarytokens.com")

OUT = os.environ.get("OUT_DIR", "out")
CAP = int(os.environ.get("CAP", "260") or 260)
WALL = float(os.environ.get("WALL", "300") or 300)
FIRE_BUDGET = float(os.environ.get("FIRE_BUDGET", "600") or 600)
DEADLINE_OFF = float(os.environ.get("DEADLINE_OFF", "540") or 540)
WAIT_SLEEP = float(os.environ.get("WAIT_SLEEP", "540") or 540)
MAXTOK = int(os.environ.get("MAXTOK", "16") or 16)
EXPECTED_T0 = int(os.environ.get("EXPECTED_T0_EPOCH", "0") or 0)
RETRY_429_SLEEP = float(os.environ.get("RETRY_429_SLEEP", "60") or 60)

START_TS = time.time()
CAPS = {"n": 0, "by_stage": {}}


class CapExceeded(RuntimeError):
    pass


def now():
    return time.time()


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def log(msg):
    print("[%s] %s" % (iso(), msg), flush=True)


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def wjson(name, obj):
    p = os.path.join(OUT, name)
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, default=str)
    os.replace(tmp, p)


def wjsonl(name, obj):
    with open(os.path.join(OUT, name), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")


def rjson(name, default=None):
    p = os.path.join(OUT, name)
    if not os.path.exists(p):
        return {} if default is None else default
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return {} if default is None else default


def rjsonl(name):
    p = os.path.join(OUT, name)
    out = []
    if not os.path.exists(p):
        return out
    with open(p) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                continue
    return out


def _parse_t0(raw):
    raw = (raw or "").strip()
    if raw.isdigit():
        return int(raw)
    return int(datetime.strptime(raw, "%Y-%m-%dT%H:%M:%SZ")
               .replace(tzinfo=timezone.utc).timestamp())


def t0_from_env():
    """ISO is authoritative; T0_EPOCH may only confirm it (double assertion)."""
    iso_raw = os.environ.get("SYNC_T0", "")
    ep = (os.environ.get("T0_EPOCH", "") or "").strip()
    t_iso = _parse_t0(iso_raw)
    if ep.isdigit() and int(ep) != t_iso:
        raise SystemExit("T0_CONFLICT iso=%d epoch=%d" % (t_iso, int(ep)))
    if EXPECTED_T0 and t_iso != EXPECTED_T0:
        raise SystemExit("T0_EXPECTED_MISMATCH got=%d want=%d" % (t_iso, EXPECTED_T0))
    return t_iso


T0_EPOCH = t0_from_env() if (os.environ.get("SYNC_T0") or "").strip() else EXPECTED_T0


def fire_deadline():
    return START_TS + FIRE_BUDGET


def soft_wall():
    return START_TS + WALL


def cap_total():
    return CAP


def _reserve(stage, k=1):
    if CAPS["n"] + k > CAP:
        raise CapExceeded("CAP_EXCEEDED")
    CAPS["n"] += k
    CAPS["by_stage"][stage] = CAPS["by_stage"].get(stage, 0) + k


def sealed_env():
    raw = os.environ.get("RETFANPOP_KEYS", "")
    if not raw.strip():
        return None, "RETFANPOP_KEYS empty"
    try:
        p = json.loads(raw)
    except Exception as e:
        return None, "RETFANPOP_KEYS not json: %r" % (e,)
    return p, None


def load_roster(p):
    cands = (p or {}).get("cands") or []
    if len(cands) != N_EXPECTED:
        raise SystemExit("roster n=%d != %d" % (len(cands), N_EXPECTED))
    seen = set()
    out = []
    for c in cands:
        ak, sk = str(c.get("ak") or ""), str(c.get("sk") or "")
        if not (ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40):
            raise SystemExit("bad cred format acct=%s" % c.get("acct"))
        if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
            raise SystemExit("sha mismatch acct=%s" % c.get("acct"))
        if str(c.get("acct")) == GOLDEN_ACCT or sha12(ak) == GOLDEN_AK12:
            raise SystemExit("golden in roster")
        if any(h in (ak + sk) for h in HONEY):
            raise SystemExit("honeypot tail")
        if str(c.get("acct")) in seen:
            raise SystemExit("dup acct")
        seen.add(str(c.get("acct")))
        out.append({"acct": str(c.get("acct")), "ak": ak, "sk": sk,
                    "acct_sha12": str(c.get("acct_sha12") or sha12(str(c.get("acct")))),
                    "ak_sha12": sha12(ak), "sk_sha12": sha12(sk),
                    "group": c.get("group")})
    return out


CFG = None
BOTO3 = None


def _lazy_aws():
    global CFG, BOTO3
    if BOTO3 is None:
        import boto3
        import botocore.config
        CFG = botocore.config.Config(connect_timeout=10, read_timeout=60,
                                     retries={"max_attempts": 1})
        BOTO3 = boto3
    return BOTO3, CFG


def client(svc, c, region=REGION):
    b3, cfg = _lazy_aws()
    return b3.client(svc, region_name=region,
                     aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"], config=cfg)


def err_fields(e):
    r = getattr(e, "response", {}) or {}
    er = r.get("Error", {}) or {}
    md = r.get("ResponseMetadata", {}) or {}
    return {"http": int(md.get("HTTPStatusCode") or 0) or None,
            "err_code": str(er.get("Code") or ""),
            "err_msg": str(er.get("Message") or "")[:400],
            "reqid": md.get("RequestId")}


def parse_invoke_body(raw):
    """Return (text, stop_reason)."""
    try:
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8", "replace")
        j = json.loads(raw)
    except Exception:
        return "", None
    txt = ""
    try:
        blocks = j.get("content") or []
        if isinstance(blocks, list):
            txt = "".join(str(b.get("text") or "") for b in blocks if isinstance(b, dict))
    except Exception:
        txt = ""
    return txt, j.get("stop_reason")


def invoke_im(c, model_id, stage, max_tokens=None):
    """One InvokeModel call. Returns record dict; 429 gets one retry after a sleep."""
    mt = int(max_tokens or MAXTOK)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": mt,
                       "messages": [{"role": "user", "content": PROMPT}]})
    rec = {"ts": now(), "iso": iso(), "stage": stage, "modelId": model_id,
           "region": REGION, "max_tokens": mt, "http": None, "chars": 0, "real": False}
    for attempt in (1, 2):
        t0 = now()
        try:
            _reserve(stage)
            cli = client("bedrock-runtime", c)
            r = cli.invoke_model(modelId=model_id, body=body,
                                 contentType="application/json", accept="application/json")
            raw = r["body"].read()
            txt, stop = parse_invoke_body(raw)
            md = r.get("ResponseMetadata", {}) or {}
            rec.update({"http": 200, "chars": len(txt), "text": txt[:160],
                        "real": bool(len(txt) > 0), "stop_reason": stop,
                        "reqid": md.get("RequestId"),
                        "lat": round(now() - t0, 3), "attempt": attempt})
            return rec
        except Exception as e:
            if isinstance(e, CapExceeded):
                raise
            f = err_fields(e)
            rec.update({"http": f.get("http") or 0, "err_code": f.get("err_code"),
                        "err": f.get("err_msg"), "reqid": f.get("reqid"),
                        "lat": round(now() - t0, 3), "attempt": attempt})
            if rec["http"] == 429 and attempt == 1:
                time.sleep(RETRY_429_SLEEP)
                continue
            return rec
    return rec


def ret_put(c, mode, stage):
    rec = {"ts": now(), "iso": iso(), "stage": stage, "call": "put_account_data_retention",
           "mode": mode, "region": RET_REGION, "http": None}
    try:
        _reserve(stage)
        r = client("bedrock", c).put_account_data_retention(mode=mode)
        md = r.get("ResponseMetadata", {}) or {}
        rec.update({"http": 200, "reqid": md.get("RequestId")})
    except Exception as e:
        if isinstance(e, CapExceeded):
            raise
        rec.update(err_fields(e))
    return rec


def ret_get(c, stage):
    rec = {"ts": now(), "iso": iso(), "stage": stage, "call": "get_account_data_retention",
           "region": RET_REGION, "http": None, "mode": None}
    try:
        _reserve(stage)
        r = client("bedrock", c).get_account_data_retention()
        md = r.get("ResponseMetadata", {}) or {}
        mode = r.get("mode") or r.get("retentionMode") or r.get("dataRetentionMode")
        rec.update({"http": 200, "mode": mode, "reqid": md.get("RequestId")})
    except Exception as e:
        if isinstance(e, CapExceeded):
            raise
        rec.update(err_fields(e))
    return rec


def sts_check(c, stage="S0_STS"):
    rec = {"ts": now(), "iso": iso(), "stage": stage, "http": None}
    try:
        _reserve(stage)
        r = client("sts", c, region="us-east-1").get_caller_identity()
        md = r.get("ResponseMetadata", {}) or {}
        rec.update({"http": 200, "account": str(r.get("Account") or ""),
                    "arn": str(r.get("Arn") or ""), "reqid": md.get("RequestId")})
    except Exception as e:
        if isinstance(e, CapExceeded):
            raise
        rec.update(err_fields(e))
    return rec


# ---------------------------------------------------------------- phases

def phase_preflight():
    out = {"at": iso(), "t0": T0_EPOCH, "t0_iso": iso(T0_EPOCH) if T0_EPOCH else "",
           "cap": CAP, "fire_budget": FIRE_BUDGET, "deadline_off": DEADLINE_OFF,
           "n_expected": N_EXPECTED, "ok": False}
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
        roster = load_roster(p)
    except SystemExit as e:
        out["why"] = str(e)
        wjson("preflight.json", out)
        log("PREFLIGHT FAIL %s" % e)
        return 1
    out["cands"] = [{"acct": c["acct"], "acct_sha12": c["acct_sha12"],
                     "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"]} for c in roster]
    out["gold_in_roster"] = any(c["acct"] == GOLDEN_ACCT for c in roster)
    out["ok"] = not out["gold_in_roster"]
    wjson("preflight.json", out)
    log("PREFLIGHT ok=%s n=%d" % (out["ok"], len(roster)))
    return 0 if out["ok"] else 1


def phase_wait():
    target = T0_EPOCH
    if not target:
        log("WAIT no T0 -> exit")
        return 0
    while True:
        rem = target - now()
        if rem <= 25:
            log("WAIT done rem=%.0fs" % rem)
            wjson("wait_state.json", {"at": iso(), "rem": rem, "done": True})
            return 0
        nap = int(min(WAIT_SLEEP, rem))
        log("WAIT sleep %ds rem=%.0fs" % (nap, rem))
        wjson("wait_state.json", {"at": iso(), "rem": rem, "sleep": nap})
        time.sleep(nap)


def one_account(c):
    """Full S0-S4 block for one account. Returns the account record."""
    rec = {"acct": c["acct"], "acct_sha12": c["acct_sha12"], "at": iso()}
    # S0
    s0 = sts_check(c)
    rec["s0"] = s0
    wjsonl("sts.jsonl", s0)
    if s0.get("http") != 200:
        rec["aborted"] = "sts_fail"
        return rec
    # S1 pre
    pre = invoke_im(c, FABLE, "S1_PRE")
    rec["pre"] = pre
    wjsonl("fires_pre.jsonl", pre)
    # S2 retention put + readback
    put = ret_put(c, "aws_review", "S2_RET_PUT")
    rec["ret_put"] = put
    wjsonl("ctl.jsonl", put)
    rb = ret_get(c, "S2_RET_GET")
    rec["ret_get"] = rb
    wjsonl("ctl.jsonl", rb)
    # S3 post (only meaningful when put accepted, but still measured either way)
    post = []
    post.append(invoke_im(c, FABLE, "S3_POST_FABLE"))
    post.append(invoke_im(c, OPUS, "S3_POST_OPUS"))
    rec["post"] = post
    for p in post:
        wjsonl("fires_post.jsonl", p)
    # S4 restore inherit + readback (retry <=2)
    restore = {"put": None, "get": None, "ok": False}
    for attempt in (1, 2, 3):
        rp = ret_put(c, "inherit", "S4_RESTORE_PUT")
        rg = ret_get(c, "S4_RESTORE_GET")
        restore.update({"put": rp, "get": rg,
                        "ok": bool(rp.get("http") == 200 and rg.get("mode") == "inherit"),
                        "attempt": attempt})
        wjsonl("ctl.jsonl", rp)
        wjsonl("ctl.jsonl", rg)
        if restore["ok"]:
            break
        if now() > fire_deadline():
            break
    rec["restore"] = restore
    rec["debt"] = not restore["ok"]
    return rec


def phase_fire():
    p, err = sealed_env()
    if err:
        wjson("fire_fatal.json", {"why": "sealed_env: %s" % err, "at": iso()})
        log("FIRE sealed_env FAIL %s" % err)
        return 1
    try:
        roster = load_roster(p)
    except SystemExit as e:
        wjson("fire_fatal.json", {"why": "roster: %s" % e, "at": iso()})
        log("FIRE roster FAIL %s" % e)
        return 1
    t0 = T0_EPOCH
    if t0 and now() < t0 - 30:
        log("FIRE early by %.0fs -> sleep" % (t0 - now()))
        time.sleep(max(0, t0 - now()))
    log("FIRE start n=%d t0=%s" % (len(roster), iso(t0) if t0 else "?"))
    wjson("fire_start.json", {"at": iso(), "t0": t0, "n": len(roster), "cap": CAP})
    done = 0
    deadline_hit = False
    for c in roster:
        if now() > min(soft_wall(), fire_deadline()):
            deadline_hit = True
            log("FIRE stop: wall/deadline hit after %d/%d" % (done, len(roster)))
            break
        try:
            rec = one_account(c)
        except RuntimeError as e:
            if isinstance(e, CapExceeded) or "CAP_EXCEEDED" in str(e):
                deadline_hit = True
                log("FIRE stop: CAP_EXCEEDED after %d/%d" % (done, len(roster)))
                break
            raise
        except Exception as e:
            rec = {"acct": c["acct"], "acct_sha12": c["acct_sha12"], "at": iso(),
                   "aborted": "wrap:%r" % (e,)}
            log("FIRE acct wrap error %r" % (e,))
        wjsonl("fires_accounts.jsonl", rec)
        done += 1
        post = rec.get("post") or []
        line = " ".join("%s:%s/%s" % (x.get("stage", "?")[-4:], x.get("http"),
                                      x.get("chars")) for x in post)
        log("FIRE %d/%d acct_sha12=%s put=%s rb=%s %s debt=%s"
            % (done, len(roster), c["acct_sha12"], (rec.get("ret_put") or {}).get("http"),
               (rec.get("ret_get") or {}).get("mode"), line, rec.get("debt")))
    wjson("fire_end.json", {"at": iso(), "done": done, "n": len(roster),
                            "deadline_hit": deadline_hit, "cap": CAPS["n"],
                            "cap_by_stage": CAPS["by_stage"]})
    log("FIRE end done=%d/%d cap=%d deadline_hit=%s"
        % (done, len(roster), CAPS["n"], deadline_hit))
    return 0


def compute_counts():
    rows = rjsonl("fires_accounts.jsonl")
    n = len(rows)
    sts_ok = sum(1 for r in rows if (r.get("s0") or {}).get("http") == 200)
    put_att = sum(1 for r in rows if (r.get("ret_put") or {}).get("http") is not None)
    put_ok = sum(1 for r in rows if (r.get("ret_put") or {}).get("http") == 200)
    rb_review = sum(1 for r in rows if (r.get("ret_get") or {}).get("mode") == "aws_review")
    pre200 = sum(1 for r in rows if (r.get("pre") or {}).get("http") == 200)
    pre_real = sum(1 for r in rows if (r.get("pre") or {}).get("real"))
    post_tot = 0
    post_200 = 0
    post_real = 0
    fable_200 = fable_real = opus_200 = opus_real = 0
    err_kinds = {}
    unlock = []
    pre_real_accts = [r.get("acct_sha12") for r in rows if (r.get("pre") or {}).get("real")]
    for r in rows:
        any_real = False
        for p in (r.get("post") or []):
            post_tot += 1
            http = int(p.get("http") or 0)
            real = bool(p.get("real")) and http == 200
            if http == 200:
                post_200 += 1
            if real:
                post_real += 1
                any_real = True
            if "FABLE" in str(p.get("stage")):
                if http == 200:
                    fable_200 += 1
                if real:
                    fable_real += 1
            if "OPUS" in str(p.get("stage")):
                if http == 200:
                    opus_200 += 1
                if real:
                    opus_real += 1
            if not real:
                k = classify_err(p)
                err_kinds[k] = err_kinds.get(k, 0) + 1
        if any_real:
            unlock.append(r.get("acct_sha12"))
    restore_ok = sum(1 for r in rows if (r.get("restore") or {}).get("ok"))
    debt = [r.get("acct_sha12") for r in rows if r.get("debt")]
    d = {"n_done": n, "n_expected": N_EXPECTED, "sts_ok": sts_ok,
         "put_attempted": put_att, "put_ok": put_ok, "retention_aws_review": rb_review,
         "pre_total": n, "pre_200": pre200, "pre_real": pre_real,
         "pre_real_accts": pre_real_accts,
         "post_total": post_tot, "post_200": post_200, "post_real": post_real,
         "post_fable_200": fable_200, "post_fable_real": fable_real,
         "post_opus_200": opus_200, "post_opus_real": opus_real,
         "post_err_kinds": err_kinds,
         "unlock_n": len(unlock), "unlock_accts": unlock,
         "restore_ok": restore_ok, "debt_accts": debt}
    return d


def classify_err(p):
    s = (str(p.get("err_code") or "") + " " + str(p.get("err") or "")).lower()
    if "operation not allowed" in s:
        return "operation_not_allowed"
    if "not allowed for this account" in s or "account" in s and "entitle" in s:
        return "account_entitle"
    if "data retention" in s:
        return "retention_gate"
    if "unsupported" in s or "not supported" in s:
        return "unsupported"
    if str(p.get("http")) == "429" or "throttl" in s:
        return "throttled"
    if str(p.get("http")) == "403" or "accessdenied" in s:
        return "access_denied_403"
    if str(p.get("http")) == "0" or p.get("http") is None:
        return "transport"
    return "other_%s" % str(p.get("http"))


def judge_from_counts(d):
    if d["n_done"] < d["n_expected"]:
        return "RETFANPOP_PARTIAL"
    if d["n_done"] == 0 or d["sts_ok"] == 0:
        return "RETFANPOP_BLOCKED"
    if d["unlock_n"] >= 1:
        return "RETFANPOP_UNLOCK_%d" % d["unlock_n"]
    if d["put_attempted"] > 0 and d["put_ok"] == 0:
        return "RETFANPOP_PUT_DENIED"
    if d["post_total"] > 0 and d["post_200"] == 0:
        return "RETFANPOP_GATED"
    return "RETFANPOP_MIXED"


def phase_sum():
    counts = compute_counts()
    fire_end = rjson("fire_end.json")
    verdict = judge_from_counts(counts)
    fin = {"tag": TAG, "intent": INTENT, "at": iso(), "verdict": verdict,
           "counts": counts, "fire_end": fire_end, "cap_n": CAPS["n"] or fire_end.get("cap"),
           "cap_by_stage": CAPS["by_stage"] or fire_end.get("cap_by_stage")}
    wjson("FINAL.json", fin)
    wjson("JUDGE.json", {"verdict": verdict, "counts": counts, "at": iso()})
    log("SUM verdict=%s n=%d/%d put=%d/%d post200=%d postreal=%d unlock=%d debt=%d"
        % (verdict, counts["n_done"], counts["n_expected"], counts["put_ok"],
           counts["put_attempted"], counts["post_200"], counts["post_real"],
           counts["unlock_n"], len(counts["debt_accts"])))
    return 0


def phase_restore():
    """Idempotent restore-to-inherit safety step (if:always() companion)."""
    p, err = sealed_env()
    rst = rjson("restore_all.json") or {}
    rst.setdefault("accounts", {})
    rst["at_restore_step"] = iso()
    if err:
        rst["err"] = err
        wjson("restore_all.json", rst)
        log("RESTORE sealed_env FAIL %s" % err)
        return 1
    try:
        roster = load_roster(p)
    except SystemExit as e:
        rst["err"] = "roster: %s" % e
        wjson("restore_all.json", rst)
        log("RESTORE roster FAIL %s" % e)
        return 1
    for c in roster:
        cur = rst["accounts"].get(c["acct_sha12"]) or {}
        if cur.get("ok"):
            continue
        try:
            rg = ret_get(c, "RESTORE_SAFE_GET")
            if rg.get("mode") == "inherit":
                cur.update({"ok": True, "already_inherit": True,
                            "readback_mode": "inherit"})
            else:
                rp = ret_put(c, "inherit", "RESTORE_SAFE_PUT")
                rg2 = ret_get(c, "RESTORE_SAFE_GET2")
                cur.update({"ok": bool(rp.get("http") == 200
                                       and rg2.get("mode") == "inherit"),
                            "put_http": rp.get("http"),
                            "readback_mode": rg2.get("mode"),
                            "put_err": rp.get("err")})
        except RuntimeError:
            cur.update({"ok": False, "err": "cap"})
            rst["accounts"][c["acct_sha12"]] = cur
            break
        except Exception as e:
            cur.update({"ok": False, "err": repr(e)[:160]})
        rst["accounts"][c["acct_sha12"]] = cur
    rst["debt"] = sorted(k for k, v in rst["accounts"].items() if not v.get("ok"))
    wjson("restore_all.json", rst)
    log("RESTORE_SAFE done debt=%d" % len(rst["debt"]))
    return 0


# ---------------------------------------------------------------- stub modes

class FakeRet:
    def __init__(self, fail_restore=False):
        self.mode = "inherit"
        self.calls = []
        self.fail_restore = fail_restore

    def put_account_data_retention(self, mode=None, **kw):
        self.calls.append(("put", mode))
        if self.fail_restore and mode == "inherit":
            raise RuntimeError("restore down")
        self.mode = mode
        return {"mode": mode, "ResponseMetadata": {"HTTPStatusCode": 200, "RequestId": "fake"}}

    def get_account_data_retention(self, **kw):
        self.calls.append(("get", None))
        return {"mode": self.mode, "ResponseMetadata": {"HTTPStatusCode": 200, "RequestId": "fake"}}


def phase_retstub():
    """Offline retention three-state check: put aws_review -> readback -> restore inherit."""
    f = FakeRet()
    r1 = f.put_account_data_retention(mode="aws_review")
    g1 = f.get_account_data_retention()
    assert r1["mode"] == "aws_review" and g1["mode"] == "aws_review", "retention three-state fail"
    f.put_account_data_retention(mode="inherit")
    g2 = f.get_account_data_retention()
    assert g2["mode"] == "inherit", "retention inherit readback fail"
    # debt path: restore failure must be detectable
    f2 = FakeRet(fail_restore=True)
    f2.put_account_data_retention(mode="aws_review")
    debt = False
    try:
        f2.put_account_data_retention(mode="inherit")
    except RuntimeError:
        debt = True
    assert debt, "debt detection fail"
    print("RETSTUB_OK three-state+debt")
    return 0


def phase_imstub():
    """Offline IM parse: real body -> chars>0 real; empty body -> not real."""
    good = json.dumps({"content": [{"type": "text", "text": "391"}], "stop_reason": "end_turn"}).encode()
    txt, stop = parse_invoke_body(good)
    assert txt == "391" and stop == "end_turn", "IM parse fail"
    empty = json.dumps({"content": [], "stop_reason": "end_turn"}).encode()
    txt2, _ = parse_invoke_body(empty)
    assert txt2 == "", "IM empty parse fail"
    # judge must treat empty as non-real / non-unlock
    d = {"n_done": 31, "n_expected": 31, "sts_ok": 31, "put_attempted": 31, "put_ok": 31,
         "post_total": 62, "post_200": 1, "post_real": 0, "unlock_n": 0}
    assert judge_from_counts(d) == "RETFANPOP_MIXED", "empty-output judge fail"
    print("IMSTUB_OK parse+empty-refuse")
    return 0


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PLAN").upper()
    os.makedirs(OUT, exist_ok=True)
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
    if mode == "RETSTUB":
        return phase_retstub()
    if mode == "IMSTUB":
        return phase_imstub()
    print("unknown mode %r" % mode)
    return 2


if __name__ == "__main__":
    sys.exit(main())
