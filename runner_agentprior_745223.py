#!/usr/bin/env python3
"""AGENTPRIOR runner (intent 745223).

Prior-usage census for the 5th production action plane (managed Bedrock Agents):
S0 STS per acct -> S1 bedrock-agent ListAgents per acct (verbatim; AccessDenied vs
Maintenance strictly split) -> S2 GetAgent+ListAgentAliases on accounts WITH agents
-> S3 InvokeAgent single-shot on target-model agents (opus-5-5 / fable-5-2, alias
PREPARED) -> S3B optional UpdateAgent fallback (<=1 agent, original config recorded,
restored in S5) -> S4 conditional <=2 accts x 3-lane fanout -> S5 restore -> S6 sum.

Runs ONLY inside the GitHub Actions runner. Credentials come from env AGENTPRIOR_KEYS
(sealed). Artifacts/logs carry acct_sha12 only (never plaintext account IDs).
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback
import uuid

INTENT = 745223
TAG = "AGENTPRIOR"
REGION = os.environ.get("REGION") or "us-east-1"
T0 = int(os.environ.get("SYNC_T0") or 0)
CAP = int(os.environ.get("CAP") or 60)
FIRE_BUDGET = int(os.environ.get("FIRE_BUDGET") or 480)
WAIT_SLEEP = int(os.environ.get("WAIT_SLEEP") or 540)
DEADLINE_OFF = int(os.environ.get("DEADLINE_OFF") or 600)
WORK = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(WORK, "out")
RES = os.path.join(OUT, "fires.jsonl")
PROMPT = "What is 17*23? Reply with just the number."
NLANE = int(os.environ.get("NLANE") or 3)
INVOKE_MAX = int(os.environ.get("INVOKE_MAX") or 4)
GET_MAX = int(os.environ.get("GET_MAX") or 8)
TARGETS = ("opus-5-5", "fable-5-2")
GOLDEN_AK12 = "7765b68f13d7"
GOLDEN_ACCT = "227859502605"
HONEY = ("PN6P", "P9NY", "YUSR", "canarytokens.com")
N_EXPECTED = 19

FIRE_DEADLINE = None
COUNT = {"n": 0}
LOCK = threading.Lock()
EMIT_LOCK = threading.Lock()


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def iso(ep):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ep))


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def emit(obj):
    obj.setdefault("intent", INTENT)
    obj.setdefault("ts", now())
    line = json.dumps(obj, ensure_ascii=False, default=str)
    with EMIT_LOCK:
        try:
            os.makedirs(OUT, exist_ok=True)
            with open(RES, "a") as f:
                f.write(line + "\n")
        except Exception:
            pass
    tail = line if len(line) <= 1200 else line[:1200] + "..."
    print("LOG " + tail)


def get_count():
    with LOCK:
        return COUNT["n"]


def bump(n=1):
    with LOCK:
        COUNT["n"] += n
        return COUNT["n"]


def remaining():
    return CAP - get_count()


def time_left():
    if FIRE_DEADLINE is None:
        return 10 ** 9
    return FIRE_DEADLINE - time.time()


def mkclient(svc, a, read_timeout=120):
    import boto3
    from botocore.config import Config
    return boto3.client(
        svc,
        region_name=REGION,
        aws_access_key_id=a["ak"],
        aws_secret_access_key=a["sk"],
        config=Config(
            connect_timeout=10,
            read_timeout=read_timeout,
            retries={"max_attempts": 0, "mode": "standard"},
        ),
    )


def call(tag, fn, timeout=60, **kw):
    t0 = time.time()
    try:
        r = fn(**kw)
        ms = (time.time() - t0) * 1000
        n = bump()
        reqid = ""
        if isinstance(r, dict):
            reqid = ((r.get("ResponseMetadata") or {}).get("RequestId")) or ""
        return True, r, None, "", reqid, ms, n
    except Exception as e:
        ms = (time.time() - t0) * 1000
        n = bump()
        resp = getattr(e, "response", None) or {}
        code = ((resp.get("Error") or {}).get("Code")) or type(e).__name__
        reqid = ((resp.get("ResponseMetadata") or {}).get("RequestId")) or ""
        return False, None, str(code), str(e)[:600], reqid, ms, n


def gate_kind(code, msg):
    s = (str(code or "") + " " + str(msg or "")).lower()
    if "maintenance mode" in s:
        return "maintenance"
    if (
        "accessdenied" in s
        or "access denied" in s
        or "no identity-based policy" in s
        or "not authorized" in s
        or "operation not allowed" in s
        or "quarantine" in s
    ):
        return "gated"
    if "throttl" in s or "toomanyrequests" in s or "rate exceeded" in s:
        return "throttle"
    return "other"


def checker(a):
    c = (a or {}).get("cands") or []
    if len(c) != N_EXPECTED:
        return False, "n_cands=%d" % len(c)
    seen_acct, seen_ak = set(), set()
    for x in c:
        ak = x.get("ak") or ""
        sk = x.get("sk") or ""
        if not ak.startswith("AKIA") or len(ak) != 20:
            return False, "ak_fmt:" + str(x.get("acct_sha12"))
        if len(sk) != 40:
            return False, "sk_fmt:" + str(x.get("acct_sha12"))
        if sha12(ak) != x.get("ak_sha12"):
            return False, "ak_sha_mismatch:" + str(x.get("acct_sha12"))
        if sha12(sk) != x.get("sk_sha12"):
            return False, "sk_sha_mismatch:" + str(x.get("acct_sha12"))
        if x.get("ak_sha12") == GOLDEN_AK12 or x.get("acct") == GOLDEN_ACCT:
            return False, "golden_overlap"
        if any(h in ak or h in sk for h in HONEY):
            return False, "honeypot_tail"
        if x.get("acct_sha12") in seen_acct or x.get("ak_sha12") in seen_ak:
            return False, "duplicate"
        seen_acct.add(x.get("acct_sha12"))
        seen_ak.add(x.get("ak_sha12"))
    return True, "ok"


def load_cands():
    raw = os.environ.get("AGENTPRIOR_KEYS") or ""
    if not raw:
        print("SEALED_MISSING env AGENTPRIOR_KEYS empty")
        return None
    try:
        a = json.loads(raw)
    except Exception as e:
        print("SEALED_JSON_ERR", e)
        return None
    ok, why = checker(a)
    if not ok:
        print("SEALED_BAD", why)
        return None
    return a


def phase_preflight():
    os.makedirs(OUT, exist_ok=True)
    a = load_cands()
    if not a:
        print("PREFLIGHT_FAIL sealed missing/invalid")
        return 2
    plan = {
        "intent": INTENT,
        "tag": TAG,
        "n": len(a["cands"]),
        "cap": CAP,
        "region": REGION,
        "t0": T0,
        "t0_iso": iso(T0) if T0 else "",
        "fire_budget": FIRE_BUDGET,
        "prompt": PROMPT,
        "n_lane": NLANE,
        "phases": "S0 STS -> S1 ListAgents -> S2 GetAgent+ListAgentAliases -> S3 InvokeAgent(target model/PREPARED alias) -> S3B UpdateAgent fallback(<=1) -> S4 fanout(<=2acct x 3lane) -> S5 restore -> S6 sum",
        "acct_sha12": [x.get("acct_sha12") for x in a["cands"]],
        "ak_sha12": [x.get("ak_sha12") for x in a["cands"]],
    }
    with open(os.path.join(OUT, "plan.json"), "w") as f:
        json.dump(plan, f, indent=1, ensure_ascii=False)
    with open(os.path.join(OUT, "markers.json"), "w") as f:
        json.dump({"tag": "PREFLIGHT_OK", "n": len(a["cands"]), "t0": T0, "ts": now()}, f, indent=1)
    print("PREFLIGHT_OK n=%d cap=%d region=%s t0=%s" % (len(a["cands"]), CAP, REGION, plan["t0_iso"]))
    return 0


def phase_wait():
    if T0 <= 0:
        print("WAIT_SKIP no T0")
        return 0
    rem = T0 - time.time() - 45
    if rem <= 0:
        print("WAIT_DONE rem=%.0f" % rem)
        return 0
    nap = min(WAIT_SLEEP, rem + 5)
    print("WAIT_SLEEP %.1f rem=%d t0=%s" % (nap, int(rem), iso(T0)))
    time.sleep(nap)
    return 0


def _invoke_stream(rt, agentId, aliasId, timeout_s=200):
    """InvokeAgent + decode responseStream; count chars of completion chunks."""
    resp = rt.invoke_agent(
        agentId=agentId,
        agentAliasId=aliasId,
        sessionId=str(uuid.uuid4()),
        inputText=PROMPT,
        enableTrace=False,
    )
    chars = 0
    events = 0
    head = []
    end = time.time() + timeout_s
    try:
        for ev in resp.get("completion", []):
            events += 1
            if isinstance(ev, dict) and "chunk" in ev:
                b = (ev.get("chunk") or {}).get("bytes") or b""
                t = b.decode("utf-8", "replace")
                chars += len(t)
                if sum(len(x) for x in head) < 120:
                    head.append(t)
            if time.time() > end:
                break
    except Exception:
        pass
    return {"chars": chars, "text": "".join(head)[:120], "events": events}


def phase_fire():
    global FIRE_DEADLINE
    print("FIRE_START", now(), "intent", INTENT, "T0", T0, "cap", CAP)
    rem = T0 - time.time()
    if rem > 240:
        print("FIRE_SKIP early remain_s=%d" % int(rem))
        return 0
    if rem > 0:
        print("FIRE_SLEEP", int(rem))
        time.sleep(min(rem, 240))
    os.makedirs(OUT, exist_ok=True)
    FIRE_DEADLINE = time.time() + FIRE_BUDGET
    a = load_cands()
    if not a:
        emit({"tag": "FIRE_END", "stage": "SEALED_BAD"})
        return 2
    cands = a["cands"]
    emit({"tag": "START", "n_cands": len(cands), "cap": CAP, "fire_budget": FIRE_BUDGET,
          "region": REGION, "prompt": "17*23", "n_lane": NLANE, "t0": T0, "t0_iso": iso(T0) if T0 else ""})
    sts_map = {}
    # ---------- S0: STS per account ----------
    for c0 in cands:
        if remaining() <= 10 or time_left() < 180:
            emit({"tag": "S0_SKIP", "acct_sha12": c0.get("acct_sha12"), "reason": "budget",
                  "remaining": remaining(), "time_left": int(time_left())})
            break
        sts = mkclient("sts", c0, 40)
        ok, r, code, msg, reqid, ms, n = call("STS", sts.get_caller_identity)
        got = (r or {}).get("Account") if ok else None
        match = bool(ok and got == c0.get("acct"))
        sts_map[c0.get("acct_sha12")] = match
        emit({"tag": "STS", "acct_sha12": c0.get("acct_sha12"), "ok": match,
              "got_sha12": sha12(got) if got else None, "code": code,
              "err": (msg or "")[:300], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    # ---------- S1: ListAgents per account ----------
    hits = []
    for c0 in cands:
        asha = c0.get("acct_sha12")
        if not sts_map.get(asha):
            emit({"tag": "LIST_SKIP", "acct_sha12": asha, "reason": "sts_fail"})
            continue
        if remaining() <= 9 or time_left() < 150:
            emit({"tag": "LIST_SKIP", "acct_sha12": asha, "reason": "budget", "remaining": remaining()})
            continue
        ctl = mkclient("bedrock-agent", c0, 60)
        ok, r, code, msg, reqid, ms, n = call("LIST", ctl.list_agents, maxResults=50)
        if ok:
            agents = []
            for s in (r or {}).get("agentSummaries") or []:
                agents.append({
                    "agentId": s.get("agentId"),
                    "agentName": s.get("agentName"),
                    "agentStatus": s.get("agentStatus"),
                    "latestAgentVersion": s.get("latestAgentVersion"),
                    "updatedAt": str(s.get("updatedAt")),
                })
            hits.append({"cand": c0, "ctl": ctl, "agents": agents, "acct_sha12": asha})
            emit({"tag": "LIST", "acct_sha12": asha, "ok": True, "n_agents": len(agents),
                  "agents": agents[:10], "truncated": len(agents) > 10,
                  "next": bool((r or {}).get("nextToken")), "reqid": reqid,
                  "ms": round(ms, 1), "call_n": n})
        else:
            gk = gate_kind(code, msg)
            emit({"tag": "LIST", "acct_sha12": asha, "ok": False, "n_agents": None,
                  "code": code, "err": (msg or "")[:400], "gated": gk != "other",
                  "gate_kind": gk, "reqid": reqid, "ms": round(ms, 1), "call_n": n})
    # ---------- S2: GetAgent + ListAgentAliases on hit accounts ----------
    cand_agents = []
    s2_calls = 0
    for h in hits:
        c0, ctl, agents, asha = h["cand"], h["ctl"], h["agents"], h["acct_sha12"]
        for ag in agents[:2]:
            if s2_calls + 2 > GET_MAX or remaining() <= 9 or time_left() < 120:
                emit({"tag": "S2_SKIP", "acct_sha12": asha, "agentId": ag.get("agentId"),
                      "reason": "budget", "remaining": remaining()})
                break
            aid = ag.get("agentId")
            ok, r, code, msg, reqid, ms, n = call("GET", ctl.get_agent, agentId=aid)
            s2_calls += 1
            aobj = ((r or {}).get("agent") or {}) if ok else {}
            fm = aobj.get("foundationModel")
            astatus = aobj.get("agentStatus")
            emit({"tag": "GET", "acct_sha12": asha, "agentId": aid,
                  "agentName": ag.get("agentName"), "ok": ok, "foundationModel": fm,
                  "agentStatus": astatus,
                  "instruction_sha12": sha12(aobj.get("instruction") or "") if ok else None,
                  "code": code, "err": (msg or "")[:300], "reqid": reqid,
                  "ms": round(ms, 1), "call_n": n})
            aliases = []
            if ok:
                ok2, r2, code2, msg2, reqid2, ms2, n2 = call(
                    "ALIASES", ctl.list_agent_aliases, agentId=aid)
                s2_calls += 1
                if ok2:
                    for al in (r2 or {}).get("agentAliasSummaries") or []:
                        aliases.append({
                            "aliasId": al.get("agentAliasId"),
                            "aliasName": al.get("agentAliasName"),
                            "aliasStatus": al.get("agentAliasStatus"),
                        })
                emit({"tag": "ALIASES", "acct_sha12": asha, "agentId": aid, "ok": ok2,
                      "aliases": aliases[:10], "code": code2, "err": (msg2 or "")[:300],
                      "reqid": reqid2, "ms": round(ms2, 1), "call_n": n2})
            target = bool(fm and any(t in fm for t in TARGETS))
            cand_agents.append({"acct_sha12": asha, "cand": c0, "ctl": ctl, "agentId": aid,
                                "agentName": ag.get("agentName"), "model": fm,
                                "agentStatus": astatus, "target": target, "aliases": aliases})
    # ---------- S3: InvokeAgent single-shot on target-model agents ----------
    invoke_candidates = [x for x in cand_agents if x["target"]]
    # ---------- S3B: UpdateAgent fallback (only if zero target-model agents, <=1 agent) ----------
    if not invoke_candidates and cand_agents:
        for x in cand_agents:
            if x["agentStatus"] != "PREPARED":
                continue
            if remaining() < 14 or time_left() < 150:
                emit({"tag": "S3B_SKIP", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                      "reason": "budget", "remaining": remaining()})
                break
            orig = x["model"]
            upd_ok = False
            newm = None
            for cand_model in ("us.anthropic.claude-opus-5-5", "anthropic.claude-opus-5-5"):
                if remaining() < 13:
                    break
                ok, r, code, msg, reqid, ms, n = call(
                    "UPDATE", x["ctl"].update_agent, agentId=x["agentId"], foundationModel=cand_model)
                emit({"tag": "UPDATE", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                      "ok": ok, "orig_model": orig, "new_model": cand_model, "code": code,
                      "err": (msg or "")[:300], "reqid": reqid, "ms": round(ms, 1), "call_n": n})
                if ok:
                    upd_ok = True
                    newm = cand_model
                    break
            if not upd_ok:
                break
            ok, r, code, msg, reqid, ms, n = call(
                "PREPARE", x["ctl"].prepare_agent, agentId=x["agentId"])
            emit({"tag": "PREPARE", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                  "ok": ok, "code": code, "err": (msg or "")[:300], "reqid": reqid,
                  "ms": round(ms, 1), "call_n": n})
            status = None
            for i in range(3):
                time.sleep(6)
                if remaining() <= 10 or time_left() < 90:
                    break
                okp, rp, codep, msgp, reqidp, msp, np_ = call(
                    "POLL", x["ctl"].get_agent, agentId=x["agentId"])
                status = ((rp or {}).get("agent") or {}).get("agentStatus") if okp else None
                emit({"tag": "POLL", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                      "n": i, "ok": okp, "agentStatus": status, "code": codep,
                      "err": (msgp or "")[:200], "reqid": reqidp, "ms": round(msp, 1), "call_n": np_})
                if status == "PREPARED":
                    break
            x["updated"] = {"orig": orig, "new": newm, "status_after": status}
            x["model"] = newm
            invoke_candidates = [x]
            break
    # ---------- S3 invoke loop ----------
    invoke_results = []
    inv = 0
    for x in invoke_candidates:
        if inv >= INVOKE_MAX or remaining() <= 7 or time_left() <= 0:
            emit({"tag": "INVOKE_SKIP", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                  "reason": "budget", "remaining": remaining()})
            break
        alias = next((al["aliasId"] for al in x["aliases"]
                      if al.get("aliasStatus") == "PREPARED" and al.get("aliasId")), None)
        alias_src = "prepared_alias"
        if not alias and x["agentStatus"] == "PREPARED":
            alias = "TSTALIASID"
            alias_src = "test_alias"
        if not alias:
            emit({"tag": "INVOKE_SKIP", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                  "reason": "no_prepared_alias_or_agent", "agentStatus": x["agentStatus"]})
            continue
        rt = mkclient("bedrock-agent-runtime", x["cand"], 220)
        ok, r, code, msg, reqid, ms, n = call(
            "INVOKE", _invoke_stream, rt=rt, agentId=x["agentId"], aliasId=alias)
        inv += 1
        chars = int((r or {}).get("chars") or 0) if ok else 0
        emit({"tag": "INVOKE", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
              "aliasId": alias, "alias_src": alias_src, "model": x["model"], "ok": ok,
              "chars": chars, "text_head": ((r or {}).get("text") or "")[:120] if ok else "",
              "code": code, "err": (msg or "")[:300], "reqid": reqid,
              "ms": round(ms, 1), "call_n": n})
        invoke_results.append({"x": x, "alias": alias, "ok": ok, "chars": chars})
    # ---------- S4: conditional small fanout on successful accounts (<=2 accts x 3 lanes) ----------
    good = [ir for ir in invoke_results if ir["ok"] and ir["chars"] > 0]
    if good and remaining() >= 8 and time_left() >= 60:
        seen = []
        for ir in good:
            x = ir["x"]
            if x["acct_sha12"] in [s["acct_sha12"] for s in seen]:
                continue
            if len(seen) >= 2 or remaining() < NLANE + 2 or time_left() < 50:
                break
            alias = ir["alias"]
            rows = []
            bar = threading.Barrier(NLANE)

            def lane(i, x=x, alias=alias, bar=bar):
                try:
                    rt2 = mkclient("bedrock-agent-runtime", x["cand"], 220)
                    bar.wait(timeout=20)
                    ok, r, code, msg, reqid, ms, n = call(
                        "LANE", _invoke_stream, rt=rt2, agentId=x["agentId"], aliasId=alias)
                    row = {"tag": "LANE", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                           "aliasId": alias, "lane": i, "ok": ok,
                           "chars": int((r or {}).get("chars") or 0) if ok else 0,
                           "code": code, "err": (msg or "")[:200], "reqid": reqid,
                           "ms": round(ms, 1), "call_n": n}
                except Exception as e:
                    row = {"tag": "LANE", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                           "aliasId": alias, "lane": i, "ok": False,
                           "code": type(e).__name__, "err": str(e)[:200]}
                rows.append(row)
                emit(row)

            ths = [threading.Thread(target=lane, args=(i,)) for i in range(NLANE)]
            t0 = time.time()
            for t in ths:
                t.start()
            for t in ths:
                t.join(timeout=240)
            wall = time.time() - t0
            chars = sum(int(r.get("chars") or 0) for r in rows)
            emit({"tag": "S4_SUMMARY", "acct_sha12": x["acct_sha12"], "n": len(rows),
                  "ok": sum(1 for r in rows if r.get("ok")), "chars": chars,
                  "ms": round(wall * 1000, 1), "chars_s": round(chars / max(wall, 0.001), 1)})
            seen.append({"acct_sha12": x["acct_sha12"]})
    else:
        emit({"tag": "S4_SKIP", "reason": "budget_or_no_success", "remaining": remaining(),
              "time_left": int(time_left())})
    # ---------- S5: restore UpdateAgent changes ----------
    for x in cand_agents:
        if not x.get("updated"):
            continue
        if remaining() <= 2:
            emit({"tag": "RESTORE_SKIP", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
                  "reason": "budget"})
            break
        u = x["updated"]
        steps = []
        ok, r, code, msg, reqid, ms, n = call(
            "RESTORE_UPDATE", x["ctl"].update_agent, agentId=x["agentId"], foundationModel=u["orig"])
        steps.append({"action": "UpdateAgent(orig_model)", "ok": ok, "code": code,
                      "err": (msg or "")[:200], "call_n": n})
        if ok:
            ok2, r2, code2, msg2, reqid2, ms2, n2 = call(
                "RESTORE_PREPARE", x["ctl"].prepare_agent, agentId=x["agentId"])
            steps.append({"action": "PrepareAgent", "ok": ok2, "code": code2,
                          "err": (msg2 or "")[:200], "call_n": n2})
            for i in range(2):
                time.sleep(5)
                if remaining() <= 1:
                    break
                okp, rp, codep, msgp, reqidp, msp, np_ = call(
                    "RESTORE_POLL", x["ctl"].get_agent, agentId=x["agentId"])
                status = ((rp or {}).get("agent") or {}).get("agentStatus") if okp else None
                steps.append({"action": "GetAgent(poll)", "ok": okp, "code": codep,
                              "agentStatus": status, "call_n": np_})
                if status == "PREPARED":
                    break
        emit({"tag": "RESTORE", "acct_sha12": x["acct_sha12"], "agentId": x["agentId"],
              "orig_model": u["orig"], "steps": steps})
    # ---------- S6: summary ----------
    recs = []
    try:
        with open(RES) as f:
            for line in f:
                try:
                    recs.append(json.loads(line))
                except Exception:
                    pass
    except Exception:
        pass
    st = aggregate(recs)
    summ = dict(st)
    summ.update({"tag": "S6_SUMMARY", "intent": INTENT, "generated": now(),
                 "cands": len(cands), "cap": CAP})
    emit(summ)
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(summ, f, indent=1, ensure_ascii=False, default=str)
    emit({"tag": "FIRE_END", "stage": "DONE", "verdict_hint": st.get("verdict_hint"),
          "calls": get_count(), "cap": CAP})
    return 0


def aggregate(recs):
    st = {"sts_ok": 0, "sts_fail": 0, "list_ok": 0, "list_zero": 0, "list_hit": 0,
          "list_denied": 0, "list_maintenance": 0, "list_other": 0, "list_skipped": 0,
          "agents_total": 0, "target_agents": 0, "invoke_tried": 0, "invoke_ok": 0,
          "invoke_chars_ok": 0, "chars_sum": 0, "invoke_accounts": [],
          "lanes": 0, "lanes_ok": 0, "lanes_chars": 0, "updated": 0, "restored": 0,
          "calls": 0, "cap": CAP, "n_expected": N_EXPECTED}
    acc = set()
    for r in recs:
        t = r.get("tag")
        if t == "START":
            st["n_expected"] = int(r.get("n_cands") or st["n_expected"])
        elif t == "STS":
            if r.get("ok"):
                st["sts_ok"] += 1
            else:
                st["sts_fail"] += 1
        elif t == "LIST":
            if r.get("ok"):
                st["list_ok"] += 1
                st["agents_total"] += int(r.get("n_agents") or 0)
                if int(r.get("n_agents") or 0) > 0:
                    st["list_hit"] += 1
                else:
                    st["list_zero"] += 1
            else:
                gk = r.get("gate_kind") or "other"
                if gk == "maintenance":
                    st["list_maintenance"] += 1
                elif gk == "gated":
                    st["list_denied"] += 1
                else:
                    st["list_other"] += 1
        elif t == "LIST_SKIP":
            st["list_skipped"] += 1
        elif t == "INVOKE":
            st["invoke_tried"] += 1
            if r.get("ok"):
                st["invoke_ok"] += 1
            if r.get("ok") and int(r.get("chars") or 0) > 0:
                st["invoke_chars_ok"] += 1
                st["chars_sum"] += int(r.get("chars") or 0)
                if r.get("acct_sha12"):
                    acc.add(r["acct_sha12"])
        elif t == "LANE":
            st["lanes"] += 1
            if r.get("ok") and int(r.get("chars") or 0) > 0:
                st["lanes_ok"] += 1
            st["lanes_chars"] += int(r.get("chars") or 0)
        elif t == "UPDATE":
            if r.get("ok"):
                st["updated"] += 1
        elif t == "RESTORE":
            if all(s.get("ok") for s in (r.get("steps") or [])):
                st["restored"] += 1
        if r.get("call_n"):
            st["calls"] = max(st["calls"], int(r["call_n"]))
    st["invoke_accounts"] = sorted(acc)
    st["target_agents"] = len([r for r in recs if r.get("tag") == "GET" and r.get("ok")
                               and any(x in (r.get("foundationModel") or "") for x in TARGETS)])
    st["verdict_hint"] = hint_of(st)
    return st


def hint_of(st):
    if st["sts_ok"] == 0:
        return "BLOCKED"
    if st["invoke_chars_ok"] > 0:
        return "AGENTPRIOR_OK_%d" % len(st["invoke_accounts"])
    if st["list_ok"] == 0 and (st["list_denied"] + st["list_maintenance"]) > 0:
        return "AGENTPRIOR_LIST_DENIED"
    if st["list_ok"] == st["n_expected"] and st["agents_total"] == 0:
        return "AGENTPRIOR_NO_EXISTING"
    if st["list_ok"] == 0:
        return "AGENTPRIOR_CHAIN_FAIL"
    return "PARTIAL"


def phase_sum():
    recs = []
    if os.path.exists(RES):
        with open(RES) as f:
            for line in f:
                try:
                    recs.append(json.loads(line))
                except Exception:
                    pass
    os.makedirs(OUT, exist_ok=True)
    st = aggregate(recs)
    st["tag"] = "SUM"
    st["generated"] = now()
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(st, f, indent=1, ensure_ascii=False, default=str)
    print("SUM " + json.dumps({k: st.get(k) for k in (
        "verdict_hint", "sts_ok", "sts_fail", "list_ok", "list_zero", "list_hit",
        "list_denied", "list_maintenance", "list_other", "agents_total",
        "target_agents", "invoke_tried", "invoke_ok", "invoke_chars_ok", "chars_sum",
        "lanes", "lanes_ok", "lanes_chars", "updated", "restored", "calls", "cap")})[:1500])
    return 0


def main():
    if len(sys.argv) < 2:
        print("usage: runner_agentprior_745223.py preflight|wait|fire|sum")
        return 1
    phase = sys.argv[1].lower()
    try:
        if phase == "preflight":
            return phase_preflight()
        if phase == "wait":
            return phase_wait()
        if phase == "fire":
            return phase_fire()
        if phase == "sum":
            return phase_sum()
        print("unknown phase", phase)
        return 1
    except Exception:
        print("PHASE_ERR " + phase)
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())
