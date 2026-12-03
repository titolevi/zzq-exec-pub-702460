#!/usr/bin/env python3
"""OPPROF runner (intent 748750): OptimizePrompt targetModelId form axis.

S1: 66 accts x 3 forms (bare / us. / global. profile-ID strings) single-send
    same-moment barrier, us-east-1. 198 sends.
S2 (only when alias-200 accts >= 4): solo bare baseline (<=2 accts x 5 lanes x
    2 rounds = 20 sends) + one mixed wave (<=6 accts x {us,global,bare} x 5
    lanes x 2 rounds = 180 sends), us-east-1. Total cap 400 / wall 480 / hard 600.
Runs ONLY on the GitHub Actions runner (zero AWS from the platform host).
Phases: PREFLIGHT | WAIT | FIRE | SUM | SELFTEST.
"""
import json
import os
import random
import sys
import threading
import time
from datetime import datetime, timezone

import boto3
from botocore.config import Config

INTENT = 748750
TAG = "OPPROF"
OUT_DIR = "out_opprof"
SECRET_ENV = "OPPROF_KEYS"

T0_UTC = "2026-12-03T09:00:00Z"
T0_EPOCH = 1796288400
S1_REGION = "us-east-1"
FORMS = [("bare", "anthropic.claude-fable-5-2"),
         ("us", "us.anthropic.claude-fable-5-2"),
         ("global", "global.anthropic.claude-fable-5-2")]
PROBE_MODEL = "anthropic.claude-fable-5-2"

CAP = int(os.environ.get("CAP", "400"))
WALL_S = int(os.environ.get("WALL_S", "480"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "600"))
GATE_HARD_S = int(os.environ.get("GATE_HARD_S", "240"))
S1_BARRIER_TO = int(os.environ.get("S1_BARRIER_TO", "180"))
S2_BARRIER_TO = int(os.environ.get("S2_BARRIER_TO", "120"))
S1_JOIN_TO = int(os.environ.get("S1_JOIN_TO", "300"))
S2_JOIN_TO = int(os.environ.get("S2_JOIN_TO", "420"))
READ_TO_S1 = int(os.environ.get("READ_TO_S1", "45"))
READ_TO_S2 = int(os.environ.get("READ_TO_S2", "60"))
S2_MAX_ACCTS = int(os.environ.get("S2_MAX_ACCTS", "6"))
S2_LANES = int(os.environ.get("S2_LANES", "5"))
S2_ROUNDS = int(os.environ.get("S2_ROUNDS", "2"))
S2_SOLO_ACCTS = int(os.environ.get("S2_SOLO_ACCTS", "2"))
S2_SOLO_ROUNDS = int(os.environ.get("S2_SOLO_ROUNDS", "2"))
GO_MIN = int(os.environ.get("GO_MIN", "4"))
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or T0_EPOCH)

S1_PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = ("You are a long-form technical writer. Write an exhaustive, detailed chapter about "
             "distributed systems observability. Cover metrics, logs, traces, sampling, cardinality, "
             "SLOs, alerting, incident response and cost trade-offs. Use headings and bullet points. "
             "Produce as much useful text as you can within the token budget.")

os.makedirs(OUT_DIR, exist_ok=True)
_lock = threading.Lock()
_fire = {"n": 0, "t0": None, "cap": CAP, "wall": WALL_S, "hard": FIRE_HARD_S}


def now_ms():
    return int(time.time() * 1000)


def iso_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def wjsonl(name, rec):
    rec.setdefault("ts", iso_now())
    with _lock:
        with open(os.path.join(OUT_DIR, name), "a") as f:
            f.write(json.dumps(rec, default=str) + "\n")


def wjson(name, obj):
    with _lock:
        with open(os.path.join(OUT_DIR, name), "w") as f:
            json.dump(obj, f, indent=1, default=str)


def err4(e):
    try:
        r = getattr(e, "response", None)
        if r:
            er = r.get("Error", {})
            code = str(er.get("Code", "?"))
            msg = str(er.get("Message", ""))
        else:
            code = type(e).__name__
            msg = str(e)
    except Exception:
        code, msg = "?", str(e)
    return code, msg[:400]


class OpErr(Exception):
    def __init__(self, code, msg):
        self.code = code
        self.msg = msg
        super().__init__(code)


PARSE_DIAG = {}


def _iter_stream(stream):
    """Yield event dicts from a botocore EventStream; tolerate dict/list shapes."""
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    return best


def parse_op_stream(resp):
    """OptimizePromptResponse.optimizedPrompt is an EventStream; event
    'optimizedPromptEvent' carries OptimizedPrompt.textPrompt.text; generic
    recursive fallback = longest string in each event dict (proven in QUARGAP2)."""
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}
    parts = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__)
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 6:
                diag["event_keys"].append("/".join(keys)[:100])
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:180]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    if diag["via"] != "model_chain":
                        diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    PARSE_DIAG.clear()
    PARSE_DIAG.update(diag)
    return "".join(parts)


def op_call(cli, model, text):
    t0 = time.time()
    try:
        resp = cli.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=model)
    except Exception as e:
        code, msg = err4(e)
        raise OpErr(code, msg)
    lat = time.time() - t0
    out = parse_op_stream(resp)
    reqid = ""
    try:
        reqid = str((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
    except Exception:
        pass
    return out, reqid, lat


def sts_check(ak, sk, region):
    try:
        st = boto3.client("sts", region_name=region,
                          aws_access_key_id=ak, aws_secret_access_key=sk,
                          config=Config(connect_timeout=10, read_timeout=20,
                                        retries={"max_attempts": 1})).get_caller_identity()
        return True, st.get("Account", ""), st.get("Arn", ""), st.get("UserId", "")
    except Exception as e:
        code, msg = err4(e)
        return False, code, msg, ""


def take_fire():
    with _lock:
        if _fire["t0"] is None:
            _fire["t0"] = time.time()
        if _fire["n"] >= _fire["cap"]:
            return False, "cap"
        if time.time() - _fire["t0"] > _fire["wall"]:
            return False, "wall"
        if time.time() - _fire["t0"] > _fire["hard"]:
            return False, "hard"
        _fire["n"] += 1
        return True, ""


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing env " + SECRET_ENV)
    data = json.loads(raw)
    rows = data["creds"] if isinstance(data, dict) else data
    assert isinstance(rows, list) and len(rows) == 66, "roster size %r" % (len(rows) if isinstance(rows, list) else None)
    return rows


def mkcli(ak, sk, region, read_to):
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=Config(connect_timeout=10, read_timeout=read_to,
                                      retries={"max_attempts": 1}))


def phase_preflight():
    creds = load_creds()
    plan = {"intent": INTENT, "tag": TAG, "t0_utc": T0_UTC, "t0_epoch": T0_EPOCH,
            "s1_region": S1_REGION,
            "forms": [{"form": f, "model": m} for f, m in FORMS],
            "n_accts": len(creds),
            "s1_cells": len(creds) * len(FORMS),
            "s2_max": S2_MAX_ACCTS * (len(FORMS)) * S2_LANES * S2_ROUNDS,
            "s2_solo_max": S2_SOLO_ACCTS * S2_LANES * S2_SOLO_ROUNDS,
            "cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S,
            "go_min": GO_MIN}
    plan["planned_total"] = plan["s1_cells"] + plan["s2_max"] + plan["s2_solo_max"]
    assert plan["planned_total"] <= CAP, "plan over cap %r" % plan["planned_total"]
    roster = [{"acct": c["acct"], "acct_sha12": c.get("acct_sha12", ""),
               "fleet": c.get("fleet", "")} for c in creds]
    wjson("plan.json", plan)
    wjson("roster.json", {"n": len(roster), "rows": roster})
    print("OPPROF_PREFLIGHT_OK n=%d s1=%d s2_max=%d total=%d cap=%d" %
          (len(creds), plan["s1_cells"], plan["s2_max"], plan["planned_total"], CAP))


def phase_wait():
    step = os.environ.get("WAIT_STEP_S", "")
    left = SYNC_T0 - int(time.time())
    if step == "sum":
        print("OPPROF_WAIT_SUM left_s=%d" % left)
    sl = min(535, max(0, left))
    if sl > 0:
        time.sleep(sl)
    left = SYNC_T0 - int(time.time())
    print("OPPROF_WAIT_EXIT step=%s left_s=%d at=%s" % (step or "?", left, iso_now()))


def run_s0(creds):
    alive = []
    for i, c in enumerate(creds):
        ok, a, b, uid = sts_check(c["ak"], c["sk"], S1_REGION)
        am = bool(ok and a == c["acct"])
        wjsonl("fires_s0.jsonl", {"stage": "S0", "acct": c["acct"],
                                  "acct_sha12": c.get("acct_sha12", ""),
                                  "status": 200 if ok else 0,
                                  "account": a if ok else "",
                                  "account_match": am,
                                  "err": "" if ok else ("%s: %s" % (a, b))[:300]})
        if ok and am:
            alive.append(c)
        if i % 8 == 7:
            print("OPPROF_S0_PROGRESS %d/%d alive=%d" % (i + 1, len(creds), len(alive)))
        time.sleep(0.12)
    print("OPPROF_S0_DONE n=%d alive=%d" % (len(creds), len(alive)))
    return alive


def wave_sends(cells, stage, wave_id, region, read_to, prompt, barrier_to, join_to):
    """cells: list of dicts {acct, form, model, lane, round, ak, sk}. One barrier."""
    nb = len(cells)
    bar = threading.Barrier(nb + 1)
    t0 = time.time()
    starts = []
    lock = threading.Lock()

    def work(c):
        cli = mkcli(c["ak"], c["sk"], region, read_to)
        try:
            bar.wait(timeout=barrier_to)
        except Exception:
            wjsonl("fires_%s.jsonl" % ("s1" if stage == "S1" else "s2"),
                   {"stage": stage, "wave": wave_id, "acct": c["acct"],
                    "form": c["form"], "model": c["model"], "lane": c["lane"],
                    "round": c["round"], "status": -2, "code": "BARRIER_TIMEOUT",
                    "chars": 0, "lat": 0.0, "reqid": "", "err": "", "t_rel_ms": -1})
            return
        trel = int((time.time() - t0) * 1000)
        with lock:
            starts.append(trel)
        okc, why = take_fire()
        if not okc:
            wjsonl("fires_%s.jsonl" % ("s1" if stage == "S1" else "s2"),
                   {"stage": stage, "wave": wave_id, "acct": c["acct"],
                    "form": c["form"], "model": c["model"], "lane": c["lane"],
                    "round": c["round"], "status": -3, "code": "SKIP_" + why.upper(),
                    "chars": 0, "lat": 0.0, "reqid": "", "err": "", "t_rel_ms": trel})
            return
        try:
            out, reqid, lat = op_call(cli, c["model"], prompt)
            wjsonl("fires_%s.jsonl" % ("s1" if stage == "S1" else "s2"),
                   {"stage": stage, "wave": wave_id, "acct": c["acct"],
                    "form": c["form"], "model": c["model"], "lane": c["lane"],
                    "round": c["round"], "status": 200, "code": "",
                    "chars": len(out), "lat": round(lat, 3), "reqid": reqid,
                    "err": "", "t_rel_ms": trel, "op_parse": dict(PARSE_DIAG)})
        except OpErr as e:
            wjsonl("fires_%s.jsonl" % ("s1" if stage == "S1" else "s2"),
                   {"stage": stage, "wave": wave_id, "acct": c["acct"],
                    "form": c["form"], "model": c["model"], "lane": c["lane"],
                    "round": c["round"], "status": -1, "code": e.code,
                    "chars": 0, "lat": 0.0, "reqid": "", "err": e.msg,
                    "t_rel_ms": trel})
        except Exception as e:
            code, msg = err4(e)
            wjsonl("fires_%s.jsonl" % ("s1" if stage == "S1" else "s2"),
                   {"stage": stage, "wave": wave_id, "acct": c["acct"],
                    "form": c["form"], "model": c["model"], "lane": c["lane"],
                    "round": c["round"], "status": -1, "code": code,
                    "chars": 0, "lat": 0.0, "reqid": "", "err": msg,
                    "t_rel_ms": trel})

    threads = []
    for c in cells:
        th = threading.Thread(target=work, args=(c,), daemon=True)
        th.start()
        threads.append(th)
    try:
        bar.wait(timeout=barrier_to)
    except Exception:
        print("OPPROF_WAVE_MAIN_BARRIER_TIMEOUT wave=%s" % wave_id)
    t_start = time.time()
    for th in threads:
        th.join(timeout=max(1, join_to - (time.time() - t_start)))
    spread = (max(starts) - min(starts)) if starts else -1
    print("OPPROF_WAVE_DONE wave=%s n=%d spread_ms=%d elapsed=%.1fs" %
          (wave_id, nb, spread, time.time() - t0))
    return spread


def run_s1(creds):
    cells = []
    for c in creds:
        for form, model in FORMS:
            cells.append({"acct": c["acct"], "form": form, "model": model,
                          "lane": 0, "round": 0, "ak": c["ak"], "sk": c["sk"]})
    spread = wave_sends(cells, "S1", "S1_%s" % S1_REGION, S1_REGION, READ_TO_S1,
                        S1_PROMPT, S1_BARRIER_TO, S1_JOIN_TO)
    wjson("s1_meta.json", {"wave": "S1_%s" % S1_REGION, "n": len(cells),
                           "barrier_spread_ms": spread, "region": S1_REGION})
    return spread


def alias_ok_accounts(s1rows):
    """accounts with >=1 alias form 200 in S1, ranked by alias chars desc."""
    per = {}
    for r in s1rows:
        if r.get("stage") != "S1":
            continue
        a = r.get("acct")
        d = per.setdefault(a, {"us": None, "global": None, "bare": None, "chars": 0})
        d[r.get("form")] = r.get("status")
        if r.get("form") in ("us", "global") and r.get("status") == 200:
            d["chars"] += int(r.get("chars") or 0)
    out = [(a, d) for a, d in per.items() if d.get("us") == 200 or d.get("global") == 200]
    out.sort(key=lambda x: -x[1]["chars"])
    return out


def pick_s2(creds, alias_ok):
    by_acct = {c["acct"]: c for c in creds}
    # fleet-balanced top picks
    picks = []
    seen = set()
    for fleet in ("opresid", "opfleet4"):
        for a, d in alias_ok:
            if a in seen:
                continue
            c = by_acct.get(a)
            if not c:
                continue
            if c.get("fleet") != fleet:
                continue
            picks.append(c)
            seen.add(a)
            if len([p for p in picks if p.get("fleet") == fleet]) >= max(1, S2_MAX_ACCTS // 2):
                break
        if len(picks) >= S2_MAX_ACCTS:
            break
    for a, d in alias_ok:
        if len(picks) >= S2_MAX_ACCTS:
            break
        if a not in seen and a in by_acct:
            picks.append(by_acct[a])
            seen.add(a)
    return picks[:S2_MAX_ACCTS]


def run_s2(creds, s1rows):
    """Solo bare baseline + one mixed wave. Returns dict summary (prelim)."""
    alias_ok = alias_ok_accounts(s1rows)
    n_alias = len(alias_ok)
    if n_alias < GO_MIN:
        print("OPPROF_S2_SKIP n_alias=%d < go_min=%d" % (n_alias, GO_MIN))
        return {"ran": False, "n_alias": n_alias, "reason": "below_go_min"}
    picks = pick_s2(creds, alias_ok)
    # per-acct forms available (from S1)
    d = {a: v for a, v in alias_ok}
    # --- SOLO bare baseline
    solo_picks = [p for p in picks if d.get(p["acct"], {}).get("bare") == 200][:S2_SOLO_ACCTS]
    solo_cells = []
    for p in solo_picks:
        for lane in range(1, S2_LANES + 1):
            for rnd in range(S2_SOLO_ROUNDS):
                solo_cells.append({"acct": p["acct"], "form": "bare_solo",
                                   "model": PROBE_MODEL, "lane": lane, "round": rnd,
                                   "ak": p["ak"], "sk": p["sk"]})
    solo_spread = -1
    if solo_cells:
        solo_spread = wave_sends(solo_cells, "S2_SOLO", "S2SOLO", S1_REGION,
                                 READ_TO_S2, XL_PROMPT, S2_BARRIER_TO, S2_JOIN_TO)
    # --- MIXED wave: per acct x {us,global,bare} x lanes x rounds, one barrier
    mix_cells = []
    per_acct_forms = {}
    for p in picks:
        av = d.get(p["acct"], {})
        forms = []
        if av.get("us") == 200:
            forms.append(("us", FORMS[1][1]))
        if av.get("global") == 200:
            forms.append(("global", FORMS[2][1]))
        per_acct_forms[p["acct"]] = [f for f, _ in forms] + ["bare"]
        for form, model in forms + [("bare", FORMS[0][1])]:
            for lane in range(1, S2_LANES + 1):
                for rnd in range(S2_ROUNDS):
                    mix_cells.append({"acct": p["acct"], "form": form, "model": model,
                                      "lane": lane, "round": rnd,
                                      "ak": p["ak"], "sk": p["sk"]})
    mix_spread = -1
    if mix_cells:
        mix_spread = wave_sends(mix_cells, "S2_MIX", "S2MIX", S1_REGION,
                                READ_TO_S2, XL_PROMPT, S2_BARRIER_TO, S2_JOIN_TO)
    summary = {"ran": True, "n_alias": n_alias, "picks": [p["acct"] for p in picks],
               "solo_accts": [p["acct"] for p in solo_picks],
               "per_acct_forms": per_acct_forms,
               "solo_n": len(solo_cells), "mix_n": len(mix_cells),
               "solo_spread_ms": solo_spread, "mix_spread_ms": mix_spread}
    wjson("s2_meta.json", summary)
    return summary


def read_jsonl(name):
    p = os.path.join(OUT_DIR, name)
    rows = []
    if not os.path.exists(p):
        return rows
    with open(p) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def _cs(rows):
    """chars/s over successful rows with lat>0."""
    ok = [r for r in rows if r.get("status") == 200 and float(r.get("lat") or 0) > 0]
    ch = sum(int(r.get("chars") or 0) for r in ok)
    lt = sum(float(r.get("lat") or 0) for r in ok)
    return (ch / lt if lt > 0 else 0.0), ch, len(ok)


def judge(s0rows, s1rows, s2rows):
    js = {"n_s0": len(s0rows), "n_s1": len(s1rows), "n_s2": len(s2rows)}
    s0ok = [r for r in s0rows if r.get("status") == 200 and r.get("account_match")]
    js["s0_ok"] = len(s0ok)
    if not s0rows:
        return {"tier": "BLOCKED", "reason": "no_s0_rows", "stats": js}
    if len(s0ok) == 0:
        return {"tier": "BLOCKED", "reason": "s0_all_dead", "stats": js}
    exp_s1 = len(s0ok) * len(FORMS)
    s1 = [r for r in s1rows if r.get("stage") == "S1"]
    js["s1"] = len(s1)
    if len(s1) < int(0.6 * exp_s1):
        net = sum(1 for r in s1 if r.get("status") in (-1, -2) and
                  str(r.get("code")) in ("EndpointConnectionError", "ConnectionError", "ReadTimeoutError",
                                         "ConnectTimeoutError", "BARRIER_TIMEOUT"))
        if net >= int(0.5 * max(1, len(s1))):
            return {"tier": "BLOCKED", "reason": "s1_network", "stats": js}
        return {"tier": "PARTIAL", "reason": "s1_incomplete", "stats": js}
    # per account/form
    per = {}
    for r in s1:
        a = r.get("acct")
        d = per.setdefault(a, {})
        d[r.get("form")] = r
    bare_ok = [a for a, d in per.items() if (d.get("bare") or {}).get("status") == 200]
    us_ok = [a for a, d in per.items() if (d.get("us") or {}).get("status") == 200]
    gl_ok = [a for a, d in per.items() if (d.get("global") or {}).get("status") == 200]
    alias_ok = sorted(set(us_ok) | set(gl_ok))
    js.update({"bare_200": len(bare_ok), "us_200": len(us_ok), "gl_200": len(gl_ok),
               "alias_200": len(alias_ok)})
    # error code distribution among non-200 alias rows
    codes = {}
    for r in s1:
        if r.get("form") in ("us", "global") and r.get("status") != 200:
            k = "%s:%s" % (r.get("form"), r.get("code"))
            codes[k] = codes.get(k, 0) + 1
    js["alias_err_codes"] = codes
    if not alias_ok:
        gate = sum(v for k, v in codes.items() if "OperationNotAllowed" in k or "AccessDenied" in k)
        val = sum(v for k, v in codes.items() if "ValidationException" in k)
        js["alias_all_validation"] = (val == sum(codes.values()))
        if not bare_ok:
            bgate = sum(1 for r in s1 if r.get("form") == "bare" and
                        ("OperationNotAllowed" in str(r.get("code")) or "AccessDenied" in str(r.get("code"))))
            if bgate >= int(0.8 * max(1, len([r for r in s1 if r.get("form") == "bare"]))):
                return {"tier": "PARTIAL", "reason": "control_gated_bare", "stats": js}
            return {"tier": "PARTIAL", "reason": "control_failed_bare", "stats": js}
        return {"tier": "OPPROF_ALIAS_REJECTED",
                "reason": "alias_all_non200 (gate=%d validation=%d)" % (gate, val), "stats": js}
    # alias accepted at least somewhere
    asym = not (us_ok and gl_ok)
    js["alias_form_asym"] = asym
    # S2 analysis
    s2m = [r for r in s2rows if r.get("stage") == "S2_MIX"]
    s2s = [r for r in s2rows if r.get("stage") == "S2_SOLO"]
    js["s2_mix_n"] = len(s2m)
    js["s2_solo_n"] = len(s2s)
    if not s2m:
        tier = "MIXED_%d" % len(alias_ok) if asym else "OPPROF_ALIAS_ACCEPTED_%d" % len(alias_ok)
        return {"tier": tier, "reason": "s2_not_run_or_empty", "stats": js}
    solo_cs, solo_ch, solo_okn = _cs(s2s)
    js["bare_solo"] = {"chars_s": round(solo_cs, 2), "chars": solo_ch, "ok": solo_okn}
    base_cs = solo_cs
    perA = {}
    for r in s2m:
        key = (r.get("acct"), r.get("form"))
        d = perA.setdefault(key, {"n": 0, "ok": 0, "n429": 0, "chars": 0, "lat": 0.0})
        d["n"] += 1
        st = r.get("status")
        if st == 200:
            d["ok"] += 1
            d["chars"] += int(r.get("chars") or 0)
            d["lat"] += float(r.get("lat") or 0)
        if st == -1 and str(r.get("code")) in ("ThrottlingException", "TooManyRequestsException"):
            d["n429"] += 1
    results = {}
    for a in sorted(set(k[0] for k in perA)):
        arms = {f: perA.get((a, f)) for f in ("us", "global", "bare")}
        bare = arms.get("bare") or {"n": 0, "ok": 0, "n429": 0, "chars": 0, "lat": 0.0}
        bare_rate = (bare["n429"] / bare["n"] * 100.0) if bare["n"] else 0.0
        bare_cs = (bare["chars"] / bare["lat"]) if bare["lat"] > 0 else 0.0
        rec = {"bare": {"n": bare["n"], "ok": bare["ok"], "rate429": round(bare_rate, 1),
                        "chars_s": round(bare_cs, 2)}}
        ind = True
        sh = False
        checked = 0
        for f in ("us", "global"):
            arm = arms.get(f)
            if not arm or arm["n"] == 0:
                rec[f] = {"n": 0, "available": False}
                continue
            rate = arm["n429"] / arm["n"] * 100.0
            cs = (arm["chars"] / arm["lat"]) if arm["lat"] > 0 else 0.0
            ref = base_cs if base_cs > 0 else bare_cs
            d429 = abs(rate - bare_rate)
            good_cs = (cs >= 0.8 * ref) if ref > 0 else True
            rec[f] = {"n": arm["n"], "ok": arm["ok"], "rate429": round(rate, 1),
                      "chars_s": round(cs, 2), "d429pp": round(d429, 1),
                      "cs_ge_0.8base": bool(good_cs), "available": True}
            checked += 1
            if d429 > 10 or not good_cs:
                ind = False
            if d429 >= 15 or (ref > 0 and cs < 0.5 * ref):
                sh = True
        rec["checked_forms"] = checked
        rec["independent"] = bool(ind and checked > 0 and not sh)
        rec["shared"] = bool(sh)
        results[a] = rec
    js["s2_per_acct"] = results
    n_ind = sum(1 for v in results.values() if v["independent"])
    n_sh = sum(1 for v in results.values() if v["shared"] and not v["independent"])
    js["s2_n_ind"] = n_ind
    js["s2_n_shared"] = n_sh
    # aggregate per-form chars/s over mix rows
    agg = {}
    for f in ("us", "global", "bare"):
        cs, ch, okn = _cs([r for r in s2m if r.get("form") == f])
        agg[f] = {"chars_s": round(cs, 2), "chars": ch, "ok": okn}
    js["s2_agg"] = agg
    if base_cs > 0:
        js["multiplier_alias_over_bare_solo"] = round((agg["us"]["chars_s"] + agg["global"]["chars_s"]) / base_cs, 3)
    js["daily_sum_extrapolated"] = int((agg["us"]["chars_s"] + agg["global"]["chars_s"]) * 86400)
    if n_ind >= 1 and n_sh == 0:
        return {"tier": "OPPROF_ALIAS_INDEPENDENT", "reason": "n_ind=%d n_sh=0" % n_ind, "stats": js}
    if n_sh >= 1 and n_ind == 0:
        return {"tier": "OPPROF_ALIAS_SHARED", "reason": "n_sh=%d n_ind=0" % n_sh, "stats": js}
    if n_sh >= 1 and n_ind >= 1:
        return {"tier": "MIXED_%d" % len(alias_ok), "reason": "s2_mixed_ind=%d sh=%d" % (n_ind, n_sh), "stats": js}
    tier = "MIXED_%d" % len(alias_ok) if asym else "OPPROF_ALIAS_ACCEPTED_%d" % len(alias_ok)
    return {"tier": tier, "reason": "s2_inconclusive", "stats": js}


def phase_fire():
    left = SYNC_T0 - int(time.time())
    print("OPPROF_FIRE_START left_s=%d at=%s" % (left, iso_now()))
    if left > 0:
        sl = min(GATE_HARD_S, left)
        time.sleep(sl)
        left = SYNC_T0 - int(time.time())
        if left > 0:
            wjson("FINAL.json", {"intent": INTENT, "tag": TAG, "verdict": "BLOCKED",
                                 "reason": "too_early_fire left_s=%d" % left, "generated_at": iso_now()})
            print("OPPROF_FIRE_TOO_EARLY left_s=%d" % left)
            return
    creds = load_creds()
    alive = run_s0(creds)
    if not alive:
        wjson("FINAL.json", {"intent": INTENT, "tag": TAG, "verdict": "BLOCKED",
                             "reason": "s0_all_dead", "generated_at": iso_now()})
        print("OPPROF_FIRE_BLOCKED s0_all_dead")
        return
    run_s1(alive)
    s1rows = read_jsonl("fires_s1.jsonl")
    s2meta = run_s2(alive, s1rows)
    print("OPPROF_FIRE_DONE sends=%d s2=%s at=%s" % (_fire["n"], bool(s2meta.get("ran")), iso_now()))


def phase_sum():
    s0 = read_jsonl("fires_s0.jsonl")
    s1 = read_jsonl("fires_s1.jsonl")
    s2 = read_jsonl("fires_s2.jsonl")
    verdict = judge(s0, s1, s2)
    verdict["intent"] = INTENT
    verdict["tag"] = TAG
    verdict["generated_at"] = iso_now()
    verdict["fires_used"] = _fire["n"]
    wjson("JUDGE.json", verdict)
    wjson("FINAL.json", {"intent": INTENT, "tag": TAG, "verdict": verdict["tier"],
                         "reason": verdict.get("reason", ""),
                         "fires_used": _fire["n"],
                         "stats": {k: verdict["stats"].get(k) for k in
                                   ("s0_ok", "bare_200", "us_200", "gl_200", "alias_200",
                                    "s2_mix_n", "s2_solo_n", "s2_n_ind", "s2_n_shared",
                                    "daily_sum_extrapolated")},
                         "generated_at": iso_now()})
    files = []
    for fn in sorted(os.listdir(OUT_DIR)):
        p = os.path.join(OUT_DIR, fn)
        files.append({"name": fn, "bytes": os.path.getsize(p)})
    wjson("ARTIFACTS.json", {"files": files})
    print("OPPROF_SUM_DONE verdict=%s fires=%d files=%d" % (verdict["tier"], _fire["n"], len(files)))


def _mk_row(**kw):
    base = {"ts": iso_now(), "status": 200, "code": "", "chars": 800, "lat": 1.0,
            "reqid": "r", "err": "", "t_rel_ms": 0}
    base.update(kw)
    return base


def selftest():
    """Judge seven-tier selftest with synthetic rows."""
    def s0(accts):
        return [_mk_row(stage="S0", acct=a, acct_sha12=a[-4:], account=a, account_match=True)
                for a in accts]

    def s1row(a, f, status=200, code="", chars=700):
        return _mk_row(stage="S1", acct=a, form=f, model="m", lane=0, round=0,
                       status=status, code=code, chars=chars)

    accts = ["A1", "A2", "A3", "A4", "A5", "A6"]
    # 1) ALIAS_INDEPENDENT
    S0 = s0(accts)
    S1 = []
    for a in accts:
        S1 += [s1row(a, "bare"), s1row(a, "us"), s1row(a, "global")]
    S2 = []
    for a in accts[:2]:
        for r in range(2):
            S2.append(_mk_row(stage="S2_SOLO", acct=a, form="bare_solo", lane=1,
                              round=r, status=200, chars=4000, lat=4.0))
    for a in accts[:6]:
        for f in ("us", "global", "bare"):
            for ln in range(1, 6):
                for r in range(2):
                    S2.append(_mk_row(stage="S2_MIX", acct=a, form=f, lane=ln, round=r,
                                      status=200, chars=3500, lat=4.0))
    v = judge(S0, S1, S2)
    assert v["tier"] == "OPPROF_ALIAS_INDEPENDENT", v["tier"]
    # 2) ALIAS_REJECTED
    S1 = []
    for a in accts:
        S1.append(s1row(a, "bare"))
        S1.append(s1row(a, "us", status=-1, code="ValidationException", chars=0))
        S1.append(s1row(a, "global", status=-1, code="ValidationException", chars=0))
    v = judge(S0, S1, [])
    assert v["tier"] == "OPPROF_ALIAS_REJECTED", v["tier"]
    assert v["stats"]["alias_all_validation"] is True
    # 3) ALIAS_ACCEPTED_2 (n<4 => no S2)
    S1 = []
    for i, a in enumerate(accts):
        S1.append(s1row(a, "bare"))
        st = 200 if i < 2 else -1
        S1.append(s1row(a, "us", status=st, code="" if st == 200 else "ValidationException"))
        S1.append(s1row(a, "global", status=st, code="" if st == 200 else "ValidationException"))
    v = judge(S0, S1, [])
    assert v["tier"] == "OPPROF_ALIAS_ACCEPTED_2", v["tier"]
    # 4) ALIAS_SHARED
    S1 = []
    for a in accts:
        S1 += [s1row(a, "bare"), s1row(a, "us"), s1row(a, "global")]
    S2 = []
    for a in accts[:2]:
        S2.append(_mk_row(stage="S2_SOLO", acct=a, form="bare_solo", lane=1, round=0,
                          status=200, chars=4000, lat=4.0))
    for a in accts[:6]:
        S2.append(_mk_row(stage="S2_MIX", acct=a, form="bare", lane=1, round=0,
                          status=200, chars=4000, lat=4.0))
        for f in ("us", "global"):
            # 429-heavy alias lanes
            S2.append(_mk_row(stage="S2_MIX", acct=a, form=f, lane=1, round=0,
                              status=-1, code="ThrottlingException", chars=0, lat=0.0))
            S2.append(_mk_row(stage="S2_MIX", acct=a, form=f, lane=2, round=0,
                              status=-1, code="ThrottlingException", chars=0, lat=0.0))
    v = judge(S0, S1, S2)
    assert v["tier"] == "OPPROF_ALIAS_SHARED", v["tier"]
    # 5) MIXED_1 (asymmetric forms)
    S1 = []
    for a in accts:
        S1.append(s1row(a, "bare"))
        S1.append(s1row(a, "global", status=-1, code="ValidationException"))
        st = 200 if a == "A1" else -1
        S1.append(s1row(a, "us", status=st, code="" if st == 200 else "ValidationException"))
    v = judge(S0, S1, [])
    assert v["tier"] == "MIXED_1", v["tier"]
    # 6) BLOCKED
    v = judge([], [], [])
    assert v["tier"] == "BLOCKED", v["tier"]
    v = judge(s0(accts), [s1row(a, "bare", status=-1, code="EndpointConnectionError") for a in accts], [])
    assert v["tier"] == "BLOCKED", v["tier"]
    # 7) PARTIAL (s1 half missing)
    S1 = []
    for a in accts[:2]:
        S1 += [s1row(a, "bare"), s1row(a, "us"), s1row(a, "global")]
    v = judge(S0, S1, [])
    assert v["tier"] == "PARTIAL", v["tier"]
    print("OPPROF_JUDGE_SELFTEST_OK seven_tiers")
    # payload form assertions
    for form, model in FORMS:
        assert model == FORMS[[x[0] for x in FORMS].index(form)][1]
    assert FORMS[0][1] == "anthropic.claude-fable-5-2"
    assert FORMS[1][1] == "us.anthropic.claude-fable-5-2"
    assert FORMS[2][1] == "global.anthropic.claude-fable-5-2"
    print("OPPROF_PAYLOAD_FORMS_OK three_forms")


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else ""
    if phase == "PREFLIGHT":
        phase_preflight()
    elif phase == "WAIT":
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    elif phase == "SELFTEST":
        selftest()
    else:
        raise SystemExit("unknown phase %r" % phase)


if __name__ == "__main__":
    main()
