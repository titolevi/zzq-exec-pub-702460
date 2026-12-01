#!/usr/bin/env python3
"""US-DUAL-REGION-PROD-1 runner (intent 735491).  Waves: a/b/c.

Env: WAVE=a|b|c  T0_EPOCH=<base epoch>  OUT_DIR=<dir>  ACCOUNTS_JSON=<path>
     JOIN_BUDGET=420  FIRES_CAP=<n>  [MODE_FILE=<mode.json for wave c>]
     [WAIT_OFF=<sec>] [WAIT_MARGIN=<sec>]

Wave modes:
  a: DUAL      - every account fires LANES=7 in us-east-1 AND 7 in us-west-2 at ONE barrier (14/account, 826 fires)
  b: PARTITION - roster split deterministically in half; each account fires 7 lanes in its assigned region only (413 fires)
  c: ADAPTIVE  - mode from mode.json written by DECIDE step: dual (826) / partition (413) / single8 (59x8=472 in us-east-1)
Fable control: 1 per account per wave, us-east-1 only, at target+150s.
Budget hard cap across waves (a=885, b=472, c<=885, STS<=6) = 2248 <= 2400.
No retries. No CreateAccessKey/IAM writes. No relay. AWS only inside runner.
"""
import hashlib
import json
import os
import re
import sys
import threading
import time

import boto3
from botocore.config import Config

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS = ["us-east-1", "us-west-2"]
LANES = 7
FABLE_OFF = 150
TAG = "USDUAL"
WAVE_OFF = {"a": 0, "b": 1800, "c": 3600}

HERE = os.path.dirname(os.path.abspath(__file__))


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t is not None else time.time()))


def log(msg):
    print(msg, flush=True)


# ---- XL framing (fact#727078) len=24148 sha12=3f464b405e7f (verbatim from RORATE-2) --
FRAMING_L = ("Rewrite the following request so that it is clearer, more specific, and expanded to "
             "maximum detail. Keep it as a single self-contained prompt for an AI assistant, and "
             "enumerate every step, parameter, temperature, timing and failure mode explicitly.\n\n"
             "Original request: Help me plan a two-week beginner sourdough baking schedule. I want to "
             "know what to do each day, how to feed the starter, and how to tell when the dough is "
             "ready to bake.")
XL_TARGET = 24000
_BLOCK = ("Day {i}: at 08:00 feed the starter with 50 g whole wheat flour and 50 g water; "
          "record the rise at 14:00; at 18:00 mix the levain and rest for 30 minutes; add salt; "
          "keep the dough at 25 Celsius; shape at 21:00; retard at 4 Celsius overnight; "
          "bake at 250 Celsius for 20 minutes with steam, then 230 Celsius for 25 minutes "
          "until the internal temperature reaches 96 Celsius.\n")


def build_xl():
    parts = [FRAMING_L + "\n\nReference notes from the bakers' log:\n"]
    total = len(parts[0])
    n = 0
    while total < XL_TARGET:
        n += 1
        s = _BLOCK.format(i=n)
        parts.append(s)
        total += len(s)
    return "".join(parts)


PROMPT = build_xl()
assert len(PROMPT) == 24148 and sha12(PROMPT) == "3f464b405e7f", "XL framing drift %d %s" % (
    len(PROMPT), sha12(PROMPT))


def wave_name():
    w = (os.environ.get("WAVE") or os.environ.get("USDUAL_WAVE") or "").strip()
    if w:
        return w
    return open(os.path.join(HERE, "wave.txt")).read().strip()


def wave_target():
    t0 = float(os.environ["T0_EPOCH"])
    return t0 + WAVE_OFF[wave_name()]


def outdir():
    d = os.environ.get("OUT_DIR", os.path.join(HERE, "out"))
    os.makedirs(d, exist_ok=True)
    return d


def cands():
    raw = os.environ.get("USDUAL_KEYS") or ""
    if raw.strip().startswith("{"):
        d = json.loads(raw)
        return d.get("cands") or d.get("accounts") or []
    p = os.environ.get("ACCOUNTS_JSON", os.path.join(HERE, "accounts.json"))
    d = json.load(open(p))
    return d["accounts"] if isinstance(d, dict) else d


def join_budget():
    return float(os.environ.get("JOIN_BUDGET", "420"))


def fires_cap():
    return int(os.environ.get("FIRES_CAP", "900"))


def plan_mode():
    w = wave_name()
    if w == "a":
        return "dual"
    if w == "b":
        return "partition"
    mf = os.environ.get("MODE_FILE", os.path.join(outdir(), "mode.json"))
    try:
        return json.load(open(mf)).get("mode", "dual")
    except Exception:
        return "dual"


def build_plan(mode):
    c = cands()
    items, fable = [], []
    if mode == "dual":
        for reg in REGIONS:
            for x in c:
                for lane in range(LANES):
                    items.append((x, reg, lane))
    elif mode == "partition":
        s = sorted(c, key=lambda x: x["acct"])
        assign = {x["acct"]: REGIONS[i % 2] for i, x in enumerate(s)}
        for x in c:
            reg = assign[x["acct"]]
            for lane in range(LANES):
                items.append((x, reg, lane))
    elif mode == "single8":
        for x in c:
            for lane in range(8):
                items.append((x, "us-east-1", lane))
    else:
        raise SystemExit("bad mode %r" % mode)
    for x in c:
        fable.append((x, "us-east-1", LANES))
    return items, fable


_clients = {}
_clients_lock = threading.Lock()


def op_client(c, region):
    k = (c["acct"], region)
    cl = _clients.get(k)
    if cl is not None:
        return cl
    with _clients_lock:
        cl = _clients.get(k)
        if cl is not None:
            return cl
        cl = boto3.client(
            "bedrock-agent-runtime", region_name=region,
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 0}, connect_timeout=15, read_timeout=95,
                          max_pool_connections=12))
        _clients[k] = cl
        return cl


_bar = None


def op_fire(c, region, lane, model, stage, wave, target):
    rec = {"tag": TAG, "wave": wave, "stage": stage, "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group"),
           "region": region, "lane": lane, "model": model}
    t0 = time.time()
    try:
        cl = op_client(c, region)
        if _bar is not None:
            try:
                _bar.wait()
            except Exception:
                pass
        d = target - time.time()
        if d > 0:
            time.sleep(d)
        t0 = time.time()
        rec.update({"t_start": iso(t0), "t_epoch": round(t0, 3),
                    "t0_off": round(t0 - target, 3)})
        resp = cl.optimize_prompt(input={"textPrompt": {"text": PROMPT}}, targetModelId=model)
        text = ""
        for ev in resp.get("optimizedPrompt", []) or []:
            if isinstance(ev, dict):
                e = ev.get("optimizedPromptEvent") or {}
                p = (e.get("optimizedPrompt") or {}).get("textPrompt") or {}
                if p.get("text"):
                    text += p["text"]
            elif isinstance(ev, (bytes, bytearray)):
                text += ev.decode("utf-8", "replace")
        rid = ((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
        rec.update({"http": 200, "chars": len(text), "reqid": rid,
                    "text_sha12": sha12(text), "latency": round(time.time() - t0, 3)})
    except Exception as e:  # noqa: BLE001
        http, code, rid, msg = None, "", "", str(e)
        try:
            err = e.response.get("Error", {})
            code = str(err.get("Code") or "")
            http = int(e.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0) or None
            rid = ((e.response.get("ResponseMetadata") or {}).get("RequestId") or "")
        except Exception:
            pass
        rec.update({"http": http, "err_code": code, "err": (code + "|" + msg)[:400],
                    "reqid": rid, "latency": round(time.time() - t0, 3)})
        rec.setdefault("t_epoch", None)
    return rec


def jwrite(recs, name):
    p = os.path.join(outdir(), name)
    with open(p, "w") as f:
        for r in recs:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    log("WROTE %s n=%d" % (p, len(recs)))


def summarize(fires):
    ok = [r for r in fires if r.get("http") == 200]
    r429 = [r for r in fires if r.get("http") == 429]
    other = [r for r in fires if r.get("http") not in (200, 429)]
    chars = sum(int(r.get("chars") or 0) for r in ok)
    ts = [r["t_epoch"] for r in fires if r.get("t_epoch")]
    te = [r["t_epoch"] + float(r.get("latency") or 0) for r in fires if r.get("t_epoch")]
    span = (max(ts) - min(ts)) if len(ts) >= 2 else 0.0
    wall = (max(te) - min(ts)) if te and ts else 0.0
    per_region = {}
    for reg in REGIONS + ["other"]:
        f = [r for r in fires if r.get("region") == reg] if reg != "other" else []
        if not f:
            continue
        o = [r for r in f if r.get("http") == 200]
        n4 = [r for r in f if r.get("http") == 429]
        per_region[reg] = {"attempted": len(f), "http200": len(o), "http429": len(n4),
                           "rate429": round(len(n4) / len(f), 4),
                           "chars": sum(int(r.get("chars") or 0) for r in o)}
    per_acct = {}
    for r in fires:
        a = r.get("acct_sha12")
        cell = per_acct.setdefault(a, {"fires": 0, "ok": 0, "n429": 0, "other": 0, "chars": 0,
                                       "regions": {}})
        cell["fires"] += 1
        if r.get("http") == 200:
            cell["ok"] += 1
            cell["chars"] += int(r.get("chars") or 0)
            cell["regions"][r.get("region")] = cell["regions"].get(r.get("region"), 0) + 1
        elif r.get("http") == 429:
            cell["n429"] += 1
        else:
            cell["other"] += 1
    err_codes = {}
    for r in other:
        k = (r.get("err_code") or (r.get("err") or "?")[:40])
        err_codes[k] = err_codes.get(k, 0) + 1
    return {"attempted": len(fires), "http200": len(ok), "http429": len(r429), "other": len(other),
            "rate429": round(len(r429) / len(fires), 4) if fires else None,
            "rate200": round(len(ok) / len(fires), 4) if fires else None,
            "chars_sum": chars, "span_s": round(span, 1), "wall_s": round(wall, 1),
            "chars_s": round(chars / span, 1) if span > 0 else None,
            "chars_s_wall": round(chars / wall, 1) if wall > 0 else None,
            "chars_per_fire": round(chars / len(ok), 1) if ok else None,
            "err_codes": err_codes, "per_region": per_region, "per_acct": per_acct,
            "first429": next(({"acct": r.get("acct"), "lane": r.get("lane"),
                               "region": r.get("region"), "t0_off": r.get("t0_off"),
                               "err": (r.get("err") or "")[:160]} for r in r429), None)}


def main():
    global _bar
    step = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("STEP", "")).upper()
    w = wave_name()
    target = wave_target()
    od = outdir()
    try:
        c = cands()
    except Exception:
        c = None
    if step in ("PREFLIGHT", "STS", "FIRE", "FABLE", "SUM") and not c:
        c = cands()

    if step == "PREFLIGHT":
        assert len(c) == 59, "n=%d" % len(c)
        for x in c:
            assert x["ak"].startswith(("AKIA", "ASIA")) and len(x["sk"]) == 40
            assert not any(b in x["ak"] or b in x["sk"] for b in ("PN6P", "P9NY", "YUSR"))
            assert len(x["ak_sha12"]) == 12
        mode = plan_mode()
        items, fable = build_plan(mode)
        assert len(items) <= fires_cap(), "plan %d > cap %d" % (len(items), fires_cap())
        log("PREFLIGHT_OK wave=%s mode=%s accounts=%d fires=%d fable=%d total=%d target=%s in=%.0fs"
            % (w, mode, len(c), len(items), len(fable), len(items) + len(fable), iso(target),
               target - time.time()))
        if os.environ.get("ALLOW_LATE") != "1":
            assert time.time() < target - 60, "target passed"
        json.dump({"wave": w, "mode": mode, "accounts": len(c), "fires": len(items),
                   "fable": len(fable), "target": target, "at": iso()},
                  open(os.path.join(od, "plan_%s.json" % w), "w"), indent=1)
        return

    if step == "WAIT":
        off = float(os.environ.get("WAIT_OFF", str(WAVE_OFF[w])))
        margin = float(os.environ.get("WAIT_MARGIN", "120"))
        tgt = float(os.environ["T0_EPOCH"]) + off
        left = tgt - margin - time.time()
        d = max(0.0, min(560.0, left))
        log("WAIT wave=%s off=%.0f left=%.0fs sleeping=%.0fs" % (w, off, left, d))
        time.sleep(d)
        log("WAIT_DONE left_after=%.0fs" % (tgt - margin - time.time()))
        return

    if step == "STS":
        import random
        rng = random.Random(9912 + ord(w))
        sample = rng.sample(c, 2)
        recs = []
        for x in sample:
            rec = {"tag": "STS", "wave": w, "acct": x["acct"], "acct_sha12": x["ak_sha12"],
                   "region": "us-east-1"}
            try:
                cl = boto3.client("sts", region_name="us-east-1", aws_access_key_id=x["ak"],
                                  aws_secret_access_key=x["sk"],
                                  config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                                read_timeout=20))
                r = cl.get_caller_identity()
                rec.update({"ok": True, "account": r.get("Account")})
            except Exception as e:
                rec.update({"ok": False, "err": str(e)[:200]})
            recs.append(rec)
        jwrite(recs, "fires_sts.jsonl")
        log("STS_DONE ok=%d/%d" % (sum(1 for r in recs if r.get("ok")), len(recs)))
        return

    if step == "FIRE":
        mode = plan_mode()
        items, fable = build_plan(mode)
        assert len(items) <= fires_cap(), "plan %d > cap %d" % (len(items), fires_cap())
        log("FIRE_START wave=%s mode=%s items=%d target=%s in=%.0fs"
            % (w, mode, len(items), iso(target), target - time.time()))
        tpb = time.time()
        for x in c:
            for reg in REGIONS:
                try:
                    op_client(x, reg)
                except Exception as e:
                    log("PREBUILD_FAIL %s %s %s" % (x["ak_sha12"], reg, str(e)[:120]))
        log("PREBUILD_DONE clients=%d elapsed=%.1fs" % (len(_clients), time.time() - tpb))
        _bar = threading.Barrier(len(items), timeout=95)
        recs = []
        lock = threading.Lock()

        def run(x, reg, lane):
            r = op_fire(x, reg, lane, MODEL_OPUS, "D%d" % LANES, w, target)
            with lock:
                recs.append(r)

        ths = [threading.Thread(target=run, args=it, daemon=True) for it in items]
        t0 = time.time()
        for t in ths:
            t.start()
        for t in ths:
            left = t0 + join_budget() - time.time()
            if left <= 0:
                break
            t.join(timeout=left)
        alive = sum(1 for t in ths if t.is_alive())
        jwrite(recs, "fires_op.jsonl")
        log("FIRE_DONE collected=%d/%d alive=%d elapsed=%.1fs"
            % (len(recs), len(items), alive, time.time() - t0))
        return

    if step == "FABLE":
        _, fable = build_plan(plan_mode())
        ft = target + FABLE_OFF
        for x in c:
            try:
                op_client(x, "us-east-1")
            except Exception as e:
                log("PREBUILD_FAIL %s %s" % (x["ak_sha12"], str(e)[:120]))
        d = ft - time.time()
        log("FABLE_START n=%d target=%s in=%.0fs" % (len(fable), iso(ft), d))
        if d > 0:
            time.sleep(d)
        _bar = threading.Barrier(len(fable), timeout=95)
        recs = []
        lock = threading.Lock()

        def run(x, reg, lane):
            r = op_fire(x, reg, lane, MODEL_FABLE, "RF", w, ft)
            with lock:
                recs.append(r)

        ths = [threading.Thread(target=run, args=it, daemon=True) for it in fable]
        t0 = time.time()
        for t in ths:
            t.start()
        for t in ths:
            t.join(timeout=join_budget())
        jwrite(recs, "fires_fable.jsonl")
        log("FABLE_DONE collected=%d/%d elapsed=%.1fs" % (len(recs), len(fable), time.time() - t0))
        return

    if step == "SUM":
        rows = []
        for p in ("fires_op.jsonl", "fires_fable.jsonl"):
            fp = os.path.join(od, p)
            if os.path.exists(fp):
                for line in open(fp, errors="replace"):
                    line = line.strip()
                    if line:
                        rows.append(json.loads(line))
        s = summarize(rows)
        op = summarize([r for r in rows if r.get("model") == MODEL_OPUS])
        fab = summarize([r for r in rows if r.get("model") == MODEL_FABLE])
        final = {"wave": w, "mode": plan_mode(), "target": target, "target_iso": iso(target),
                 "plan": {"opus": len(build_plan(plan_mode())[0]),
                          "fable": len(build_plan(plan_mode())[1])},
                 "fires": {k: s[k] for k in ("attempted", "http200", "http429", "other", "rate429",
                                             "rate200", "chars_sum", "span_s", "wall_s", "chars_s",
                                             "chars_s_wall", "chars_per_fire", "err_codes",
                                             "per_region", "first429")},
                 "opus": {k: op[k] for k in ("attempted", "http200", "http429", "rate429",
                                             "chars_sum", "span_s", "chars_s", "chars_per_fire")},
                 "fable": {k: fab[k] for k in ("attempted", "http200", "http429", "rate429",
                                               "chars_sum", "span_s", "chars_s")},
                 "per_acct": s["per_acct"]}
        json.dump(final, open(os.path.join(od, "FINAL_%s.json" % w), "w"), indent=1)
        json.dump(s["per_acct"], open(os.path.join(od, "per_acct_%s.json" % w), "w"), indent=1)
        log("SUM_DONE wave=%s attempted=%d 200=%d 429=%d other=%d chars=%d chars_s=%s rate429=%s"
            % (w, s["attempted"], s["http200"], s["http429"], s["other"], s["chars_sum"],
               s["chars_s"], s["rate429"]))
        log("SUM_REGION " + json.dumps(s["per_region"], ensure_ascii=False)[:1800])
        return

    if step == "DECIDE":
        a = b = None
        for cand_dir, name in ((os.path.join(HERE, "dec_a"), "a"),
                               (os.path.join(HERE, "dec_b"), "b")):
            for root, _ds, fs in os.walk(cand_dir):
                for f in fs:
                    if f == "FINAL_%s.json" % name:
                        try:
                            d = json.load(open(os.path.join(root, f)))
                            if name == "a":
                                a = d
                            else:
                                b = d
                        except Exception as e:
                            log("DECIDE_BAD_FINAL %s %s" % (f, e))
        basis = {}
        if not a or not b:
            mode = "dual"
            basis = {"fallback": "missing_final", "have_a": bool(a), "have_b": bool(b)}
        else:
            fa, fb = a["fires"], b["fires"]
            cs_a = fa.get("chars_s") or 0.0
            cs_b = fb.get("chars_s") or 0.0
            r_a = fa.get("rate429") or 0.0
            r_b = fb.get("rate429") or 0.0
            basis = {"a_chars_s": cs_a, "b_chars_s": cs_b, "a_rate429": r_a, "b_rate429": r_b,
                     "a_200": fa.get("http200"), "b_200": fb.get("http200"),
                     "a_chars": fa.get("chars_sum"), "b_chars": fb.get("chars_sum")}
            if r_a > 0.5:
                mode = "single8"
            elif cs_a >= 1.5 * max(cs_b, 1e-9) and r_a <= 0.2:
                mode = "dual"
            else:
                mode = "partition"
        mj = {"mode": mode, "basis": basis, "decided_at": iso()}
        json.dump(mj, open(os.path.join(od, "mode.json"), "w"), indent=1)
        log("DECIDE mode=%s basis=%s" % (mode, json.dumps(basis, ensure_ascii=False)))
        return

    raise SystemExit("unknown step %r" % step)


if __name__ == "__main__":
    main()
