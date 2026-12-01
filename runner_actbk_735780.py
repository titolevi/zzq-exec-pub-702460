#!/usr/bin/env python3
"""ACT-BUCKET-OPIM-1 runner (intent 735780).

Question: do OptimizePrompt (agent-runtime, OP) and InvokeModel (runtime, IM)
share the same per-account TPM/RPM bucket for anthropic.claude-opus-5-5?

Phases (inside GitHub Actions runner, us-east-1 only, no retries):
  P1  OP admission census : every roster account x 1 optimize_prompt (XL framing, opus)
  P2  dual-plane screen   : every P1-200 account x 1 tiny InvokeModel (opus)
  P3  same-instant trials : up to 2 dual-plane accounts (P1 200 & P2 200):
        T-A 10 lanes IM big-body at t=0
        T-B 10 lanes OP XL       at t=0
        T-C 10 IM + 10 OP        at t=0
        >=TRIAL_SPACING s start-to-start between trials
      criteria: C_im429 - A_im429 > .15  OR  C_op429 - B_op429 > .15  => SHARED
                both |delta| <= .10                                 => INDEPENDENT
                otherwise                                           => PARTIAL

Hard rules: total AWS call budget <= 250 (P1 59 + P2 <=59 + P3 <=80 + STS 2),
absolute fire deadline = T0_EPOCH + DEADLINE_OFF (default 960s), no CreateAccessKey,
no IAM write, no enumeration. Logs carry acct_sha12 only, never plaintext keys.
"""
import hashlib
import json
import os
import queue
import sys
import threading
import time

import boto3
from botocore.config import Config

MODEL_OPUS = "anthropic.claude-opus-5-5"
REGION = "us-east-1"
TAG = "ACTBK"
P1_LANES = int(os.environ.get("P1_LANES", "20"))
P2_LANES = int(os.environ.get("P2_LANES", "20"))
P3_LANES = int(os.environ.get("P3_LANES", "10"))
TRIAL_SPACING = float(os.environ.get("TRIAL_SPACING", "95"))
MAX_DUAL = int(os.environ.get("MAX_DUAL", "2"))
IM_MAXTOK = int(os.environ.get("IM_MAXTOK", "4096"))
EXPECT_N = int(os.environ.get("EXPECT_N", "59"))
HERE = os.path.dirname(os.path.abspath(__file__))

PROBE_IM_TEXT = "Reply with exactly: ACTBK-IM"

# ---- XL framing (fact#727078) len=24148 sha12=3f464b405e7f (verbatim from RORATE-2/USDUAL) --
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


def _build_xl():
    parts = [FRAMING_L + "\n\nReference notes from the bakers' log:\n"]
    total = len(parts[0])
    n = 0
    while total < XL_TARGET:
        n += 1
        s = _BLOCK.format(i=n)
        parts.append(s)
        total += len(s)
    return "".join(parts)


def sha12(s):
    return hashlib.sha256(s.encode("utf-8", "replace")).hexdigest()[:12]


PROMPT = _build_xl()
assert len(PROMPT) == 24148, "XL prompt len=%d" % len(PROMPT)
assert sha12(PROMPT) == "3f464b405e7f", "XL prompt sha12=%s" % sha12(PROMPT)


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t else time.time()))


def log(msg):
    print(msg, flush=True)


def outdir():
    p = os.environ.get("OUT_DIR") or os.path.join(HERE, "out")
    os.makedirs(p, exist_ok=True)
    return p


def cands():
    raw = os.environ.get("ACTBK_KEYS") or ""
    if not raw:
        p = os.path.join(HERE, "accounts_actbk_735780.json")
        if os.path.exists(p):
            raw = open(p).read()
    d = json.loads(raw)
    return d["cands"] if isinstance(d, dict) else d


def t0_epoch():
    return float(os.environ["T0_EPOCH"])


def deadline_epoch():
    return t0_epoch() + float(os.environ.get("DEADLINE_OFF", "960"))


_clients = {}
_clients_lock = threading.Lock()


def _client(service, c):
    k = (service, c["acct"])
    cl = _clients.get(k)
    if cl is not None:
        return cl
    with _clients_lock:
        cl = _clients.get(k)
        if cl is not None:
            return cl
        ro = 110 if service == "bedrock-runtime" else 95
        cl = boto3.client(
            service, region_name=REGION,
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 0}, connect_timeout=15,
                          read_timeout=ro, max_pool_connections=24))
        _clients[k] = cl
        return cl


def op_client(c):
    return _client("bedrock-agent-runtime", c)


def im_client(c):
    return _client("bedrock-runtime", c)


def _extract_op(resp):
    text = ""
    for ev in resp.get("optimizedPrompt", []) or []:
        if isinstance(ev, dict):
            e = ev.get("optimizedPromptEvent") or {}
            p = (e.get("optimizedPrompt") or {}).get("textPrompt") or {}
            if p.get("text"):
                text += p["text"]
        elif isinstance(ev, (bytes, bytearray)):
            text += ev.decode("utf-8", "replace")
    return text


def fire(c, lane, kind, stage, trial=None, target=None, bar=None):
    """kind: op | im_small | im_big. Returns a result record (never raises)."""
    rec = {"tag": TAG, "stage": stage, "trial": trial, "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group"), "region": REGION,
           "lane": lane, "kind": kind, "model": MODEL_OPUS}
    t0 = time.time()
    try:
        cl = op_client(c) if kind == "op" else im_client(c)
        if bar is not None:
            try:
                bar.wait()
            except Exception:
                pass
        if target is not None:
            d = target - time.time()
            if d > 0:
                time.sleep(d)
        t_start = time.time()
        rec.update({"t_start": iso(t_start), "t_epoch": round(t_start, 3)})
        if target is not None:
            rec["t0_off"] = round(t_start - target, 3)
        if kind == "op":
            resp = cl.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                      targetModelId=MODEL_OPUS)
            text = _extract_op(resp)
            rid = ((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
            rec.update({"http": 200, "chars": len(text), "reqid": rid,
                        "text_sha12": sha12(text),
                        "latency": round(time.time() - t_start, 3)})
        else:
            content = PROMPT if kind == "im_big" else PROBE_IM_TEXT
            mt = IM_MAXTOK if kind == "im_big" else 16
            body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                               "max_tokens": mt,
                               "messages": [{"role": "user", "content": content}]})
            resp = cl.invoke_model(modelId=MODEL_OPUS, body=body,
                                   contentType="application/json", accept="application/json")
            raw = resp["body"].read()
            j = json.loads(raw)
            text = "".join(b.get("text", "") for b in (j.get("content") or []))
            usage = j.get("usage") or {}
            rid = ((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
            rec.update({"http": 200, "chars": len(text),
                        "in_tok": usage.get("input_tokens"),
                        "out_tok": usage.get("output_tokens"),
                        "stop_reason": j.get("stop_reason"), "reqid": rid,
                        "text_sha12": sha12(text),
                        "latency": round(time.time() - t_start, 3)})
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


def jread(name):
    p = os.path.join(outdir(), name)
    rows = []
    if os.path.exists(p):
        for line in open(p, errors="replace"):
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    return rows


def run_pool(items, lane_n, fn, join_budget):
    """Fire (item, lane) concurrently with lane_n workers; each fn never raises."""
    q = queue.Queue()
    for it in items:
        q.put(it)
    recs = []
    lock = threading.Lock()

    def worker(lane):
        while True:
            if time.time() > deadline_epoch():
                return
            try:
                it = q.get_nowait()
            except queue.Empty:
                return
            r = fn(it, lane)
            with lock:
                recs.append(r)

    ths = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(lane_n)]
    t0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        left = t0 + join_budget - time.time()
        if left <= 0:
            break
        t.join(timeout=left)
    alive = sum(1 for t in ths if t.is_alive())
    return recs, alive


def rate429(recs):
    n = len(recs)
    if not n:
        return None
    return round(sum(1 for r in recs if r.get("http") == 429) / n, 3)


def trial_stats(recs):
    ok = [r for r in recs if r.get("http") == 200]
    r429 = [r for r in recs if r.get("http") == 429]
    other = [r for r in recs if r.get("http") not in (200, 429)]
    chars = sum(int(r.get("chars") or 0) for r in ok)
    ts = [r["t_epoch"] for r in recs if r.get("t_epoch")]
    te = [r["t_epoch"] + float(r.get("latency") or 0) for r in recs if r.get("t_epoch")]
    span = (max(ts) - min(ts)) if len(ts) >= 2 else 0.0
    return {"attempted": len(recs), "http200": len(ok), "http429": len(r429),
            "other": len(other), "rate429": rate429(recs),
            "chars_sum": chars, "span_s": round(span, 2),
            "chars_s": round(chars / span, 1) if span > 0 else None,
            "err_codes": sorted(set((r.get("err_code") or "") for r in other if r.get("err_code"))),
            "lat_med": (sorted(float(r.get("latency") or 0) for r in ok)[len(ok) // 2]
                        if ok else None),
            "first_err": next(((r.get("acct_sha12"), (r.get("err") or "")[:200])
                               for r in other), None)}


def main():
    step = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("STEP", "")).upper()
    od = outdir()

    if step == "PREFLIGHT":
        c = cands()
        assert len(c) == EXPECT_N, "n=%d expected=%d" % (len(c), EXPECT_N)
        for x in c:
            assert x["ak"].startswith(("AKIA", "ASIA")), x["ak"][:8]
            assert len(x["sk"]) == 40, len(x["sk"])
            assert not any(b in x["ak"] or b in x["sk"] for b in ("PN6P", "P9NY", "YUSR"))
            assert len(x["ak_sha12"]) == 12
        t0 = t0_epoch()
        budget = len(c) + len(c) + MAX_DUAL * (2 * P3_LANES + 2 * P3_LANES) + 2
        # per-account P3 = T-A 10 + T-B 10 + T-C 20 = 4*P3_LANES
        budget = len(c) + len(c) + MAX_DUAL * 4 * P3_LANES + 2
        assert budget <= 250, "budget %d > 250" % budget
        log("PREFLIGHT_OK accounts=%d p1_lanes=%d p2_lanes=%d p3_lanes=%d max_dual=%d "
            "budget_max=%d target=%s in=%.0fs deadline=%s"
            % (len(c), P1_LANES, P2_LANES, P3_LANES, MAX_DUAL, budget,
               iso(t0), t0 - time.time(), iso(deadline_epoch())))
        assert time.time() < deadline_epoch() - 300, "fire window gone"
        json.dump({"accounts": len(c), "p1_lanes": P1_LANES, "p2_lanes": P2_LANES,
                   "p3_lanes": P3_LANES, "max_dual": MAX_DUAL, "target": t0,
                   "target_iso": iso(t0), "deadline_iso": iso(deadline_epoch()),
                   "budget_max": budget, "prompt_len": len(PROMPT),
                   "prompt_sha12": sha12(PROMPT), "at": iso()},
                  open(os.path.join(od, "plan.json"), "w"), indent=1)
        return

    if step == "WAIT":
        margin = float(os.environ.get("WAIT_MARGIN", "120"))
        tgt = t0_epoch()
        left = tgt - margin - time.time()
        d = max(0.0, min(560.0, left))
        log("WAIT left=%.0fs sleeping=%.0fs" % (left, d))
        time.sleep(d)
        log("WAIT_DONE left_after=%.0fs" % (tgt - margin - time.time()))
        return

    if step == "STS":
        import random
        c = cands()
        rng = random.Random(7810)
        sample = rng.sample(c, min(2, len(c)))
        recs = []
        for x in sample:
            rec = {"tag": "STS", "stage": "STS", "acct": x["acct"],
                   "acct_sha12": x["ak_sha12"], "region": REGION}
            try:
                cl = boto3.client("sts", region_name=REGION, aws_access_key_id=x["ak"],
                                  aws_secret_access_key=x["sk"],
                                  config=Config(retries={"max_attempts": 0},
                                                connect_timeout=10, read_timeout=20))
                r = cl.get_caller_identity()
                rec.update({"ok": True, "account": r.get("Account")})
            except Exception as e:  # noqa: BLE001
                rec.update({"ok": False, "err": str(e)[:200]})
            recs.append(rec)
        jwrite(recs, "fires_sts.jsonl")
        log("STS_DONE ok=%d/%d" % (sum(1 for r in recs if r.get("ok")), len(recs)))
        return

    if step == "P1":
        c = cands()
        log("P1_START accounts=%d lanes=%d deadline=%s"
            % (len(c), P1_LANES, iso(deadline_epoch())))
        t0 = time.time()
        recs, alive = run_pool(c, P1_LANES,
                               lambda x, lane: fire(x, lane, "op", "P1"), 420)
        jwrite(recs, "fires_p1.jsonl")
        n200 = sum(1 for r in recs if r.get("http") == 200)
        log("P1_DONE collected=%d/%d alive=%d 200=%d elapsed=%.1fs"
            % (len(recs), len(c), alive, n200, time.time() - t0))
        return

    if step == "P2":
        p1 = jread("fires_p1.jsonl")
        p1_200 = sorted(set(r["acct"] for r in p1 if r.get("http") == 200))
        if not p1_200:
            jwrite([], "fires_p2.jsonl")
            log("P2_SKIP no P1-200 accounts -> ACTBUCKET_NO_OP")
            return
        by_acct = {x["acct"]: x for x in cands()}
        items = [by_acct[a] for a in p1_200 if a in by_acct]
        log("P2_START op200=%d lanes=%d deadline=%s"
            % (len(items), P2_LANES, iso(deadline_epoch())))
        t0 = time.time()
        recs, alive = run_pool(items, P2_LANES,
                               lambda x, lane: fire(x, lane, "im_small", "P2"), 540)
        jwrite(recs, "fires_p2.jsonl")
        n200 = sum(1 for r in recs if r.get("http") == 200)
        log("P2_DONE collected=%d/%d alive=%d im200=%d elapsed=%.1fs"
            % (len(recs), len(items), alive, n200, time.time() - t0))
        return

    if step == "P3":
        p1 = jread("fires_p1.jsonl")
        p2 = jread("fires_p2.jsonl")
        p1_200 = set(r["acct"] for r in p1 if r.get("http") == 200)
        p2_200 = set(r["acct"] for r in p2 if r.get("http") == 200)
        dual = sorted(p1_200 & p2_200)
        log("P3_DUAL n=%d %s" % (len(dual), [sha12(a) for a in dual[:4]]))
        plan = {"dual": dual, "max_dual": MAX_DUAL, "trials": [],
                "deadline": iso(deadline_epoch())}
        if not dual:
            jwrite([], "fires_p3.jsonl")
            json.dump(plan, open(os.path.join(od, "p3_plan.json"), "w"), indent=1)
            log("P3_SKIP no dual-plane account")
            return
        by_acct = {x["acct"]: x for x in cands()}

        all_recs = []
        lock = threading.Lock()
        chose = [a for a in dual if a in by_acct][:MAX_DUAL]

        def run_trial(x, label, kinds):
            """kinds: list of ('op'|'im_big'), one entry per lane."""
            if time.time() + 130 > deadline_epoch():
                return None
            items = [(k, i) for k in kinds for i in range(P3_LANES)]
            bar = threading.Barrier(len(items), timeout=95)
            start = time.time() + 2.0
            recs = []

            def one(it):
                k, lane = it
                r = fire(x, lane, k, "P3", trial=label, target=start, bar=bar)
                with lock:
                    recs.append(r)

            ths = [threading.Thread(target=one, args=(it,), daemon=True) for it in items]
            for t in ths:
                t.start()
            for t in ths:
                left = start + 150 - time.time()
                if left <= 0:
                    break
                t.join(timeout=left)
            alive = sum(1 for t in ths if t.is_alive())
            log("TRIAL %s acct=%s kinds=%s collected=%d/%d alive=%d start=%s"
                % (label, x["acct_sha12"], kinds, len(recs), len(items), alive, iso(start)))
            return {"label": label, "kinds": kinds, "start": start, "recs": recs, "alive": alive}

        for x in chose:
            seq = [("T-A", ["im_big"]), ("T-B", ["op"]), ("T-C", ["im_big", "op"])]
            for label, kinds in seq:
                res = run_trial(x, label, kinds)
                if res is None:
                    plan["trials"].append({"acct": x["ak_sha12"], "label": label,
                                           "skipped": "deadline"})
                    break
                plan["trials"].append({"acct": x["ak_sha12"], "label": label,
                                       "start": iso(res["start"]),
                                       "collected": len(res["recs"]), "alive": res["alive"]})
                all_recs.extend(res["recs"])
                # spacing >= TRIAL_SPACING start-to-start
                nxt = res["start"] + TRIAL_SPACING
                d = nxt - time.time()
                if d > 0:
                    log("TRIAL_GAP sleep=%.1fs" % d)
                    time.sleep(d)
            if time.time() + 130 > deadline_epoch():
                log("P3_DEADLINE_STOP after acct=%s" % x["acct_sha12"])
                break
        jwrite(all_recs, "fires_p3.jsonl")
        json.dump(plan, open(os.path.join(od, "p3_plan.json"), "w"), indent=1)
        log("P3_DONE recs=%d" % len(all_recs))
        return

    if step == "SUM":
        p1 = jread("fires_p1.jsonl")
        p2 = jread("fires_p2.jsonl")
        p3 = jread("fires_p3.jsonl")

        def census(recs):
            ok = [r for r in recs if r.get("http") == 200]
            c = {}
            for r in recs:
                k = str(r.get("http"))
                c[k] = c.get(k, 0) + 1
            errs = {}
            for r in recs:
                if r.get("http") != 200:
                    k = (str(r.get("http")) + "|" + (r.get("err_code") or ""))[:80]
                    errs[k] = errs.get(k, 0) + 1
            return {"attempted": len(recs), "http_hist": c, "err_classes": errs,
                    "chars_sum": sum(int(r.get("chars") or 0) for r in ok)}

        sha_map = {}
        for r in p1 + p2 + p3:
            if r.get("acct") and r.get("acct_sha12"):
                sha_map[r["acct"]] = r["acct_sha12"]
        p1_200 = sorted(set(r["acct"] for r in p1 if r.get("http") == 200))
        p2_200 = sorted(set(r["acct"] for r in p2 if r.get("http") == 200))
        dual = sorted(set(p1_200) & set(p2_200))

        by = {}
        for r in p3:
            key = (r.get("acct"), r.get("trial"), r.get("kind"))
            by.setdefault(key, []).append(r)

        acct_verdicts = {}
        trials_out = {}
        for r in p3:
            a = r.get("acct")
            if a not in acct_verdicts:
                acct_verdicts[a] = {"acct_sha12": r.get("acct_sha12")}
        for a in sorted(set(x.get("acct") for x in p3)):
            st = {}
            for label in ("T-A", "T-B", "T-C"):
                for kind in ("im_big", "op"):
                    recs = by.get((a, label, kind), [])
                    if recs:
                        st[label + ":" + kind] = trial_stats(recs)
            a_im = (st.get("T-A:im_big") or {}).get("rate429")
            b_op = (st.get("T-B:op") or {}).get("rate429")
            c_im = (st.get("T-C:im_big") or {}).get("rate429")
            c_op = (st.get("T-C:op") or {}).get("rate429")
            d_im = d_op = None
            verdict = "NO_DATA"
            if None not in (a_im, b_op, c_im, c_op):
                d_im = round(c_im - a_im, 3)
                d_op = round(c_op - b_op, 3)
                if d_im > 0.15 or d_op > 0.15:
                    verdict = "SHARED"
                elif abs(d_im) <= 0.10 and abs(d_op) <= 0.10:
                    verdict = "INDEPENDENT"
                else:
                    verdict = "PARTIAL"
            elif a_im is not None and b_op is not None and (c_im is None or c_op is None):
                verdict = "PARTIAL"
            offs = [abs(float(r.get("t0_off") or 0)) for r in p3 if r.get("acct") == a and r.get("t0_off") is not None]
            t_a = st.get("T-A:im_big") or {}
            t_b = st.get("T-B:op") or {}
            baseline_saturated = bool((t_a.get("rate429") or 0) >= 0.9 or (t_b.get("rate429") or 0) >= 0.9)
            trial_invalid = any((st.get(k) or {}).get("http200", 0) == 0 and
                                (st.get(k) or {}).get("http429", 0) == 0
                                for k in ("T-A:im_big", "T-B:op", "T-C:im_big", "T-C:op"))
            acct_verdicts[a].update({"trials": st, "delta_im": d_im, "delta_op": d_op,
                                     "verdict": verdict,
                                     "baseline_saturated": baseline_saturated,
                                     "trial_invalid": trial_invalid,
                                     "max_abs_t0_off": round(max(offs), 3) if offs else None})
            trials_out[a] = acct_verdicts[a]

        verdicts = [v["verdict"] for v in acct_verdicts.values()]
        if not p1 or not p1_200:
            pre = "ACTBUCKET_NO_OP"
        elif not p2_200 or not dual:
            pre = "ACTBUCKET_NO_DUAL"
        elif not p3:
            pre = "ACTBUCKET_BLOCKED"
        elif all(v == "INDEPENDENT" for v in verdicts):
            pre = "ACTBUCKET_INDEPENDENT"
        elif any(v == "SHARED" for v in verdicts) and all(v in ("SHARED",) for v in verdicts):
            pre = "ACTBUCKET_SHARED"
        elif any(v == "SHARED" for v in verdicts):
            pre = "ACTBUCKET_PARTIAL"
        else:
            pre = "ACTBUCKET_PARTIAL"

        counts = {"P1": len(p1), "P2": len(p2), "P3": len(p3),
                  "STS": len(jread("fires_sts.jsonl")),
                  "total_aws": len(p1) + len(p2) + len(p3) + len(jread("fires_sts.jsonl"))}
        final = {"tag": TAG, "intent": 735780, "target": t0_epoch(),
                 "target_iso": iso(t0_epoch()), "deadline_iso": iso(deadline_epoch()),
                 "prompt_len": len(PROMPT), "prompt_sha12": sha12(PROMPT),
                 "calls": counts, "p1": census(p1), "p2": census(p2),
                 "p1_200_accts": [sha_map.get(a, sha12(a)) for a in p1_200],
                 "dual_accts": [sha_map.get(a, sha12(a)) for a in dual],
                 "trials": trials_out, "verdict_pre": pre,
                 "criteria": {"shared": "C-A>0.15 on im OR C-B>0.15 on op",
                              "independent": "both |delta|<=0.10",
                              "else": "PARTIAL"}}
        json.dump(final, open(os.path.join(od, "FINAL.json"), "w"), indent=1)
        log("SUM_DONE " + json.dumps({"calls": counts, "p1_200": len(p1_200),
                                      "dual": len(dual), "verdict_pre": pre,
                                      "deltas": {k: [v.get("delta_im"), v.get("delta_op")]
                                                 for k, v in acct_verdicts.items()}},
                                     ensure_ascii=False))
        return

    raise SystemExit("unknown step %r" % step)


if __name__ == "__main__":
    main()
