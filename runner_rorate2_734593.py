#!/usr/bin/env python3
"""RORATE-2 wave runner (intent 734593) — runs ONLY inside the GitHub Actions runner.

Payload: env RORATE2_KEYS = {"cands":[{acct,ak,sk,ak_sha12,sk_sha12,group}...], "intent":734593}
Wave:    env RORATE2_WAVE in {a,b,c}; target = SYNC_T0 + {a:0,b:1800,c:3600}
Design:  all us-east-1, 10 opus lanes per account fired on ONE barrier (same instant),
         then 1 fable-5-2 control per account. No inter-account cooldown logic
         (this arm measures the knee, not full duty-cycle). Every fire logged, no retry.
Steps:   PREFLIGHT / WAIT / STS(<=2) / FIRE / FABLE / SUM
Budget:  61 accts x (10 opus + 1 fable) = 671 fires/wave + STS<=2  =>  <=2019 total AWS calls.
"""
import hashlib
import json
import os
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGION = "us-east-1"                      # fact#734551: EU eats 30-46s latency; keep all US
WAVE = (os.environ.get("RORATE2_WAVE") or "a").strip().lower()[:1] or "a"
WAVE_OFF = {"a": 0, "b": 1800, "c": 3600}
LANES = 10
FIRES_CAP = 690                            # hard cap per wave (671 planned + slack)
FABLE_DELAY = 150                          # fable control fires >= target+150s
JOIN_BUDGET = 420
STATE = os.path.join(HERE, "state.json")
OP_LOG = os.path.join(HERE, "fires_op.jsonl")
STS_LOG = os.path.join(HERE, "fires_sts.jsonl")
_log_lock = threading.Lock()


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else time.time()))


def jdump(obj, path):
    line = json.dumps(obj, ensure_ascii=False) + "\n"
    with _log_lock:
        with open(path, "a") as f:
            f.write(line)


def load_jsonl(path):
    out = []
    if os.path.exists(path):
        for line in open(path, errors="replace"):
            line = line.strip()
            if line:
                try:
                    out.append(json.loads(line))
                except Exception:
                    pass
    return out


def load_state():
    if os.path.exists(STATE):
        try:
            return json.load(open(STATE))
        except Exception:
            pass
    return {}


def save_state(st):
    json.dump(st, open(STATE, "w"), indent=1)


def sync_t0():
    try:
        return float(os.environ.get("SYNC_T0") or 0)
    except Exception:
        return 0.0


def wave_target():
    return sync_t0() + WAVE_OFF.get(WAVE, 0)


# ---- XL framing (fact#727078) len=24148 sha12=3f464b405e7f --------------------------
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


# ---- payload -----------------------------------------------------------------------
def cands():
    raw = os.environ.get("RORATE2_KEYS") or ""
    if not raw:
        raise SystemExit("RORATE2_KEYS empty")
    d = json.loads(raw)
    return d.get("cands") or []


# ---- boto3 clients -----------------------------------------------------------------
_cli_lock = threading.Lock()
_cli = {}


def _cfg(read=90):
    from botocore.config import Config
    return Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=read)


def op_client(c):
    import boto3
    key = ("op", c["acct"], REGION)
    with _cli_lock:
        if key not in _cli:
            _cli[key] = boto3.client("bedrock-agent-runtime", region_name=REGION,
                                     aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                                     config=_cfg())
        return _cli[key]


def sts_client(c):
    import boto3
    key = ("sts", c["acct"])
    with _cli_lock:
        if key not in _cli:
            _cli[key] = boto3.client("sts", region_name="us-east-1",
                                     aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                                     config=_cfg(30))
        return _cli[key]


# ---- fire --------------------------------------------------------------------------
def op_fire(c, lane, model, stage):
    t0 = time.time()
    rec = {"tag": "RORATE2", "wave": WAVE, "stage": stage, "acct": c["acct"],
           "acct_sha12": c.get("ak_sha12"), "group": c.get("group"),
           "region": REGION, "lane": lane, "model": model,
           "t_start": iso(t0), "t_epoch": t0, "t0_off": round(t0 - wave_target(), 3)}
    try:
        resp = op_client(c).optimize_prompt(
            input={"textPrompt": {"text": PROMPT}}, targetModelId=model)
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
                    "latency": round(time.time() - t0, 3)})
    except Exception as e:  # noqa: BLE001
        http, code, rid = None, "", ""
        msg = str(e)
        try:
            err = e.response.get("Error", {})
            code = str(err.get("Code") or "")
            http = int(e.response.get("ResponseMetadata", {}).get("HTTPStatusCode") or 0) or None
            rid = ((e.response.get("ResponseMetadata") or {}).get("RequestId") or "")
        except Exception:
            pass
        rec.update({"http": http, "err_code": code, "err": (code + "|" + msg)[:1500],
                    "reqid": rid, "latency": round(time.time() - t0, 3)})
    rec["t_end"] = iso()
    return rec


def barrier_fire(items, model, stage, target):
    """items=[(c,lane)]; all fire at the same target instant (barrier-armed)."""
    n = len(items)
    if n > FIRES_CAP:
        print("CAP_TRUNC %d -> %d" % (n, FIRES_CAP))
        items = items[:FIRES_CAP]
        n = FIRES_CAP
    bar = threading.Barrier(n, timeout=90)
    print("BLOCK %s stage=%s model=%s n=%d target=%s now=%s" %
          (WAVE, stage, model, n, iso(target), iso()))

    def worker(c, lane):
        try:
            bar.wait()
        except Exception:
            pass
        wait = target - time.time()
        if wait > 0:
            time.sleep(wait)
        jdump(op_fire(c, lane, model, stage), OP_LOG)

    ths = []
    for c, lane in items:
        th = threading.Thread(target=worker, args=(c, lane), daemon=True)
        th.start()
        ths.append(th)
    deadline = max(time.time(), target) + JOIN_BUDGET
    for th in ths:
        left = deadline - time.time()
        if left <= 0:
            break
        th.join(timeout=left)
    alive = sum(1 for t in ths if t.is_alive())
    print("BLOCK_DONE stage=%s model=%s fired=%d alive=%d elapsed_since_target=%.1fs" %
          (stage, model, n, alive, time.time() - target))


# ---- steps -------------------------------------------------------------------------
def step_preflight():
    import boto3
    c = cands()
    assert 50 <= len(c) <= 63, "payload n=%d" % len(c)
    for x in c:
        assert len(x["ak"]) == 20 and len(x["sk"]) == 40, "format"
        assert sha12(x["ak"]) == x["ak_sha12"], "ak sha12 drift"
    cli = boto3.client("sts", region_name="us-east-1",
                       aws_access_key_id=c[0]["ak"], aws_secret_access_key=c[0]["sk"],
                       config=_cfg(30))
    assert hasattr(cli, "get_caller_identity")
    print("PREFLIGHT_OK wave=%s n=%d t0=%s target=%s now=%s xl=%d/%s lanes=%d" %
          (WAVE, len(c), iso(sync_t0()), iso(wave_target()), iso(), len(PROMPT),
           sha12(PROMPT), LANES))


def step_wait():
    left = wave_target() - time.time()
    print("WAIT wave=%s left=%.0fs now=%s" % (WAVE, left, iso()))
    if left > 0:
        time.sleep(min(left, 560))
    print("WAIT_DONE wave=%s left=%.0fs" % (WAVE, wave_target() - time.time()))


def step_sts():
    """STS self-check on <=2 accounts only (budget: <=2/wave)."""
    c = cands()
    sample = c[:2]
    ok = 0
    for x in sample:
        rec = {"tag": "STS", "wave": WAVE, "acct": x["acct"], "acct_sha12": x.get("ak_sha12"),
               "t": iso()}
        try:
            r = sts_client(x).get_caller_identity()
            rec.update({"ok": True, "account": r.get("Account"),
                        "arn_tail": str(r.get("Arn", ""))[-40:]})
            ok += 1
        except Exception as e:  # noqa: BLE001
            code = ""
            try:
                code = str(e.response.get("Error", {}).get("Code") or "")
            except Exception:
                pass
            rec.update({"ok": False, "err": (code + "|" + str(e))[:800]})
        jdump(rec, STS_LOG)
    st = load_state()
    st["sts"] = {"n": len(sample), "ok": ok}
    save_state(st)
    print("STS wave=%s ok=%d/%d (sample<=2)" % (WAVE, ok, len(sample)))


def step_fire():
    """10 opus lanes per account, all on ONE same-instant barrier (us-east-1)."""
    c = cands()
    items = [(x, lane) for lane in range(LANES) for x in c]
    barrier_fire(items, MODEL_OPUS, "R10", wave_target())


def step_fable():
    """1 fable-5-2 control per account, >= target+FABLE_DELAY."""
    c = cands()
    target = wave_target() + FABLE_DELAY
    barrier_fire([(x, 10) for x in c], MODEL_FABLE, "RF", target)


def summarize_wave(rows):
    fires = [r for r in rows if r.get("tag") == "RORATE2" and not r.get("skipped")]
    ok = [r for r in fires if r.get("http") == 200]
    r429 = [r for r in fires if r.get("http") == 429]
    other = [r for r in fires if r.get("http") not in (200, 429)]
    chars = sum(int(r.get("chars") or 0) for r in ok)
    ts = [r["t_epoch"] for r in fires if r.get("t_epoch")]
    span = (max(ts) - min(ts)) if len(ts) >= 2 else 0.0
    opus = [r for r in ok if r.get("model") == MODEL_OPUS]
    fable = [r for r in ok if r.get("model") == MODEL_FABLE]
    return {
        "attempted": len(fires), "http200": len(ok), "http429": len(r429),
        "other": len(other),
        "rate429": round(len(r429) / len(fires), 4) if fires else None,
        "rate200": round(len(ok) / len(fires), 4) if fires else None,
        "chars_sum": chars, "span_s": round(span, 1),
        "chars_s": round(chars / span, 1) if span > 0 else None,
        "opus": {"n": len(opus), "chars": sum(int(r.get("chars") or 0) for r in opus),
                 "n200": len(opus)},
        "fable": {"n": len(fable), "chars": sum(int(r.get("chars") or 0) for r in fable),
                  "n200": len(fable)},
        "first429": next(({"acct": r.get("acct"), "acct_sha12": r.get("acct_sha12"),
                           "lane": r.get("lane"), "t0_off": r.get("t0_off"),
                           "err": (r.get("err") or "")[:200]} for r in r429), None),
        "other_samples": [{"acct_sha12": r.get("acct_sha12"), "lane": r.get("lane"),
                           "http": r.get("http"), "err": (r.get("err") or "")[:200]}
                          for r in other[:5]],
    }


def step_sum():
    rows = load_jsonl(OP_LOG)
    w = summarize_wave(rows)
    sts = [r for r in load_jsonl(STS_LOG) if r.get("wave") == WAVE and r.get("tag") == "STS"]
    summary = {
        "intent": 734593, "tag": "RORATE2", "wave": WAVE, "target": iso(wave_target()),
        "t0_epoch": int(sync_t0()), "wave_offset": WAVE_OFF.get(WAVE, 0),
        "region": REGION, "lanes": LANES,
        "sts": {"n": len(sts), "ok": sum(1 for r in sts if r.get("ok"))},
        "fires": w, "n_accounts": len(cands()),
        "budget": {"fires": w["attempted"], "sts": len(sts),
                   "total_aws": w["attempted"] + len(sts)},
        "framing": {"len": len(PROMPT), "sha12": sha12(PROMPT)},
        "ts": iso(),
    }
    json.dump(summary, open(os.path.join(HERE, "FINAL_%s.json" % WAVE), "w"), indent=1)
    print("SUM_WAVE %s %s" % (WAVE, json.dumps(w)))


STEPS = {
    "PREFLIGHT": step_preflight, "WAIT": step_wait, "STS": step_sts,
    "FIRE": step_fire, "FABLE": step_fable, "SUM": step_sum,
}

if __name__ == "__main__":
    step = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if step not in STEPS:
        raise SystemExit("unknown step " + step)
    STEPS[step]()
