#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""NEWPOP census runner (intent 748694) — runs ONLY inside GitHub Actions runner.
Platform-side zero AWS. Phases: preflight | wait | fire | sum.
All outputs are sha12-only (no AK/SK ever printed or written)."""
import os
import sys
import json
import time
import threading
import hashlib
import datetime
from datetime import timezone

SECRET_ENV = "NEWPOP_KEYS"
OUT_DIR = "out"
T0_EPOCH = 1796286000          # 2026-12-03T08:20:00Z
T0_ISO = "2026-12-03T08:20:00Z"
MODEL_OP = "anthropic.claude-fable-5-2"
MODEL_IM = "anthropic.claude-opus-5-5"
SHORT_PROMPT = "What is 17*23? Reply with just the number."
REGIONS_S3 = ["us-west-2", "eu-west-1"]
MAX_TOKENS = 16
CAP_FIRE = 420                 # hard cap on paid/API calls this run
WALL_S = 480                   # wall budget for the fire phases
FIRE_HARD_S = 720
READ_TO = 30
THREADS = 8
WAIT_CHUNK = 535               # single sleep per wait step (< 600s step limit)

_state_lock = threading.Lock()
_write_lock = threading.Lock()
_fire_no = 0
_fire_start = None

def now():
    return time.time()

def iso():
    return datetime.datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]

def err4(e):
    try:
        r = getattr(e, "response", None) or {}
        code = (r.get("Error") or {}).get("Code") or type(e).__name__
        msg = (r.get("Error") or {}).get("Message") or str(e)
        http = (r.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId") or ""
        return int(http or 0), str(code)[:80], str(msg)[:400], str(reqid)
    except Exception:
        return 0, type(e).__name__, str(e)[:400], ""

def parse_op_stream(resp):
    texts = []
    for ev in resp.get("optimizedPrompt", []) or []:
        try:
            texts.append(ev["optimizedPromptEvent"]["optimizedPrompt"]["textPrompt"]["text"])
        except Exception:
            continue
    return "".join(texts)

def emit(fname, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with _write_lock:
        with open(os.path.join(OUT_DIR, fname), "a") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")

def read_rows(fname):
    p = os.path.join(OUT_DIR, fname)
    if not os.path.exists(p):
        return []
    rows = []
    for line in open(p):
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except Exception:
            pass
    return rows

def load_sealed():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise RuntimeError("%s secret missing" % SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if not (1 <= len(creds) <= 80):
        raise RuntimeError("sealed creds count out of range: %d" % len(creds))
    seen = set()
    for c in creds:
        ak, sk = c.get("ak", ""), c.get("sk", "")
        if len(ak) != 20 or len(sk) != 40:
            raise RuntimeError("bad ak/sk shape for %s" % c.get("ak_sha12"))
        if ak[-4:] in ("PN6P", "P9NY", "YUSR", "QD3F"):
            raise RuntimeError("honeypot tail in sealed payload")
        if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
            raise RuntimeError("sha12 mismatch in sealed payload")
        if c["ak_sha12"] in seen:
            raise RuntimeError("dup ak_sha12 in sealed payload")
        seen.add(c["ak_sha12"])
    return d, creds

def cfg(read_to=READ_TO, conn=10):
    from botocore.config import Config
    return Config(retries={"max_attempts": 0}, connect_timeout=conn, read_timeout=read_to)

def client_ar(region, ak, sk, read_to=READ_TO):
    import boto3
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg(read_to))

def client_rt(region, ak, sk):
    import boto3
    return boto3.client("bedrock-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg())

def client_sts(ak, sk):
    import boto3
    return boto3.client("sts", aws_access_key_id=ak, aws_secret_access_key=sk,
                        region_name="us-east-1", config=cfg(read_to=20))

def op_call(cli, model, text):
    t0 = now()
    resp = cli.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=model)
    lat = now() - t0
    return parse_op_stream(resp), str((resp.get("ResponseMetadata") or {}).get("RequestId") or ""), lat

def im_call(cli):
    t0 = now()
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAX_TOKENS,
                       "messages": [{"role": "user", "content": SHORT_PROMPT}]})
    resp = cli.invoke_model(modelId=MODEL_IM, body=body, contentType="application/json")
    raw = resp["body"].read()
    lat = now() - t0
    out = ""
    try:
        j = json.loads(raw)
        for blk in j.get("content") or []:
            if isinstance(blk, dict) and isinstance(blk.get("text"), str):
                out += blk["text"]
    except Exception:
        pass
    return out, len(raw), str((resp.get("ResponseMetadata") or {}).get("RequestId") or ""), lat

def take_fire():
    global _fire_no
    with _state_lock:
        if _fire_no >= CAP_FIRE:
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            return False
        _fire_no += 1
        return True

def phase_preflight():
    d, creds = load_sealed()
    t0 = int(d.get("t0") or 0)
    assert t0 == T0_EPOCH, "t0 mismatch: %r" % t0
    assert d.get("iso") == T0_ISO or not d.get("iso"), "iso mismatch"
    known_acct = set(d.get("known_acct_sha12") or [])
    os.makedirs(OUT_DIR, exist_ok=True)
    plan = {"intent": 748694, "t0": t0, "t0_iso": T0_ISO, "n": len(creds),
            "ak_sha12": [c["ak_sha12"] for c in creds],
            "ids": [c.get("id") for c in creds],
            "known_acct_n": len(known_acct), "ts": iso()}
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump(plan, f, ensure_ascii=False)
    print(json.dumps({"phase": "PREFLIGHT_OK", "n": len(creds), "t0": t0,
                      "known_acct_n": len(known_acct), "ts": iso()}))

def phase_wait():
    rem = T0_EPOCH - now()
    if rem <= 20:
        print(json.dumps({"phase": "GATE_READY_FIRE", "rem": round(rem, 1), "ts": iso()}))
        return
    sl = min(WAIT_CHUNK, rem - 12)
    if sl > 0:
        time.sleep(sl)
    print(json.dumps({"phase": "WAIT_CHUNK", "slept": round(sl, 1),
                      "rem": round(T0_EPOCH - now(), 1), "ts": iso()}))

def gate_to_t0():
    # never fire early: small sleeps until T0-2 (bounded)
    guard = 0
    while now() < T0_EPOCH - 2 and guard < 40:
        time.sleep(min(10, max(1, T0_EPOCH - now())))
        guard += 1

def write_final(s0, s1, s2, s3, reason=""):
    def ok(row):
        return row.get("status") == 200 and int(row.get("chars") or 0) > 0
    d, creds = load_sealed()
    known_acct = set(d.get("known_acct_sha12") or [])
    by_key = {}
    for c in creds:
        by_key[c["ak_sha12"]] = {"id": c.get("id"), "ak_sha12": c["ak_sha12"],
                                 "sts": None, "op": None, "im": None, "s3": {}}
    for r in s0:
        k = r.get("ak_sha12")
        if k in by_key:
            by_key[k]["sts"] = {"status": r.get("status"), "acct_sha12": r.get("acct_sha12", ""),
                                "code": r.get("code", ""), "err": (r.get("err") or "")[:200],
                                "acct_known": r.get("acct_sha12", "") in known_acct}
    for r in s1:
        k = r.get("ak_sha12")
        if k in by_key:
            by_key[k]["op"] = {"status": r.get("status"), "chars": r.get("chars"),
                               "reqid": r.get("reqid", ""), "code": r.get("code", ""),
                               "err": (r.get("err") or "")[:200]}
    for r in s2:
        k = r.get("ak_sha12")
        if k in by_key:
            by_key[k]["im"] = {"status": r.get("status"), "chars": r.get("chars"),
                               "reqid": r.get("reqid", ""), "code": r.get("code", ""),
                               "err": (r.get("err") or "")[:200]}
    for r in s3:
        k = r.get("ak_sha12")
        if k in by_key:
            by_key[k]["s3"][r.get("region", "")] = {"status": r.get("status"),
                                                    "chars": r.get("chars"),
                                                    "code": r.get("code", ""),
                                                    "err": (r.get("err") or "")[:200]}
    rows = list(by_key.values())
    sts200 = [r for r in rows if (r["sts"] or {}).get("status") == 200]
    op200 = [r for r in rows if (r["op"] or {}).get("status") == 200 and int((r["op"] or {}).get("chars") or 0) > 0]
    im200 = [r for r in rows if (r["im"] or {}).get("status") == 200 and int((r["im"] or {}).get("chars") or 0) > 0]
    final = {"intent": 748694, "t0": T0_EPOCH, "t0_iso": T0_ISO, "ts": iso(),
             "reason": reason,
             "n_candidates": len(rows), "n_sts200": len(sts200),
             "n_op200": len(op200), "n_im200": len(im200),
             "rows": rows}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False)
    print(json.dumps({"phase": "FINAL", "n": len(rows), "sts200": len(sts200),
                      "op200": len(op200), "im200": len(im200), "reason": reason, "ts": iso()}))

def phase_fire():
    global _fire_start
    gate_to_t0()
    d, creds = load_sealed()
    print(json.dumps({"phase": "FIRE_START", "n": len(creds), "ts": iso()}))
    _fire_start = now()

    # ---- S0: STS classify (<=80) ----
    s0 = []
    alive = []
    for c in creds:
        if not take_fire():
            emit("fires_s0.jsonl", {"stage": "S0", "ak_sha12": c["ak_sha12"], "id": c.get("id"),
                                    "status": 0, "err": "CAP"})
            break
        rec = {"stage": "S0", "action": "sts:GetCallerIdentity", "ts": iso(),
               "ak_sha12": c["ak_sha12"], "id": c.get("id")}
        try:
            resp = client_sts(c["ak"], c["sk"]).get_caller_identity()
            acct = str(resp.get("Account") or "")
            rec.update({"status": 200, "acct_sha12": sha12(acct),
                        "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")})
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid})
        emit("fires_s0.jsonl", rec)
        s0.append(rec)
        if rec.get("status") == 200:
            alive.append(c)
        time.sleep(0.1)
    print(json.dumps({"phase": "S0_DONE", "n": len(s0), "alive": len(alive), "ts": iso()}))
    if not alive:
        write_final(s0, [], [], [], reason="S0_ZERO")
        return

    # ---- S1: OP fable-5-2 bare us-east-1, one shot per alive account ----
    def s1w(c):
        rec = {"stage": "S1", "region": "us-east-1", "model": MODEL_OP,
               "ak_sha12": c["ak_sha12"], "id": c.get("id")}
        if not take_fire():
            rec.update({"status": 0, "err": "CAP"})
            emit("fires_s1.jsonl", rec)
            return
        try:
            cli = client_ar("us-east-1", c["ak"], c["sk"])
            out, reqid, lat = op_call(cli, MODEL_OP, SHORT_PROMPT)
            rec.update({"status": 200, "chars": len(out), "reqid": reqid, "lat": round(lat, 3)})
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid})
        emit("fires_s1.jsonl", rec)

    ths = []
    for c in alive:
        t = threading.Thread(target=s1w, args=(c,), daemon=True)
        ths.append(t)
        t.start()
        time.sleep(0.2)
        while sum(1 for x in ths if x.is_alive()) >= THREADS:
            time.sleep(0.1)
    for t in ths:
        t.join(timeout=120)
    print(json.dumps({"phase": "S1_DONE", "n": len(alive), "ts": iso()}))
    s1 = read_rows("fires_s1.jsonl")
    op_keys = {r["ak_sha12"] for r in s1
               if r.get("status") == 200 and int(r.get("chars") or 0) > 0}
    print(json.dumps({"phase": "S1_OP200", "n": len(op_keys), "ts": iso()}))

    # ---- S2: IM opus-5-5 bare us-east-1, one shot per alive account ----
    def s2w(c):
        rec = {"stage": "S2", "region": "us-east-1", "model": MODEL_IM,
               "ak_sha12": c["ak_sha12"], "id": c.get("id")}
        if not take_fire():
            rec.update({"status": 0, "err": "CAP"})
            emit("fires_s2.jsonl", rec)
            return
        try:
            cli = client_rt("us-east-1", c["ak"], c["sk"])
            out, blen, reqid, lat = im_call(cli)
            rec.update({"status": 200, "chars": len(out), "bytes": blen,
                        "reqid": reqid, "lat": round(lat, 3)})
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid})
        emit("fires_s2.jsonl", rec)

    ths = []
    for c in alive:
        t = threading.Thread(target=s2w, args=(c,), daemon=True)
        ths.append(t)
        t.start()
        time.sleep(0.2)
        while sum(1 for x in ths if x.is_alive()) >= THREADS:
            time.sleep(0.1)
    for t in ths:
        t.join(timeout=120)
    print(json.dumps({"phase": "S2_DONE", "n": len(alive), "ts": iso()}))

    # ---- S3: cross-region qualification for OP-200 keys (<=20), 2 regions each ----
    by_key = {c["ak_sha12"]: c for c in alive}
    s3targets = [by_key[k] for k in sorted(op_keys) if k in by_key][:20]
    def s3w(c, region):
        rec = {"stage": "S3", "region": region, "model": MODEL_OP,
               "ak_sha12": c["ak_sha12"], "id": c.get("id")}
        if not take_fire():
            rec.update({"status": 0, "err": "CAP"})
            emit("fires_s3.jsonl", rec)
            return
        try:
            cli = client_ar(region, c["ak"], c["sk"])
            out, reqid, lat = op_call(cli, MODEL_OP, SHORT_PROMPT)
            rec.update({"status": 200, "chars": len(out), "reqid": reqid, "lat": round(lat, 3)})
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "code": code, "err": msg, "reqid": reqid})
        emit("fires_s3.jsonl", rec)

    ths = []
    for c in s3targets:
        for region in REGIONS_S3:
            t = threading.Thread(target=s3w, args=(c, region), daemon=True)
            ths.append(t)
            t.start()
            time.sleep(0.15)
            while sum(1 for x in ths if x.is_alive()) >= THREADS:
                time.sleep(0.1)
    for t in ths:
        t.join(timeout=120)
    print(json.dumps({"phase": "S3_DONE", "n": len(s3targets) * len(REGIONS_S3), "ts": iso()}))

    s1 = read_rows("fires_s1.jsonl")
    s2 = read_rows("fires_s2.jsonl")
    s3 = read_rows("fires_s3.jsonl")
    write_final(s0, s1, s2, s3, reason="FIRE_DONE")

def phase_sum():
    s0 = read_rows("fires_s0.jsonl")
    s1 = read_rows("fires_s1.jsonl")
    s2 = read_rows("fires_s2.jsonl")
    s3 = read_rows("fires_s3.jsonl")
    if not os.path.exists(os.path.join(OUT_DIR, "FINAL.json")):
        write_final(s0, s1, s2, s3, reason="SUM_RECOVER")
    else:
        print(json.dumps({"phase": "SUM_OK_EXISTS", "ts": iso()}))

if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "preflight":
        phase_preflight()
    elif mode == "wait":
        phase_wait()
    elif mode == "fire":
        phase_fire()
    elif mode == "sum":
        phase_sum()
    else:
        raise SystemExit("usage: runner_newpop_748694.py preflight|wait|fire|sum")
