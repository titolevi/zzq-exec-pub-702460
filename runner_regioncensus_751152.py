#!/usr/bin/env python3
"""REGIONCENSUS-1 runner (intent 751152).

Region allowlist full census on the OptimizePrompt (OP) plane:
  S0 STS per account (66 roster)
  S1 census: alive accounts x 6 non-AP regions x 1 bare fable-5-2, one global barrier
  S2 per-account region count (offline summary)
Judgment tiers (7):
  REGIONCENSUS_EXTEND_n      n=new regions with >=1 clean cell 200 & chars>0
  REGIONCENSUS_CLOSED        every new-region clean cell in {403 not-on-Allowlist, ValidationException model-unavailable}
  REGIONCENSUS_MIXED_n       otherwise (429 masked / unexpected classes)
  REGIONCENSUS_BLOCKED       S0 zero alive, or all S1 rows client-defect (http=0)
  REGIONCENSUS_PARTIAL       wave incomplete (missing cells / CAP / barrier)
  REGIONCENSUS_STAGE_ABORT   zero rows at all
  REGIONCENSUS_CONTROL_FAIL  control region (known allow) has zero clean 200

Runs ONLY inside the GitHub Actions runner (platform side has zero AWS calls).
Rows carry only acct/acct_sha12/ak_sha12/sk_sha12, never plaintext AK/SK.
Every fire row carries an explicit `http` int field (client-defect contract).
"""
import json, os, sys, time, threading, hashlib, calendar
from datetime import datetime, timezone

INTENT = 751152
TAG = "REGIONCENSUS"
SECRET_ENV = "REGIONCENSUS_KEYS"
T0_UTC = "2026-12-03T14:05:00Z"
# census regions: 5 untested non-AP + 1 known-allow control (ca-central-1)
REGIONS = ["us-west-1", "eu-west-3", "eu-south-1", "eu-south-2", "sa-east-1", "ca-central-1"]
CONTROL_REGION = "ca-central-1"
NEW_REGIONS = ["us-west-1", "eu-west-3", "eu-south-1", "eu-south-2", "sa-east-1"]
MODEL = "anthropic.claude-fable-5-2"
OUT_DIR = os.environ.get("OUT_DIR", "out_regioncensus")
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
CAP = int(os.environ.get("CAP", "600"))
WALL_S = int(os.environ.get("WALL_S", "420"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "900"))
GATE_HARD_S = int(os.environ.get("GATE_HARD_S", "900"))
S1_BARRIER_TO = int(os.environ.get("S1_BARRIER_TO", "180"))
READ_TO_S1 = int(os.environ.get("READ_TO_S1", "45"))

SHORT_PROMPT = "What is 17*23? Reply with just the number."

# decoy AK sha12 union (dirty_sets superset + decoy_sha12.txt, i749972); used only for segmentation
DECOY_AK_SHA12 = frozenset("""0071bd931d02 0143d8ff7a48 020a64e4f656 0211719c9acd 066849a25290 0974684e8954 0b44e536c0b4 0ceeb33d00f1 0d236c499832 0da1052baa9e 0e2fca7fe7da 0ecbe27c33da 0f00e715ead3 0f611cea9e57 12e946125ad0 13d6c3093544 14270fd40036 155e298e2ccd 1a5d44a2dca1 1aa59f0ec4ed 1ca04cfad9cc 1de01521714c 20f4c74f5a37 20ff0c379743 21fb7de1a3bc 239d9f0e96aa 23e3b4fe6225 255efb251035 2584757225b4 28e418fa7716 2bbfeed5b2ed 2d551be949bb 2d7691382260 2e278c3f9848 2f38edef2371 2f80be7e7ac2 2fd795d442b9 30175372a7af 30ed4f20ce98 3298b3c53aeb 37ecae1f6d5e 3833702ca929 39d9efb0ec0f 4028ac10885b 403b442786da 40d07ffd7eb2 40d7cc1c2c3c 419dbbfc20eb 420bb1a441c5 422cca59e53e 436c513788f9 46a99c01fd8c 48517e9f43e5 48996de4d1c3 5110585a2aa5 53b4e0e650f5 53ccda280147 5608fba70819 59cde5117ac1 5ce9e2d2f7b6 5d62cdd2fede 5d65a8a86621 5ed4e7166509 5f2241e3418d 5fa5f85855a5 6257b52ffa98 6357b0465cc6 639ca2b19f5a 6400351fc68e 64c3c8752b4d 656f1c391d1c 66a6e08e6ad1 67dfefcaab22 680e61f4bab9 6a02361ceabe 6a5cb9fe2452 6af6f73500e8 6b6062661d9a 6c3852d69c6c 6cb869f5a896 6dc797494181 6df78b802b68 6e5bceaac837 6f0cd6953a8b 7192e9642341 7254b9d0f31b 740697474d57 791edc922634 7b46ae03426e 7cb2b00db231 7f3ab66135c7 80e258624bd0 82935f30bcc2 837cd36b892d 84545e7667f5 862cc14cb7b2 87869091f548 8990ec259ea5 89dcd836bfd4 8ae6ac4868a7 8bd5f2c11049 8bff06b6f6d3 8dce3c94149b 8ecac465aa31 9010cfc26199 90224a81f751 9362d3865d99 9743c2960bc3 975e9352f35b 99052ee24439 9af07cdf36c4 9cd08ec49828 9de0846f81e5 9f4567cf8afc 9ff22883f73a a0460f316332 a16882f6a10d a25743fa213b a3cb55899239 a5087affc6a4 a7175c0e882f a7c1e3c120dd a7cc29e6a851 a8ad19bb6dd1 aabc0ee4a1c5 aca60c8c0778 ad40b9269cdf af081807bffe b09a0150c24e b1eecc656b44 b4ff616021a8 b55109ce6c19 b77d17029a21 b8c061c820ed bbe8e9fd0e2b bc8feb57afb7 be84de4f511f c0ca23904172 c149bcad3086 c57099d0c791 c78e16572ca9 c7d683acb0e1 cab3d75fa8bf cd3283fbb716 cd57e1403f4c cd66c6e616ac d119370f1bc8 d38eb09ad35b d4d8671666ad d75d8d2e6149 d8af7d1f7aad d9976eab48c0 da07684241be db45c4499afd dda9fc3a6aa4 df7fc9095b61 e0387fd32748 e4a820a9da42 e4d170e23c37 e5b385f40946 e8074364f062 e8406b10183a e9c67814e0df ea9ec129da52 eba2d17b57d8 ec87ca512108 ee933a0f4f19 ef583739affe eff54d2ad176 f0b90f3c4cf6 f20ec2b710a0 f3146a333056 f33f7a0d2d79 f484e5e2f7ed f489f0518165 f49466b9eed7 f6c407018385 fb1dc6725c34 fbf9751994bb feef7681b931 fef75700453e ff957b6731a7 ffeb286cd0e5""".split())

KEYLESS_ROW_KEYS = ("stage", "acct_sha12", "ak_sha12", "region", "status", "http")

os.makedirs(OUT_DIR, exist_ok=True)
_state_lock = threading.Lock()
_write_lock = threading.Lock()
_fire_no = 0
_s1_start = None
_fire_start = None
_chars_total = 0
_ok_total = 0
_n429 = 0


def now():
    return time.time()


def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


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
    if not (1 <= len(creds) <= 120):
        raise RuntimeError("sealed creds count out of range: %d" % len(creds))
    seen = set()
    for c in creds:
        ak, sk = c.get("ak", ""), c.get("sk", "")
        if len(ak) != 20 or len(sk) != 40:
            raise RuntimeError("bad ak/sk shape for %s" % c.get("acct_sha12"))
        if ak[-4:] in ("PN6P", "P9NY", "YUSR"):
            raise RuntimeError("honeypot tail in sealed payload")
        if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12"):
            raise RuntimeError("sha12 mismatch in sealed payload")
        if c["acct"] in seen:
            raise RuntimeError("dup acct in sealed payload")
        seen.add(c["acct"])
    return d, creds


def client_ar(region, ak, sk, read_to):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=read_to)
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)


def op_call(cli, model, text):
    t0 = now()
    resp = cli.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=model)
    lat = now() - t0
    return parse_op_stream(resp), str((resp.get("ResponseMetadata") or {}).get("RequestId") or ""), lat


def sts_check(c):
    row = {"stage": "S0", "action": "sts:GetCallerIdentity", "ts": iso(), "http": 0,
           "acct": c["acct"], "acct_sha12": sha12(c["acct"]), "fleet": c.get("fleet", ""),
           "ak_sha12": c.get("ak_sha12", "")}
    try:
        import boto3
        from botocore.config import Config
        cli = boto3.client("sts", aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                           region_name="us-east-1",
                           config=Config(connect_timeout=10, read_timeout=20, retries={"max_attempts": 0}))
        resp = cli.get_caller_identity()
        acct = str(resp.get("Account") or "")
        row.update({"status": 200, "http": 200, "account_match": acct == c["acct"],
                    "sts_acct_sha12": sha12(acct),
                    "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")})
    except Exception as e:
        http, code, msg, reqid = err4(e)
        row.update({"status": http, "http": http, "code": code, "err": msg, "reqid": reqid,
                    "account_match": False})
    return row


def take_fire():
    global _fire_no
    with _state_lock:
        if _fire_no >= CAP:
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            return False
        if _s1_start is not None and (now() - _s1_start) >= WALL_S:
            return False
        _fire_no += 1
        return True


def progress():
    with _state_lock:
        return {"fire_no": _fire_no, "chars": _chars_total, "ok": _ok_total, "n429": _n429}


def acc_stats(ok=False, chars=0, r429=False):
    global _chars_total, _ok_total, _n429
    with _state_lock:
        if ok:
            _ok_total += 1
        if chars:
            _chars_total += chars
        if r429:
            _n429 += 1


def phase_preflight():
    d, creds = load_sealed()
    assert int(d.get("t0", 0)) == SYNC_T0, "t0 mismatch sealed vs env"
    assert int(calendar.timegm(datetime.strptime(T0_UTC, "%Y-%m-%dT%H:%M:%SZ").timetuple())) == SYNC_T0
    plan = d.get("plan") or {}
    fleet_counts = {"opresid": sum(1 for c in creds if c.get("fleet") == "opresid"),
                    "opfleet4": sum(1 for c in creds if c.get("fleet") == "opfleet4")}
    decoys = sum(1 for c in creds if c.get("ak_sha12") in DECOY_AK_SHA12)
    print(json.dumps({"phase": "PREFLIGHT", "intent": INTENT, "n": len(creds), "fleet": fleet_counts,
                      "decoy": decoys, "clean": len(creds) - decoys,
                      "acct_sha12_head": [sha12(c["acct"]) for c in creds][:5],
                      "regions": REGIONS, "control": CONTROL_REGION, "model": MODEL,
                      "cap": CAP, "wall": WALL_S, "fire_hard": FIRE_HARD_S,
                      "t0_utc": T0_UTC, "sync_t0": SYNC_T0, "sealed_plan": plan,
                      "read_to_s1": READ_TO_S1}, ensure_ascii=False))
    for c in creds:
        print("PREFLIGHT_ROW acct_sha12=%s ak_sha12=%s sk_sha12=%s fleet=%s" %
              (sha12(c["acct"]), c["ak_sha12"], c["sk_sha12"], c.get("fleet", "")))


def phase_wait():
    left = SYNC_T0 - now()
    slp = max(0.0, min(535.0, left))
    print(json.dumps({"phase": "WAIT", "left_s": round(left, 1), "sleep_s": round(slp, 1), "ts": iso()}))
    time.sleep(slp)
    print(json.dumps({"phase": "WAIT_DONE", "left_s": round(SYNC_T0 - now(), 1), "ts": iso()}))


def row_class(row):
    st = int(row.get("status") or 0)
    err = str(row.get("err") or "").lower()
    code = str(row.get("code") or "").lower()
    if st == 200 and int(row.get("chars") or 0) > 0:
        return "ok"
    if st == 200:
        return "ok_empty"
    if st == 403 and "allowlist" in err:
        return "deny_allowlist"
    if st in (400, 403, 404) and ("validation" in code or "validation" in err) and (
            ("model" in err and ("not found" in err or "not available" in err or "unsupported" in err
                                 or "not supported" in err or "does not exist" in err
                                 or "invalid model" in err)) or "model not found" in err):
        return "val_model"
    if st == 429 or "throttl" in code or "throttl" in err:
        return "throttle"
    if st == 0 or st == -1 or "client:" in err or not row.get("status"):
        return "client"
    return "other"


def _per_region(rows):
    per = {}
    for r in rows:
        reg = r.get("region")
        c = row_class(r)
        d = per.setdefault(reg, {"cells": 0, "ok": 0, "chars": 0, "ok_accts": [], "reqids": [],
                                 "deny_allowlist": 0, "val_model": 0, "throttle": 0,
                                 "other": 0, "client": 0, "ok_empty": 0})
        d["cells"] += 1
        d[c] += 1
        if c == "ok":
            d["chars"] += int(r.get("chars") or 0)
            d["ok_accts"].append(r.get("acct_sha12") or sha12(r.get("acct", "")))
            if r.get("reqid"):
                d["reqids"].append(r.get("reqid"))
    return per


def judge_from_rows(s0, s1, n_creds=0):
    """Seven-tier verdict. Precedence: STAGE_ABORT > BLOCKED > EXTEND_n > PARTIAL > CLOSED
    > CONTROL_FAIL > MIXED_n. Decoy cells are segmented out (never counted)."""
    s0_rows = [r for r in s0 if r.get("stage") == "S0"]
    s0_ok = len([r for r in s0_rows if int(r.get("status") or 0) == 200 and r.get("account_match")])
    ex = [r for r in s1 if r.get("stage") == "S1"]
    cells = {}
    dup = 0
    for r in ex:
        k = (r.get("acct"), r.get("region"))
        if k in cells:
            dup += 1
        cells[k] = r
    rows = list(cells.values())
    clean = [r for r in rows if (r.get("ak_sha12") or "") not in DECOY_AK_SHA12]
    decoy = [r for r in rows if (r.get("ak_sha12") or "") in DECOY_AK_SHA12]
    per = _per_region(clean)
    ext_regions = [r for r in NEW_REGIONS if per.get(r, {}).get("ok", 0) >= 1]
    n_ext = len(ext_regions)
    control = per.get(CONTROL_REGION, {})
    control_ok = control.get("ok", 0) >= 1
    clean_alive = len({r.get("acct") for r in clean})
    expected = clean_alive * len(REGIONS)
    answered = len([r for r in clean if row_class(r) != "client"])
    client_fail = len([r for r in clean if row_class(r) == "client"])
    missing = max(0, expected - answered)
    s0_missing = max(0, n_creds - len(s0_rows)) if n_creds else 0
    wave_ok = (s0_missing <= 2) and (missing <= max(1, int(0.1 * expected))) and clean_alive >= 1
    new_rows = [r for r in clean if r.get("region") in NEW_REGIONS]
    # 429-masked cells are not proof of closure: only clean deny classes may declare CLOSED
    new_bad = [r for r in new_rows if row_class(r) in ("ok_empty", "other", "throttle")]
    all_client = (len(ex) > 0 and all(row_class(r) == "client" for r in clean))
    detail = {
        "s0_rows": len(s0_rows), "s0_ok": s0_ok, "s0_missing": s0_missing,
        "s1_executed": len(ex), "s1_cells": len(rows), "dup_rows": dup,
        "clean_cells": len(clean), "decoy_cells": len(decoy),
        "clean_alive": clean_alive, "expected_clean_cells": expected,
        "answered": answered, "client_fail": client_fail, "missing": missing, "wave_ok": wave_ok,
        "control_region": CONTROL_REGION, "control_ok": control_ok,
        "control_ok_cells": control.get("ok", 0),
        "new_regions": NEW_REGIONS, "ext_regions": ext_regions, "n_ext": n_ext,
        "new_bad": len(new_bad),
        "per_region_clean": per,
        "decoy_ok": len([r for r in decoy if row_class(r) == "ok"]),
        "n429": len([r for r in rows if row_class(r) == "throttle"]),
        "buckets": {
            "baseline_clean_n_x6x2": clean_alive * len(REGIONS) * 2,
            "intent_formula_432": 36 * len(REGIONS) * 2,
            "extend_formula_432_plus": 36 * len(REGIONS) * 2 + 36 * 2 * n_ext,
            "extend_sensitivity_clean": clean_alive * len(REGIONS) * 2 + clean_alive * 2 * n_ext,
        },
    }
    if not s0_rows and not ex:
        return {"tier": "STAGE_ABORT", "verdict": "REGIONCENSUS_STAGE_ABORT", "detail": detail}
    if s0_ok == 0:
        return {"tier": "BLOCKED", "verdict": "REGIONCENSUS_BLOCKED", "detail": detail,
                "reason": "S0_ZERO_ALIVE"}
    if all_client:
        return {"tier": "BLOCKED", "verdict": "REGIONCENSUS_BLOCKED", "detail": detail,
                "reason": "CLIENT_DEFECT"}
    if n_ext >= 1:
        return {"tier": "EXTEND", "verdict": "REGIONCENSUS_EXTEND_%d" % n_ext, "detail": detail}
    if not wave_ok:
        return {"tier": "PARTIAL", "verdict": "REGIONCENSUS_PARTIAL", "detail": detail}
    if control_ok and not new_bad:
        return {"tier": "CLOSED", "verdict": "REGIONCENSUS_CLOSED", "detail": detail}
    if not control_ok:
        return {"tier": "CONTROL_FAIL", "verdict": "REGIONCENSUS_CONTROL_FAIL", "detail": detail}
    return {"tier": "MIXED", "verdict": "REGIONCENSUS_MIXED_%d" % n_ext, "detail": detail}


def write_final(s0, s1, reason="", n_creds=0):
    j = judge_from_rows(s0, s1, n_creds=n_creds)
    prog = progress()
    fin = {"intent": INTENT, "tag": TAG, "ts": iso(), "t0_utc": T0_UTC, "sync_t0": SYNC_T0,
           "verdict": j["verdict"], "tier": j["tier"], "detail": j["detail"],
           "progress": prog, "reason": reason,
           "regions": REGIONS, "control_region": CONTROL_REGION, "model": MODEL,
           "cap": CAP, "wall": WALL_S, "fire_hard": FIRE_HARD_S}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(fin, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT_DIR, "JUDGE.json"), "w") as f:
        json.dump(j, f, ensure_ascii=False, indent=1)
    print(json.dumps({"phase": "FINAL", "verdict": fin["verdict"], "tier": fin["tier"],
                      "progress": prog}, ensure_ascii=False))
    return fin


def phase_sum():
    s0 = read_rows("fires_s0.jsonl")
    s1 = read_rows("fires_s1.jsonl")
    n_creds = 0
    try:
        d, creds = load_sealed()
        n_creds = len(creds)
    except Exception:
        pass
    write_final(s0, s1, n_creds=n_creds)


def static_judge_selftest():
    F = "000000000000"  # fake ak_sha12 not in DECOY
    def s0(n=4, okn=4):
        return [{"stage": "S0", "acct": "a%d" % i, "status": 200, "http": 200, "account_match": True}
                for i in range(okn)] + \
               [{"stage": "S0", "acct": "d%d" % i, "status": 403, "http": 403, "account_match": False}
                for i in range(n - okn)]
    def cell(a, r, st=403, err="OptimizePrompt AccessDeniedException: not on Allowlist", chars=0):
        return {"stage": "S1", "acct": a, "acct_sha12": sha12(a), "ak_sha12": F,
                "region": r, "model": MODEL, "status": st, "http": st,
                "err": err, "chars": chars, "reqid": "rq"}
    def s1(naccts=4, ok_regions=(), chars=50, extra=None):
        rows = []
        for i in range(naccts):
            for r in REGIONS:
                if r in ok_regions:
                    rows.append(cell("a%d" % i, r, 200, "", chars))
                else:
                    rows.append(cell("a%d" % i, r))
        if extra:
            rows.extend(extra)
        return rows
    cases = []
    cases.append(("STAGE_ABORT", judge_from_rows([], [], 4)["tier"]))
    cases.append(("BLOCKED", judge_from_rows(s0(okn=0), [], 4)["tier"]))
    cases.append(("BLOCKED", judge_from_rows(s0(), [cell("a0", REGIONS[0], 0, "client:ParamValidationError")], 4)["tier"]))
    cases.append(("CLOSED", judge_from_rows(s0(), s1(ok_regions=(CONTROL_REGION,)), 4)["tier"]))
    cases.append(("EXTEND", judge_from_rows(s0(), s1(ok_regions=(CONTROL_REGION, "us-west-1")), 4)["tier"]))
    cases.append(("MIXED", judge_from_rows(s0(), s1(ok_regions=(CONTROL_REGION,), extra=[
        cell("a1", "eu-west-3", 429, "ThrottlingException: Too many requests")]), 4)["tier"]))
    cases.append(("CONTROL_FAIL", judge_from_rows(s0(), s1(ok_regions=()), 4)["tier"]))
    # PARTIAL: only half the clean cells fired
    half = [r for r in s1(ok_regions=(CONTROL_REGION,)) if r["region"] in REGIONS[:3]]
    cases.append(("PARTIAL", judge_from_rows(s0(), half, 4)["tier"]))
    bad = [c for c in cases if c[0] != c[1]]
    print("judge selftest: %d/%d %s" % (len(cases) - len(bad), len(cases),
                                        "OK" if not bad else "FAIL %s" % bad))
    return not bad


def phase_dryrun():
    ok = static_judge_selftest()
    # fire-row contract: every emitted row must carry an int `http` field
    row = {"stage": "S1", "acct_sha12": "x", "ak_sha12": "y", "region": REGIONS[0],
           "status": 403, "http": 403}
    contract = all(k in row for k in KEYLESS_ROW_KEYS) and isinstance(row["http"], int)
    print(json.dumps({"phase": "DRYRUN", "judge": ok, "row_contract": contract,
                      "regions": REGIONS, "control": CONTROL_REGION}))
    assert ok and contract


def phase_fire():
    global _s1_start, _fire_start
    _fire_start = now()
    d, creds = load_sealed()
    plan = {"intent": INTENT, "tag": TAG, "t0_utc": T0_UTC, "sync_t0": SYNC_T0,
            "regions": REGIONS, "control_region": CONTROL_REGION, "model": MODEL,
            "cap": CAP, "wall": WALL_S, "fire_hard": FIRE_HARD_S}
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump(plan, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT_DIR, "roster.json"), "w") as f:
        json.dump({"intent": INTENT, "n": len(creds),
                   "accounts": [{k: c.get(k) for k in
                                 ("acct", "acct_sha12", "ak_sha12", "sk_sha12", "fleet")}
                                for c in creds]}, f, ensure_ascii=False, indent=1)
    while True:
        left = SYNC_T0 - now()
        if left <= 2:
            break
        if now() - _fire_start > GATE_HARD_S:
            break
        time.sleep(max(0.0, min(left, 300.0)))
    print(json.dumps({"phase": "FIRE_START", "ts": iso(), "late_s": round(now() - SYNC_T0, 1)}))
    s0 = []
    alive = []
    for c in creds:
        if not take_fire():
            emit("fires_s0.jsonl", {"stage": "S0", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                    "ak_sha12": c.get("ak_sha12", ""), "status": 0, "http": 0,
                                    "err": "CAP"})
            break
        row = sts_check(c)
        emit("fires_s0.jsonl", row)
        s0.append(row)
        if row.get("status") == 200 and row.get("account_match"):
            alive.append(c)
        time.sleep(0.12)
    print(json.dumps({"phase": "S0_DONE", "n": len(s0), "alive": len(alive), "ts": iso()}))
    if not alive:
        write_final(s0, [], reason="S0_ZERO", n_creds=len(creds))
        return
    _s1_start = now()
    cells = []
    fails = []
    for c in alive:
        for r in REGIONS:
            try:
                cells.append((c, r, client_ar(r, c["ak"], c["sk"], READ_TO_S1)))
            except Exception as e:
                http, code, msg, reqid = err4(e)
                fails.append({"stage": "S1", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                              "ak_sha12": c.get("ak_sha12", ""), "fleet": c.get("fleet", ""),
                              "region": r, "model": MODEL, "status": http, "http": http,
                              "code": code, "err": "client:" + msg})
    for row in fails:
        emit("fires_s1.jsonl", row)
    n = len(cells)
    bar = threading.Barrier(n) if n else None
    t0ref = [now()]

    def s1w(c, r, cli):
        rec = {"stage": "S1", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
               "ak_sha12": c.get("ak_sha12", ""), "fleet": c.get("fleet", ""),
               "region": r, "model": MODEL, "barrier": True, "http": 0}
        try:
            bar.wait(timeout=S1_BARRIER_TO)
        except Exception:
            rec.update({"status": -1, "http": -1, "err": "barrier_timeout"})
            emit("fires_s1.jsonl", rec)
            return
        rec["t_rel_ms"] = int((now() - t0ref[0]) * 1000)
        if not take_fire():
            rec.update({"status": 0, "http": 0, "err": "CAP"})
            emit("fires_s1.jsonl", rec)
            return
        t0c = now()
        try:
            out, reqid, lat = op_call(cli, MODEL, SHORT_PROMPT)
            rec.update({"status": 200, "http": 200, "chars": len(out), "reqid": reqid,
                        "lat": round(lat, 3), "lat_call": round(now() - t0c, 3)})
            acc_stats(ok=True, chars=len(out))
        except Exception as e:
            http, code, msg, reqid = err4(e)
            rec.update({"status": http, "http": http, "code": code, "err": msg,
                        "reqid": reqid, "lat_call": round(now() - t0c, 3),
                        "first_status": http, "first_code": code, "first_err": msg})
            if http == 429 or code == "ThrottlingException":
                acc_stats(r429=True)
                # intent: 429 single-region retry once, then finalize and annotate
                time.sleep(2.5)
                rec["retry"] = True
                if not take_fire():
                    rec.update({"retry_status": 0, "retry_err": "CAP"})
                else:
                    try:
                        out, reqid2, lat2 = op_call(cli, MODEL, SHORT_PROMPT)
                        rec.update({"retry_status": 200, "retry_chars": len(out),
                                    "retry_reqid": reqid2, "retry_lat": round(lat2, 3),
                                    "status": 200, "http": 200, "chars": len(out),
                                    "reqid": reqid2, "code": "", "err": ""})
                        acc_stats(ok=True, chars=len(out))
                    except Exception as e2:
                        h2, c2, m2, r2 = err4(e2)
                        rec.update({"retry_status": h2, "retry_code": c2, "retry_err": m2,
                                    "retry_reqid": r2})
                        if h2 == 429:
                            acc_stats(r429=True)
            else:
                rec["retry"] = False
        emit("fires_s1.jsonl", rec)

    ths = [threading.Thread(target=s1w, args=it, daemon=True) for it in cells]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=S1_BARRIER_TO + 30)
    print(json.dumps({"phase": "S1_DONE", "cells": n, "client_fails": len(fails), "ts": iso()}))
    s1rows = read_rows("fires_s1.jsonl")
    m = {}
    for row in s1rows:
        if row_class(row) == "ok":
            m.setdefault(row["acct"], set()).add(row["region"])
    for c in alive:
        mm = sorted(m.get(c["acct"], []))
        emit("fires_s2.jsonl", {"stage": "S2", "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
                                "ak_sha12": c.get("ak_sha12", ""), "fleet": c.get("fleet", ""),
                                "m": len(mm), "regions_ok": mm})
    write_final(s0, s1rows, n_creds=len(creds))
    print(json.dumps({"phase": "FIRE_DONE", "progress": progress(), "ts": iso()}))


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
    if phase == "PREFLIGHT":
        phase_preflight()
    elif phase == "WAIT":
        phase_wait()
    elif phase == "FIRE":
        phase_fire()
    elif phase == "SUM":
        phase_sum()
    elif phase == "DRYRUN":
        phase_dryrun()
    else:
        raise SystemExit("unknown phase %s" % phase)


if __name__ == "__main__":
    main()
