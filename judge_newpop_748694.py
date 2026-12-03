#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""NEWPOP verdict builder (intent 748694). Reads out/FINAL.json -> out/JUDGE.json.
Tiers: NEWPOP_NEW_n | NEWPOP_NONE | NEWPOP_IM_n | MIXED_n | BLOCKED | PARTIAL."""
import os
import json
import sys

OUT_DIR = "out"
REGIONS_S3 = ["us-west-2", "eu-west-1"]


def build_judge(final):
    rows = final.get("rows") or []
    cand = len(rows)
    sts_attempted = [r for r in rows if r.get("sts")]
    sts200 = [r for r in sts_attempted if (r["sts"] or {}).get("status") == 200]
    s0_hard_err = [r for r in sts_attempted
                   if (r["sts"] or {}).get("status") in (0, -1)]
    op_att = [r for r in rows if (r["sts"] or {}).get("status") == 200 and r.get("op")]
    im_att = [r for r in rows if (r["sts"] or {}).get("status") == 200 and r.get("im")]
    op200 = [r for r in op_att if r["op"].get("status") == 200 and int(r["op"].get("chars") or 0) > 0]
    im200 = [r for r in im_att if r["im"].get("status") == 200 and int(r["im"].get("chars") or 0) > 0]
    expected = len(sts200)

    # region qualification + channel count for OP-200 accounts
    detail = []
    channels = 0
    for r in op200:
        regs = ["us-east-1"]
        s3 = r.get("s3") or {}
        for reg in REGIONS_S3:
            cell = s3.get(reg) or {}
            if cell.get("status") == 200 and int(cell.get("chars") or 0) > 0:
                regs.append(reg)
        s3_att = sum(1 for reg in REGIONS_S3 if (s3.get(reg) or {}).get("status") is not None)
        channels += len(regs)
        detail.append({"id": r.get("id"), "ak_sha12": r.get("ak_sha12"),
                       "op_chars": (r.get("op") or {}).get("chars"),
                       "op_reqid": (r.get("op") or {}).get("reqid", ""),
                       "acct_sha12": (r.get("sts") or {}).get("acct_sha12", ""),
                       "acct_known": bool((r.get("sts") or {}).get("acct_known")),
                       "regions_ok": regs, "s3_attempted": s3_att})
    im_detail = [{"id": r.get("id"), "ak_sha12": r.get("ak_sha12"),
                  "im_chars": (r.get("im") or {}).get("chars"),
                  "im_reqid": (r.get("im") or {}).get("reqid", ""),
                  "acct_sha12": (r.get("sts") or {}).get("acct_sha12", ""),
                  "acct_known": bool((r.get("sts") or {}).get("acct_known"))}
                 for r in im200]

    coverage = {"candidates": cand, "sts_attempted": len(sts_attempted), "sts200": expected,
                "op_attempted": len(op_att), "im_attempted": len(im_att),
                "s0_hard_err": len(s0_hard_err)}

    if cand == 0:
        verdict = "BLOCKED"
        reason = "NO_CANDIDATES"
    elif not sts_attempted:
        verdict = "BLOCKED"
        reason = "FIRE_NOT_RUN"
    elif expected == 0:
        if len(s0_hard_err) >= max(3, len(sts_attempted) // 2):
            verdict = "BLOCKED"
            reason = "S0_NETWORK_OR_ALL_ERROR"
        else:
            verdict = "NEWPOP_NONE"
            reason = "S0_ALL_DEAD"
    else:
        opn, imn = len(op200), len(im200)
        if len(op_att) < expected or len(im_att) < expected:
            incomplete = True
        else:
            incomplete = False
        if opn > 0 and imn == 0:
            verdict = "NEWPOP_NEW_%d" % opn
            reason = "OP200"
        elif imn > 0 and opn == 0:
            verdict = "NEWPOP_IM_%d" % imn
            reason = "IM200"
        elif opn > 0 and imn > 0:
            verdict = "MIXED_%d" % len({r["ak_sha12"] for r in op200} | {r["ak_sha12"] for r in im200})
            reason = "OP_AND_IM"
        else:
            if incomplete:
                verdict = "PARTIAL"
                reason = "COVERAGE_INCOMPLETE"
            else:
                verdict = "NEWPOP_NONE"
                reason = "ALL_ALIVE_NOT_NEW"
    j = {"intent": 748694, "verdict": verdict, "reason": reason,
         "coverage": coverage, "channel_count": channels,
         "op200": detail, "im200": im_detail,
         "n_op200": len(op200), "n_im200": len(im200)}
    return j


def selftest():
    def row(i, st=200, op=None, im=None, s3=None, ack=False):
        return {"id": i, "ak_sha12": "k%011d" % i,
                "sts": None if st is None else {"status": st, "acct_sha12": "a%011d" % i,
                                                "acct_known": ack},
                "op": op, "im": im, "s3": s3 or {}}
    ok = lambda c=36: {"status": 200, "chars": c, "reqid": "r"}
    bad = {"status": 400, "code": "ValidationException", "err": "Operation not allowed"}
    cases = []
    cases.append(("NEWPOP_NONE", {"rows": [row(1, op=bad, im=bad), row(2, op=bad, im=bad),
                                           row(3, op=bad, im=bad)]}))
    cases.append(("NEWPOP_NEW_2", {"rows": [row(1, op=ok()), row(2, op=ok(), s3={"us-west-2": ok(), "eu-west-1": bad}),
                                           row(3, op=bad, im=bad)]}))
    cases.append(("NEWPOP_IM_1", {"rows": [row(1, op=bad, im=ok(24)), row(2, op=bad, im=bad)]}))
    cases.append(("MIXED_2", {"rows": [row(1, op=ok(), im=bad), row(2, op=bad, im=ok(24))]}))
    cases.append(("BLOCKED", {"rows": []}))
    cases.append(("PARTIAL", {"rows": [row(1, op=None, im=None), row(2, op=bad, im=bad)]}))
    cases.append(("BLOCKED", {"rows": [row(1, st=0), row(2, st=0), row(3, st=0)]}))
    npass = 0
    for want, final in cases:
        j = build_judge(final)
        if j["verdict"] != want:
            raise AssertionError("selftest: want %s got %s (%s)" % (want, j["verdict"], j["reason"]))
        npass += 1
    # channel count: row1 has 2 regions ok => channels 2
    j = build_judge({"rows": [row(1, op=ok(), s3={"us-west-2": ok(), "eu-west-1": ok()})]})
    assert j["channel_count"] == 3, j["channel_count"]
    npass += 1
    print("JUDGE_SELFTEST_OK %d/%d" % (npass, npass))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--selftest":
        selftest()
        sys.exit(0)
    p = os.path.join(OUT_DIR, "FINAL.json")
    if not os.path.exists(p):
        # no FINAL => BLOCKED
        j = build_judge({"rows": []})
        j["reason"] = "NO_FINAL_JSON"
    else:
        with open(p) as f:
            final = json.load(f)
        j = build_judge(final)
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "JUDGE.json"), "w") as f:
        json.dump(j, f, ensure_ascii=False)
    print(json.dumps({"verdict": j["verdict"], "reason": j["reason"],
                      "channel_count": j["channel_count"], "coverage": j["coverage"]}))
