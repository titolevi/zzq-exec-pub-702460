#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPREGION-1 authoritative judge (intent 745222, COLLECT side).

Reads artifact rows (fires_s0.jsonl / fires_s1.jsonl / fires_s2.jsonl) and
recomputes the verdict with the same five-tier logic as the runner.
Classes: OPREGION_INDEPENDENT_<n>X | OPREGION_SHARED | OPREGION_GATED |
         BLOCKED | PARTIAL

Usage:
  python3 build_judge_opregion_745222.py --artifact <dir> [--out verdicts.json]
  python3 build_judge_opregion_745222.py --selftest
"""
import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

from runner_opregion_745222 import (  # noqa: E402
    LANES, REGIONS, judge_from_rows,
)


def load_jsonl(path):
    out = []
    if not os.path.exists(path):
        return out
    for line in open(path):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            continue
    return out


def judge_artifact(adir):
    s0 = (load_jsonl(os.path.join(adir, "fires_s0.jsonl")) or [{}])[0]
    s1 = load_jsonl(os.path.join(adir, "fires_s1.jsonl"))
    s2 = load_jsonl(os.path.join(adir, "fires_s2.jsonl"))
    verdict, detail = judge_from_rows(s0, s1, s2)
    detail["n_rows_s0"] = 1 if s0 else 0
    detail["n_rows_s1"] = len(s1)
    detail["n_rows_s2"] = len(s2)
    return {"tag": "OPREGION", "intent": 745222, "verdict": verdict, "detail": detail,
            "artifact_dir": os.path.abspath(adir)}


def selftest():
    s0ok = {"stage": "S0", "status": 200, "account_match": True}

    def mk_s1(regions, status=200, code=None):
        out = []
        for r in regions:
            if status == 200:
                out.append({"stage": "S1", "region": r, "form": "bare", "status": 200, "chars": 2100})
            else:
                out.append({"stage": "S1", "region": r, "form": "bare", "status": status,
                            "code": code, "err": "denied " + str(code)})
        return out

    def mk_s2(regions, per_reg_429=None, inject=None):
        per_reg_429 = per_reg_429 or {}
        out = []
        for j, r in enumerate(regions):
            for i in range(LANES):
                st = 429 if i < per_reg_429.get(r, 0) else 200
                row = {"stage": "S2", "region": r, "lane": i, "status": st,
                       "chars": 2000 if st == 200 else 0, "lat": 12.0,
                       "t_rel_ms": 5.0 * i, "reqid": "dry"}
                out.append(row)
        if inject:
            out[0].update(inject)
        return out

    cases = []
    r6 = REGIONS[:6]
    v, _ = judge_from_rows(s0ok, mk_s1(r6), mk_s2(r6))
    cases.append(("INDEPENDENT", v, "OPREGION_INDEPENDENT_6X"))
    v, _ = judge_from_rows(s0ok, mk_s1(r6), mk_s2(r6, per_reg_429={r6[0]: 5}))
    cases.append(("SHARED", v, "OPREGION_SHARED"))
    v, _ = judge_from_rows(s0ok, mk_s1(REGIONS, status=403, code="AccessDeniedException"), [])
    cases.append(("GATED", v, "OPREGION_GATED"))
    v, _ = judge_from_rows({"stage": "S0", "status": 403, "account_match": False}, [], [])
    cases.append(("BLOCKED", v, "BLOCKED"))
    v, _ = judge_from_rows(s0ok, mk_s1(REGIONS[:3]),
                           mk_s2(REGIONS[:3], inject={"status": 400, "chars": 0,
                                                      "code": "ValidationException"}))
    cases.append(("PARTIAL", v, "PARTIAL"))
    allok = True
    for name, got, want in cases:
        good = got == want
        allok = allok and good
        print("SELFTEST %-12s got=%-28s want=%-28s %s" % (name, got, want, "OK" if good else "FAIL"))
    if not allok:
        raise SystemExit(2)
    print("SELFTEST 5/5 OK")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--artifact", default="")
    ap.add_argument("--out", default="")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args()
    if a.selftest:
        selftest()
        return
    if not a.artifact:
        raise SystemExit("need --artifact <dir> or --selftest")
    res = judge_artifact(a.artifact)
    line = json.dumps(res, ensure_ascii=False)
    print(line[:1800])
    if a.out:
        with open(a.out, "w") as f:
            f.write(line + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main() or 0)
