#!/usr/bin/env python3
"""MARKETCRED judge (intent 745505) - five-tier verdict from out/ artifacts.

Tiers:
  MARKETCRED_FREE_CREDITS_<n> : n accounts carry credits (CE Credit ledger or plan remaining credits)
  MARKETPLACE_SUB_OK          : subscribe attempt succeeded AND IM unlock observed after it
  MARKETCRED_NONE             : real CE/freetier answers, no credits, no subscribe unlock
  MARKETCRED_BLOCKED          : zero STS-verified accounts (sealed/creds dead)
  MARKETCRED_PARTIAL          : run cut / real calls too thin to answer
Usage: build_judge_marketcred_745505.py <out_dir> [--selftest]
"""
import json, os, sys, importlib.util

HERE = os.path.dirname(os.path.abspath(__file__))
RUNNER = os.path.join(HERE, "runner_marketcred_745505.py")

def load_runner():
    spec = importlib.util.spec_from_file_location("mc_runner", RUNNER)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m

def decide(st):
    if not st or st.get("sts_ok", 0) == 0:
        return "MARKETCRED_BLOCKED"
    n = len(st.get("credit_accts") or [])
    if n > 0:
        return "MARKETCRED_FREE_CREDITS_%d" % n
    if (st.get("sub_ok") or 0) > 0 and st.get("unlock"):
        return "MARKETPLACE_SUB_OK"
    if (st.get("ce_ok") or 0) + (st.get("ft_ok") or 0) > 0:
        return "MARKETCRED_NONE"
    return "MARKETCRED_PARTIAL"

def selftest():
    cases = [
        ({"sts_ok": 10, "credit_accts": ["a", "b"], "ce_ok": 10, "ft_ok": 10}, "MARKETCRED_FREE_CREDITS_2"),
        ({"sts_ok": 10, "credit_accts": [], "sub_ok": 1, "unlock": True, "ce_ok": 10, "ft_ok": 10}, "MARKETPLACE_SUB_OK"),
        ({"sts_ok": 10, "credit_accts": [], "sub_ok": 0, "unlock": False, "ce_ok": 10, "ft_ok": 10}, "MARKETCRED_NONE"),
        ({"sts_ok": 0}, "MARKETCRED_BLOCKED"),
        ({"sts_ok": 10, "credit_accts": [], "sub_ok": 0, "unlock": False, "ce_ok": 0, "ft_ok": 0}, "MARKETCRED_PARTIAL"),
    ]
    bad = 0
    for i, (st, want) in enumerate(cases, 1):
        got = decide(st)
        ok = got == want
        bad += 0 if ok else 1
        print("selftest %d: %-32s want=%-28s %s" % (i, got, want, "OK" if ok else "FAIL"))
    print("selftest_summary: %d/%d" % (len(cases) - bad, len(cases)))
    return 0 if bad == 0 else 1

def main():
    if "--selftest" in sys.argv:
        return selftest()
    if len(sys.argv) < 2:
        print("usage: build_judge <out_dir> [--selftest]")
        return 2
    out = sys.argv[1]
    fires = os.path.join(out, "fires.jsonl")
    summary = os.path.join(out, "summary.json")
    if not os.path.exists(fires) and not os.path.exists(summary):
        print(json.dumps({"verdict": "MARKETCRED_BLOCKED", "reason": "no_artifacts"}))
        return 1
    recs = []
    if os.path.exists(fires):
        for line in open(fires):
            line = line.strip()
            if not line:
                continue
            try:
                recs.append(json.loads(line))
            except Exception:
                pass
    if os.path.exists(summary):
        st = json.load(open(summary))
    else:
        m = load_runner()
        m.COUNT = max([int(r.get("call_n") or 0) for r in recs] or [0])
        st = m.aggregate(recs)
    verdict = decide(st)
    outj = {"verdict": verdict, "summary": st}
    json.dump(outj, open(os.path.join(out, "judge.json"), "w"), indent=1, default=str)
    print(json.dumps({"verdict": verdict, "sts_ok": st.get("sts_ok"), "ce_ok": st.get("ce_ok"),
                      "ft_ok": st.get("ft_ok"), "credit_accts": st.get("credit_accts"),
                      "credit_total": st.get("credit_total"), "ps": st.get("ps"),
                      "mkt_ok": st.get("mkt_ok"), "mkt_err": st.get("mkt_err"),
                      "sub_attempts": st.get("sub_attempts"), "sub_ok": st.get("sub_ok"),
                      "unlock": st.get("unlock"), "calls": st.get("calls")}, default=str))
    return 0

if __name__ == "__main__":
    sys.exit(main())
