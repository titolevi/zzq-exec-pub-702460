#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPREGION-1 workflow generator (intent 745222).

Generates .github/workflows/opregion_745222.yml for titolevi/zzq-exec-pub-702460.
Single job: preflight -> nwait x 540s wait shards -> fire (if:always) -> sum.

Usage:
  python3 wfgen_opregion_745222.py --gen --t0 1796247600 --nwait 30 --out wf_opregion_745222.yml
"""
import argparse
import time


def gen_wf(t0_epoch, nwait, cap=180, wall=480, s2_window=240):
    t0_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(t0_epoch)))
    waits = []
    for i in range(1, int(nwait) + 1):
        waits.append(
            "      - name: wait-%d\n"
            "        if: always()\n"
            "        env:\n"
            "          SYNC_T0: ${{ github.event.inputs.t0_epoch }}\n"
            "        run: timeout 570 python3 runner_opregion_745222.py WAIT\n" % i)
    wf = []
    wf.append("name: opregion_745222\n")
    wf.append("# OPREGION-1 (intent 745222): OP (OptimizePrompt) plane x cross-region multiplier.\n")
    wf.append("# 8 regions (us/eu/ca, no AP) x form ladder (bare/global./prefix/ARN) -> S2 barrier n_active*10 lanes.\n")
    wf.append("# T0 default %d = %s. %d x 540s wait shards cover dispatch->T0.\n" % (int(t0_epoch), t0_iso, int(nwait)))
    wf.append("on:\n")
    wf.append("  workflow_dispatch:\n")
    wf.append("    inputs:\n")
    wf.append("      t0_epoch:\n")
    wf.append("        description: 'sync t0 epoch seconds'\n")
    wf.append("        required: false\n")
    wf.append("        default: '%d'\n" % int(t0_epoch))
    wf.append("permissions:\n  contents: read\n")
    wf.append("concurrency:\n  group: opregion-745222\n  cancel-in-progress: false\n")
    wf.append("jobs:\n")
    wf.append("  opregion:\n")
    wf.append("    runs-on: ubuntu-latest\n")
    wf.append("    environment: opregion\n")
    wf.append("    timeout-minutes: 360\n")
    wf.append("    steps:\n")
    wf.append("      - name: checkout\n")
    wf.append("        uses: actions/checkout@v4\n")
    wf.append("        with:\n          ref: opregion/745222\n")
    wf.append("      - name: setup python\n")
    wf.append("        uses: actions/setup-python@v5\n")
    wf.append("        with:\n          python-version: '3.11'\n")
    wf.append("      - name: pip\n")
    wf.append("        run: pip install --quiet boto3==1.43.116\n")
    wf.append("      - name: preflight\n")
    wf.append("        env:\n")
    wf.append("          OPREGION_KEYS: ${{ secrets.OPREGION_KEYS }}\n")
    wf.append("          SYNC_T0: ${{ github.event.inputs.t0_epoch }}\n")
    wf.append("          OUT_DIR: out_opregion\n")
    wf.append("          SHARD_TAG: opregion-745222\n")
    wf.append("          AWS_FIRE_CAP: '%d'\n" % int(cap))
    wf.append("          FIRE_BUDGET_S: '%d'\n" % int(wall))
    wf.append("          S2_WINDOW_S: '%d'\n" % int(s2_window))
    wf.append("        run: timeout 120 python3 runner_opregion_745222.py PREFLIGHT\n")
    wf.extend(waits)
    wf.append("      - name: fire\n")
    wf.append("        if: always()\n")
    wf.append("        timeout-minutes: 15\n")
    wf.append("        env:\n")
    wf.append("          OPREGION_KEYS: ${{ secrets.OPREGION_KEYS }}\n")
    wf.append("          SYNC_T0: ${{ github.event.inputs.t0_epoch }}\n")
    wf.append("          OUT_DIR: out_opregion\n")
    wf.append("          SHARD_TAG: opregion-745222\n")
    wf.append("          AWS_FIRE_CAP: '%d'\n" % int(cap))
    wf.append("          FIRE_BUDGET_S: '%d'\n" % int(wall))
    wf.append("          S2_WINDOW_S: '%d'\n" % int(s2_window))
    wf.append("        run: timeout 560 python3 runner_opregion_745222.py FIRE\n")
    wf.append("      - name: sum\n")
    wf.append("        if: always()\n")
    wf.append("        env:\n")
    wf.append("          SYNC_T0: ${{ github.event.inputs.t0_epoch }}\n")
    wf.append("          OUT_DIR: out_opregion\n")
    wf.append("          SHARD_TAG: opregion-745222\n")
    wf.append("          AWS_FIRE_CAP: '%d'\n" % int(cap))
    wf.append("        run: timeout 120 python3 runner_opregion_745222.py SUM\n")
    wf.append("      - name: artifact\n")
    wf.append("        if: always()\n")
    wf.append("        uses: actions/upload-artifact@v4\n")
    wf.append("        with:\n")
    wf.append("          name: opregion-all\n")
    wf.append("          path: out_opregion\n")
    wf.append("          if-no-files-found: warn\n")
    return "".join(wf)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--gen", action="store_true")
    ap.add_argument("--t0", type=int, default=0)
    ap.add_argument("--nwait", type=int, default=30)
    ap.add_argument("--cap", type=int, default=180)
    ap.add_argument("--wall", type=int, default=480)
    ap.add_argument("--s2-window", type=int, default=240)
    ap.add_argument("--out", default="wf_opregion_745222.yml")
    a = ap.parse_args()
    if not a.gen:
        raise SystemExit("need --gen")
    txt = gen_wf(a.t0, a.nwait, a.cap, a.wall, a.s2_window)
    with open(a.out, "w") as f:
        f.write(txt)
    print("wrote %s bytes=%d nwait=%d t0=%d" % (a.out, len(txt), a.nwait, a.t0))


if __name__ == "__main__":
    main()
