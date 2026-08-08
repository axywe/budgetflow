#!/usr/bin/env python3
"""Sanity comparison: does external RSS sampling perturb the measured system?

Pairs each policy against ITSELF across two run trees that differ only by the
presence of the external RSS sampler. Repetition seeds derive from the
repetition index, so rep-N drives identical traffic in both trees and the
pairing is real rather than arbitrary.

This is a perturbation check, not a result. The RSS batches are a separate
supporting dataset: they are never pooled with the reported performance batches
and never replace them.

Usage:
    rss-perturbation.py <original-inputs-dir> <rss-inputs-dir>
                        [--bulk bulk] [--slow slow-download] [--role agent]
                        [--no-ssh]
"""

import argparse
import json
import subprocess
import sys

POLICIES = ["static-small", "static-large", "growth-only", "adaptive"]


def paired(orig, rss, policy, metric, effect):
    cmd = ["bin/analyze", "-mode", "paired",
           "-baseline-root", orig, "-candidate-root", rss,
           "-baseline", policy, "-candidate", policy,
           "-metric", metric, "-effect", effect]
    done = subprocess.run(cmd, capture_output=True, text=True)
    if done.returncode != 0 or not done.stdout.strip():
        return None
    return json.loads(done.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("original")
    parser.add_argument("rss")
    parser.add_argument("--bulk", default="bulk")
    parser.add_argument("--slow", default="slow-download")
    parser.add_argument("--role", default="agent",
                        help="receiver role for the stream metrics (default: agent)")
    parser.add_argument("--no-ssh", action="store_true",
                        help="scenario has no ssh task")
    args = parser.parse_args()

    # Ratio where the quantity is strictly positive, difference otherwise.
    metrics = [(f"task:{args.bulk}:goodput_bps", "ratio")]
    if not args.no_ssh:
        metrics.append(("task:ssh:p95_duration_us", "ratio"))
    metrics += [
        (f"stream:{args.role}:{args.slow}:peak_buffered", "ratio"),
        (f"stream:{args.role}:{args.slow}:commitment_byte_seconds", "ratio"),
        ("connection:connection_blocked", "difference"),
    ]

    print(f"{'metric':<50} {'policy':<13} {'effect':>10}  "
          f"{'95% CI':<24} {'median orig -> rss'}")
    print("-" * 118)

    perturbed = 0
    for metric, effect in metrics:
        for policy in POLICIES:
            d = paired(args.original, args.rss, policy, metric, effect)
            if d is None:
                print(f"{metric:<50} {policy:<13} {'n/a':>10}")
                continue
            b = d["bootstrap"]
            lo, hi = b["lower"], b["upper"]
            neutral = 1.0 if effect == "ratio" else 0.0
            flag = ""
            if not lo <= neutral <= hi:
                flag = f"  <-- CI excludes {neutral:g}"
                perturbed += 1
            ci = f"[{lo:.4f}, {hi:.4f}]"
            print(f"{metric:<50} {policy:<13} {b['estimate']:>10.4f}  {ci:<24} "
                  f"{d['baseline_summary']['median']:.4g} -> "
                  f"{d['candidate_summary']['median']:.4g}{flag}")

    print("\nEffect is the RSS-enabled run relative to the original run, paired by "
          "repetition.\nA ratio CI containing 1.0, or a difference CI containing 0.0, "
          "means the sampler\ndid not move that metric.")
    print(f"\ncomparisons whose CI excludes the neutral value: {perturbed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
