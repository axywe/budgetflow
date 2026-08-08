#!/usr/bin/env python3
"""Summarise externally sampled process RSS for one policy directory.

RSS is a supporting system metric. It describes what the two processes cost the
machine while a policy ran; it is not a measurement of the protocol-level
commitment the thesis studies, and it neither validates nor arbitrates between
the buffer occupancy B_i and the commitment E_i reported elsewhere.

The Go allocator returns freed memory to the OS lazily, so sampled RSS is an
upper envelope that reacts on its own schedule. Read it for order of magnitude
and for the absence of growth, not for the timing of a window decision.

Usage:
    grant_cadence.py --help   for the window-level view
    rss.py experiments/out/rss/main/wan/inputs-*/adaptive
"""

import argparse
import json
import pathlib
import statistics
import sys

MIB = 1024 * 1024


def load_run(run_dir):
    """Return (baseline, samples) for one attempt directory, or None."""
    base_path = run_dir / "rss-baseline.json"
    series_path = run_dir / "rss.jsonl"
    if not base_path.exists() or not series_path.exists():
        return None
    baseline = json.loads(base_path.read_text())
    samples = []
    for line in series_path.read_text().splitlines():
        line = line.strip()
        if line:
            samples.append(json.loads(line))
    if not samples:
        return None
    return baseline, samples


def summarise(baseline, samples, process):
    """Peak, mean and baseline-adjusted integral for one process."""
    base = baseline.get("bytes", {}).get(process, 0)
    points = [(s["time_ns"], s["bytes"].get(process, 0)) for s in samples]
    points = [(t, v) for t, v in points if v > 0]
    if not points:
        return None

    values = [v for _, v in points]
    excess = [max(0, v - base) for v in values]

    # Trapezoidal integral of the baseline-adjusted series, in MiB*s.
    integral = 0.0
    for (t0, _), (t1, _), e0, e1 in zip(points, points[1:], excess, excess[1:]):
        integral += (e0 + e1) / 2 * (t1 - t0) / 1e9

    return {
        "baseline": base,
        "peak": max(values),
        "mean": statistics.mean(values),
        "peak_excess": max(excess),
        "mean_excess": statistics.mean(excess),
        "integral_excess": integral / MIB,
        "samples": len(points),
        "duration_s": (points[-1][0] - points[0][0]) / 1e9,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("policy_dir", type=pathlib.Path, nargs="+",
                        help="one or more <inputs-sha>/<policy> directories")
    parser.add_argument("--process", default="agent",
                        help="process label to report (default: agent)")
    parser.add_argument("--paired", metavar="POLICY",
                        help="also print peak-above-baseline differences against "
                             "this policy, paired by repetition")
    args = parser.parse_args()

    print(f"process: {args.process}    RSS is a supporting system metric only\n")
    header = (f"{'policy':<14} {'n':>3} {'base':>8} {'peak':>8} {'mean':>8} "
              f"{'peak-base':>10} {'mean-base':>10} {'integral':>12}")
    print(header)
    print(f"{'':14} {'':3} {'MiB':>8} {'MiB':>8} {'MiB':>8} {'MiB':>10} {'MiB':>10} {'MiB*s':>12}")
    print("-" * len(header))

    excess = {}
    for policy_dir in args.policy_dir:
        rows = []
        for run_dir in sorted(policy_dir.glob("rep-*/attempt-*")):
            loaded = load_run(run_dir)
            if loaded is None:
                continue
            row = summarise(loaded[0], loaded[1], args.process)
            if row is not None:
                rows.append(row)
        if not rows:
            print(f"{policy_dir.name:<14} {'—':>3}  no RSS samples "
                  f"(pre-instrumentation run tree?)", file=sys.stderr)
            continue
        excess[policy_dir.name] = [r["peak_excess"] / MIB for r in rows]

        def med(key):
            return statistics.median(r[key] for r in rows)

        print(f"{policy_dir.name:<14} {len(rows):>3} "
              f"{med('baseline') / MIB:>8.1f} {med('peak') / MIB:>8.1f} "
              f"{med('mean') / MIB:>8.1f} {med('peak_excess') / MIB:>10.1f} "
              f"{med('mean_excess') / MIB:>10.1f} {med('integral_excess'):>12.1f}")

    print("\nEach cell is the median across repetitions. 'base' is a single "
          "sample taken\nafter the tunnel started and before the workload began.")

    if args.paired:
        ref = excess.get(args.paired)
        if not ref:
            sys.exit(f"rss.py: no data for reference policy {args.paired!r}")
        print(f"\npeak above baseline, paired by repetition, minus {args.paired} (MiB)")
        for name, values in excess.items():
            if name == args.paired:
                continue
            diff = [a - b for a, b in zip(values, ref)]
            print(f"  {name:<14} median {statistics.median(diff):+6.2f}   "
                  f"range {min(diff):+.2f} to {max(diff):+.2f}")
        print("A median far inside the range is run-to-run variation, not a "
              "policy effect.")


if __name__ == "__main__":
    main()
