#!/usr/bin/env python3
"""Separate bottleneck queueing from credit waits in a three-regime pilot.

For each pilot run in a session report, the script takes the observation
window (30--50 s) and reports the median tunnel PING round trip from the
agent's `rtt_sample` events, the SSH stream's receiver-observed credit wait,
the fast streams' socket release rate and the median SSH command latency.
Per regime and policy it prints the median of the per-run values. A larger
round trip with no SSH credit wait points to queueing at the shaped
bottleneck rather than to receive-credit blocking.
"""

import argparse
import json
import pathlib
import statistics

WINDOW = (30.0, 50.0)


def rtt_median_ms(attempt, origin_ns):
    samples = []
    with open(attempt / "agent.jsonl") as log:
        for line in log:
            if '"rtt_sample"' not in line:
                continue
            event = json.loads(line)
            t = (event["time_ns"] - origin_ns) / 1e9
            if WINDOW[0] <= t < WINDOW[1]:
                samples.append(event["age_us"] / 1000)
    if not samples:
        raise SystemExit(f"no rtt_sample in {attempt}")
    return statistics.median(samples)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("session", type=pathlib.Path,
                        help="pilot session directory holding report.json")
    args = parser.parse_args()
    root = args.session.resolve().parents[3]  # repository root
    report = json.loads((args.session / "report.json").read_text())

    rows = {}
    for run in report["runs"]:
        obs = run["intervals"]["observation"]
        if obs["agent"]["interval_s"] != list(WINDOW):
            raise SystemExit("unexpected observation window")
        streams = obs["agent"]["streams"]
        fast = sum(streams[k]["release_bytes"] for k in ("fast-1", "fast-2"))
        attempt = root / run["attempt_directory"]
        row = {
            "rtt_ms": rtt_median_ms(attempt, run["run_origin_ns"]),
            "ssh_credit_wait_s": streams["ssh"]["receiver_observed_credit_wait_seconds"],
            "fast_mbps": fast * 8 / (WINDOW[1] - WINDOW[0]) / 1e6,
            "ssh_p50_ms": obs["ssh"]["p50_duration_us"] / 1000,
        }
        rows.setdefault((run["regime"], run["policy"]), []).append(row)

    out = {}
    for (regime, policy), runs in sorted(rows.items()):
        out.setdefault(regime, {})[policy] = {
            "runs": len(runs),
            **{k: round(statistics.median(r[k] for r in runs), 3) for k in runs[0]},
            "max_ssh_credit_wait_s": max(r["ssh_credit_wait_s"] for r in runs),
        }
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
