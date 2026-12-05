#!/usr/bin/env python3
"""Measure target regrowth after a false shrink (experiment E9).

A fast reader pauses once for (h + 0.5) T_slow, which allows h adaptive
halvings and not h + 1: h = 1 in scenario 13 (one halving), and h large
enough to reach W_min in scenario 14 (full regrowth). The report gives, per
run, the target before the pause, the halvings, the time from the reader's
resumption until the target is back at its pre-pause value, and socket
release after the resumption. The estimate N_fast * sum max(RTT, G_k/b) over
the windows to regrow is reported beside the measurement and is never a
validity gate. A target that does not regrow within the observation window
is reported as censored, not as a setup failure. Setup failures (no pause,
wrong number of halvings, idle reset) are retained in the report. Run once
per scenario and network profile.
"""

import argparse
import json
import math
import pathlib
import statistics
import sys

from credit_stall import (InvalidEvidence, SECOND, TARGET_EVENTS, W_MIN, advance,
                          checked_events, duration, read_json, require, run_origin,
                          size, small_jsonl)
from fast_to_slow import bootstrap, percentile


POLICIES = ("growth-only", "adaptive")
RTTS_MS = (20, 50, 80, 100, 200)
FRAME = 16 << 10
PAYLOAD = 512 << 20
MAX_RUNS = 128
MAX_CHANGES = 2048
SETTLE = 2 * SECOND
OBSERVE = 15 * SECOND
RESUME_SLACK = 50_000_000
FLOW = {"MinWindow": "64KiB", "MaxWindow": "1MiB", "FrameSize": "16KiB",
        "MemoryBudgetBytes": 2 << 20, "SocketBuffer": 65536,
        "IdleTimeout": SECOND, "MinSlowDelay": SECOND // 10,
        "SlowRTTFactor": 2, "GrowthGate": 2,
        "CPUThreshold": 80, "MaxHighCPUFraction": 0.1}
SHAPED = {"rtt_jitter_ms": 0, "bandwidth_mbit": 50, "loss_percent": 0, "queue_packets": 1000}


def slow_threshold(rtt_ns):
    return max(2 * rtt_ns, SECOND // 10)


def predicted_regrowth(rtt_ns, trough, target, bandwidth_mbit):
    """N_fast * sum of max(RTT, G_k/b) over the windows from trough to target."""
    total, window = 0, trough
    while window < target:
        grant = FRAME * (window // (2 * FRAME) + 1)
        total += 2 * max(rtt_ns, grant * 8 * SECOND / (bandwidth_mbit * 1e6))
        window *= 2
    return total


def predicted_one_halving(rtt_ns, target, bandwidth_mbit):
    """N_fast * max(RTT, G/b) for regrowth from target/2 back to target."""
    return predicted_regrowth(rtt_ns, target // 2, target, bandwidth_mbit)


def check_input(scenario, config, profile):
    require(scenario["name"].startswith("false-shrink-"), "requires a false-shrink scenario")
    require(all(config.get(key) == value for key, value in FLOW.items()),
            "flow or CPU settings differ from the frozen reference")
    require(all(profile.get(key) == value for key, value in SHAPED.items())
            and profile.get("rtt_ms") in RTTS_MS, "requires a shaped 50 Mbit/s WAN profile of the RTT sweep")
    require(len(scenario["tasks"]) == 1, "requires exactly one task")
    task = scenario["tasks"][0]
    require(task["name"] == "fast" and task["kind"] == "slow-download" and duration(task["start"]) == 0,
            "requires one slow-download task named fast starting at 0 s")
    require(size(task["bytes"]) == PAYLOAD and not task.get("path"), "requires 512 MiB through the standard endpoint")
    require(size(task["read_chunk"]) == FRAME, "reader chunk must be 16 KiB")
    phases = [(duration(p["after"]), duration(p["delay"])) for p in task["read_phases"]]
    require(len(phases) == 3 and phases[0] == (0, 0) and phases[2][1] == 0,
            "requires fast reading, one pause, fast reading")
    pause_at, pause = phases[1]
    require(pause_at >= 10 * SECOND and 0 < phases[2][0] - pause_at < pause,
            "pause must start at 10 s or later and stay armed for less than the pause")
    threshold = slow_threshold(profile["rtt_ms"] * 1_000_000)
    halvings = round(pause / threshold - 0.5)
    require(halvings >= 1 and abs(pause / threshold - halvings - 0.5) <= 0.25,
            "pause must lie within 0.25 T_slow of (h + 0.5) T_slow for h halvings")
    require(pause_at + OBSERVE <= duration(scenario["duration"]), "run ends before the observation window")
    return task, pause_at, pause, threshold, halvings


def resolve_stream(attempt, analysis, policy):
    assignments = [s for s in analysis["streams"] if s.get("role") == "agent"]
    require(len(assignments) == 1 and assignments[0].get("task") == "fast",
            "analysis has no unique agent assignment for the fast task")
    opens = [e for e in checked_events(attempt / "agent.jsonl", policy, "agent") if e["event"] == "stream_open"]
    require(len(opens) == 1, "requires exactly one agent stream")
    require(opens[0]["stream_id"] == assignments[0]["stream_id"],
            "saved task assignment disagrees with the raw stream open")
    return opens[0]["stream_id"]


def replay(attempt, policy, stream_id, origin, pause_at, pause, threshold, halvings_allowed,
           rtt_ns, bandwidth_mbit):
    state = {"open": False, "W": 0, "L": 0, "C": 0, "R": 0}
    end = pause_at + OBSERVE
    releases, changes = [], []
    target_at_pause = None
    last_change_before_pause = None
    for event in checked_events(attempt / "agent.jsonl", policy, "agent"):
        if event.get("stream_id") != stream_id:
            continue
        at = event["time_ns"] - origin
        if at >= pause_at and target_at_pause is None:
            target_at_pause = state["W"]
        old_c = state["C"]
        advance(state, event)
        if state["C"] > old_c and at <= end:
            releases.append((at, state["C"]))
        if event["event"] in TARGET_EVENTS and at <= end:
            require(len(changes) < MAX_CHANGES, "too many target changes")
            changes.append({"at": at, "event": event["event"], "reason": event.get("reason", ""),
                            "old_target": event["old_window"], "new_target": state["W"]})
            if at < pause_at:
                last_change_before_pause = at
    require(target_at_pause is not None and releases and releases[-1][0] >= end - SECOND,
            "agent log does not cover the observation window")
    issues = []

    # The resumption is the end of the longest release gap around the pause.
    window = [(at, c) for at, c in releases if pause_at - SECOND <= at <= pause_at + pause + SECOND]
    gaps = [(b[0] - a[0], b[0]) for a, b in zip(window, window[1:])]
    gap, resume = max(gaps) if gaps else (0, None)
    if resume is None or gap < pause - RESUME_SLACK - 64 * 1024 * 8 * SECOND / (bandwidth_mbit * 1e6):
        issues.append("no release gap matching the reader pause")
        resume = pause_at + pause
    resume = int(resume)

    if target_at_pause <= W_MIN:
        issues.append("target did not grow above W_min before the pause")
    if last_change_before_pause is not None and last_change_before_pause >= pause_at - SETTLE:
        issues.append("target was still changing during the 2 s before the pause")
    decreases = [c for c in changes if c["event"] == "window_decrease" and c["at"] >= pause_at]
    resets = [c for c in changes if c["event"] == "window_reset" and c["at"] >= pause_at]
    if resets:
        issues.append("idle reset occurred after the pause started")
    expected = min(halvings_allowed, max(0, target_at_pause.bit_length() - W_MIN.bit_length()))
    if policy == "adaptive" and len(decreases) != expected:
        issues.append(f"adaptive made {len(decreases)} halvings instead of {expected}")
    if policy == "growth-only" and decreases:
        issues.append("growth-only reduced its target")

    after = [c for c in changes if c["at"] >= pause_at]
    trough = min([target_at_pause] + [c["new_target"] for c in after])
    regrow = None
    if trough >= target_at_pause:
        regrow = 0
    else:
        back = [c["at"] for c in after if c["at"] >= resume and c["new_target"] >= target_at_pause]
        if back:
            regrow = back[0] - resume

    def released(start, finish):
        before = [c for at, c in releases if at <= start]
        upto = [c for at, c in releases if at <= finish]
        return (upto[-1] if upto else 0) - (before[-1] if before else 0)

    return issues, {
        "stream_id": stream_id,
        "pause_start_s": pause_at / SECOND, "pause_s": pause / SECOND, "slow_threshold_s": threshold / SECOND,
        "release_gap_s": gap / SECOND, "resume_s": resume / SECOND,
        "target_before_pause": target_at_pause, "trough_target": trough,
        "halvings_allowed": halvings_allowed, "halvings": len(decreases),
        "regrow_s": regrow / SECOND if regrow is not None else None,
        # Not regrown within the observation window is a result, not a setup failure.
        "regrow_censored_at_s": None if regrow is not None else (end - resume) / SECOND,
        "predicted_regrow_s": predicted_regrowth(rtt_ns, trough, target_at_pause, bandwidth_mbit) / SECOND,
        "release_bytes_1s_before_pause": released(pause_at - SECOND, pause_at),
        "release_bytes_1s_after_resume": released(resume, resume + SECOND),
        "release_bytes_2s_after_resume": released(resume, resume + 2 * SECOND),
        "target_changes": [{"offset_s": c["at"] / SECOND, **{k: v for k, v in c.items() if k != "at"}}
                           for c in changes],
    }


def validate_attempt(attempt):
    manifest = read_json(attempt / "manifest.json")
    report = {key: manifest[key] for key in ("scenario", "profile", "policy", "repetition", "attempt", "fingerprint")}
    require(manifest["status"] == "valid" and not manifest.get("error"), "manifest is not valid")
    policy = manifest["policy"]
    require(policy in POLICIES, "E9 compares growth-only and adaptive only")
    runcheck = read_json(attempt / "runcheck.json")
    require(runcheck.get("valid") is True and not runcheck.get("issues"), "normal runcheck is not valid")
    scenario, config, profile = [read_json(attempt / name) for name in
                                 ("input-scenario.json", "input-config.json", "input-profile.json")]
    require(scenario["name"] == manifest["scenario"] and profile["name"] == manifest["profile"],
            "manifest disagrees with saved scenario/profile")
    task, pause_at, pause, threshold, halvings = check_input(scenario, config, profile)
    records = small_jsonl(attempt / "records.jsonl", 1)
    require(len(records) == 1 and records[0]["task"] == "fast" and records[0].get("policy") == policy
            and not records[0].get("error"), "requires one healthy record of the fast task")
    require(records[0].get("censored") and 0 < records[0].get("bytes", 0) < PAYLOAD,
            "fast must remain an offered, unfinished transfer")
    origin = run_origin(records)
    stream_id = resolve_stream(attempt, read_json(attempt / "analysis.json"), policy)
    for _ in checked_events(attempt / "gateway.jsonl", policy, "gateway"):
        pass
    cpu = small_jsonl(attempt / "cpu.jsonl", 1000)
    require(cpu and all(math.isfinite(s["busy_percent"]) and 0 <= s["busy_percent"] <= 100 for s in cpu),
            "invalid whole-host CPU samples")
    peak = max(s["busy_percent"] for s in cpu)
    high = sum(s["busy_percent"] > config["CPUThreshold"] for s in cpu) / len(cpu)
    require(len(cpu) == runcheck.get("cpu_samples") and abs(peak - runcheck.get("max_cpu_percent", 0)) < 1e-6
            and high <= config["MaxHighCPUFraction"], "raw CPU evidence disagrees with headroom/runcheck")
    issues, measured = replay(attempt, policy, stream_id, origin, pause_at, pause, threshold, halvings,
                              profile["rtt_ms"] * 1_000_000, profile["bandwidth_mbit"])
    report.update(valid=not issues, issues=issues, normal_runcheck_valid=True, run_origin_ns=origin,
                  rtt_ms=profile["rtt_ms"], cpu_samples=len(cpu), max_cpu_percent=peak,
                  high_cpu_fraction=high, **measured)
    return report


SCALARS = ("regrow_s", "release_bytes_1s_after_resume", "release_bytes_2s_after_resume")


def summarize(reports):
    groups = {p: sorted((r for r in reports if r.get("policy") == p), key=lambda r: r["repetition"])
              for p in POLICIES}
    summaries = {}
    for policy, group in groups.items():
        summaries[policy] = {}
        for key in SCALARS:
            values = [r[key] for r in group if r.get(key) is not None]
            if values:
                summaries[policy][key] = {"n": len(values), "median": statistics.median(values),
                                          "q1": percentile(values, 0.25), "q3": percentile(values, 0.75)}
    paired = {key: bootstrap([r[key] for r in groups["growth-only"]], [r[key] for r in groups["adaptive"]])
              for key in SCALARS[1:]}
    return summaries, paired


def discover(paths):
    attempts = set()
    for path in paths:
        require(path.is_dir(), "input must be an attempt directory or batch root")
        if (path / "manifest.json").is_file():
            attempts.add(path.resolve())
        else:
            for filename in path.rglob("manifest.json"):
                manifest = read_json(filename)
                if (manifest.get("status") == "valid" and manifest.get("policy") in POLICIES
                        and str(manifest.get("scenario", "")).startswith("false-shrink-")):
                    attempts.add(filename.parent.resolve())
                require(len(attempts) <= MAX_RUNS, "too many runs; select one input fingerprint")
    require(attempts, "no false-shrink runs found")
    return sorted(attempts)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=pathlib.Path, nargs="+")
    parser.add_argument("--repetitions", type=int, default=10)
    parser.add_argument("--output", type=pathlib.Path, help="write JSON here instead of stdout")
    args = parser.parse_args(argv)
    reports, issues = [], []
    try:
        require(1 <= args.repetitions <= MAX_RUNS // 2, "repetitions must be between 1 and 64")
        for attempt in discover(args.paths):
            try:
                reports.append(validate_attempt(attempt))
            except (OSError, ValueError, KeyError, TypeError) as error:
                manifest = read_json(attempt / "manifest.json")
                reports.append({"policy": manifest.get("policy"), "repetition": manifest.get("repetition"),
                                "fingerprint": manifest.get("fingerprint"), "valid": False,
                                "issues": [str(error)], "attempt_directory": str(attempt)})
        fingerprints = {r.get("fingerprint") for r in reports}
        require(len(fingerprints) == 1 and None not in fingerprints, "runs must share one input fingerprint")
        expected = set(range(1, args.repetitions + 1))
        for policy in POLICIES:
            actual = [r.get("repetition") for r in reports if r.get("policy") == policy]
            require(len(actual) == args.repetitions and set(actual) == expected,
                    f"{policy} needs exactly one attempt per repetition 1..{args.repetitions}")
    except (OSError, ValueError, KeyError, TypeError) as error:
        issues.append(str(error))
    parsed = reports and all("release_bytes_1s_after_resume" in r for r in reports) and not issues
    summaries, paired = summarize(reports) if parsed else ({}, {})
    valid = bool(reports) and not issues and all(r["valid"] for r in reports)
    output = json.dumps({"valid": valid, "issues": issues, "runs": reports, "summary": summaries,
                         "paired_adaptive_minus_growth_only": paired,
                         "notes": ["Setup failures are retained; agreement with the estimate is never a validity gate.",
                                   "Resumption is the end of the longest receiver release gap around the pause.",
                                   "Release is receiver socket acceptance, not application goodput.",
                                   "The repetition is the bootstrap unit."]},
                        indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    else:
        sys.stdout.write(output)
    return 0 if valid else 1


if __name__ == "__main__":
    sys.exit(main())
