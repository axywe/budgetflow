#!/usr/bin/env python3
"""Check and summarize the finite-rate fast-to-slow campaign without changing runs.

Intervals use the saved scenario's run-relative phase time. Receiver release is
socket acceptance, not application goodput; peer-demand-to-grant waits are not
exact sender blocking durations. A failed mechanism setup remains in the report.
"""

import argparse
import json
import math
import pathlib
import random
import statistics
import sys

from credit_stall import (InvalidEvidence, SECOND, TARGET_EVENTS, W_MIN, advance,
                          checked_events, duration, read_json, require, run_origin,
                          size, small_jsonl, state_values)


POLICIES = ("static-small", "static-large", "growth-only", "adaptive")
TASKS = ("transition", "fast-1", "fast-2", "ssh")
MAX_RUNS = 128
MAX_CHANGES = 2048
FLOW = {"MinWindow": "64KiB", "MaxWindow": "1MiB", "FrameSize": "16KiB",
        "MemoryBudgetBytes": 2 << 20, "SocketBuffer": 65536,
        "IdleTimeout": SECOND, "MinSlowDelay": SECOND // 10,
        "SlowRTTFactor": 2, "GrowthGate": 2,
        "CPUThreshold": 80, "MaxHighCPUFraction": 0.1}
WAN = {"name": "wan", "rtt_ms": 80, "rtt_jitter_ms": 0,
       "bandwidth_mbit": 50, "loss_percent": 0, "queue_packets": 1000}


def check_input(scenario, config, profile):
    tasks = {task["name"]: task for task in scenario["tasks"]}
    require(len(scenario["tasks"]) == 4 and set(tasks) == set(TASKS),
            "requires exactly transition, fast-1, fast-2 and ssh tasks")
    require(scenario["name"] == "fast-to-slow", "requires the fast-to-slow scenario")
    require(all(config.get(key) == value for key, value in FLOW.items()),
            "flow or CPU settings differ from the frozen reference")
    require(all(profile.get(key) == value for key, value in WAN.items()),
            "requires the frozen WAN profile")
    for task, kind, start in zip(TASKS, ("slow-download", "bulk", "bulk", "ssh"), (0, 1, 2, 5)):
        require(tasks[task]["kind"] == kind and duration(tasks[task]["start"]) == start * SECOND,
                f"unexpected kind or staggered start for {task}")
    downloads = [tasks[task] for task in TASKS[:3]]
    require(all(size(task["bytes"]) == 512 << 20 and not task.get("path") for task in downloads),
            "downloads must offer 512 MiB through the standard endpoint")
    require(len({task["target"] for task in downloads}) == 1, "downloads have different targets")
    transition = tasks["transition"]
    require(size(transition["read_chunk"]) == 16 << 10, "reader chunk must be 16 KiB")
    phases = [(duration(p["after"]), duration(p["delay"])) for p in transition["read_phases"]]
    require(len(phases) == 2 and phases[0] == (0, 0) and phases[1][0] > 10 * SECOND
            and 0 < phases[1][1] < SECOND, "requires fast then finite positive-rate reading")
    require(1 <= tasks["ssh"]["count"] <= 1000, "invalid SSH operation count")
    return tasks, phases[1][0]


def resolve_streams(attempt, analysis, policy, origin):
    assignments = [stream for stream in analysis["streams"] if stream.get("role") == "agent"]
    by_task = {stream.get("task"): stream["stream_id"] for stream in assignments}
    require(len(assignments) == 4 and set(by_task) == set(TASKS)
            and len(set(by_task.values())) == 4, "analysis has no unique agent assignment for all tasks")
    opens = []
    for event in checked_events(attempt / "agent.jsonl", policy, "agent"):
        if event["event"] == "stream_open":
            require(len(opens) < 4, "more than four agent streams")
            opens.append(event)
    require(len(opens) == 4, "requires exactly four agent streams")
    starts, ends = (0, 1, 2, 5), (1, 2, 5, 10)
    for task, opened, start, end in zip(TASKS, opens, starts, ends):
        require(origin + start * SECOND <= opened["time_ns"] < origin + end * SECOND,
                f"{task} is not identifiable within its staggered start interval")
        require(by_task[task] == opened["stream_id"], "saved task assignment disagrees with raw stream opens")
    return by_task


def empty_state():
    return {"open": False, "W": 0, "L": 0, "C": 0, "R": 0}


def collect_events(attempt, policy, role, mapping, origin, intervals):
    by_id = {sid: task for task, sid in mapping.items()}
    states = {task: empty_state() for task in TASKS}
    last = {task: 0 for task in TASKS}
    waiting, local_waiting = set(), set()
    changes = {task: [] for task in TASKS}
    result = {}
    for name, (start, end) in intervals.items():
        result[name] = {"interval_s": [start / SECOND, end / SECOND],
                        "connection_blocked_events": 0, "streams": {}}
        for task in TASKS:
            result[name]["streams"][task] = {
                "commitment_byte_seconds": 0, "buffer_byte_seconds": 0,
                "peak_commitment_bytes": 0, "peak_buffered_bytes": 0,
                "active_seconds": 0, "release_bytes": 0,
                "receiver_observed_credit_wait_seconds": 0,
                "local_write_blocked_seconds": 0, "peer_blocked_events": 0,
                "start": state_values(empty_state()), "end": state_values(empty_state())}

    def integrate(task, at):
        state = states[task]
        for name, (start, end) in intervals.items():
            seconds = max(0, min(at, end) - max(last[task], start)) / SECOND
            metrics = result[name]["streams"][task]
            if state["open"] and seconds:
                metrics["active_seconds"] += seconds
                metrics["commitment_byte_seconds"] += (state["L"] - state["C"]) * seconds
                metrics["buffer_byte_seconds"] += (state["R"] - state["C"]) * seconds
                metrics["peak_commitment_bytes"] = max(metrics["peak_commitment_bytes"], state["L"] - state["C"])
                metrics["peak_buffered_bytes"] = max(metrics["peak_buffered_bytes"], state["R"] - state["C"])
            if task in waiting:
                metrics["receiver_observed_credit_wait_seconds"] += seconds
            if task in local_waiting:
                metrics["local_write_blocked_seconds"] += seconds
        last[task] = at

    last_at = 0
    for event in checked_events(attempt / f"{role}.jsonl", policy, role):
        at, kind = event["time_ns"] - origin, event["event"]
        last_at = at
        sid = event.get("stream_id", 0)
        if not sid:
            for name, (start, end) in intervals.items():
                if kind == "connection_blocked" and start <= at < end:
                    result[name]["connection_blocked_events"] += 1
            if kind == "window_update":
                for task in tuple(waiting):
                    integrate(task, at)
                waiting.clear()
            continue
        require(sid in by_id, f"{role} has an unknown stream id")
        task, state = by_id[sid], states[by_id[sid]]
        integrate(task, at)
        old_c = state["C"]
        advance(state, event)
        if kind == "stream_blocked":
            require(event.get("peer_blocked") is True, "blocked event lacks peer demand")
            waiting.add(task)
        elif kind == "window_update":
            waiting.discard(task)
        elif kind == "local_write_block_start":
            local_waiting.add(task)
        elif kind == "local_write_block_end":
            local_waiting.discard(task)
        elif kind == "stream_close":
            waiting.discard(task)
            local_waiting.discard(task)
        if kind in TARGET_EVENTS:
            require(len(changes[task]) < MAX_CHANGES, "too many target changes")
            changes[task].append({"offset_s": at / SECOND, "event": kind,
                                  "old_target": event["old_window"], "new_target": state["W"],
                                  "commitment": state["L"] - state["C"]})
        for name, (start, end) in intervals.items():
            metrics = result[name]["streams"][task]
            if at <= start:
                metrics["start"] = state_values(state)
            if at <= end:
                metrics["end"] = state_values(state)
            if start < at <= end:
                metrics["release_bytes"] += state["C"] - old_c
            if start <= at < end:
                metrics["peer_blocked_events"] += kind == "stream_blocked"
                metrics["peak_commitment_bytes"] = max(metrics["peak_commitment_bytes"], state["L"] - state["C"])
                metrics["peak_buffered_bytes"] = max(metrics["peak_buffered_bytes"], state["R"] - state["C"])
    require(last_at >= max(end for _, end in intervals.values()), f"{role} log does not cover interval end")
    for task in TASKS:
        integrate(task, max(end for _, end in intervals.values()))
    for name, (start, end) in intervals.items():
        for metrics in result[name]["streams"].values():
            metrics["release_bytes_per_second"] = metrics["release_bytes"] / ((end - start) / SECOND)
    return result, changes


def percentile(values, q):
    require(values, "empty percentile input")
    ordered = sorted(values)
    return ordered[max(0, math.ceil(q * len(ordered)) - 1)]


def ssh_metrics(records, intervals, origin):
    result = {}
    for name, (start, end) in intervals.items():
        selected = [record["duration_us"] for record in records if record["task"] == "ssh"
                    and not record.get("error") and not record.get("censored")
                    and start <= record["time_ns"] - origin
                    and record["time_ns"] - origin + record["duration_us"] * 1000 <= end]
        result[name] = {"completed": len(selected),
                        "p50_duration_us": percentile(selected, 0.50) if selected else None,
                        "p95_duration_us": percentile(selected, 0.95) if selected else None}
    return result


def validate_attempt(attempt, post_end_s=80):
    manifest = read_json(attempt / "manifest.json")
    report = {key: manifest[key] for key in ("scenario", "profile", "policy", "repetition", "attempt", "fingerprint")}
    require(manifest["status"] == "valid" and not manifest.get("error"), "manifest is not valid")
    policy = manifest["policy"]
    require(policy in POLICIES, "unknown policy")
    runcheck = read_json(attempt / "runcheck.json")
    require(runcheck.get("valid") is True and not runcheck.get("issues"), "normal runcheck is not valid")
    scenario, config, profile = [read_json(attempt / name) for name in
                                 ("input-scenario.json", "input-config.json", "input-profile.json")]
    require(scenario["name"] == manifest["scenario"] and profile["name"] == manifest["profile"],
            "manifest disagrees with saved scenario/profile")
    tasks, transition = check_input(scenario, config, profile)
    end = round(post_end_s * SECOND)
    require(transition + 10 * SECOND < end < duration(scenario["duration"]), "invalid observation intervals")
    intervals = {"pre": (transition - 10 * SECOND, transition),
                 "post": (transition, end), "late": (transition + 10 * SECOND, end)}
    records = small_jsonl(attempt / "records.jsonl", tasks["ssh"]["count"] + 3)
    require(len(records) == tasks["ssh"]["count"] + 3
            and all(r.get("policy") == policy and not r.get("error") for r in records),
            "missing or failed workload operations")
    require({r["task"] for r in records} == set(TASKS), "unexpected recorded tasks")
    for task in TASKS[:3]:
        selected = [r for r in records if r["task"] == task]
        require(len(selected) == 1 and selected[0].get("censored")
                and 0 < selected[0].get("bytes", 0) < size(tasks[task]["bytes"]),
                f"{task} must remain an offered, unfinished transfer")
    origin = run_origin(records)
    mapping = resolve_streams(attempt, read_json(attempt / "analysis.json"), policy, origin)
    agent, changes = collect_events(attempt, policy, "agent", mapping, origin, intervals)
    gateway, _ = collect_events(attempt, policy, "gateway", mapping, origin, intervals)
    ssh = ssh_metrics(records, intervals, origin)
    cpu = small_jsonl(attempt / "cpu.jsonl", 1000)
    require(cpu and all(math.isfinite(s["busy_percent"]) and 0 <= s["busy_percent"] <= 100 for s in cpu),
            "invalid whole-host CPU samples")
    peak = max(s["busy_percent"] for s in cpu)
    high = sum(s["busy_percent"] > config["CPUThreshold"] for s in cpu) / len(cpu)
    require(len(cpu) == runcheck.get("cpu_samples") and abs(peak - runcheck.get("max_cpu_percent", 0)) < 1e-6
            and high <= config["MaxHighCPUFraction"], "raw CPU evidence disagrees with headroom/runcheck")
    issues = []
    for name, (start, finish) in intervals.items():
        for task in TASKS[:3]:
            metrics = agent[name]["streams"][task]
            if not math.isclose(metrics["active_seconds"], (finish - start) / SECOND, abs_tol=1e-5):
                issues.append(f"{task} is not continuously active during {name}")
            if metrics["release_bytes"] <= 0:
                issues.append(f"{task} releases no bytes during {name}")
            if metrics["end"]["received"] >= size(tasks[task]["bytes"]):
                issues.append(f"{task} may have exhausted its offered payload during {name}")
        if not ssh[name]["completed"]:
            issues.append(f"no complete SSH commands fall wholly within {name}")
    pre, late = agent["pre"]["streams"]["transition"], agent["late"]["streams"]["transition"]
    if not 0 < late["release_bytes_per_second"] < pre["release_bytes_per_second"]:
        issues.append("transition does not show finite positive slower socket release")
    if not agent["post"]["streams"]["transition"]["peer_blocked_events"]:
        issues.append("no post-transition peer demand proves remaining offered data")
    if policy in {"growth-only", "adaptive"}:
        if pre["end"]["target"] <= W_MIN:
            issues.append("transition target did not grow and remain above W_min immediately before transition")
        if any(transition / SECOND - 10 <= e["offset_s"] < transition / SECOND
               and e["new_target"] < e["old_target"] for e in changes["transition"]):
            issues.append("transition target already backed off during the pre interval")
    if policy == "growth-only" and agent["post"]["connection_blocked_events"] == 0:
        issues.append("growth-only has no time-local post-transition aggregate contention")
    application = {r["task"]: {"bytes": r["bytes"], "active_seconds": r["duration_us"] / 1e6,
                                "whole_run_application_goodput_bps": r["bytes"] * 8e6 / r["duration_us"]}
                   for r in records if r["task"] in TASKS[:3]}
    before = [change for change in changes["transition"] if change["offset_s"] < transition / SECOND]
    pre_peak = max([pre["start"]["target"], pre["end"]["target"]] + [c["new_target"] for c in before])
    report.update(valid=not issues, issues=issues, normal_runcheck_valid=True,
                  stream_ids=mapping, run_origin_ns=origin, nominal_transition_s=transition / SECOND,
                  intervals={name: {"agent": agent[name], "gateway": gateway[name], "ssh": ssh[name]}
                             for name in intervals}, target_changes=changes["transition"],
                  pre_transition_target=pre["end"]["target"], pre_transition_peak_target=pre_peak,
                  reached_max_window_before_transition=pre_peak == size(config["MaxWindow"]),
                  pre_transition_decreases=[c for c in before if c["new_target"] < c["old_target"]],
                  application=application,
                  cpu_samples=len(cpu), max_cpu_percent=peak, high_cpu_fraction=high)
    return report


def bootstrap(baseline, candidate, resamples=10000):
    require(len(baseline) == len(candidate) and baseline, "unpaired bootstrap input")
    differences = [c - b for b, c in zip(baseline, candidate)]
    rng = random.Random(1)
    samples = [statistics.median(rng.choices(differences, k=len(differences))) for _ in range(resamples)]
    return {"pairs": len(differences), "resamples": resamples, "confidence": 0.95, "seed": 1,
            "estimate": statistics.median(differences), "lower": percentile(samples, 0.025),
            "upper": percentile(samples, 0.975)}


def scalar_metrics(report):
    values = {}
    for interval, metrics in report["intervals"].items():
        for task in TASKS[:3]:
            for key in ("commitment_byte_seconds", "buffer_byte_seconds", "release_bytes_per_second",
                        "receiver_observed_credit_wait_seconds"):
                values[f"{interval}:agent:{task}:{key}"] = metrics["agent"]["streams"][task][key]
        values[f"{interval}:agent:connection_blocked_events"] = metrics["agent"]["connection_blocked_events"]
        for key in ("p50_duration_us", "p95_duration_us"):
            if metrics["ssh"][key] is not None:
                values[f"{interval}:ssh:{key}"] = metrics["ssh"][key]
    return values


def summarize(reports):
    groups = {policy: sorted((r for r in reports if r.get("policy") == policy),
                              key=lambda r: r["repetition"]) for policy in POLICIES}
    scalars = {p: [scalar_metrics(r) for r in group] for p, group in groups.items()}
    common = set.intersection(*(set(v) for group in scalars.values() for v in group))
    summaries = {p: {key: {"median": statistics.median([v[key] for v in group]),
                           "q1": percentile([v[key] for v in group], 0.25),
                           "q3": percentile([v[key] for v in group], 0.75)} for key in sorted(common)}
                 for p, group in scalars.items()}
    paired = {}
    for baseline in POLICIES[:-1]:
        paired[baseline + "_to_adaptive"] = {
            key: bootstrap([v[key] for v in scalars[baseline]], [v[key] for v in scalars["adaptive"]])
            for key in sorted(common)}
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
                if manifest.get("status") == "valid" and manifest.get("scenario") == "fast-to-slow":
                    attempts.add(filename.parent.resolve())
                require(len(attempts) <= MAX_RUNS, "too many runs; select one input fingerprint")
    require(attempts and len(attempts) <= MAX_RUNS, "no runs or too many runs")
    return sorted(attempts)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=pathlib.Path, nargs="+")
    parser.add_argument("--repetitions", type=int, default=20)
    parser.add_argument("--post-end", type=float, default=80, help="run-relative observation end, seconds")
    parser.add_argument("--output", type=pathlib.Path, help="write JSON here instead of stdout")
    args = parser.parse_args(argv)
    reports, issues = [], []
    try:
        require(1 <= args.repetitions <= MAX_RUNS // 4, "repetitions must be between 1 and 32")
        for attempt in discover(args.paths):
            try:
                reports.append(validate_attempt(attempt, args.post_end))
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
    parsed = reports and all("intervals" in report for report in reports) and not issues
    summaries, paired = summarize(reports) if parsed else ({}, {})
    valid = bool(reports) and not issues and all(r["valid"] for r in reports)
    output = json.dumps({"valid": valid, "issues": issues, "runs": reports, "summary": summaries,
                      "paired_candidate_minus_baseline": paired,
                      "notes": ["Setup failures are retained; adaptive improvement is never a validity gate.",
                                "Release rate is receiver socket acceptance, not application goodput.",
                                "Credit wait is receiver-observed peer demand until a grant, not exact sender blocking.",
                                "The repetition is the bootstrap unit; pilot n=1 intervals are descriptive only."]},
                     indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    else:
        sys.stdout.write(output)
    return 0 if valid else 1


if __name__ == "__main__":
    sys.exit(main())
