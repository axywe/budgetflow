#!/usr/bin/env python3
"""Validate the fixed 20–40 s zero-release interval of the credit-stall probe.

Read valid immutable attempt directories, or discover valid attempts below a
batch root. Print JSON to stdout without changing any attempt. A valid normal
runcheck is necessary, but does not itself establish the stall mechanism.
"""

import argparse
import json
import math
import pathlib
import re
import sys


SECOND = 1_000_000_000
STALL_START = 10 * SECOND
OBS_START = 20 * SECOND
OBS_END = 40 * SECOND
DEADLINE = 60 * SECOND
PAYLOAD = 512 << 20
W_MIN = 64 << 10
MAX_LINE = 1 << 20
MAX_JSON = 128 << 20
MAX_EXAMPLES = 64
MAX_ATTEMPTS = 128
MAX_ORIGIN_SPREAD_NS = 1_000_000
TARGET_EVENTS = {"window_increase", "window_decrease", "window_reset"}


class InvalidEvidence(ValueError):
    """An input cannot establish the specified mechanism."""


def require(condition, message):
    if not condition:
        raise InvalidEvidence(message)


def read_json(path):
    require(path.stat().st_size <= MAX_JSON, f"{path.name} exceeds the JSON size limit")
    with path.open(encoding="utf-8") as source:
        value = json.load(source)
    require(isinstance(value, dict), f"{path.name} must contain a JSON object")
    return value


def jsonl(path):
    with path.open(encoding="utf-8") as source:
        number = 0
        while True:
            line = source.readline(MAX_LINE + 1)
            if not line:
                return
            number += 1
            require(len(line) <= MAX_LINE, f"{path.name}:{number} exceeds the line size limit")
            if line.strip():
                value = json.loads(line)
                require(isinstance(value, dict), f"{path.name}:{number} must be an object")
                yield value


def small_jsonl(path, maximum):
    values = []
    for value in jsonl(path):
        require(len(values) < maximum, f"{path.name} has too many records")
        values.append(value)
    return values


def size(value):
    if isinstance(value, int):
        return value
    match = re.fullmatch(r"(\d+)(KiB|MiB|GiB)?", str(value))
    require(match is not None, "invalid byte size in saved input")
    return int(match[1]) * {None: 1, "KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30}[match[2]]


def duration(value):
    match = re.fullmatch(r"(\d+)(ns|us|ms|s)", str(value))
    require(match is not None, "unsupported duration in saved stall input")
    return int(match[1]) * {"ns": 1, "us": 1000, "ms": 1_000_000, "s": SECOND}[match[2]]


def run_origin(records):
    require(records, "no workload records")
    origins = sorted(record["time_ns"] - record["offset_us"] * 1000 for record in records)
    middle = len(origins) // 2
    origin = origins[middle] if len(origins) % 2 else (origins[middle - 1] + origins[middle]) // 2
    # Wall and monotonic reads are not atomic; 1 ms is an analysis quality bound.
    require(origins[-1] - origins[0] <= MAX_ORIGIN_SPREAD_NS,
            "workload records disagree on run origin by more than 1 ms")
    return origin


def check_input(scenario, config, profile):
    require(duration(scenario["duration"]) == DEADLINE, "probe duration must be 60 s")
    tasks = {task["name"]: task for task in scenario["tasks"]}
    require(set(tasks) == {"stalled", "fast"}, "probe must contain only stalled and fast tasks")
    stalled, fast = tasks["stalled"], tasks["fast"]
    require(stalled["kind"] == "slow-download" and fast["kind"] == "bulk", "unexpected task kinds")
    require(duration(stalled["start"]) == 0 and duration(fast["start"]) == SECOND,
            "probe must stagger stalled at 0 s and fast at 1 s")
    require(all(size(task["bytes"]) == PAYLOAD and not task.get("path") for task in tasks.values()),
            "probe must offer 512 MiB through the standard download endpoint per task")
    require(size(stalled["read_chunk"]) == 16 << 10, "stalled reader chunk must be 16 KiB")
    phases = [(duration(phase["after"]), duration(phase["delay"])) for phase in stalled["read_phases"]]
    require(phases == [(0, 0), (STALL_START, 1000 * SECOND)], "unexpected read phases")
    require(size(config["MinWindow"]) == W_MIN and size(config["MaxWindow"]) == 1 << 20
            and config["MemoryBudgetBytes"] == 2 << 20, "probe requires the frozen window and budget values")
    require(size(config["FrameSize"]) == 16 << 10 and config["SocketBuffer"] == 65536,
            "probe requires the frozen frame and socket buffer values")
    frozen = {"IdleTimeout": SECOND, "MinSlowDelay": SECOND // 10, "SlowRTTFactor": 2,
              "GrowthGate": 2, "CPUThreshold": 80, "MaxHighCPUFraction": 0.1}
    require(all(config.get(key) == value for key, value in frozen.items()),
            "probe controller or CPU parameters differ from the frozen values")
    wan = {"name": "wan", "rtt_ms": 80, "rtt_jitter_ms": 0, "bandwidth_mbit": 50,
           "loss_percent": 0, "queue_packets": 1000}
    require(all(profile.get(key) == value for key, value in wan.items()), "probe requires the frozen WAN profile")


def checked_events(path, policy, role):
    last = 0
    count = 0
    for event in jsonl(path):
        timestamp = event["time_ns"]
        require(timestamp >= last, f"{path.name} events are out of order")
        require(event.get("role") == role and event.get("policy") == policy,
                f"{path.name} contains a different endpoint or policy")
        require(event.get("event") != "flow_control_violation", "raw log contains a flow-control violation")
        last, count = timestamp, count + 1
        yield event
    require(count > 0, f"{path.name} is empty")


def resolve_stream(attempt, analysis, policy, origin):
    assignments = [stream for stream in analysis["streams"] if stream.get("role") == "agent"]
    by_task = {stream.get("task"): stream["stream_id"] for stream in assignments}
    require(len(assignments) == 2 and set(by_task) == {"stalled", "fast"},
            "analysis.json has no unique agent assignment for both tasks")
    opens = []
    for event in checked_events(attempt / "agent.jsonl", policy, "agent"):
        if event.get("event") == "stream_open":
            require(len(opens) < 2, "probe has more than two agent stream opens")
            opens.append(event)
    require(len(opens) == 2 and len({event["stream_id"] for event in opens}) == 2,
            "probe must have exactly two distinct agent stream opens")
    early = [event for event in opens if origin <= event["time_ns"] < origin + SECOND]
    require(len(early) == 1, "stalled stream is not uniquely identifiable before the fast task starts")
    candidate = early[0]["stream_id"]
    later = next(event for event in opens if event["stream_id"] != candidate)
    require(origin + SECOND <= later["time_ns"] < origin + STALL_START,
            "fast stream did not open during the pre-stall phase")
    require(by_task["stalled"] == candidate and by_task["fast"] == later["stream_id"],
            "analysis.json task assignment disagrees with the staggered raw stream opens")
    return candidate, later["stream_id"]


def state_values(state):
    return {"open": state["open"], "target": state["W"], "limit": state["L"],
            "consumed": state["C"], "received": state["R"],
            "buffered": state["R"] - state["C"], "commitment": state["L"] - state["C"]}


def advance(state, event):
    name = event["event"]
    old_c, old_l, old_r = state["C"], state["L"], state["R"]
    if name == "stream_open":
        require(not state["open"] and state["L"] == 0, "stalled stream opened more than once")
        state.update(open=True, L=event["limit"], W=event["new_window"])
    elif name == "window_update":
        state["L"], state["C"] = event["limit"], event.get("consumed", 0)
    elif name == "data_consumed":
        state["C"] = event.get("consumed", 0)
    elif name == "data_received":
        state["R"] = event["received"]
        # A decision may precede the data_consumed record from the same release.
        state["C"] = max(state["C"], state["R"] - event.get("buffered", 0))
    elif name in TARGET_EVENTS:
        state["W"] = event["new_window"]
        if name != "window_increase":
            state["C"] = max(state["C"], state["R"] - event.get("buffered", 0))
    elif name == "stream_close":
        # Both close records carry residual authorization, never a new L_i.
        state["open"] = False
    require(state["L"] >= old_l and state["C"] >= old_c and state["R"] >= old_r,
            "stream offsets decreased in raw evidence")
    require(0 <= state["C"] <= state["R"] <= state["L"], "raw stream state violates C <= R <= L")


def replay(attempt, policy, stream_id, fast_id, origin):
    state = {"open": False, "W": 0, "L": 0, "C": 0, "R": 0}
    fast = state.copy()
    start = end = None
    fast_start = fast_end = 0
    minimum_b = minimum_e = None
    all_open = all_floor = all_grown = True
    changes = []
    change_count = 0
    pre_peak = 0
    last_consumed = None
    last_consumed_before_observation = None
    first_close = None
    blocked = 0
    blocked_limit = None
    decreasing_after_stall = 0
    plateau_c_changes = plateau_l_changes = 0
    for event in checked_events(attempt / "agent.jsonl", policy, "agent"):
        at = event["time_ns"] - origin
        if event.get("stream_id") == fast_id:
            advance(fast, event)
            if at <= OBS_START:
                fast_start = fast["C"]
            if at <= OBS_END:
                fast_end = fast["C"]
            continue
        if event.get("stream_id") != stream_id:
            continue
        before = state.copy()
        if at >= OBS_START and minimum_b is None:
            previous = state_values(before)
            minimum_b, minimum_e = previous["buffered"], previous["commitment"]
            all_open = previous["open"]
            all_floor = previous["target"] == W_MIN
            all_grown = previous["target"] == pre_peak
        advance(state, event)
        values = state_values(state)
        if at < STALL_START:
            pre_peak = max(pre_peak, state["W"])
        if state["C"] > before["C"]:
            last_consumed = at
            if at < OBS_START:
                last_consumed_before_observation = at
        if at <= OBS_START:
            start = values
        if at <= OBS_END:
            end = values
        if OBS_START <= at <= OBS_END:
            minimum_b = min(minimum_b, values["buffered"])
            minimum_e = min(minimum_e, values["commitment"])
            all_open = all_open and values["open"]
            all_floor = all_floor and values["target"] == W_MIN
            all_grown = all_grown and values["target"] == pre_peak
            plateau_c_changes += state["C"] != before["C"]
            plateau_l_changes += state["L"] != before["L"]
        if event["event"] == "stream_blocked" and STALL_START <= at < OBS_END:
            require(event.get("peer_blocked") is True, "STREAM_BLOCKED lacks peer demand evidence")
            blocked += 1
            blocked_limit = max(blocked_limit or 0, event["limit"])
        if event["event"] == "window_decrease" and STALL_START <= at < OBS_START:
            decreasing_after_stall += 1
        if event["event"] in TARGET_EVENTS:
            change_count += 1
            if len(changes) < MAX_EXAMPLES:
                changes.append({"offset_s": at / SECOND, "event": event["event"],
                                "reason": event.get("reason", ""), "old_target": event["old_window"],
                                "new_target": state["W"], **values})
        if event["event"] == "stream_close" and first_close is None:
            first_close = {"offset_s": at / SECOND, **state_values(before)}
    require(start is not None and end is not None, "raw stream evidence does not cover the observation interval")
    minimum_b = min(start["buffered"], end["buffered"], minimum_b if minimum_b is not None else start["buffered"])
    minimum_e = min(start["commitment"], end["commitment"], minimum_e if minimum_e is not None else start["commitment"])
    all_open = all_open and start["open"] and end["open"]
    all_floor = all_floor and start["target"] == W_MIN and end["target"] == W_MIN
    all_grown = all_grown and start["target"] == pre_peak and end["target"] == pre_peak
    failures = []

    def check(condition, message):
        if not condition:
            failures.append(message)

    check(pre_peak > W_MIN, "stalled stream never grew above W_min before 10 s")
    check(all_open, "stalled stream closed during 20–40 s")
    check(minimum_b > 0, "stalled stream has no buffered data throughout 20–40 s")
    check(minimum_e > W_MIN, "commitment is not above W_min throughout 20–40 s")
    check(plateau_c_changes == 0 and end["consumed"] == start["consumed"], "C_i changes during 20–40 s")
    check(plateau_l_changes == 0 and end["limit"] == start["limit"], "L_i changes during 20–40 s")
    check(blocked > 0, "no post-transition STREAM_BLOCKED proves continuing peer demand before 40 s")
    check(blocked_limit == end["limit"], "no post-transition peer demand at the final frozen stream limit")
    check(end["received"] == end["limit"], "stalled stream has not received all authorized data by 40 s")
    check(end["received"] < PAYLOAD, "offered payload may have been exhausted by 40 s")
    check(fast_end > fast_start, "fast competitor releases no data during 20–40 s")
    check(first_close is not None and 59.75 <= first_close["offset_s"] <= 62,
          "stalled stream did not remain open until the run deadline")
    if policy == "adaptive":
        check(decreasing_after_stall > 0, "no adaptive backoff occurred after 10 s and before 20 s")
        check(all_floor, "adaptive target is not W_min throughout 20–40 s")
    else:
        check(all_grown, "growth-only does not retain its grown target throughout 20–40 s")
    return {
        "valid": not failures, "issues": failures, "stream_id": stream_id,
        "interval_s": [20, 40], "start": start, "end": end,
        "min_buffered": minimum_b, "min_commitment": minimum_e,
        "pre_stall_peak_target": pre_peak, "consumed_changes": plateau_c_changes,
        "limit_changes": plateau_l_changes, "release_bytes": end["consumed"] - start["consumed"],
        "additional_authorization_bytes": end["limit"] - start["limit"],
        "commitment_reduction_bytes": start["commitment"] - end["commitment"],
        "release_rate_bytes_per_second": (end["consumed"] - start["consumed"]) / 20,
        "predicted_reclamation_bytes": 0, "excess_above_floor": start["commitment"] - W_MIN,
        "peer_blocked_after_transition": blocked,
        "peer_blocked_limit": blocked_limit,
        "all_authorized_data_received": end["received"] == end["limit"],
        "fast_stream_id": fast_id, "fast_release_bytes": fast_end - fast_start,
        "last_release_before_interval_s": (last_consumed_before_observation / SECOND
                                           if last_consumed_before_observation is not None else None),
        "last_release_s": last_consumed / SECOND if last_consumed is not None else None,
        "close": first_close, "target_change_count": change_count,
        "target_changes": changes, "target_changes_truncated": change_count > len(changes),
    }


def validate_attempt(attempt):
    manifest = read_json(attempt / "manifest.json")
    report = {key: manifest[key] for key in ("scenario", "profile", "policy", "repetition", "attempt", "fingerprint")}
    require(manifest["status"] == "valid" and not manifest.get("error"), "manifest is not valid")
    policy = manifest["policy"]
    require(policy in {"adaptive", "growth-only"}, "probe supports only adaptive and growth-only")
    runcheck = read_json(attempt / "runcheck.json")
    require(runcheck.get("valid") is True and not runcheck.get("issues"), "normal runcheck is not valid")
    scenario = read_json(attempt / "input-scenario.json")
    require(scenario["name"] == manifest["scenario"], "manifest and saved scenario disagree")
    config = read_json(attempt / "input-config.json")
    profile = read_json(attempt / "input-profile.json")
    require(profile["name"] == manifest["profile"], "manifest and saved network profile disagree")
    check_input(scenario, config, profile)
    records = small_jsonl(attempt / "records.jsonl", 2)
    require(len(records) == 2 and {record["task"] for record in records} == {"stalled", "fast"},
            "probe must record exactly one operation per task")
    require(all(record.get("policy") == policy and not record.get("error") for record in records),
            "workload record policy or health disagrees with the valid manifest")
    origin = run_origin(records)
    stalled = next(record for record in records if record["task"] == "stalled")
    require(stalled.get("censored") is True and 0 < stalled.get("bytes", 0) < PAYLOAD,
            "stalled download must be censored with positive bytes and outstanding payload")
    require(abs(stalled["time_ns"] + stalled["duration_us"] * 1000 - origin - DEADLINE) <= SECOND,
            "stalled download record did not end at the scenario deadline")
    analysis = read_json(attempt / "analysis.json")
    stream_id, fast_id = resolve_stream(attempt, analysis, policy, origin)
    for _ in checked_events(attempt / "gateway.jsonl", policy, "gateway"):
        pass
    cpu = small_jsonl(attempt / "cpu.jsonl", 1000)
    require(cpu and all(math.isfinite(sample["busy_percent"]) and 0 <= sample["busy_percent"] <= 100 for sample in cpu),
            "no valid raw whole-host CPU samples")
    require(runcheck.get("cpu_samples") == len(cpu), "runcheck CPU sample count disagrees with raw evidence")
    peak = max(sample["busy_percent"] for sample in cpu)
    require(abs(peak - runcheck.get("max_cpu_percent", 0)) < 1e-6, "runcheck CPU peak disagrees with raw evidence")
    high_fraction = sum(sample["busy_percent"] > config["CPUThreshold"] for sample in cpu) / len(cpu)
    require(high_fraction <= config["MaxHighCPUFraction"], "raw CPU samples fail the frozen headroom gate")
    report.update(replay(attempt, policy, stream_id, fast_id, origin))
    report.update(run_origin_ns=origin, cpu_samples=len(cpu), max_cpu_percent=peak,
                  high_cpu_fraction=high_fraction, stalled_application_bytes=stalled["bytes"],
                  remaining_offered_bytes_lower_bound=PAYLOAD - report["end"]["received"],
                  normal_runcheck_valid=True)
    return report


def discover(paths):
    attempts = set()
    for path in paths:
        require(path.is_dir(), "input must be an attempt directory or batch root")
        if (path / "manifest.json").is_file():
            attempts.add(path.resolve())
        else:
            for manifest_path in path.rglob("manifest.json"):
                manifest = read_json(manifest_path)
                if manifest.get("status") == "valid" and manifest.get("policy") in {"adaptive", "growth-only"}:
                    attempts.add(manifest_path.parent.resolve())
                require(len(attempts) <= MAX_ATTEMPTS, "too many attempts; select the probe batch root")
    require(attempts, "no valid probe attempts found")
    require(len(attempts) <= MAX_ATTEMPTS, "too many attempts; select the probe batch root")
    return sorted(attempts)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", type=pathlib.Path, nargs="+", help="immutable attempt directories or probe batch root")
    parser.add_argument("--repetitions", type=int, default=3, help="expected paired repetitions, 1 for a pilot (default: 3)")
    args = parser.parse_args(argv)
    reports = []
    try:
        require(1 <= args.repetitions <= MAX_ATTEMPTS // 2, "repetitions must be between 1 and 64")
        attempts = discover(args.paths)
    except (OSError, ValueError, KeyError, TypeError) as error:
        print(json.dumps({"valid": False, "issues": [str(error)], "runs": []}, indent=2))
        return 1
    for attempt in attempts:
        try:
            reports.append(validate_attempt(attempt))
        except (OSError, ValueError, KeyError, TypeError) as error:
            reports.append({"valid": False, "issues": [str(error)], "attempt_directory": attempt.name})
    issues = []
    fingerprints = {report.get("fingerprint") for report in reports}
    if len(fingerprints) != 1 or None in fingerprints:
        issues.append("runs must share one input fingerprint")
    if len({(report.get("scenario"), report.get("profile")) for report in reports}) != 1:
        issues.append("runs must share one scenario and network profile")
    expected = set(range(1, args.repetitions + 1))
    for policy in ("growth-only", "adaptive"):
        repetitions = [report.get("repetition") for report in reports if report.get("policy") == policy]
        if len(repetitions) != args.repetitions or set(repetitions) != expected:
            issues.append(f"{policy} must have exactly one valid attempt for each repetition 1..{args.repetitions}")
    valid = not issues and all(report["valid"] for report in reports)
    print(json.dumps({"valid": valid, "issues": issues, "runs": reports}, indent=2, allow_nan=False))
    return 0 if valid else 1


if __name__ == "__main__":
    sys.exit(main())
