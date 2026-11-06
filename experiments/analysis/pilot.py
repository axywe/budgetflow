#!/usr/bin/env python3
"""Validate the three-regime pilot using observed socket release, not pacing labels."""

import argparse
import json
import math
import pathlib
import shlex
import statistics
import sys

from credit_stall import (SECOND, W_MIN, duration, read_json,
                          require, run_origin, size, small_jsonl)
from fast_to_slow import (FLOW, TASKS, WAN, collect_events, percentile,
                          resolve_streams)


POLICIES = ("growth-only", "adaptive")
REGIMES = {"zero": "1000s", "partial": "1s", "full": "50ms"}
INTERVALS = {"pre": (10 * SECOND, 20 * SECOND),
             "post": (20 * SECOND, 50 * SECOND),
             "observation": (30 * SECOND, 50 * SECOND)}
K_REF = (1 << 20) - W_MIN
MAX_ATTEMPTS = 128


def socket_buffers(attempt, minimum):
    result = {}
    for role in ("agent", "gateway"):
        path = attempt / f"{role}.stderr.log"
        require(path.stat().st_size <= 4 << 20, f"{role} stderr exceeds its size limit")
        records = []
        with path.open(encoding="utf-8") as source:
            while True:
                line = source.readline((1 << 20) + 1)
                if not line:
                    break
                require(len(line) <= 1 << 20, f"{role} stderr line exceeds its size limit")
                fields = dict(part.split("=", 1) for part in shlex.split(line) if "=" in part)
                if fields.get("msg") != "socket buffers configured":
                    continue
                require(fields.get("role") == role and len(records) < 64, "invalid socket-buffer role or count")
                record = {key: int(fields[key]) for key in ("requested", "effective_sndbuf", "effective_rcvbuf")}
                require(record["requested"] == 65536 and record["effective_sndbuf"] > 0
                        and record["effective_rcvbuf"] > 0, "invalid requested/effective socket buffers")
                records.append(record)
        require(len(records) >= minimum, f"{role} has too few configured local sockets")
        result[role] = records
    return result


def checked_analysis(attempt, runcheck):
    require(runcheck.get("valid") is True and not runcheck.get("issues")
            and runcheck.get("runtime_status_checked") is True, "normal runcheck lacks successful runtime checks")
    analysis = read_json(attempt / "analysis.json")
    require(analysis.get("runtime_status_checked") is True and not analysis.get("status_issues"),
            "offline analysis lacks successful runtime checks")
    return analysis


def check_input(scenario, config, profile):
    regime = scenario["name"].removeprefix("pilot-rho-")
    require(regime in REGIMES and scenario["name"] == "pilot-rho-" + regime,
            "requires one of the three frozen pilot scenarios")
    require(duration(scenario["duration"]) == 60 * SECOND and scenario["seed"] == 110,
            "pilot duration or workload seed changed")
    tasks = {task["name"]: task for task in scenario["tasks"]}
    require(len(scenario["tasks"]) == 4 and set(tasks) == set(TASKS), "unexpected pilot tasks")
    require(all(config.get(key) == value for key, value in FLOW.items()), "flow or CPU parameters changed")
    require(all(profile.get(key) == value for key, value in WAN.items()), "requires the frozen WAN profile")
    for task, kind, start in zip(TASKS, ("slow-download", "bulk", "bulk", "ssh"), (0, 1, 2, 5)):
        require(tasks[task]["kind"] == kind and duration(tasks[task]["start"]) == start * SECOND,
                "pilot kinds or staggered starts changed")
    downloads = [tasks[task] for task in TASKS[:3]]
    require(all(size(task["bytes"]) == 512 << 20 and not task.get("path") for task in downloads),
            "downloads must offer 512 MiB through the standard endpoint")
    require(len({task["target"] for task in downloads}) == 1, "download targets differ")
    transition = tasks["transition"]
    phases = [(duration(p["after"]), duration(p["delay"])) for p in transition["read_phases"]]
    require(size(transition["read_chunk"]) == 16 << 10
            and phases == [(0, 0), (20 * SECOND, duration(REGIMES[regime]))], "read phases changed")
    require(tasks["ssh"]["count"] == 30 and duration(tasks["ssh"]["min_pause"]) == SECOND // 2
            and duration(tasks["ssh"]["max_pause"]) == 3 * SECOND // 2, "SSH schedule changed")
    return regime, tasks


def validate_attempt(attempt):
    manifest = read_json(attempt / "manifest.json")
    report = {key: manifest[key] for key in ("scenario", "profile", "policy", "repetition", "attempt", "fingerprint")}
    require(manifest["status"] == "valid" and not manifest.get("error"), "manifest is not valid")
    policy = manifest["policy"]
    require(policy in POLICIES, "pilot requires growth-only or adaptive")
    runcheck = read_json(attempt / "runcheck.json")
    analysis = checked_analysis(attempt, runcheck)
    buffers = socket_buffers(attempt, 4)
    scenario, config, profile = [read_json(attempt / name) for name in
                                 ("input-scenario.json", "input-config.json", "input-profile.json")]
    require(manifest["scenario"] == scenario["name"] and manifest["profile"] == profile["name"],
            "manifest disagrees with its inputs")
    regime, tasks = check_input(scenario, config, profile)
    records = small_jsonl(attempt / "records.jsonl", 33)
    require(len(records) == 33 and all(r.get("policy") == policy and not r.get("error") for r in records),
            "missing or failed workload operations")
    require({r["task"] for r in records} == set(TASKS), "unexpected recorded tasks")
    for task in TASKS[:3]:
        selected = [r for r in records if r["task"] == task]
        require(len(selected) == 1 and selected[0].get("censored")
                and 0 < selected[0].get("bytes", 0) < size(tasks[task]["bytes"]),
                f"{task} must remain an unfinished offered transfer")
    ssh_records = [r for r in records if r["task"] == "ssh"]
    require(len(ssh_records) == 30 and all(not r.get("censored") for r in ssh_records),
            "all thirty SSH commands must complete")
    origin = run_origin(records)
    mapping = resolve_streams(attempt, analysis, policy, origin)
    agent, changes = collect_events(attempt, policy, "agent", mapping, origin, INTERVALS)
    collect_events(attempt, policy, "gateway", mapping, origin, INTERVALS)
    cpu = small_jsonl(attempt / "cpu.jsonl", 1000)
    require(cpu and all(math.isfinite(s["busy_percent"]) and 0 <= s["busy_percent"] <= 100 for s in cpu),
            "invalid CPU samples")
    peak = max(s["busy_percent"] for s in cpu)
    high = sum(s["busy_percent"] > config["CPUThreshold"] for s in cpu) / len(cpu)
    require(len(cpu) == runcheck.get("cpu_samples")
            and abs(peak - runcheck.get("max_cpu_percent", 0)) < 1e-6
            and high <= config["MaxHighCPUFraction"], "CPU evidence disagrees with runcheck or headroom gate")
    issues = []

    def check(condition, message):
        if not condition:
            issues.append(message)

    pre = agent["pre"]["streams"]["transition"]
    observed = agent["observation"]["streams"]["transition"]
    check(pre["end"]["target"] == 1 << 20, "transition target did not reach W_max before 20 s")
    check(not any(c["new_target"] < c["old_target"] and c["offset_s"] < 20
                  for c in changes["transition"]), "transition target decreased before the scripted slowdown")
    for name, (start, end) in INTERVALS.items():
        for task in TASKS[:3]:
            metrics = agent[name]["streams"][task]
            check(math.isclose(metrics["active_seconds"], (end - start) / SECOND, abs_tol=1e-5),
                  f"{task} was not continuously active during {name}")
            if task != "transition" or name == "pre":
                check(metrics["release_bytes"] > 0, f"{task} released no bytes during {name}")
    check(agent["post"]["streams"]["transition"]["peer_blocked_events"] > 0,
          "no post-transition peer demand establishes an active source")
    if policy == "growth-only":
        check(agent["observation"]["connection_blocked_events"] > 0,
              "growth-only has no aggregate blocking during 30-50 s")
    released = observed["end"]["consumed"] - observed["start"]["consumed"]
    rho = released / K_REF
    check(released == observed["release_bytes"], "release reconstruction disagrees at interval boundaries")
    matches = {"zero": released == 0, "partial": 0 < rho < 1, "full": rho >= 1}
    check(matches[regime], f"observed release does not establish the requested {regime} rho regime")
    if regime == "zero":
        check(observed["start"]["buffered"] > 0, "zero-release stream has no queued payload")
        check(observed["end"]["received"] == observed["end"]["limit"],
              "zero-release source has not delivered all authorized payload")
    else:
        check(0 < observed["release_bytes_per_second"] < pre["release_bytes_per_second"],
              "transition does not show finite positive slower release")
    intervals = {}
    for name, (start, end) in INTERVALS.items():
        selected = [r["duration_us"] for r in ssh_records
                    if start <= r["time_ns"] - origin
                    and r["time_ns"] - origin + r["duration_us"] * 1000 <= end]
        check(bool(selected), f"no SSH commands fall wholly inside {name}")
        intervals[name] = {"agent": agent[name], "ssh": {"completed": len(selected),
                          **{key: percentile(selected, q) if selected else None for key, q in
                             (("p50_duration_us", .5), ("p95_duration_us", .95),
                              ("p99_duration_us", .99), ("max_duration_us", 1))}}}
    report.update(valid=not issues, issues=issues, regime=regime, attempt_directory=str(attempt),
                  stream_ids=mapping, run_origin_ns=origin, intervals=intervals,
                  target_changes=changes["transition"], pre_transition_target=pre["end"]["target"],
                  observed_release_bytes=released, observed_release_bytes_per_second=released / 20,
                  rho=rho, k_ref_bytes=K_REF, cpu_samples=len(cpu), max_cpu_percent=peak,
                  high_cpu_fraction=high, normal_runcheck_valid=True,
                  runtime_status_checked=True, socket_buffers=buffers,
                  application={r["task"]: {"bytes": r["bytes"], "duration_us": r["duration_us"]}
                               for r in records if r["task"] in TASKS[:3]})
    return report


def scalar_metrics(report):
    values = {"rho": report["rho"], "max_cpu_percent": report["max_cpu_percent"]}
    for name, interval in report["intervals"].items():
        streams = interval["agent"]["streams"]
        for key in ("commitment_byte_seconds", "buffer_byte_seconds", "release_bytes_per_second"):
            values[name + ":transition:" + key] = streams["transition"][key]
        values[name + ":fast_release_mbps"] = sum(streams[task]["release_bytes_per_second"]
                                                   for task in TASKS[1:3]) * 8 / 1e6
        for key in ("p50_duration_us", "p95_duration_us", "p99_duration_us", "max_duration_us"):
            if interval["ssh"][key] is not None:
                values[name + ":ssh:" + key] = interval["ssh"][key]
    values["whole_run:fast_application_mbps"] = sum(report["application"][task]["bytes"]
                                                    for task in TASKS[1:3]) * 8 / 60e6
    return values


def summarize(reports, regimes, repetitions):
    summaries, issues = {}, []
    for regime in regimes:
        groups = {p: sorted((r for r in reports if r.get("regime") == regime and r.get("policy") == p),
                            key=lambda r: r["repetition"]) for p in POLICIES}
        for policy, runs in groups.items():
            require(len(runs) == repetitions and {r["repetition"] for r in runs} == set(range(1, repetitions + 1)),
                    f"{regime}/{policy} requires exactly repetitions 1..{repetitions}")
        require(len({r["fingerprint"] for runs in groups.values() for r in runs}) == 1,
                f"{regime} policies must share one fingerprint")
        if not all("intervals" in r for runs in groups.values() for r in runs):
            continue
        ratios = []
        for baseline, candidate in zip(groups["growth-only"], groups["adaptive"]):
            denominator = baseline["intervals"]["pre"]["agent"]["streams"]["transition"]["commitment_byte_seconds"]
            numerator = candidate["intervals"]["pre"]["agent"]["streams"]["transition"]["commitment_byte_seconds"]
            ratio = numerator / denominator if denominator > 0 else 0
            ratios.append(ratio)
            if not .9 <= ratio <= 1.1:
                issues.append(f"{regime}/rep-{baseline['repetition']:03d} pre-transition commitment ratio outside [0.9,1.1]")
        scalars = {p: [scalar_metrics(r) for r in runs] for p, runs in groups.items()}
        common = set.intersection(*(set(s) for runs in scalars.values() for s in runs))
        summaries[regime] = {"pre_transition_paired_commitment_ratios": ratios,
                            "policies": {p: {key: statistics.median([s[key] for s in runs]) for key in sorted(common)}
                                         for p, runs in scalars.items()},
                            "paired_adaptive_minus_growth_only": {
                                key: {"median": statistics.median(values), "min": min(values), "max": max(values)}
                                for key in sorted(common)
                                for values in [[c[key] - b[key] for b, c in zip(scalars["growth-only"], scalars["adaptive"])]]}}
    return summaries, issues


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=pathlib.Path)
    parser.add_argument("--regime", choices=tuple(REGIMES))
    parser.add_argument("--repetitions", type=int, default=3, choices=(1, 3))
    parser.add_argument("--output", type=pathlib.Path)
    args = parser.parse_args(argv)
    reports, excluded, issues, calibration = [], [], [], []
    regimes = [args.regime] if args.regime else list(REGIMES)
    try:
        require(args.root.is_dir(), "input root must be a directory")
        manifests = sorted(args.root.rglob("manifest.json"))
        require(0 < len(manifests) <= MAX_ATTEMPTS, "no attempts or too many attempts")
        for path in manifests:
            manifest = read_json(path)
            if manifest.get("status") != "valid":
                excluded.append({"attempt_directory": str(path.parent), **manifest})
                continue
            if manifest.get("scenario") == "calibration":
                runcheck = read_json(path.with_name("runcheck.json"))
                checked_analysis(path.parent, runcheck)
                calibration.append({"attempt_directory": str(path.parent), **manifest,
                                    "runtime_status_checked": True, "socket_buffers": socket_buffers(path.parent, 1)})
                continue
            if manifest.get("scenario") not in {"pilot-rho-" + r for r in regimes}:
                continue
            try:
                reports.append(validate_attempt(path.parent))
            except (OSError, ValueError, KeyError, TypeError) as error:
                reports.append({**manifest, "regime": manifest["scenario"].removeprefix("pilot-rho-"),
                                "attempt_directory": str(path.parent), "valid": False, "issues": [str(error)]})
        require(len(calibration) == 6 and all({r["repetition"] for r in calibration if r["policy"] == p} == {1, 2, 3}
                                             for p in ("static-small", "static-large")),
                "requires the preceding three-pair calibration")
        summary, paired_issues = summarize(reports, regimes, args.repetitions)
        issues.extend(paired_issues)
    except (OSError, ValueError, KeyError, TypeError) as error:
        issues.append(str(error))
        summary = {}
    valid = bool(reports) and not issues and all(r["valid"] for r in reports)
    output = json.dumps({"valid": valid, "issues": issues, "repetitions": args.repetitions,
                         "parameters": {"profile": WAN, "flow": FLOW, "transition_s": 20,
                                        "intervals_s": {n: [a / SECOND, b / SECOND] for n, (a, b) in INTERVALS.items()},
                                        "k_ref_bytes": K_REF, "workload_seed": 110,
                                        "pre_transition_commitment_ratio_gate": [.9, 1.1]},
                         "calibration": calibration, "runs": reports, "excluded_attempts": excluded, "summary": summary,
                         "notes": ["rho = observed socket-release bytes during 30-50 s / K_ref; pacing is not release.",
                                   "K_ref = W_max-W_min is fixed across policies; rho>=1 is opportunity, not proof of full recovery.",
                                   "Adaptive improvement is never a validity gate; n=3 is a mechanism pilot, not a population estimate.",
                                   "Release is socket acceptance; whole-run fast application bytes use a common 60 s denominator.",
                                   "Exact S_i-C_i is not measured; E_i is exposure, not an exclusive reservation of M."]},
                        indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    else:
        sys.stdout.write(output)
    return 0 if valid else 1


if __name__ == "__main__":
    sys.exit(main())
