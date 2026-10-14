#!/usr/bin/env python3
"""Verify Scenario 2 task attribution from raw receiver and application bytes."""

import argparse
import collections
import json
from pathlib import Path
import sys


POLICIES = {"static-small", "static-large", "growth-only", "adaptive"}
MAX_RESIDUAL = 1 << 20
NOMINAL_SLOW_RATE = 16384 / 0.05
MAX_JSON_BYTES = 16 << 20
MAX_LINE_BYTES = 16 << 10
MAX_RUNS = 160
WAN = {
    "name": "wan", "rtt_ms": 80, "rtt_jitter_ms": 0,
    "bandwidth_mbit": 50, "loss_percent": 0, "queue_packets": 1000,
}
FLOW_CONFIG = {
    "Budget": "2MiB", "MemoryBudgetBytes": 2097152,
    "MinWindow": "64KiB", "MaxWindow": "1MiB", "FrameSize": "16KiB",
    "SocketBuffer": 65536, "IdleTimeout": 1000000000,
    "MinSlowDelay": 100000000, "SlowRTTFactor": 2, "GrowthGate": 2,
}


def load(path):
    with path.open("rb") as source:
        contents = source.read(MAX_JSON_BYTES + 1)
    if len(contents) > MAX_JSON_BYTES:
        fail(f"JSON input exceeds {MAX_JSON_BYTES} bytes")
    return json.loads(contents)


def json_lines(path):
    with path.open("rb") as source:
        while True:
            line = source.readline(MAX_LINE_BYTES + 1)
            if not line:
                return
            if len(line) > MAX_LINE_BYTES:
                fail(f"JSONL line exceeds {MAX_LINE_BYTES} bytes")
            if line.strip():
                yield json.loads(line)


def fail(message):
    raise ValueError(message)


def scenario_check(path):
    scenario = load(path / "input-scenario.json")
    tasks = scenario.get("tasks", [])
    if scenario.get("name") != "fast-slow" or scenario.get("duration") != "60s":
        fail("requires the original 60-second Scenario 2")
    if len(tasks) != 2 or {task.get("name") for task in tasks} != {"fast", "slow"}:
        fail("requires exactly the original fast and slow tasks")
    by_name = {task["name"]: task for task in tasks}
    for name, kind in (("fast", "bulk"), ("slow", "slow-download")):
        task = by_name[name]
        if (task.get("kind"), task.get("start"), task.get("bytes")) != (
            kind, "0s", "384MiB"
        ):
            fail("unsupported task kind, start or size")
    slow = by_name["slow"]
    if slow.get("read_chunk") != "16KiB" or slow.get("read_phases") != [
        {"after": "0s", "delay": "50ms"}
    ]:
        fail("requires the original 16 KiB / 50 ms slow reader")
    if by_name["fast"].get("target") != slow.get("target"):
        fail("requires the original common download destination")
    profile = load(path / "input-profile.json")
    if any(profile.get(key) != value for key, value in WAN.items()):
        fail("this audit supports the recorded WAN profile only")
    config = load(path / "input-config.json")
    if any(config.get(key) != value for key, value in FLOW_CONFIG.items()):
        fail("requires the recorded budget, windows and controller parameters")


def audit_run(path, campaign, root):
    scenario_check(path)
    if load(path / "manifest.json").get("status") != "valid":
        fail("manifest does not mark the attempt valid")
    if not load(path / "runcheck.json").get("valid"):
        fail("runcheck does not mark the attempt valid")
    records = []
    for record in json_lines(path / "records.jsonl"):
        if len(records) == 2:
            fail("requires exactly two application records")
        records.append(record)
    if len(records) != 2 or {r.get("task") for r in records} != {"fast", "slow"}:
        fail("requires exactly one named record for each task")
    if any(not r.get("censored") or r.get("error") for r in records):
        fail("requires two successful, scenario-censored operations")
    application = {r["task"]: r["bytes"] for r in records}
    origin = min(r["time_ns"] - r["offset_us"] * 1000 for r in records)
    streams = {}
    previous = 0
    for event in json_lines(path / "agent.jsonl"):
        if event.get("role") != "agent" or event["time_ns"] < previous:
            fail("agent event order or role is invalid")
        previous = event["time_ns"]
        sid = event.get("stream_id")
        if sid is None:
            continue
        if sid not in streams and len(streams) == 2:
            fail("requires exactly two agent streams")
        state = streams.setdefault(sid, {
            "c": 0, "r": 0, "c20": 0, "c40": 0, "open_ns": 0,
            "window": 0, "window_decreases": 0,
            "local_write_block_seconds": 0, "block_ns": None,
            "last_ns": 0, "lim": 0, "e": 0, "e_integral": 0,
        })
        if state["open_ns"]:
            state["e_integral"] += (
                state["e"] * (event["time_ns"] - state["last_ns"]) / 1e9
            )
        state["last_ns"] = event["time_ns"]
        kind = event["event"]
        if kind == "stream_open":
            if state["open_ns"]:
                fail("duplicate agent stream open")
            state["open_ns"] = event["time_ns"]
            state["window"] = event.get("new_window", 0)
            state["lim"] = event.get("limit", 0)
        elif kind == "data_consumed":
            if event.get("consumed", 0) < state["c"]:
                fail("raw consumed counter decreased")
            state["c"] = event.get("consumed", 0)
            for second in (20, 40):
                if event["time_ns"] <= origin + second * 1_000_000_000:
                    state[f"c{second}"] = state["c"]
        elif kind == "data_received":
            if event.get("received", 0) < state["r"]:
                fail("raw received counter decreased")
            state["r"] = event.get("received", 0)
        elif kind == "window_update":
            if event.get("consumed", 0) < state["c"] or event.get("limit", 0) < state["lim"]:
                fail("raw window-update counter decreased")
            state["c"] = event.get("consumed", 0)
            state["lim"] = event.get("limit", 0)
        elif kind in ("window_increase", "window_decrease", "window_reset"):
            state["window"] = event["new_window"]
            state["window_decreases"] += kind == "window_decrease"
        elif kind == "local_write_block_start":
            state["block_ns"] = event["time_ns"]
        elif kind == "local_write_block_end" and state["block_ns"] is not None:
            state["local_write_block_seconds"] += (
                event["time_ns"] - state["block_ns"]
            ) / 1e9
            state["block_ns"] = None
        state["e"] = max(0, state["lim"] - state["c"])
    if len(streams) != 2 or any(not s["open_ns"] for s in streams.values()):
        fail("requires exactly two open agent streams")
    if any(not 0 < s["c"] <= s["r"] for s in streams.values()):
        fail("raw received/consumed counters are invalid")
    ids = sorted(streams)
    candidates = []
    for slow, fast in (ids, ids[::-1]):
        residuals = {task: streams[sid]["c"] - application[task]
                     for task, sid in (("slow", slow), ("fast", fast))}
        candidates.append((sum(abs(r) for r in residuals.values()), slow, fast,
                           residuals))
    candidates.sort()
    score, slow, fast, residuals = candidates[0]
    if score == candidates[1][0] or any(abs(r) > MAX_RESIDUAL for r in residuals.values()):
        fail("ambiguous or unbounded byte assignment")
    if all(abs(r) <= MAX_RESIDUAL for r in candidates[1][3].values()):
        fail("both assignments satisfy the byte-residual acceptance gate")
    for state in streams.values():
        state["consumed_20_40_delta"] = state["c40"] - state["c20"]
        state["consumed_20_40_rate_bytes_per_second"] = state["consumed_20_40_delta"] / 20
        state.pop("block_ns")
    slow_rate = streams[slow]["consumed_20_40_rate_bytes_per_second"]
    fast_rate = streams[fast]["consumed_20_40_rate_bytes_per_second"]
    if not 0 < slow_rate <= NOMINAL_SLOW_RATE + 16384 / 20 < fast_rate:
        fail("midrun consumption does not independently separate the paced reader")
    old = load(path / "analysis.json")
    if len(old["streams"]) != 4:
        fail("requires exactly four saved endpoint directions")
    old_streams = {s["stream_id"]: s for s in old["streams"] if s["role"] == "agent"}
    if set(old_streams) != set(streams):
        fail("saved and raw stream inventories disagree")
    metrics = {}
    for task, sid in (("slow", slow), ("fast", fast)):
        metrics[task] = dict(old_streams[sid])
        metrics[task]["previous_stored_task"] = metrics[task].get("task")
        metrics[task]["task"] = task
    return {
        "campaign": campaign, "policy": path.parts[-3], "rep": path.parts[-2],
        "attempt": path.name,
        "run_dir": str(path.relative_to(root)), "fingerprint": path.parts[-4][7:],
        "slow_id": slow, "fast_id": fast,
        "swapped": old_streams[slow].get("task") != "slow",
        "best_discrepancy": score, "other_discrepancy": candidates[1][0],
        "match_residuals": residuals, "app_bytes": application,
        "streams": {str(sid): state for sid, state in streams.items()},
        "metrics": metrics,
        "mappings": [{"role": "agent", "stream_id": sid, "task": task}
                     for task, sid in (("slow", slow), ("fast", fast))],
    }


def output_check(destinations, sources):
    for destination in destinations:
        if destination is None:
            continue
        if any(destination.resolve().is_relative_to(source.resolve()) for source in sources):
            fail("audit outputs must be outside the immutable input trees")


def mapping_path(directory, run):
    return directory / run["campaign"] / run["policy"] / run["rep"] / run["attempt"] / "task-streams.json"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--main", type=Path, required=True, help="original inputs directory")
    parser.add_argument("--rss", type=Path, required=True, help="RSS inputs directory")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--maps", type=Path, help="optional per-run task-streams JSON tree")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    output_check((args.output, args.maps), (args.main, args.rss))
    rows = []
    for campaign, directory in (("main", args.main), ("rss", args.rss)):
        directory = directory.resolve()
        if not directory.name.startswith("inputs-"):
            fail("campaign paths must identify one input fingerprint")
        for path in sorted(directory.glob("*/rep-*/attempt-*")):
            if path.parts[-3] not in POLICIES:
                fail(f"unsupported policy in {path}")
            if not load(path / "runcheck.json").get("valid"):
                continue
            if load(path / "manifest.json").get("status") != "valid":
                fail("runcheck is valid but manifest is not")
            if len(rows) == MAX_RUNS:
                fail(f"audit supports at most {MAX_RUNS} runs")
            try:
                rows.append(audit_run(path, campaign, root))
            except (ValueError, KeyError) as error:
                fail(f"{path.relative_to(root)}: {error}")
    summary = {}
    for campaign in ("main", "rss"):
        runs = [r for r in rows if r["campaign"] == campaign]
        if not runs:
            fail(f"no valid runs in {campaign}")
        keys = [(r["policy"], r["rep"]) for r in runs]
        if len(keys) != len(set(keys)):
            fail("multiple valid attempts for one policy/repetition")
        summary[campaign] = {
            "runs": len(runs), "swapped": sum(r["swapped"] for r in runs),
            "fingerprints": sorted({r["fingerprint"] for r in runs}),
            "swapped_by_policy": dict(collections.Counter(
                r["policy"] for r in runs if r["swapped"])),
        }
    report = {
        "schema_version": 1, "scenario": "fast-slow",
        "method": "Unique two-stream bijection minimizing sum(abs(raw C_i - named application body bytes)), cross-checked against raw 20–40 s consumption pacing. Saved task labels are used only to count changed assignments.",
        "acceptance_gates": {
            "max_per_stream_byte_residual": MAX_RESIDUAL,
            "nominal_slow_rate_bytes_per_second": NOMINAL_SLOW_RATE,
            "phase_slow_rate_ceiling": NOMINAL_SLOW_RATE + 16384 / 20,
        },
        "assumptions": [
            "The 1 MiB byte-residual gate is a conservative audit acceptance threshold, not a bound on socket buffering derived from the protocol.",
            "HTTP uses Content-Length and no compression; records count body bytes, whereas C includes headers and locally accepted bytes not yet read by the application.",
            "Pacing verification applies to this recorded two-stream Scenario 2 and is not a general task identity heuristic.",
        ],
        "summary": summary, "runs": rows,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    if args.maps:
        for run in rows:
            destination = mapping_path(args.maps, run)
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(json.dumps(run["mappings"], indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError) as error:
        sys.exit(f"stream identity audit: {error}")
