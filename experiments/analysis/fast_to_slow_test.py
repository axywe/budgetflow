"""Focused checks for interval accounting and fast-to-slow setup failures."""

import contextlib
import copy
import io
import json
import pathlib
import tempfile
import unittest

import fast_to_slow as probe
from credit_stall_test import write_attempt


ORIGIN = 1_800_000_000_000_000_000
KIB = 1024


def event(at, name, stream=7, policy="adaptive", role="agent", **fields):
    return {"time_ns": ORIGIN + round(at * probe.SECOND), "event": name,
            "policy": policy, "role": role, "stream_id": stream, **fields}


def fixture(policy="adaptive"):
    scenario = {"name": "fast-to-slow", "duration": "90s", "tasks": [
        {"name": "transition", "kind": "slow-download", "start": "0s", "bytes": "512MiB",
         "target": "test:9080", "read_chunk": "16KiB",
         "read_phases": [{"after": "0s", "delay": "0s"}, {"after": "20s", "delay": "50ms"}]},
        {"name": "fast-1", "kind": "bulk", "start": "1s", "bytes": "512MiB", "target": "test:9080"},
        {"name": "fast-2", "kind": "bulk", "start": "2s", "bytes": "512MiB", "target": "test:9080"},
        {"name": "ssh", "kind": "ssh", "start": "5s", "count": 3}]}
    records = [{"time_ns": ORIGIN + start * probe.SECOND, "offset_us": start * 1_000_000,
                "duration_us": (90-start)*1_000_000, "task": task, "policy": policy,
                "censored": True, "bytes": 500*KIB}
               for task, start in zip(probe.TASKS[:3], (0, 1, 2))]
    records += [{"time_ns": ORIGIN + start * probe.SECOND, "offset_us": start*1_000_000,
                 "duration_us": 100_000, "task": "ssh", "policy": policy, "bytes": 10}
                for start in (11, 25, 40)]
    events = []
    for sid, start in zip((7, 11, 15, 19), (0, 1, 2, 5)):
        events.append(event(start + 0.01, "stream_open", sid, policy=policy,
                            limit=64*KIB, new_window=64*KIB))
        events.append(event(6, "window_increase", sid, policy=policy,
                            old_window=64*KIB, new_window=256*KIB, buffered=0))
        events.append(event(6.01, "window_update", sid, policy=policy,
                            limit=256*KIB, consumed=0))
        consumed = 0
        for at in (9, 14, 19, 29, 39, 49, 59, 69, 79, 89):
            consumed += (128 if at < 20 else 32)*KIB
            events += [event(at, "data_received", sid, policy=policy,
                             received=consumed, buffered=(128 if at < 20 else 32)*KIB),
                       event(at+0.01, "data_consumed", sid, policy=policy, consumed=consumed, buffered=0),
                       event(at+0.02, "window_update", sid, policy=policy,
                             limit=consumed+256*KIB, consumed=consumed)]
        events.append(event(90, "stream_close", sid, policy=policy))
    events.append(event(26, "stream_blocked", policy=policy, limit=640*KIB, peer_blocked=True))
    events.append(event(27, "connection_blocked", stream=0, policy=policy, limit=2 << 20, budget=1 << 20))
    events.sort(key=lambda e: e["time_ns"])
    return {
        "manifest.json": {"status": "valid", "scenario": "fast-to-slow", "profile": "wan",
                          "policy": policy, "repetition": 1, "attempt": 1, "fingerprint": "a"*64},
        "input-scenario.json": scenario, "input-config.json": copy.deepcopy(probe.FLOW),
        "input-profile.json": copy.deepcopy(probe.WAN),
        "records.jsonl": records, "agent.jsonl": events,
        "gateway.jsonl": [dict(e, role="gateway") for e in events],
        "analysis.json": {"streams": [{"role": "agent", "task": task, "stream_id": sid}
                                      for task, sid in zip(probe.TASKS, (7, 11, 15, 19))]},
        "runcheck.json": {"valid": True, "cpu_samples": 2, "max_cpu_percent": 10},
        "cpu.jsonl": [{"time_ns": ORIGIN + i * probe.SECOND, "busy_percent": 5*i} for i in (1, 2)]}


class FastToSlowTests(unittest.TestCase):
    def validate(self, data):
        with tempfile.TemporaryDirectory() as root:
            path = pathlib.Path(root) / "attempt-001"
            write_attempt(path, data)
            return probe.validate_attempt(path)

    def test_accepts_no_adaptive_advantage_and_staggered_nonfixed_ids(self):
        report = self.validate(fixture())
        self.assertTrue(report["valid"], report["issues"])
        self.assertEqual(report["stream_ids"]["transition"], 7)
        self.assertEqual(report["pre_transition_target"], 256*KIB)
        self.assertFalse(report["reached_max_window_before_transition"])
        self.assertEqual(report["intervals"]["late"]["agent"]["streams"]["transition"]["release_bytes"], 5*32*KIB)
        self.assertEqual(report["intervals"]["pre"]["ssh"]["completed"], 1)
        self.assertEqual(report["intervals"]["post"]["ssh"]["completed"], 2)

    def test_rejects_saved_task_swap_despite_valid_runcheck(self):
        data = fixture()
        streams = data["analysis.json"]["streams"]
        streams[0]["task"], streams[1]["task"] = streams[1]["task"], streams[0]["task"]
        with self.assertRaisesRegex(probe.InvalidEvidence, "assignment disagrees"):
            self.validate(data)

    def test_retains_growth_then_pretransition_backoff_as_setup_failure(self):
        data = fixture()
        data["agent.jsonl"].append(event(18, "window_decrease", old_window=256*KIB,
                                           new_window=64*KIB, buffered=0))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertEqual(report["pre_transition_target"], 64*KIB)
        self.assertTrue(any("already backed off" in issue for issue in report["issues"]))
        self.assertTrue(report["intervals"])

    def test_requires_time_local_growth_only_contention(self):
        data = fixture("growth-only")
        data["agent.jsonl"] = [e for e in data["agent.jsonl"] if e["event"] != "connection_blocked"]
        data["agent.jsonl"].append(event(9, "connection_blocked", stream=0, policy="growth-only"))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("time-local" in issue for issue in report["issues"]))

    def test_rejects_zero_release_stall_instead_of_finite_slow_reader(self):
        data = fixture()
        data["agent.jsonl"] = [e for e in data["agent.jsonl"]
                               if not (e["stream_id"] == 7 and 20*probe.SECOND < e["time_ns"]-ORIGIN < 90*probe.SECOND
                                       and e["event"] in {"data_received", "data_consumed", "window_update"})]
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("finite positive" in issue for issue in report["issues"]))

    def test_integrates_boundaries_and_does_not_treat_close_limit_as_absolute(self):
        data = fixture()
        data["agent.jsonl"] = [e for e in data["agent.jsonl"] if e["stream_id"] != 7]
        data["agent.jsonl"] += [event(.01, "stream_open", limit=100, new_window=100),
                                   event(5, "data_received", received=100, buffered=100),
                                   event(15, "data_consumed", consumed=40, buffered=60),
                                   event(25, "window_update", limit=160, consumed=40),
                                   event(90, "stream_close", limit=60)]
        with tempfile.TemporaryDirectory() as root:
            path = pathlib.Path(root) / "attempt-001"
            write_attempt(path, data)
            metrics, _ = probe.collect_events(path, "adaptive", "agent", dict(zip(probe.TASKS, (7,11,15,19))),
                                             ORIGIN, {"test": (10*probe.SECOND, 20*probe.SECOND)})
        interval = metrics["test"]["streams"]["transition"]
        self.assertEqual(interval["commitment_byte_seconds"], 100*5 + 60*5)
        self.assertEqual(interval["buffer_byte_seconds"], 100*5 + 60*5)
        self.assertEqual(interval["release_bytes"], 40)
        self.assertEqual(interval["active_seconds"], 10)

    def test_counts_only_ssh_operations_wholly_inside_interval(self):
        records = [{"task": "ssh", "time_ns": ORIGIN + 19*probe.SECOND, "duration_us": 2_000_000},
                   {"task": "ssh", "time_ns": ORIGIN + 20*probe.SECOND, "duration_us": 100_000},
                   {"task": "ssh", "time_ns": ORIGIN + 79*probe.SECOND, "duration_us": 2_000_000}]
        result = probe.ssh_metrics(records, {"post": (20*probe.SECOND, 80*probe.SECOND)}, ORIGIN)
        self.assertEqual(result["post"]["completed"], 1)
        self.assertEqual(result["post"]["p95_duration_us"], 100_000)

    def test_bootstrap_preserves_pairs_and_negative_effects(self):
        result = probe.bootstrap([100, 200, 300], [90, 190, 290], resamples=100)
        self.assertEqual(result["estimate"], -10)
        self.assertEqual(result["lower"], -10)
        self.assertEqual(result["upper"], -10)

    def test_cli_retains_setup_failures_and_outputs_all_policies(self):
        with tempfile.TemporaryDirectory() as root:
            root = pathlib.Path(root)
            for policy in probe.POLICIES:
                write_attempt(root / policy / "rep-001/attempt-001", fixture(policy))
            output = root / "report.json"
            self.assertEqual(probe.main([str(root), "--repetitions", "1", "--output", str(output)]), 0)
            report = json.loads(output.read_text())
            self.assertTrue(report["valid"], report)
            effect = report["paired_candidate_minus_baseline"]["growth-only_to_adaptive"]
            self.assertEqual(effect["post:agent:transition:commitment_byte_seconds"]["estimate"], 0)
            path = root / "adaptive/rep-001/attempt-001/agent.jsonl"
            with path.open("a") as dest:
                dest.write(json.dumps(event(91, "flow_control_violation")) + "\n")
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                self.assertEqual(probe.main([str(root), "--repetitions", "1"]), 1)
            self.assertEqual(len(json.loads(stdout.getvalue())["runs"]), 4)


if __name__ == "__main__":
    unittest.main()
