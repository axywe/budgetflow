"""Synthetic trace checks for the zero-release mechanism validator."""

import contextlib
import copy
import io
import json
import pathlib
import tempfile
import unittest

import credit_stall as probe


ORIGIN = 1_800_000_000_000_000_000
KIB = 1024


def event(at, name, stream=7, **fields):
    return {"time_ns": ORIGIN + round(at * probe.SECOND), "event": name,
            "policy": "adaptive", "role": "agent", "stream_id": stream, **fields}


def fixture():
    scenario = {
        "name": "stalled-receiver", "duration": "60s", "tasks": [
            {"name": "stalled", "kind": "slow-download", "start": "0s", "bytes": "512MiB",
             "read_chunk": "16KiB", "read_phases": [{"after": "0s", "delay": "0s"},
                                                       {"after": "10s", "delay": "1000s"}]},
            {"name": "fast", "kind": "bulk", "start": "1s", "bytes": "512MiB"},
        ],
    }
    config = {"MinWindow": "64KiB", "MaxWindow": "1MiB", "MemoryBudgetBytes": 2 << 20,
              "CPUThreshold": 80, "MaxHighCPUFraction": 0.1, "FrameSize": "16KiB",
              "SocketBuffer": 65536, "IdleTimeout": probe.SECOND,
              "MinSlowDelay": probe.SECOND // 10, "SlowRTTFactor": 2, "GrowthGate": 2}
    records = [
        {"time_ns": ORIGIN, "offset_us": 0, "duration_us": 60_000_000,
         "task": "stalled", "kind": "slow-download", "policy": "adaptive",
         "censored": True, "bytes": 392 * KIB},
        {"time_ns": ORIGIN + probe.SECOND, "offset_us": 1_000_000, "duration_us": 59_000_000,
         "task": "fast", "kind": "bulk", "policy": "adaptive", "censored": True, "bytes": 144 * KIB},
    ]
    events = [
        event(0.01, "stream_open", limit=64*KIB, new_window=64*KIB),
        event(0.10, "data_received", received=64*KIB, buffered=64*KIB),
        event(0.20, "data_consumed", consumed=48*KIB, buffered=16*KIB),
        event(0.21, "window_increase", old_window=64*KIB, new_window=128*KIB, buffered=16*KIB),
        event(0.22, "window_update", limit=176*KIB, consumed=48*KIB, new_window=128*KIB),
        event(0.30, "data_received", received=176*KIB, buffered=128*KIB),
        event(0.40, "data_consumed", consumed=176*KIB, buffered=0),
        event(0.41, "window_increase", old_window=128*KIB, new_window=256*KIB, buffered=0),
        event(0.42, "window_update", limit=432*KIB, consumed=176*KIB, new_window=256*KIB),
        event(1.01, "stream_open", stream=11, limit=64*KIB, new_window=64*KIB),
        event(2.0, "data_received", stream=11, received=64*KIB, buffered=64*KIB),
        event(2.1, "data_consumed", stream=11, consumed=48*KIB, buffered=16*KIB),
        event(2.2, "window_update", stream=11, limit=112*KIB, consumed=48*KIB),
        event(9.0, "data_received", received=432*KIB, buffered=256*KIB),
        event(9.1, "data_consumed", consumed=432*KIB, buffered=0),
        event(9.2, "window_update", limit=688*KIB, consumed=432*KIB),
        event(10.1, "data_received", received=688*KIB, buffered=256*KIB),
        event(10.5, "window_decrease", old_window=256*KIB, new_window=128*KIB,
              buffered=256*KIB, reason="sustained_buffer"),
        event(11.0, "window_decrease", old_window=128*KIB, new_window=64*KIB,
              buffered=256*KIB, reason="local_write_block"),
        event(12.0, "stream_blocked", limit=688*KIB, buffered=256*KIB, peer_blocked=True),
        event(21.0, "data_received", stream=11, received=112*KIB, buffered=64*KIB),
        event(21.1, "data_consumed", stream=11, consumed=96*KIB, buffered=16*KIB),
        event(21.2, "window_update", stream=11, limit=160*KIB, consumed=96*KIB),
        event(31.0, "data_received", stream=11, received=160*KIB, buffered=64*KIB),
        event(31.1, "data_consumed", stream=11, consumed=144*KIB, buffered=16*KIB),
        event(60.0, "stream_close", limit=0, received=688*KIB, consumed=432*KIB, buffered=256*KIB),
        event(60.01, "stream_close", limit=65426, target="test-target"),
    ]
    return {
        "manifest.json": {"status": "valid", "scenario": "stalled-receiver", "profile": "wan",
                          "policy": "adaptive", "repetition": 1, "attempt": 1, "fingerprint": "a" * 64},
        "input-scenario.json": scenario, "input-config.json": config,
        "input-profile.json": {"name": "wan", "rtt_ms": 80, "rtt_jitter_ms": 0,
                               "bandwidth_mbit": 50, "loss_percent": 0, "queue_packets": 1000},
        "analysis.json": {"streams": [{"role": "agent", "stream_id": 7, "task": "stalled"},
                                       {"role": "agent", "stream_id": 11, "task": "fast"}]},
        "runcheck.json": {"valid": True, "cpu_samples": 2, "max_cpu_percent": 10},
        "records.jsonl": records, "agent.jsonl": events,
        "gateway.jsonl": [{"time_ns": ORIGIN, "event": "connection_open", "role": "gateway", "policy": "adaptive"}],
        "cpu.jsonl": [{"time_ns": ORIGIN + probe.SECOND, "busy_percent": 5},
                      {"time_ns": ORIGIN + 2*probe.SECOND, "busy_percent": 10}],
    }


def write_attempt(path, data):
    path.mkdir(parents=True)
    for name, value in data.items():
        if name.endswith(".jsonl"):
            value = sorted(value, key=lambda item: item["time_ns"])
            text = "".join(json.dumps(item) + "\n" for item in value)
        else:
            text = json.dumps(value)
        (path / name).write_text(text, encoding="utf-8")


class CreditStallTests(unittest.TestCase):
    def validate(self, data):
        with tempfile.TemporaryDirectory() as root:
            path = pathlib.Path(root) / "attempt-001"
            write_attempt(path, data)
            return probe.validate_attempt(path)

    def test_valid_stall_resolves_task_without_fixed_id(self):
        report = self.validate(fixture())
        self.assertTrue(report["valid"], report["issues"])
        self.assertEqual(report["stream_id"], 7)
        self.assertEqual(report["start"]["commitment"], 256*KIB)
        self.assertEqual(report["release_bytes"], 0)
        self.assertEqual(report["commitment_reduction_bytes"], 0)
        self.assertEqual(report["fast_release_bytes"], 96*KIB)
        self.assertEqual(report["last_release_before_interval_s"], 9.1)

    def test_rejects_idle_source_with_no_buffer(self):
        data = fixture()
        for item in data["agent.jsonl"]:
            if item["stream_id"] == 7 and 10*probe.SECOND <= item["time_ns"] - ORIGIN < 40*probe.SECOND:
                item["buffered"] = 0
                if item["event"] == "data_received":
                    item["received"] = 432*KIB
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("buffered" in issue for issue in report["issues"]))

    def test_rejects_wrong_saved_task_assignment(self):
        data = fixture()
        data["analysis.json"]["streams"][0]["task"] = "fast"
        data["analysis.json"]["streams"][1]["task"] = "stalled"
        with self.assertRaisesRegex(probe.InvalidEvidence, "assignment disagrees"):
            self.validate(data)

    def test_growth_only_must_retain_the_grown_target(self):
        data = fixture()
        data["manifest.json"]["policy"] = "growth-only"
        for name in ("agent.jsonl", "gateway.jsonl", "records.jsonl"):
            for item in data[name]:
                item["policy"] = "growth-only"
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("retain its grown target" in issue for issue in report["issues"]))

    def test_rejects_any_release_inside_fixed_interval(self):
        data = fixture()
        data["agent.jsonl"].append(event(25, "data_consumed", consumed=432*KIB+1, buffered=256*KIB-1))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertEqual(report["consumed_changes"], 1)
        self.assertEqual(report["release_bytes"], 1)

    def test_rejects_new_authorization_inside_fixed_interval(self):
        data = fixture()
        data["agent.jsonl"].append(event(25, "window_update", limit=704*KIB, consumed=432*KIB))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertEqual(report["limit_changes"], 1)
        self.assertTrue(any("L_i changes" in issue for issue in report["issues"]))

    def test_rejects_target_excursion_even_with_equal_boundary_targets(self):
        data = fixture()
        data["agent.jsonl"].append(event(25, "window_increase", old_window=64*KIB, new_window=128*KIB,
                                          buffered=256*KIB))
        data["agent.jsonl"].append(event(26, "window_decrease", old_window=128*KIB, new_window=64*KIB,
                                          buffered=256*KIB))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertEqual(report["start"]["target"], report["end"]["target"])
        self.assertTrue(any("target is not W_min" in issue for issue in report["issues"]))

    def test_reconstructs_consumption_before_consumed_log(self):
        data = fixture()
        data["agent.jsonl"].append(event(25, "window_reset", old_window=64*KIB, new_window=64*KIB,
                                          buffered=256*KIB-10, reason="idle"))
        data["agent.jsonl"].append(event(25.01, "data_consumed", consumed=432*KIB+10, buffered=256*KIB-10))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertEqual(report["consumed_changes"], 1)
        self.assertEqual(report["release_bytes"], 10)

    def test_close_limit_is_residual_and_deadline_close_is_allowed(self):
        report = self.validate(fixture())
        self.assertTrue(report["valid"])
        self.assertEqual(report["end"]["limit"], 688*KIB)
        self.assertEqual(report["close"]["commitment"], 256*KIB)
        self.assertEqual(report["close"]["offset_s"], 60)

    def test_rejects_early_close(self):
        data = fixture()
        for item in data["agent.jsonl"]:
            if item["event"] == "stream_close":
                item["time_ns"] = ORIGIN + 30*probe.SECOND
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("closed during" in issue for issue in report["issues"]))
        self.assertTrue(any("deadline" in issue for issue in report["issues"]))

    def test_rejects_no_continuing_fast_competitor(self):
        data = fixture()
        data["agent.jsonl"] = [item for item in data["agent.jsonl"]
                               if not (item["stream_id"] == 11 and item["time_ns"] - ORIGIN > 20*probe.SECOND)]
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("fast competitor" in issue for issue in report["issues"]))

    def test_rejects_blocked_evidence_at_an_old_limit(self):
        data = fixture()
        next(item for item in data["agent.jsonl"] if item["event"] == "stream_blocked")["limit"] = 432*KIB
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("final frozen" in issue for issue in report["issues"]))

    def test_increase_buffer_is_not_a_current_consumption_snapshot(self):
        state = {"open": True, "W": 64*KIB, "L": 128*KIB, "R": 96*KIB, "C": 32*KIB}
        probe.advance(state, event(2, "window_increase", old_window=64*KIB, new_window=128*KIB, buffered=0))
        self.assertEqual(state["C"], 32*KIB)

    def test_origin_retains_nanosecond_precision(self):
        records = [{"time_ns": ORIGIN + 999, "offset_us": 0},
                   {"time_ns": ORIGIN + 1_001_000, "offset_us": 1001}]
        self.assertEqual(probe.run_origin(records), ORIGIN + 499)

    def test_origin_allows_bounded_wall_and_monotonic_sampling_skew(self):
        for residuals, expected in (([-40, 999], 479),
                                    ([-23_000, 0, 100, 200, 999], 100),
                                    ([0, 1_000_000], 500_000)):
            with self.subTest(residuals=residuals):
                records = [{"time_ns": ORIGIN + i*probe.SECOND + residual,
                            "offset_us": i*1_000_000}
                           for i, residual in enumerate(residuals, 1)]
                self.assertEqual(probe.run_origin(records), ORIGIN + expected)

    def test_origin_rejects_timing_inconsistency_above_quality_bound(self):
        records = [{"time_ns": ORIGIN, "offset_us": 0},
                   {"time_ns": ORIGIN + probe.SECOND + 1_000_001, "offset_us": 1_000_000}]
        with self.assertRaisesRegex(probe.InvalidEvidence, "run origin"):
            probe.run_origin(records)

    def test_rejects_changed_frozen_network_or_controller_inputs(self):
        for filename, key, value in (("input-config.json", "SocketBuffer", 131072),
                                     ("input-profile.json", "rtt_ms", 40)):
            with self.subTest(filename=filename, key=key):
                data = fixture()
                data[filename][key] = value
                with self.assertRaises(probe.InvalidEvidence):
                    self.validate(data)

    def test_cli_requires_paired_repetitions_and_one_fingerprint(self):
        with tempfile.TemporaryDirectory() as root:
            root = pathlib.Path(root)
            adaptive = fixture()
            growth = copy.deepcopy(adaptive)
            growth["manifest.json"]["policy"] = "growth-only"
            for name in ("agent.jsonl", "gateway.jsonl", "records.jsonl"):
                for item in growth[name]:
                    item["policy"] = "growth-only"
            growth["agent.jsonl"] = [item for item in growth["agent.jsonl"] if item["event"] != "window_decrease"]
            write_attempt(root / "adaptive/rep-001/attempt-001", adaptive)
            write_attempt(root / "growth-only/rep-001/attempt-001", growth)
            with contextlib.redirect_stdout(io.StringIO()) as output:
                code = probe.main([str(root), "--repetitions", "1"])
            self.assertEqual(code, 0, output.getvalue())
            self.assertTrue(json.loads(output.getvalue())["valid"])
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(probe.main([str(root), "--repetitions", "3"]), 1)
            growth["manifest.json"]["fingerprint"] = "b" * 64
            path = root / "growth-only/rep-001/attempt-001/manifest.json"
            path.write_text(json.dumps(growth["manifest.json"]), encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(probe.main([str(root), "--repetitions", "1"]), 1)
            self.assertIn("fingerprint", " ".join(json.loads(output.getvalue())["issues"]))


if __name__ == "__main__":
    unittest.main()
