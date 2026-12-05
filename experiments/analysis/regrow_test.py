"""Synthetic trace checks for the false-shrink regrowth analysis (E9)."""

import contextlib
import copy
import io
import json
import math
import pathlib
import tempfile
import unittest

import regrow as probe
from credit_stall_test import write_attempt


ORIGIN = 1_800_000_000_000_000_000
KIB = 1024
PROFILE = {"name": "wan", "rtt_ms": 80, "rtt_jitter_ms": 0, "bandwidth_mbit": 50,
           "loss_percent": 0, "queue_packets": 1000}


def event(at, name, policy="adaptive", stream=7, **fields):
    return {"time_ns": ORIGIN + round(at * probe.SECOND), "event": name,
            "policy": policy, "role": "agent", "stream_id": stream, **fields}


def fixture(policy="adaptive", halvings=1, regrow=True, pause_ms=240):
    scenario = {"name": "false-shrink-80ms", "duration": "40s", "tasks": [
        {"name": "fast", "kind": "slow-download", "start": "0s", "bytes": "512MiB",
         "target": "test:9080", "read_chunk": "16KiB",
         "read_phases": [{"after": "0s", "delay": "0s"}, {"after": "20s", "delay": f"{pause_ms}ms"},
                         {"after": f"{20000 + pause_ms // 2}ms", "delay": "0s"}]}]}
    records = [{"time_ns": ORIGIN, "offset_us": 0, "duration_us": 40_000_000, "task": "fast",
                "policy": policy, "censored": True, "bytes": 100 << 20}]
    events = [event(0.01, "stream_open", policy, limit=64*KIB, new_window=64*KIB),
              event(1, "window_increase", policy, old_window=64*KIB, new_window=1024*KIB)]
    consumed = 0
    resume = math.ceil((20 + (pause_ms + 10) / 1000) * 20 - 1e-9) / 20
    times = [t / 100 for t in range(150, 4000, 5) if not 2000 < t < round(resume * 100)]
    for at in times:
        consumed += 64*KIB
        events += [event(at, "data_received", policy, received=consumed, buffered=0),
                   event(at + 0.001, "data_consumed", policy, consumed=consumed, buffered=0),
                   event(at + 0.002, "window_update", policy, limit=consumed + 1024*KIB, consumed=consumed)]
    target = 1024*KIB
    if policy == "adaptive":
        for i in range(halvings):
            events.append(event(20.18 + 0.17*i, "window_decrease", policy, old_window=target,
                                new_window=target // 2, buffered=0, reason="sustained_buffer"))
            target //= 2
        if regrow:
            while target < 1024*KIB:
                events.append(event(resume + 0.16 * (target.bit_length() - 16 - (4 - halvings)),
                                    "window_increase", policy, old_window=target, new_window=target * 2))
                target *= 2
    events.append(event(40, "stream_close", policy))
    return {
        "manifest.json": {"status": "valid", "scenario": "false-shrink-80ms", "profile": "wan",
                          "policy": policy, "repetition": 1, "attempt": 1, "fingerprint": "a"*64},
        "input-scenario.json": scenario, "input-config.json": copy.deepcopy(probe.FLOW),
        "input-profile.json": copy.deepcopy(PROFILE),
        "records.jsonl": records, "agent.jsonl": events,
        "gateway.jsonl": [dict(e, role="gateway") for e in events],
        "analysis.json": {"streams": [{"role": "agent", "task": "fast", "stream_id": 7}]},
        "runcheck.json": {"valid": True, "cpu_samples": 2, "max_cpu_percent": 10},
        "cpu.jsonl": [{"time_ns": ORIGIN + i * probe.SECOND, "busy_percent": 5*i} for i in (1, 2)]}


class RegrowTests(unittest.TestCase):
    def validate(self, data):
        with tempfile.TemporaryDirectory() as root:
            path = pathlib.Path(root) / "attempt-001"
            write_attempt(path, data)
            return probe.validate_attempt(path)

    def test_measures_one_halving_from_resumption(self):
        report = self.validate(fixture())
        self.assertTrue(report["valid"], report["issues"])
        self.assertEqual(report["halvings"], 1)
        self.assertEqual(report["target_before_pause"], 1024*KIB)
        self.assertEqual(report["trough_target"], 512*KIB)
        self.assertAlmostEqual(report["resume_s"], 20.25)
        self.assertAlmostEqual(report["regrow_s"], 0.16, places=6)
        self.assertAlmostEqual(report["predicted_regrow_s"], 0.16)

    def test_full_variant_regrows_from_w_min(self):
        report = self.validate(fixture(halvings=4, pause_ms=720))
        self.assertTrue(report["valid"], report["issues"])
        self.assertEqual(report["halvings_allowed"], 4)
        self.assertEqual(report["trough_target"], 64*KIB)
        self.assertAlmostEqual(report["resume_s"], 20.75)
        self.assertAlmostEqual(report["regrow_s"], 0.64, places=6)
        self.assertAlmostEqual(report["predicted_regrow_s"], 0.64)

    def test_full_variant_rejects_too_few_halvings(self):
        report = self.validate(fixture(halvings=3, pause_ms=720))
        self.assertFalse(report["valid"])
        self.assertTrue(any("3 halvings instead of 4" in issue for issue in report["issues"]))

    def test_growth_only_has_no_regrowth_cost(self):
        report = self.validate(fixture("growth-only"))
        self.assertTrue(report["valid"], report["issues"])
        self.assertEqual(report["regrow_s"], 0)
        self.assertEqual(report["halvings"], 0)

    def test_retains_second_halving_as_setup_failure(self):
        report = self.validate(fixture(halvings=2))
        self.assertFalse(report["valid"])
        self.assertTrue(any("2 halvings" in issue for issue in report["issues"]))
        self.assertIsNotNone(report["regrow_s"])

    def test_missing_regrowth_is_a_censored_result(self):
        report = self.validate(fixture(regrow=False))
        self.assertTrue(report["valid"], report["issues"])
        self.assertIsNone(report["regrow_s"])
        self.assertAlmostEqual(report["regrow_censored_at_s"], 15 - 0.25)

    def test_rejects_pause_outside_one_halving_range(self):
        data = fixture()
        data["input-scenario.json"]["tasks"][0]["read_phases"][1]["delay"] = "300ms"
        data["input-scenario.json"]["tasks"][0]["read_phases"][2]["after"] = "20100ms"
        with self.assertRaisesRegex(probe.InvalidEvidence, "h halvings"):
            self.validate(data)

    def test_rejects_unshaped_profile(self):
        data = fixture()
        data["input-profile.json"]["bandwidth_mbit"] = 0
        with self.assertRaisesRegex(probe.InvalidEvidence, "shaped"):
            self.validate(data)

    def test_predicted_matches_table_at_20_ms(self):
        self.assertAlmostEqual(probe.predicted_one_halving(20_000_000, 256*KIB, 50) / probe.SECOND, 0.04)

    def test_cli_pairs_policies(self):
        with tempfile.TemporaryDirectory() as root:
            root = pathlib.Path(root)
            for policy in probe.POLICIES:
                write_attempt(root / policy / "rep-001/attempt-001", fixture(policy))
            output = root / "report.json"
            self.assertEqual(probe.main([str(root), "--repetitions", "1", "--output", str(output)]), 0)
            report = json.loads(output.read_text())
            self.assertEqual(report["summary"]["adaptive"]["regrow_s"]["median"], report["runs"][0]["regrow_s"]
                             if report["runs"][0]["policy"] == "adaptive" else report["runs"][1]["regrow_s"])
            self.assertIn("release_bytes_1s_after_resume", report["paired_adaptive_minus_growth_only"])
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(probe.main([str(root), "--repetitions", "2"]), 1)


if __name__ == "__main__":
    unittest.main()
