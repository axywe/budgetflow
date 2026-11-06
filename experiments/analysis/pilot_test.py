"""Synthetic checks for measured rho classification and independent setup gates."""

import contextlib
import copy
import io
import json
import pathlib
import tempfile
import unittest

import pilot as probe
from credit_stall_test import write_attempt as write_json_attempt
from fast_to_slow_test import ORIGIN, event


KIB = 1024
MIB = 1 << 20
SCENARIOS = pathlib.Path(__file__).parents[1] / "scenarios"


def write_attempt(path, data, minimum=4):
    write_json_attempt(path, data)
    for role in ("agent", "gateway"):
        (path / f"{role}.stderr.log").write_text(
            (f'time=2026-11-05T00:00:00Z level=INFO msg="socket buffers configured" role={role} '
             'requested=65536 effective_sndbuf=131072 effective_rcvbuf=131072\n') * minimum)


def fixture(regime="partial", policy="adaptive", repetition=1):
    number = {"zero": 10, "partial": 11, "full": 12}[regime]
    scenario = json.loads((SCENARIOS / f"{number}-pilot-rho-{regime}.json").read_text())
    records = [{"time_ns": ORIGIN + start * probe.SECOND, "offset_us": start * 1_000_000,
                "duration_us": (60 - start) * 1_000_000, "task": task, "policy": policy,
                "censored": True, "bytes": 10 * MIB}
               for task, start in zip(probe.TASKS[:3], (0, 1, 2))]
    records += [{"time_ns": ORIGIN + round(start * probe.SECOND), "offset_us": round(start * 1e6),
                 "duration_us": 100_000, "task": "ssh", "policy": policy, "bytes": 10}
                for start in (11 + .9 * index for index in range(30))]
    events = []
    for sid, start in zip((7, 11, 15, 19), (0, 1, 2, 5)):
        events += [event(start + .01, "stream_open", sid, policy=policy,
                         limit=64 * KIB, new_window=64 * KIB),
                   event(6, "window_increase", sid, policy=policy,
                         old_window=64 * KIB, new_window=MIB, buffered=0),
                   event(6.01, "window_update", sid, policy=policy, limit=MIB, consumed=0)]
        consumed = 0
        for at in (8, 12, 16, 19):
            consumed += 512 * KIB
            events += [event(at, "data_received", sid, policy=policy,
                             received=consumed, buffered=512 * KIB),
                       event(at + .01, "data_consumed", sid, policy=policy, consumed=consumed, buffered=0),
                       event(at + .02, "window_update", sid, policy=policy,
                             limit=consumed + MIB, consumed=consumed)]
        if sid == 7:
            events += [event(20.01, "data_received", sid, policy=policy, received=consumed + MIB, buffered=MIB),
                       event(20.02, "stream_blocked", sid, policy=policy, limit=consumed + MIB, peer_blocked=True)]
            increment = {"zero": 0, "partial": 64 * KIB, "full": 512 * KIB}[regime]
        else:
            increment = 512 * KIB
        received = consumed + (MIB if sid == 7 else 0)
        for at in (24, 29, 34, 39, 44, 49, 54):
            if not increment:
                continue
            consumed += increment
            if sid != 7 or regime == "full":
                received = max(received, consumed)
                events.append(event(at, "data_received", sid, policy=policy,
                                    received=received, buffered=received - consumed + increment))
            events.append(event(at + .01, "data_consumed", sid, policy=policy,
                                consumed=consumed, buffered=received - consumed))
            if sid != 7 or regime == "full":
                events.append(event(at + .02, "window_update", sid, policy=policy,
                                    limit=consumed + MIB, consumed=consumed))
        events.append(event(60, "stream_close", sid, policy=policy))
    events.append(event(35, "connection_blocked", stream=0, policy=policy, limit=20 * MIB))
    events.sort(key=lambda item: item["time_ns"])
    return {
        "manifest.json": {"status": "valid", "scenario": scenario["name"], "profile": "wan", "policy": policy,
                          "repetition": repetition, "attempt": 1, "fingerprint": "a" * 64},
        "input-scenario.json": scenario, "input-config.json": copy.deepcopy(probe.FLOW),
        "input-profile.json": copy.deepcopy(probe.WAN), "records.jsonl": records,
        "agent.jsonl": events, "gateway.jsonl": [dict(e, role="gateway") for e in events],
        "analysis.json": {"runtime_status_checked": True,
                          "streams": [{"role": "agent", "task": task, "stream_id": sid}
                                      for task, sid in zip(probe.TASKS, (7, 11, 15, 19))]},
        "runcheck.json": {"valid": True, "runtime_status_checked": True,
                          "cpu_samples": 2, "max_cpu_percent": 10},
        "cpu.jsonl": [{"time_ns": ORIGIN + i * probe.SECOND, "busy_percent": 5 * i} for i in (1, 2)]}


def calibration(root):
    for policy in ("static-small", "static-large"):
        for repetition in (1, 2, 3):
            data = {"manifest.json": {"status": "valid", "scenario": "calibration", "profile": "wan",
                                      "policy": policy, "repetition": repetition, "fingerprint": "b" * 64},
                    "runcheck.json": {"valid": True, "runtime_status_checked": True},
                    "analysis.json": {"runtime_status_checked": True}}
            write_attempt(root / "calibration" / policy / f"rep-{repetition:03d}" / "attempt-001", data, minimum=1)


class PilotTests(unittest.TestCase):
    def validate(self, data):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "attempt-001"
            write_attempt(path, data)
            return probe.validate_attempt(path)

    def test_all_regimes_use_observed_release_without_an_adaptive_advantage(self):
        for regime in probe.REGIMES:
            for policy in probe.POLICIES:
                with self.subTest(regime=regime, policy=policy):
                    report = self.validate(fixture(regime, policy))
                    self.assertTrue(report["valid"], report["issues"])
                    self.assertEqual(report["pre_transition_target"], MIB)
                    self.assertEqual(report["socket_buffers"]["agent"][0]["effective_rcvbuf"], 131072)

    def test_zero_observation_allows_kernel_settling_before_30s(self):
        data = fixture("zero")
        data["agent.jsonl"].append(event(28, "data_consumed", consumed=2 * MIB + 64 * KIB, buffered=960 * KIB))
        report = self.validate(data)
        self.assertTrue(report["valid"], report["issues"])
        self.assertEqual(report["rho"], 0)
        self.assertEqual(report["intervals"]["post"]["agent"]["streams"]["transition"]["release_bytes"], 64 * KIB)

    def test_zero_pacing_label_cannot_hide_measured_release(self):
        data = fixture("zero")
        data["agent.jsonl"].append(event(35, "data_consumed", consumed=2 * MIB + 64 * KIB, buffered=960 * KIB))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertGreater(report["rho"], 0)

    def test_still_checks_prior_growth_and_observation_contention(self):
        data = fixture("partial", "growth-only")
        data["agent.jsonl"] = [e for e in data["agent.jsonl"] if e["event"] != "connection_blocked"]
        data["agent.jsonl"].append(event(25, "connection_blocked", stream=0, policy="growth-only"))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("30-50" in issue for issue in report["issues"]))
        data = fixture()
        data["agent.jsonl"].append(event(18, "window_decrease", old_window=MIB, new_window=probe.W_MIN, buffered=0))
        report = self.validate(data)
        self.assertFalse(report["valid"])
        self.assertTrue(any("before the scripted" in issue for issue in report["issues"]))

    def test_requires_checked_runtime_evidence_and_effective_buffers(self):
        for which in ("runcheck.json", "analysis.json"):
            data = fixture()
            data[which]["runtime_status_checked"] = False
            with self.assertRaisesRegex(ValueError, "runtime checks"):
                self.validate(data)
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "attempt-001"
            write_attempt(path, fixture())
            (path / "gateway.stderr.log").write_text('msg="socket buffers configured" role=gateway requested=65536 effective_sndbuf=0 effective_rcvbuf=131072\n')
            with self.assertRaisesRegex(ValueError, "socket buffers"):
                probe.validate_attempt(path)

    def test_cli_accepts_three_pairs_and_preserves_setup_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            calibration(root)
            for regime in probe.REGIMES:
                for policy in probe.POLICIES:
                    for repetition in (1, 2, 3):
                        write_attempt(root / regime / policy / f"rep-{repetition:03d}" / "attempt-001",
                                      fixture(regime, policy, repetition))
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                self.assertEqual(probe.main([str(root)]), 0)
            report = json.loads(stdout.getvalue())
            self.assertEqual(len(report["runs"]), 18)
            self.assertEqual(report["summary"]["full"]["paired_adaptive_minus_growth_only"]["observation:fast_release_mbps"]["median"], 0)
            path = root / "partial/adaptive/rep-001/attempt-001/runcheck.json"
            path.write_text('{"valid":true,"runtime_status_checked":false}')
            with contextlib.redirect_stdout(io.StringIO()) as stdout:
                self.assertEqual(probe.main([str(root)]), 1)
            self.assertEqual(len(json.loads(stdout.getvalue())["runs"]), 18)


if __name__ == "__main__":
    unittest.main()
