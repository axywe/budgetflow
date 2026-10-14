"""Checks that attribution requires independent bytes and consumption pacing."""

import json
from pathlib import Path
import tempfile
import unittest

import stream_identity as identity


class StreamIdentityTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.path = self.root / ("inputs-" + "a" * 64) / "adaptive" / "rep-001" / "attempt-001"
        self.path.mkdir(parents=True)
        self.write("input-scenario.json", {
            "name": "fast-slow", "duration": "60s", "tasks": [
                {"name": "fast", "kind": "bulk", "start": "0s", "target": "target:9080", "bytes": "384MiB"},
                {"name": "slow", "kind": "slow-download", "start": "0s", "target": "target:9080", "bytes": "384MiB", "read_chunk": "16KiB", "read_phases": [{"after": "0s", "delay": "50ms"}]},
            ],
        })
        self.write("input-profile.json", identity.WAN)
        self.write("input-config.json", identity.FLOW_CONFIG)
        self.write("manifest.json", {"status": "valid"})
        self.write("runcheck.json", {"valid": True})
        self.records = [
            {"task": "slow", "time_ns": 1000000000, "offset_us": 0, "bytes": 17900000, "censored": True},
            {"task": "fast", "time_ns": 1000000000, "offset_us": 0, "bytes": 279900000, "censored": True},
        ]
        self.events = []
        for sid in (1, 3):
            self.add_event(0.001, "stream_open", sid, new_window=65536, limit=65536)
        for second, slow, fast in ((10, 3000000, 50000000), (30, 9000000, 150000000), (50, 18000000, 280000000)):
            for sid, count in ((1, slow), (3, fast)):
                self.add_event(second, "data_received", sid, received=count, bytes=count)
                self.add_event(second, "data_consumed", sid, consumed=count, bytes=count)
        self.write("analysis.json", {"streams": [
            {"role": role, "stream_id": sid, "task": task}
            for role in ("agent", "gateway") for sid, task in ((1, "fast"), (3, "slow"))
        ]})

    def write(self, name, data):
        (self.path / name).write_text(json.dumps(data))

    def add_event(self, second, kind, sid, **values):
        self.events.append({"time_ns": 1000000000 + int(second * 1e9), "role": "agent", "event": kind, "stream_id": sid, **values})

    def run_audit(self):
        for name, data in (("records.jsonl", self.records), ("agent.jsonl", self.events)):
            (self.path / name).write_text("".join(json.dumps(value) + "\n" for value in data))
        return identity.audit_run(self.path, "main", self.root)

    def test_raw_bytes_and_pacing_correct_reversed_saved_labels(self):
        run = self.run_audit()
        self.assertTrue(run["swapped"])
        self.assertEqual(run["mappings"], [
            {"role": "agent", "stream_id": 1, "task": "slow"},
            {"role": "agent", "stream_id": 3, "task": "fast"},
        ])
        self.assertEqual(run["best_discrepancy"], 200000)
        self.assertEqual(run["streams"]["1"]["consumed_20_40_rate_bytes_per_second"], 300000)

    def test_equal_byte_assignments_are_rejected(self):
        self.records[1]["bytes"] = self.records[0]["bytes"]
        for event in self.events:
            if event["stream_id"] == 3:
                counterpart = next(e for e in self.events if e["stream_id"] == 1 and e["time_ns"] == event["time_ns"] and e["event"] == event["event"])
                for key in ("consumed", "received", "bytes"):
                    if key in counterpart:
                        event[key] = counterpart[key]
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            self.run_audit()

    def test_matching_totals_without_slow_pacing_are_rejected(self):
        for event in self.events:
            if event["stream_id"] == 1 and event["time_ns"] == 31000000000:
                for key in ("consumed", "received", "bytes"):
                    if key in event:
                        event[key] = 14000000
        with self.assertRaisesRegex(ValueError, "midrun consumption"):
            self.run_audit()

    def test_decreasing_cumulative_counter_is_rejected(self):
        self.add_event(55, "data_consumed", 1, consumed=17000000)
        with self.assertRaisesRegex(ValueError, "counter decreased"):
            self.run_audit()

    def test_third_record_is_rejected_before_reading_events(self):
        self.records.append(dict(self.records[0]))
        with self.assertRaisesRegex(ValueError, "exactly two application records"):
            self.run_audit()

    def test_third_stream_is_rejected(self):
        self.add_event(55, "stream_open", 5, limit=65536, new_window=65536)
        with self.assertRaisesRegex(ValueError, "exactly two agent streams"):
            self.run_audit()

    def test_changed_profile_is_rejected(self):
        self.write("input-profile.json", {**identity.WAN, "rtt_ms": 40})
        with self.assertRaisesRegex(ValueError, "recorded WAN"):
            self.run_audit()

    def test_manifest_must_also_be_valid(self):
        self.write("manifest.json", {"status": "invalid"})
        with self.assertRaisesRegex(ValueError, "manifest"):
            self.run_audit()

    def test_line_and_document_sizes_are_bounded(self):
        oversized = self.root / "oversized.jsonl"
        oversized.write_bytes(b" " * (identity.MAX_LINE_BYTES + 1))
        with self.assertRaisesRegex(ValueError, "JSONL line exceeds"):
            list(identity.json_lines(oversized))
        with oversized.open("wb") as stream:
            stream.truncate(identity.MAX_JSON_BYTES + 1)
        with self.assertRaisesRegex(ValueError, "JSON input exceeds"):
            identity.load(oversized)

    def test_outputs_cannot_modify_source_attempts(self):
        with self.assertRaisesRegex(ValueError, "immutable input trees"):
            identity.output_check([self.path / "analysis.json"], [self.path.parents[2]])

    def test_mapping_path_preserves_attempt_directory(self):
        run = self.run_audit()
        self.assertEqual(identity.mapping_path(self.root / "maps", run),
                         self.root / "maps/main/adaptive/rep-001/attempt-001/task-streams.json")


if __name__ == "__main__":
    unittest.main()
