package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/clawud/budgetflow/internal/analysis"
)

func TestWriteCSVCreatesPlotReadyTaskAndStreamTables(t *testing.T) {
	dir := t.TempDir()
	metrics := analysis.RunMetrics{
		Tasks: []analysis.TaskMetrics{{Task: "ssh", Kind: "ssh", Completed: 2, P95DurationUS: 123}},
		Streams: []analysis.StreamMetrics{{Role: "agent", StreamID: 5, Task: "ssh", PeakBuffered: 64,
			PeakCommitment: 256, FinalWindow: 128}},
		Series: []analysis.SeriesPoint{{OffsetUS: 100, Event: "data_received", Role: "agent", StreamID: 5, Task: "ssh", Buffered: 64, Commitment: 256}},
	}
	if err := writeCSV(dir, metrics); err != nil {
		t.Fatalf("write CSV: %v", err)
	}
	tasks, _ := os.ReadFile(filepath.Join(dir, "tasks.csv"))
	streams, _ := os.ReadFile(filepath.Join(dir, "streams.csv"))
	series, _ := os.ReadFile(filepath.Join(dir, "series.csv"))
	if !strings.Contains(string(tasks), "task,kind,operations") || !strings.Contains(string(tasks), "ssh,ssh") {
		t.Errorf("tasks.csv:\n%s", tasks)
	}
	if !strings.Contains(string(streams), "role,stream_id,task") || !strings.Contains(string(streams), "agent,5,ssh") {
		t.Errorf("streams.csv:\n%s", streams)
	}
	// E_i is the primary resource metric, so it has to reach the plot tables.
	for _, column := range []string{"peak_commitment", "commitment_byte_seconds", "final_window", "window_resets"} {
		if !strings.Contains(string(streams), column) {
			t.Errorf("streams.csv is missing %q:\n%s", column, streams)
		}
	}
	if !strings.Contains(string(series), "buffered,commitment,window") {
		t.Errorf("series.csv:\n%s", series)
	}
	if !strings.Contains(string(series), "offset_us,event,role") || !strings.Contains(string(series), "100,data_received,agent,5,ssh") {
		t.Errorf("series.csv:\n%s", series)
	}
}

func TestLoadPairedValuesUsesOnlyValidMatchingRepetitions(t *testing.T) {
	root := t.TempDir()
	writeAttempt(t, root, "static-large", 1, "valid", analysis.RunMetrics{
		Tasks: []analysis.TaskMetrics{{Task: "ssh", P95DurationUS: 200}},
	})
	writeAttempt(t, root, "adaptive", 1, "valid", analysis.RunMetrics{
		Tasks: []analysis.TaskMetrics{{Task: "ssh", P95DurationUS: 100}},
	})
	writeAttempt(t, root, "static-large", 2, "invalid", analysis.RunMetrics{
		Tasks: []analysis.TaskMetrics{{Task: "ssh", P95DurationUS: 999}},
	})
	writeAttempt(t, root, "static-large", 2, "valid", analysis.RunMetrics{
		Tasks: []analysis.TaskMetrics{{Task: "ssh", P95DurationUS: 300}},
	})
	writeAttempt(t, root, "adaptive", 2, "valid", analysis.RunMetrics{
		Tasks: []analysis.TaskMetrics{{Task: "ssh", P95DurationUS: 150}},
	})

	baseline, candidate, repetitions, err := loadPairedValues(root, "static-large", "adaptive", "task:ssh:p95_duration_us")
	if err != nil {
		t.Fatalf("load paired: %v", err)
	}
	if !reflect.DeepEqual(baseline, []float64{200, 300}) {
		t.Fatalf("baseline = %v", baseline)
	}
	if len(candidate) != 2 || candidate[0] != 100 || candidate[1] != 150 {
		t.Fatalf("candidate = %v", candidate)
	}
	if len(repetitions) != 2 || repetitions[0] != 1 || repetitions[1] != 2 {
		t.Fatalf("repetitions = %v", repetitions)
	}
}

func TestLoadPairedValuesRejectsAnUnpairedDataset(t *testing.T) {
	root := t.TempDir()
	writeAttempt(t, root, "static-large", 1, "valid", analysis.RunMetrics{
		Tasks: []analysis.TaskMetrics{{Task: "ssh", P95DurationUS: 200}},
	})
	if _, _, _, err := loadPairedValues(root, "static-large", "adaptive", "task:ssh:p95_duration_us"); err == nil {
		t.Fatal("unpaired dataset was accepted")
	}
}

func TestRunPairedWritesBootstrapReport(t *testing.T) {
	root := t.TempDir()
	for repetition := 1; repetition <= 3; repetition++ {
		writeAttempt(t, root, "static-large", repetition, "valid", analysis.RunMetrics{
			Tasks: []analysis.TaskMetrics{{Task: "ssh", P95DurationUS: int64(200 * repetition)}},
		})
		writeAttempt(t, root, "adaptive", repetition, "valid", analysis.RunMetrics{
			Tasks: []analysis.TaskMetrics{{Task: "ssh", P95DurationUS: int64(100 * repetition)}},
		})
	}
	var out bytes.Buffer
	err := runPaired(&out, options{
		batchRoot: root, baseline: "static-large", candidate: "adaptive",
		metric: "task:ssh:p95_duration_us", seed: 7, resamples: 1000, confidence: 0.95,
	})
	if err != nil {
		t.Fatalf("paired: %v", err)
	}
	var report pairedReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if report.Bootstrap.Pairs != 3 || report.Bootstrap.Estimate != -200 {
		t.Fatalf("report = %+v", report)
	}
}

func TestRunOneUsesVerifiedTaskStreamMapping(t *testing.T) {
	dir := t.TempDir()
	contents := map[string]string{
		"scenario.json": `{"name":"simultaneous","duration":"10s","tasks":[
			{"name":"fast","kind":"bulk","start":"0s","target":"h:1","bytes":1000},
			{"name":"slow","kind":"bulk","start":"0s","target":"h:1","bytes":2000}]}`,
		"records.jsonl": `{"time_ns":1000000000,"task":"fast","kind":"bulk","bytes":900,"duration_us":10000000}
{"time_ns":1000000000,"task":"slow","kind":"bulk","bytes":100,"duration_us":10000000}
`,
		"events.jsonl": `{"time_ns":1000000010,"event":"stream_open","role":"agent","stream_id":1}
{"time_ns":1000000020,"event":"stream_open","role":"agent","stream_id":3}
{"time_ns":2000000000,"event":"data_consumed","role":"agent","stream_id":1,"bytes":100,"consumed":100}
{"time_ns":3000000000,"event":"data_consumed","role":"agent","stream_id":3,"bytes":900,"consumed":900}
`,
		"status.jsonl": "{\"counters\":{}}\n",
		"mapping.json": `[{"role":"agent","stream_id":1,"task":"slow"},{"role":"agent","stream_id":3,"task":"fast"}]`,
	}
	for name, content := range contents {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	opts := options{
		scenario: filepath.Join(dir, "scenario.json"), records: filepath.Join(dir, "records.jsonl"),
		events: []string{filepath.Join(dir, "events.jsonl")}, budget: "128",
		agentStatus: filepath.Join(dir, "status.jsonl"), gatewayStatus: filepath.Join(dir, "status.jsonl"),
		taskStreams: filepath.Join(dir, "mapping.json"),
	}
	var out bytes.Buffer
	if err := runOne(&out, opts); err != nil {
		t.Fatal(err)
	}
	var got analysis.RunMetrics
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.TaskStreams) != 2 || len(got.TaskAssignmentWarnings) != 0 ||
		got.Streams[0].Task != "slow" || got.Streams[1].Task != "fast" {
		t.Fatalf("run mapping = %+v", got)
	}
	if err := os.WriteFile(opts.taskStreams, []byte(`[{"role":"agent","stream_id":1,"task":"slow","typo":1}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := runOne(&out, opts); err == nil {
		t.Fatal("invalid mapping file was accepted by analyzer command")
	}
}

func writeAttempt(t *testing.T, root, policy string, repetition int, status string, metrics analysis.RunMetrics) {
	t.Helper()
	attempt := 1
	repDir := filepath.Join(root, policy, formatRep(repetition))
	entries, _ := os.ReadDir(repDir)
	attempt += len(entries)
	dir := filepath.Join(repDir, formatAttempt(attempt))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest, _ := json.Marshal(map[string]any{"status": status, "repetition": repetition})
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), manifest, 0o600); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(metrics)
	if err := os.WriteFile(filepath.Join(dir, "analysis.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
}
