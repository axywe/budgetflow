package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/clawud/budgetflow/internal/analysis"
)

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}

func validOptions(t *testing.T) options {
	t.Helper()
	return options{
		scenario: writeFile(t, "scenario.json", `{
		  "name":"pilot","duration":"10s","tasks":[
		    {"name":"bulk","kind":"bulk","start":"0s","target":"target:80","bytes":"512MiB"}
		  ]}`),
		records: writeFile(t, "records.jsonl",
			`{"task":"bulk","kind":"bulk","duration_us":10000000,"bytes":50000000,"censored":true}`+"\n"),
		events: []string{writeFile(t, "agent.jsonl",
			`{"event":"connection_blocked"}`+"\n")},
		cpu: writeFile(t, "cpu.jsonl",
			`{"time_ns":1,"busy_percent":45}`+"\n"),
		requireContention: true,
		minSuccessRatio:   1,
		goodputTask:       "bulk",
		minGoodputMbps:    30,
		requireCPU:        true,
		cpuThreshold:      80,
		maxHighCPU:        0.1,
		tolerance:         0.1,
	}
}

func TestRunWritesAValidReport(t *testing.T) {
	opts := validOptions(t)
	var out bytes.Buffer
	if err := run(&out, opts); err != nil {
		t.Fatalf("run: %v", err)
	}

	var report analysis.Report
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if !report.Valid {
		t.Fatalf("report = %+v, want valid", report)
	}
	if report.GoodputBitsPerSecond != 40_000_000 {
		t.Errorf("goodput = %.0f, want 40000000", report.GoodputBitsPerSecond)
	}
}

func TestRunWritesTheReportBeforeReturningAnInvalidRun(t *testing.T) {
	opts := validOptions(t)
	opts.events = []string{writeFile(t, "empty-events.jsonl", "")}
	var out bytes.Buffer
	err := run(&out, opts)
	if !errors.Is(err, errInvalidRun) {
		t.Fatalf("run = %v, want errInvalidRun", err)
	}

	var report analysis.Report
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatalf("decode report: %v", err)
	}
	if report.Valid {
		t.Fatal("report is valid without connection contention")
	}
	if len(report.Issues) == 0 || report.Issues[0].Code != "no_connection_contention" {
		t.Fatalf("issues = %+v, want no_connection_contention", report.Issues)
	}
}

func TestRunRequiresTheInputFiles(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*options)
	}{
		{name: "scenario", mutate: func(o *options) { o.scenario = "" }},
		{name: "records", mutate: func(o *options) { o.records = "" }},
		{name: "events", mutate: func(o *options) { o.events = nil }},
		{name: "cpu", mutate: func(o *options) { o.cpu = "" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := validOptions(t)
			tc.mutate(&opts)
			var out bytes.Buffer
			if err := run(&out, opts); err == nil {
				t.Fatal("run succeeded with a missing required input")
			}
		})
	}
}

func TestRunRejectsRuntimeInvariantFailureBeforeHealthySnapshot(t *testing.T) {
	opts := validOptions(t)
	opts.agentStatus = writeFile(t, "agent-status.jsonl",
		`{"invariant_violation":"receiver accounting"}`+"\n"+`{"counters":{}}`+"\n")
	opts.gatewayStatus = writeFile(t, "gateway-status.jsonl", `{"counters":{}}`+"\n")
	var out bytes.Buffer
	if err := run(&out, opts); !errors.Is(err, errInvalidRun) {
		t.Fatalf("run = %v, want errInvalidRun", err)
	}
	var report analysis.Report
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Valid || !report.RuntimeStatusChecked || len(report.Issues) != 1 ||
		report.Issues[0].Code != "runtime_invariant_violation" {
		t.Fatalf("report = %+v", report)
	}
}

func TestRunRequiresPairedRuntimeStatusPaths(t *testing.T) {
	opts := validOptions(t)
	opts.agentStatus = "agent-status.jsonl"
	var out bytes.Buffer
	if err := run(&out, opts); err == nil {
		t.Fatal("accepted one runtime status path without the other endpoint")
	}
}

func TestRunSupportsCalibration(t *testing.T) {
	opts := validOptions(t)
	opts.minGoodputMbps = 0
	opts.expectedGoodputMbps = 40
	opts.tolerance = 0.01
	var out bytes.Buffer
	if err := run(&out, opts); err != nil {
		t.Fatalf("run: %v", err)
	}
}
