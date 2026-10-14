package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
	"github.com/clawud/budgetflow/internal/workload"
)

func startSink(t *testing.T) (address string, received *atomic.Int64) {
	t.Helper()
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	var total atomic.Int64
	go func() {
		_ = testutil.ServeSlowSink(l, testutil.SlowSinkConfig{ChunkSize: 8 << 10},
			func(n int) { total.Add(int64(n)) })
	}()
	return l.Addr().String(), &total
}

func writeScenario(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "scenario.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write scenario: %v", err)
	}
	return path
}

func testOptions(scenario string) options {
	return options{
		scenario: scenario,
		records:  "",
		policy:   "adaptive",
		seed:     -1,
		timeout:  5 * time.Second,
		summary:  true,
	}
}

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestRunRequiresAScenario(t *testing.T) {
	var out bytes.Buffer
	err := run(context.Background(), discardLogger(), &out, testOptions(""))
	if err == nil {
		t.Fatal("run succeeded without a scenario")
	}
	if !strings.Contains(err.Error(), "scenario") {
		t.Errorf("error = %v, want it to name the missing flag", err)
	}
}

func TestRunReportsAnInvalidScenario(t *testing.T) {
	path := writeScenario(t, `{"name":"x","duration":"1s","tasks":[]}`)
	var out bytes.Buffer
	err := run(context.Background(), discardLogger(), &out, testOptions(path))
	if !errors.Is(err, workload.ErrInvalidScenario) {
		t.Fatalf("run = %v, want ErrInvalidScenario", err)
	}
}

func TestRunExecutesTheScenarioAndWritesRecords(t *testing.T) {
	address, received := startSink(t)
	path := writeScenario(t, `{
	  "name": "smoke",
	  "seed": 5,
	  "duration": "5s",
	  "tasks": [
	    {"name": "slow", "kind": "sink", "start": "0s", "target": "`+address+`", "bytes": "64KiB"}
	  ]
	}`)

	opts := testOptions(path)
	opts.records = filepath.Join(t.TempDir(), "records.jsonl")

	var out bytes.Buffer
	if err := run(context.Background(), discardLogger(), &out, opts); err != nil {
		t.Fatalf("run: %v", err)
	}

	raw, err := os.ReadFile(opts.records)
	if err != nil {
		t.Fatalf("read records: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 1 {
		t.Fatalf("records = %d, want 1", len(lines))
	}
	var rec workload.Record
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("decode record: %v", err)
	}
	if rec.Scenario != "smoke" || rec.Policy != "adaptive" {
		t.Errorf("record = %+v, want the run labelled with scenario and policy", rec)
	}
	if rec.Bytes != 64<<10 {
		t.Errorf("bytes = %d, want %d", rec.Bytes, 64<<10)
	}
	if !strings.Contains(out.String(), "slow") {
		t.Errorf("summary = %q, want the task in it", out.String())
	}
	if received.Load() == 0 {
		t.Error("the target received nothing")
	}
}

func TestRunFailsWhenEveryOperationFails(t *testing.T) {
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	address := l.Addr().String()
	_ = l.Close()

	path := writeScenario(t, `{
	  "name": "broken",
	  "duration": "5s",
	  "tasks": [
	    {"name": "slow", "kind": "sink", "start": "0s", "target": "`+address+`", "bytes": "1KiB"}
	  ]
	}`)

	var out bytes.Buffer
	err = run(context.Background(), discardLogger(), &out, testOptions(path))
	if !errors.Is(err, errRunFailed) {
		t.Fatalf("run = %v, want errRunFailed: a run where nothing succeeded is not usable data", err)
	}
}

func TestRunOverridesTheSeed(t *testing.T) {
	address, _ := startSink(t)
	path := writeScenario(t, `{
	  "name": "seeded",
	  "seed": 5,
	  "duration": "5s",
	  "tasks": [
	    {"name": "slow", "kind": "sink", "start": "0s", "target": "`+address+`", "bytes": "1KiB"}
	  ]
	}`)

	opts := testOptions(path)
	opts.seed = 99
	var out bytes.Buffer
	if err := run(context.Background(), discardLogger(), &out, opts); err != nil {
		t.Fatalf("run: %v", err)
	}
	if !strings.Contains(out.String(), "seed=99") {
		t.Errorf("summary = %q, want the effective seed reported", out.String())
	}
}

// The committed scenarios are the experiment itself; a typo in one of them
// would be found only after a run has been wasted.
func TestCommittedScenariosAreValid(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "experiments", "scenarios", "*.json"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	if len(paths) != 8 {
		t.Fatalf("scenario files = %d, want six thesis scenarios and two validation scenarios", len(paths))
	}
	for _, path := range paths {
		s, err := workload.LoadScenario(path)
		if err != nil {
			t.Errorf("%s: %v", filepath.Base(path), err)
			continue
		}
		if s.Purpose == "" {
			t.Errorf("%s: no purpose recorded", filepath.Base(path))
		}
		if s.Seed == 0 {
			t.Errorf("%s: no seed; a run must be replayable", filepath.Base(path))
		}
	}
}

func TestCommittedSupportScenariosAreValid(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("..", "..", "experiments", "scenarios", "support", "*.json"))
	if err != nil {
		t.Fatalf("glob: %v", err)
	}
	if len(paths) != 3 {
		t.Fatalf("support scenarios = %d, want warmup, calibration and isolated SSH", len(paths))
	}
	for _, path := range paths {
		if _, err := workload.LoadScenario(path); err != nil {
			t.Errorf("%s: %v", filepath.Base(path), err)
		}
	}
}

func TestContentionScenariosShareAReceiveDirection(t *testing.T) {
	tests := []struct {
		file  string
		tasks []string
	}{
		{file: "02-fast-slow.json", tasks: []string{"fast", "slow"}},
		{file: "03-main.json", tasks: []string{"bulk", "slow-download", "ssh"}},
		{file: "04-short-http.json", tasks: []string{"bulk", "slow-download", "small-4k", "small-32k"}},
		{file: "05-sudden-stop.json", tasks: []string{"stopper", "competitor"}},
		{file: "08-stalled-receiver.json", tasks: []string{"stalled", "fast"}},
	}
	for _, tc := range tests {
		t.Run(tc.file, func(t *testing.T) {
			s, err := workload.LoadScenario(filepath.Join("..", "..", "experiments", "scenarios", tc.file))
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			byName := make(map[string]workload.Task, len(s.Tasks))
			for _, task := range s.Tasks {
				byName[task.Name] = task
			}
			var direction string
			for _, name := range tc.tasks {
				task, ok := byName[name]
				if !ok {
					t.Fatalf("scenario has no task %q", name)
				}
				got := receiveDirection(task.Kind)
				if got == "" {
					t.Fatalf("task %q kind %q has no payload receive direction", name, task.Kind)
				}
				if direction == "" {
					direction = got
				} else if got != direction {
					t.Errorf("task %q receives at %s, want %s with the other contending tasks", name, got, direction)
				}
			}
		})
	}
}

func TestMainScenarioCanExhaustThePilotBudget(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "experiments", "configs", "policies.json"))
	if err != nil {
		t.Fatalf("read policies: %v", err)
	}
	var cfg struct {
		BudgetBytes    uint64 `json:"budget_bytes"`
		MaxWindowBytes uint64 `json:"max_window_bytes"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		t.Fatalf("decode policies: %v", err)
	}
	if cfg.BudgetBytes == 0 || cfg.MaxWindowBytes == 0 {
		t.Fatalf("invalid policy config: %+v", cfg)
	}

	s, err := workload.LoadScenario(filepath.Join("..", "..", "experiments", "scenarios", "03-main.json"))
	if err != nil {
		t.Fatalf("load main scenario: %v", err)
	}
	var agentStreams uint64
	for _, task := range s.Tasks {
		if receiveDirection(task.Kind) == "agent" {
			agentStreams++
		}
	}
	if commitment := agentStreams * cfg.MaxWindowBytes; commitment <= cfg.BudgetBytes {
		t.Fatalf("static-large commitment = %d with budget %d; the main scenario cannot exhaust M",
			commitment, cfg.BudgetBytes)
	}
}

func receiveDirection(kind workload.Kind) string {
	switch kind {
	case workload.KindBulk, workload.KindSlowDownload, workload.KindRequests, workload.KindInteractive, workload.KindSSH:
		return "agent"
	case workload.KindUpload, workload.KindSink, workload.KindBursty:
		return "gateway"
	default:
		return ""
	}
}

func TestFailureErrorTolerantOfPartialFailures(t *testing.T) {
	records := []workload.Record{
		{Task: "a", Error: "refused"},
		{Task: "b"},
	}
	if err := failureError(records); err != nil {
		t.Fatalf("failureError = %v, want nil: a partly failed run still carries data", err)
	}
	if err := failureError(nil); !errors.Is(err, errRunFailed) {
		t.Fatalf("failureError = %v, want errRunFailed for an empty run", err)
	}
}

func TestRunRepointsTheTargetHost(t *testing.T) {
	address, received := startSink(t)
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("split address: %v", err)
	}
	// The scenario names an address nothing listens on; only the override makes
	// the run reach the server.
	path := writeScenario(t, `{
	  "name": "repointed",
	  "duration": "5s",
	  "tasks": [
	    {"name": "slow", "kind": "sink", "start": "0s", "target": "192.0.2.1:`+port+`", "bytes": "8KiB"}
	  ]
	}`)

	opts := testOptions(path)
	opts.targetHost = host
	var out bytes.Buffer
	if err := run(context.Background(), discardLogger(), &out, opts); err != nil {
		t.Fatalf("run: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for received.Load() < 8<<10 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n := received.Load(); n != 8<<10 {
		t.Fatalf("server received %d, want %d", n, 8<<10)
	}
}
