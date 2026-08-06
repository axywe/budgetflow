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
	if len(paths) != 6 {
		t.Fatalf("scenario files = %d, want the six scenarios of the thesis", len(paths))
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
