package experiment

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPlanRandomisesEachPairDeterministically(t *testing.T) {
	cfg := PlanConfig{
		OutputRoot:  t.TempDir(),
		Scenario:    "main",
		Profile:     "wan",
		Policies:    []string{"static-small", "static-large", "growth-only", "adaptive"},
		Repetitions: 3,
		Seed:        42,
		Fingerprint: "inputs-v1",
	}
	first, err := Plan(cfg)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	second, err := Plan(cfg)
	if err != nil {
		t.Fatalf("second plan: %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("the same seed produced a different policy order")
	}
	if len(first) != 12 {
		t.Fatalf("runs = %d, want 12", len(first))
	}

	for repetition := 1; repetition <= 3; repetition++ {
		seen := map[string]bool{}
		for _, run := range first {
			if run.Repetition == repetition {
				seen[run.Policy] = true
			}
		}
		if len(seen) != 4 {
			t.Fatalf("repetition %d policies = %v", repetition, seen)
		}
	}
	if reflect.DeepEqual(policyOrder(first, 1), policyOrder(first, 2)) &&
		reflect.DeepEqual(policyOrder(first, 2), policyOrder(first, 3)) {
		t.Fatal("all repetitions have one fixed policy order")
	}
}

func TestPlanSkipsValidRunsAndRetainsInvalidAttempts(t *testing.T) {
	root := t.TempDir()
	cfg := PlanConfig{
		OutputRoot: root, Scenario: "main", Profile: "wan",
		Policies: []string{"static-large", "adaptive"}, Repetitions: 1, Seed: 7,
		Fingerprint: "inputs-v1",
	}
	validDir := filepath.Join(root, "main", "wan", "inputs-inputs-v1", "static-large", "rep-001", "attempt-001")
	invalidDir := filepath.Join(root, "main", "wan", "inputs-inputs-v1", "adaptive", "rep-001", "attempt-001")
	writeTestManifest(t, validDir, Manifest{Status: StatusValid, Fingerprint: "inputs-v1"})
	writeTestManifest(t, invalidDir, Manifest{Status: StatusInvalid, Fingerprint: "inputs-v1"})

	runs, err := Plan(cfg)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("runs = %+v, want only adaptive", runs)
	}
	if runs[0].Policy != "adaptive" || runs[0].Attempt != 2 {
		t.Fatalf("run = %+v, want adaptive attempt 2", runs[0])
	}
	if filepath.Base(runs[0].Dir) != "attempt-002" {
		t.Fatalf("dir = %q, want attempt-002", runs[0].Dir)
	}
}

func TestPlanDoesNotReuseAValidRunFromDifferentInputs(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "main", "wan", "inputs-new-inputs", "adaptive", "rep-001", "attempt-001")
	writeTestManifest(t, dir, Manifest{Status: StatusValid, Fingerprint: "old-inputs"})
	cfg := PlanConfig{
		OutputRoot: root, Scenario: "main", Profile: "wan", Policies: []string{"adaptive"},
		Repetitions: 1, Seed: 1, Fingerprint: "new-inputs",
	}
	runs, err := Plan(cfg)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(runs) != 1 || runs[0].Attempt != 2 || runs[0].Fingerprint != "new-inputs" {
		t.Fatalf("runs = %+v, want a new attempt with the new fingerprint", runs)
	}
}

func TestPlanRejectsUnsafeOrIncompleteConfig(t *testing.T) {
	tests := []PlanConfig{
		{},
		{OutputRoot: t.TempDir(), Scenario: "../main", Profile: "wan", Policies: []string{"adaptive"}, Repetitions: 1},
		{OutputRoot: t.TempDir(), Scenario: "main", Profile: "wan", Policies: []string{"bad/policy"}, Repetitions: 1},
		{OutputRoot: t.TempDir(), Scenario: "main", Profile: "wan", Policies: []string{"adaptive"}, Repetitions: 0},
	}
	for _, cfg := range tests {
		if _, err := Plan(cfg); err == nil {
			t.Errorf("Plan(%+v) succeeded", cfg)
		}
	}
}

func TestWriteManifestIsReadableAndAtomic(t *testing.T) {
	dir := t.TempDir()
	want := Manifest{Status: StatusRunning, Policy: "adaptive", Repetition: 2, Attempt: 1, Fingerprint: "inputs-v1"}
	if err := WriteManifest(dir, want); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, manifestName))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var got Manifest
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decode manifest: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("manifest = %+v, want %+v", got, want)
	}
	if _, err := os.Stat(filepath.Join(dir, manifestName+".tmp")); !os.IsNotExist(err) {
		t.Fatalf("temporary manifest remains: %v", err)
	}
}

func TestFingerprintInputsChangesWithFilesOrValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "scenario.json")
	if err := os.WriteFile(path, []byte("one"), 0o600); err != nil {
		t.Fatal(err)
	}
	first, err := FingerprintInputs(map[string]string{"scenario": path}, map[string]string{"budget": "2MiB"})
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	second, err := FingerprintInputs(map[string]string{"scenario": path}, map[string]string{"budget": "2MiB"})
	if err != nil || first != second {
		t.Fatalf("fingerprints = %q and %q, err=%v", first, second, err)
	}
	if err := os.WriteFile(path, []byte("two"), 0o600); err != nil {
		t.Fatal(err)
	}
	changedFile, _ := FingerprintInputs(map[string]string{"scenario": path}, map[string]string{"budget": "2MiB"})
	changedValue, _ := FingerprintInputs(map[string]string{"scenario": path}, map[string]string{"budget": "1MiB"})
	if first == changedFile || first == changedValue {
		t.Fatalf("fingerprint did not change: first=%s file=%s value=%s", first, changedFile, changedValue)
	}
}

func TestBatchContinuesAfterInvalidRunAndStopsOnInfrastructureError(t *testing.T) {
	runs := []Run{{Policy: "static-large"}, {Policy: "adaptive"}, {Policy: "growth-only"}}
	executor := &fakeRunExecutor{results: []Result{
		{Status: StatusInvalid},
		{Status: StatusValid},
	}}
	if err := Execute(context.Background(), runs, executor); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if executor.calls != 3 {
		t.Fatalf("calls = %d, want 3", executor.calls)
	}

	executor = &fakeRunExecutor{errs: []error{errTestInfrastructure}}
	if err := Execute(context.Background(), runs, executor); err == nil {
		t.Fatal("execute continued after infrastructure failure")
	}
	if executor.calls != 1 {
		t.Fatalf("calls = %d, want 1", executor.calls)
	}
}

func TestExecuteUntilValidRetriesInvalidAttempts(t *testing.T) {
	root := t.TempDir()
	cfg := PlanConfig{
		OutputRoot: root, Scenario: "main", Profile: "wan", Policies: []string{"adaptive"},
		Repetitions: 1, Seed: 1, Fingerprint: "inputs-v1",
	}
	executor := &manifestExecutor{results: []Status{StatusInvalid, StatusValid}}
	if err := ExecuteUntilValid(context.Background(), cfg, executor, 3); err != nil {
		t.Fatalf("execute until valid: %v", err)
	}
	if executor.calls != 2 {
		t.Fatalf("calls = %d, want 2", executor.calls)
	}
}

func TestExecuteUntilValidFailsAfterAttemptLimit(t *testing.T) {
	root := t.TempDir()
	cfg := PlanConfig{
		OutputRoot: root, Scenario: "main", Profile: "wan", Policies: []string{"adaptive"},
		Repetitions: 1, Seed: 1, Fingerprint: "inputs-v1",
	}
	executor := &manifestExecutor{results: []Status{StatusInvalid, StatusInvalid}}
	err := ExecuteUntilValid(context.Background(), cfg, executor, 2)
	if !errors.Is(err, ErrAttemptsExhausted) {
		t.Fatalf("execute = %v, want ErrAttemptsExhausted", err)
	}
	if executor.calls != 2 {
		t.Fatalf("calls = %d, want 2", executor.calls)
	}
}

func policyOrder(runs []Run, repetition int) []string {
	var order []string
	for _, run := range runs {
		if run.Repetition == repetition {
			order = append(order, run.Policy)
		}
	}
	return order
}

func writeTestManifest(t *testing.T, dir string, manifest Manifest) {
	t.Helper()
	if err := WriteManifest(dir, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}

var errTestInfrastructure = &testError{"infrastructure"}

type testError struct{ text string }

func (e *testError) Error() string { return e.text }

type fakeRunExecutor struct {
	results []Result
	errs    []error
	calls   int
}

type manifestExecutor struct {
	results []Status
	calls   int
}

func (m *manifestExecutor) Run(_ context.Context, run Run) (Result, error) {
	status := m.results[m.calls]
	m.calls++
	if err := WriteManifest(run.Dir, Manifest{
		Status: status, Scenario: run.Scenario, Profile: run.Profile, Policy: run.Policy,
		Repetition: run.Repetition, Attempt: run.Attempt, Fingerprint: run.Fingerprint,
	}); err != nil {
		return Result{}, err
	}
	return Result{Status: status}, nil
}

func (f *fakeRunExecutor) Run(_ context.Context, _ Run) (Result, error) {
	index := f.calls
	f.calls++
	if index < len(f.errs) && f.errs[index] != nil {
		return Result{}, f.errs[index]
	}
	if index < len(f.results) {
		return f.results[index], nil
	}
	return Result{Status: StatusValid}, nil
}
