package main

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/clawud/budgetflow/internal/experiment"
	"github.com/clawud/budgetflow/internal/workload"
)

func TestParsePolicies(t *testing.T) {
	got, err := parsePolicies(" static-small,adaptive,growth-only ")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	want := []string{"static-small", "adaptive", "growth-only"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("policies = %v, want %v", got, want)
	}
	for _, input := range []string{"", "adaptive,adaptive", "adaptive,bad/policy", "adaptive,unknown"} {
		if _, err := parsePolicies(input); err == nil {
			t.Errorf("policies %q were accepted", input)
		}
	}
}

func TestOutputMustStayUnderIgnoredExperimentDirectory(t *testing.T) {
	root := t.TempDir()
	base := filepath.Join(root, "experiments", "out")
	inside := filepath.Join(base, "batch")
	if err := ensureOutputPath(base, inside); err != nil {
		t.Fatalf("inside path: %v", err)
	}
	if err := ensureOutputPath(base, filepath.Join(root, "secrets")); err == nil {
		t.Fatal("outside output path was accepted")
	}
}

func TestGoodputTaskFindsBulkOnlyWhenPresent(t *testing.T) {
	if got := goodputTask(&workload.Scenario{Tasks: []workload.Task{{Name: "bulk", Kind: workload.KindBulk}}}); got != "bulk" {
		t.Fatalf("goodput task = %q, want bulk", got)
	}
	if got := goodputTask(&workload.Scenario{Tasks: []workload.Task{{Name: "burst", Kind: workload.KindBursty}}}); got != "" {
		t.Fatalf("goodput task = %q, want none", got)
	}
}

func TestCalibrationCriteriaComeFromProfile(t *testing.T) {
	profile := experiment.NetworkProfile{Name: "wan", RTTMillis: 80, BandwidthMbit: 50}
	cfg := criteriaFor("calibrate", profile, 64<<10, 1<<20, 16<<10)
	if cfg.RequireContention["static-small"] || cfg.RequireContention["static-large"] {
		t.Fatalf("calibration unexpectedly requires contention: %v", cfg.RequireContention)
	}
	if cfg.ExpectedGoodputMbps["static-small"] != 4.9152 || cfg.ExpectedGoodputMbps["static-large"] != 50 {
		t.Fatalf("calibration targets = %v", cfg.ExpectedGoodputMbps)
	}
	if cfg.GoodputTolerance != 0.25 {
		t.Fatalf("tolerance = %f, want 0.25", cfg.GoodputTolerance)
	}
}

func TestBatchCriteriaRequireBaselineContentionAndHeadroom(t *testing.T) {
	profile := experiment.NetworkProfile{Name: "wan", RTTMillis: 80, BandwidthMbit: 50}
	cfg := criteriaFor("batch", profile, 64<<10, 1<<20, 16<<10)
	if !cfg.RequireContention["static-large"] || cfg.RequireContention["adaptive"] {
		t.Fatalf("contention criteria = %v", cfg.RequireContention)
	}
	if cfg.MinGoodputMbps["static-large"] != 35 {
		t.Fatalf("static-large floor = %f, want 35", cfg.MinGoodputMbps["static-large"])
	}
}

func TestApplyScenarioCriteriaExemptsIsolatedSSH(t *testing.T) {
	cfg := criteriaConfig{
		RequireContention:   map[string]bool{"static-large": true},
		MinGoodputMbps:      map[string]float64{"static-large": 35},
		ExpectedGoodputMbps: map[string]float64{},
	}
	scenario := &workload.Scenario{Tasks: []workload.Task{{Name: "ssh", Kind: workload.KindSSH}}}
	applyScenarioCriteria(&cfg, scenario, 1<<20, 2<<20)
	if cfg.RequireContention["static-large"] {
		t.Fatal("isolated SSH unexpectedly requires connection contention")
	}
	if len(cfg.MinGoodputMbps) != 0 {
		t.Fatalf("isolated SSH has bulk goodput gates: %v", cfg.MinGoodputMbps)
	}
}

func TestScenarioCanContendRequiresOneDirectionalBudget(t *testing.T) {
	main := &workload.Scenario{Tasks: []workload.Task{
		{Kind: workload.KindBulk}, {Kind: workload.KindSlowDownload}, {Kind: workload.KindSSH},
	}}
	if !scenarioCanContend(main, 1<<20, 2<<20) {
		t.Fatal("three download directions cannot contend")
	}
	opposite := &workload.Scenario{Tasks: []workload.Task{{Kind: workload.KindBulk}, {Kind: workload.KindUpload}}}
	if scenarioCanContend(opposite, 1<<20, 2<<20) {
		t.Fatal("opposite directions were treated as one budget")
	}
}
