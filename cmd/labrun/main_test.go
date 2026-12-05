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

func TestBatchCriteriaFollowCreditRenewalAtLongRTT(t *testing.T) {
	profile := experiment.NetworkProfile{Name: "wan-200", RTTMillis: 200, BandwidthMbit: 50}
	cfg := criteriaFor("batch", profile, 64<<10, 1<<20, 16<<10)
	// One 528 KiB grant per 200 ms is 21.63 Mbit/s, below the 50 Mbit/s link.
	want := 0.70 * 528 * 1024 * 8 / 0.2 / 1e6
	if got := cfg.MinGoodputMbps["static-large"]; got < want-1e-9 || got > want+1e-9 {
		t.Fatalf("static-large floor = %f, want %f", got, want)
	}
	scenario := &workload.Scenario{Tasks: []workload.Task{
		{Name: "bulk-1", Kind: workload.KindBulk}, {Name: "bulk-2", Kind: workload.KindBulk},
		{Name: "bulk-3", Kind: workload.KindBulk}, {Name: "bulk-4", Kind: workload.KindBulk},
	}}
	applyScenarioCriteria(&cfg, scenario, 1<<20, 2<<20)
	if got := cfg.MinGoodputMbps["static-large"]; got != 8.75 {
		t.Fatalf("four bulk streams floor = %f, want the link share 8.75", got)
	}
}

func TestBatchCriteriaDropContentionOnAnUnshapedProfile(t *testing.T) {
	profile := experiment.NetworkProfile{Name: "lan", RTTMillis: 4}
	cfg := criteriaFor("batch", profile, 64<<10, 1<<20, 16<<10)
	if cfg.RequireContention["static-large"] {
		t.Fatal("unshaped profile requires connection contention")
	}
	if len(cfg.MinGoodputMbps) != 0 {
		t.Fatalf("unshaped profile has a goodput floor: %v", cfg.MinGoodputMbps)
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

func TestApplyScenarioCriteriaSharesGoodputFloorBetweenBulkStreams(t *testing.T) {
	newConfig := func() criteriaConfig {
		return criteriaConfig{
			RequireContention:   map[string]bool{"static-large": true},
			MinGoodputMbps:      map[string]float64{"static-large": 35},
			ExpectedGoodputMbps: map[string]float64{},
		}
	}
	bulk := func(names ...string) *workload.Scenario {
		scenario := &workload.Scenario{}
		for _, name := range names {
			scenario.Tasks = append(scenario.Tasks, workload.Task{Name: name, Kind: workload.KindBulk})
		}
		return scenario
	}

	single := newConfig()
	applyScenarioCriteria(&single, bulk("bulk"), 1<<20, 2<<20)
	if single.MinGoodputMbps["static-large"] != 35 {
		t.Fatalf("one bulk stream floor = %f, want 35", single.MinGoodputMbps["static-large"])
	}

	four := newConfig()
	applyScenarioCriteria(&four, bulk("bulk-1", "bulk-2", "bulk-3", "bulk-4"), 1<<20, 2<<20)
	if four.MinGoodputMbps["static-large"] != 8.75 {
		t.Fatalf("four bulk streams floor = %f, want 8.75", four.MinGoodputMbps["static-large"])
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
