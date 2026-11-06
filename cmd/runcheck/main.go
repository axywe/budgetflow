// Command runcheck applies the pre-registered validity gates to one experiment
// run. It writes a JSON report and exits non-zero when a gate fails.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/clawud/budgetflow/internal/analysis"
	"github.com/clawud/budgetflow/internal/workload"
)

var errInvalidRun = errors.New("runcheck: experiment run is invalid")

type options struct {
	scenario      string
	records       string
	events        []string
	cpu           string
	agentStatus   string
	gatewayStatus string

	requireContention bool
	minSuccessRatio   float64

	goodputTask         string
	minGoodputMbps      float64
	expectedGoodputMbps float64
	tolerance           float64

	requireCPU   bool
	cpuThreshold float64
	maxHighCPU   float64
}

type pathsFlag []string

func (p *pathsFlag) String() string { return strings.Join(*p, ",") }
func (p *pathsFlag) Set(path string) error {
	if path == "" {
		return errors.New("empty path")
	}
	*p = append(*p, path)
	return nil
}

func main() {
	var opts options
	var events pathsFlag
	flag.StringVar(&opts.scenario, "scenario", "", "scenario file used by the run")
	flag.StringVar(&opts.records, "records", "", "workload JSON Lines records")
	flag.Var(&events, "events", "tunnel event log; repeat for agent and gateway")
	flag.StringVar(&opts.cpu, "cpu", "", "whole-host CPU JSON Lines samples")
	flag.StringVar(&opts.agentStatus, "agent-status", "", "agent status JSON Lines log")
	flag.StringVar(&opts.gatewayStatus, "gateway-status", "", "gateway status JSON Lines log")
	flag.BoolVar(&opts.requireContention, "require-contention", true,
		"require at least one CONNECTION_BLOCKED event")
	flag.Float64Var(&opts.minSuccessRatio, "min-success-ratio", 1,
		"minimum completed fraction for repeated operations")
	flag.StringVar(&opts.goodputTask, "goodput-task", "bulk", "task used for the goodput gates")
	flag.Float64Var(&opts.minGoodputMbps, "min-goodput-mbps", 0,
		"minimum acceptable task goodput in Mbit/s")
	flag.Float64Var(&opts.expectedGoodputMbps, "expected-goodput-mbps", 0,
		"analytical calibration target in Mbit/s")
	flag.Float64Var(&opts.tolerance, "goodput-tolerance", 0.10,
		"relative tolerance around the calibration target")
	flag.BoolVar(&opts.requireCPU, "require-cpu", true, "require whole-host CPU samples")
	flag.Float64Var(&opts.cpuThreshold, "cpu-threshold", 80,
		"whole-host busy percentage considered saturated")
	flag.Float64Var(&opts.maxHighCPU, "max-high-cpu-fraction", 0.10,
		"largest accepted fraction of saturated CPU samples")
	flag.Parse()
	opts.events = events

	if err := run(os.Stdout, opts); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(out io.Writer, opts options) error {
	switch {
	case opts.scenario == "":
		return errors.New("runcheck: -scenario is required")
	case opts.records == "":
		return errors.New("runcheck: -records is required")
	case len(opts.events) == 0:
		return errors.New("runcheck: at least one -events file is required")
	case (opts.agentStatus == "") != (opts.gatewayStatus == ""):
		return errors.New("runcheck: -agent-status and -gateway-status must be supplied together")
	case opts.requireCPU && opts.cpu == "":
		return errors.New("runcheck: -cpu is required while -require-cpu is set")
	}

	scenario, err := workload.LoadScenario(opts.scenario)
	if err != nil {
		return fmt.Errorf("runcheck: load scenario: %w", err)
	}
	recordFile, err := os.Open(opts.records)
	if err != nil {
		return fmt.Errorf("runcheck: open records: %w", err)
	}
	records, err := analysis.LoadRecords(recordFile)
	_ = recordFile.Close()
	if err != nil {
		return fmt.Errorf("runcheck: load records: %w", err)
	}

	eventFiles := make([]*os.File, 0, len(opts.events))
	eventReaders := make([]io.Reader, 0, len(opts.events))
	for _, path := range opts.events {
		file, err := os.Open(path)
		if err != nil {
			closeFiles(eventFiles)
			return fmt.Errorf("runcheck: open events %q: %w", path, err)
		}
		eventFiles = append(eventFiles, file)
		eventReaders = append(eventReaders, file)
	}
	events, err := analysis.LoadEvents(eventReaders...)
	closeFiles(eventFiles)
	if err != nil {
		return fmt.Errorf("runcheck: load events: %w", err)
	}

	var cpu []analysis.CPUSample
	if opts.cpu != "" {
		cpuFile, err := os.Open(opts.cpu)
		if err != nil {
			return fmt.Errorf("runcheck: open CPU samples: %w", err)
		}
		cpu, err = analysis.LoadCPU(cpuFile)
		_ = cpuFile.Close()
		if err != nil {
			return fmt.Errorf("runcheck: load CPU samples: %w", err)
		}
	}

	var statuses [2]*analysis.StatusSnapshot
	if opts.agentStatus != "" {
		for i, path := range []string{opts.agentStatus, opts.gatewayStatus} {
			file, err := os.Open(path)
			if err != nil {
				return fmt.Errorf("runcheck: open status %q: %w", path, err)
			}
			status, err := analysis.LoadStatus(file)
			_ = file.Close()
			if err != nil {
				return fmt.Errorf("runcheck: load status %q: %w", path, err)
			}
			statuses[i] = &status
		}
	}

	report := analysis.CheckPilot(analysis.Input{
		Scenario:    scenario,
		Records:     records,
		Events:      events,
		CPU:         cpu,
		AgentStatus: statuses[0], GatewayStatus: statuses[1],
	}, analysis.Criteria{
		RequireConnectionContention:  opts.requireContention,
		MinOperationSuccessRatio:     opts.minSuccessRatio,
		GoodputTask:                  opts.goodputTask,
		MinGoodputBitsPerSecond:      opts.minGoodputMbps * 1_000_000,
		ExpectedGoodputBitsPerSecond: opts.expectedGoodputMbps * 1_000_000,
		GoodputToleranceFraction:     opts.tolerance,
		RequireCPUSamples:            opts.requireCPU,
		CPUThresholdPercent:          opts.cpuThreshold,
		MaxHighCPUFraction:           opts.maxHighCPU,
	})
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	if err := enc.Encode(&report); err != nil {
		return fmt.Errorf("runcheck: write report: %w", err)
	}
	if !report.Valid {
		return fmt.Errorf("%w: %d gates failed", errInvalidRun, len(report.Issues))
	}
	return nil
}

func closeFiles(files []*os.File) {
	for _, file := range files {
		_ = file.Close()
	}
}
