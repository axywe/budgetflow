// Package analysis validates experiment runs and derives their measurements.
package analysis

import (
	"fmt"
	"math"

	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/workload"
)

// CPUSample is one whole-host CPU utilisation sample. BusyPercent is
// normalised to 0..100 across all cores, not summed per core.
type CPUSample struct {
	TimeNS      int64   `json:"time_ns"`
	BusyPercent float64 `json:"busy_percent"`
}

// Input is the evidence collected for one run.
type Input struct {
	Scenario      *workload.Scenario
	Records       []workload.Record
	Events        []telemetry.Event
	CPU           []CPUSample
	AgentStatus   *StatusSnapshot
	GatewayStatus *StatusSnapshot
}

// Criteria are the pre-registered validity gates for a pilot run.
type Criteria struct {
	RequireConnectionContention bool
	MinOperationSuccessRatio    float64

	GoodputTask                  string
	MinGoodputBitsPerSecond      float64
	ExpectedGoodputBitsPerSecond float64
	GoodputToleranceFraction     float64

	RequireCPUSamples   bool
	CPUThresholdPercent float64
	MaxHighCPUFraction  float64
}

// Issue is one reason a run is invalid.
type Issue struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// TaskCheck is the operation health of one scenario task.
type TaskCheck struct {
	Task      string `json:"task"`
	Kind      string `json:"kind"`
	Expected  int    `json:"expected"`
	Records   int    `json:"records"`
	Completed int    `json:"completed"`
	Censored  int    `json:"censored"`
	Failures  int    `json:"failures"`
	Bytes     int64  `json:"bytes"`
}

// Report is the validity result of one pilot run.
type Report struct {
	Valid bool `json:"valid"`

	ConnectionBlocked     uint64 `json:"connection_blocked"`
	FlowControlViolations uint64 `json:"flow_control_violations"`
	RuntimeStatusChecked  bool   `json:"runtime_status_checked"`

	GoodputTask          string  `json:"goodput_task,omitempty"`
	GoodputBitsPerSecond float64 `json:"goodput_bits_per_second,omitempty"`

	CPUSamples      int     `json:"cpu_samples"`
	MaxCPUPercent   float64 `json:"max_cpu_percent,omitempty"`
	HighCPUFraction float64 `json:"high_cpu_fraction,omitempty"`

	Tasks  []TaskCheck `json:"tasks"`
	Issues []Issue     `json:"issues,omitempty"`
}

// CheckPilot applies the validity gates to one run. It does not silently
// exclude the run: every failed gate is returned as a named issue.
func CheckPilot(input Input, criteria Criteria) Report {
	report := Report{
		Issues:               runtimeInvariantIssues(input.AgentStatus, input.GatewayStatus),
		RuntimeStatusChecked: input.AgentStatus != nil && input.GatewayStatus != nil,
	}
	for _, event := range input.Events {
		switch event.Event {
		case telemetry.EventConnectionBlocked:
			report.ConnectionBlocked++
		case telemetry.EventFlowControlViolation:
			report.FlowControlViolations++
		}
	}
	if criteria.RequireConnectionContention && report.ConnectionBlocked == 0 {
		report.addIssue("no_connection_contention",
			"the sender never exhausted connection credit; this run did not exercise the shared budget")
	}
	if report.FlowControlViolations > 0 {
		report.addIssue("flow_control_violation",
			fmt.Sprintf("the run recorded %d flow-control violations", report.FlowControlViolations))
	}

	if input.Scenario == nil {
		report.addIssue("scenario_missing", "the run has no scenario")
	} else {
		report.checkTasks(input.Scenario, input.Records, criteria.MinOperationSuccessRatio)
	}
	report.checkGoodput(input.Records, criteria)
	report.checkCPU(input.CPU, criteria)
	report.Valid = len(report.Issues) == 0
	return report
}

func runtimeInvariantIssues(agent, gateway *StatusSnapshot) []Issue {
	var issues []Issue
	for _, endpoint := range []struct {
		name   string
		status *StatusSnapshot
	}{{"agent", agent}, {"gateway", gateway}} {
		if endpoint.status != nil && endpoint.status.InvariantViolation != "" {
			issues = append(issues, Issue{
				Code:    "runtime_invariant_violation",
				Message: fmt.Sprintf("%s: %s", endpoint.name, endpoint.status.InvariantViolation),
			})
		}
	}
	return issues
}

func (r *Report) checkTasks(scenario *workload.Scenario, records []workload.Record, minSuccess float64) {
	if minSuccess <= 0 {
		minSuccess = 1
	}
	byTask := make(map[string][]workload.Record)
	known := make(map[string]bool, len(scenario.Tasks))
	for _, task := range scenario.Tasks {
		known[task.Name] = true
	}
	for _, record := range records {
		byTask[record.Task] = append(byTask[record.Task], record)
		if !known[record.Task] {
			r.addIssue("unknown_task_record", fmt.Sprintf("record names unknown task %q", record.Task))
		}
	}

	for _, task := range scenario.Tasks {
		check := TaskCheck{Task: task.Name, Kind: string(task.Kind), Expected: expectedRecords(task)}
		for _, record := range byTask[task.Name] {
			check.Records++
			check.Bytes += record.Bytes
			switch {
			case record.Error != "":
				check.Failures++
			case record.Censored:
				check.Censored++
			default:
				check.Completed++
			}
		}
		r.Tasks = append(r.Tasks, check)
		if check.Failures > 0 {
			r.addIssue("task_failure",
				fmt.Sprintf("task %q recorded %d failed operations", task.Name, check.Failures))
		}

		if isBackgroundLoad(task.Kind) {
			if check.Records == 0 || check.Bytes == 0 || check.Failures > 0 {
				r.addIssue("task_incomplete",
					fmt.Sprintf("background task %q produced no usable transfer", task.Name))
			}
			continue
		}
		ratio := float64(check.Completed) / float64(check.Expected)
		if check.Expected == 0 || ratio < minSuccess {
			r.addIssue("task_incomplete",
				fmt.Sprintf("task %q completed %d of %d operations (%.1f%%)",
					task.Name, check.Completed, check.Expected, ratio*100))
		}
	}
}

func expectedRecords(task workload.Task) int {
	switch task.Kind {
	case workload.KindInteractive, workload.KindRequests, workload.KindSSH:
		return task.Count
	case workload.KindBursty:
		return len(task.Bursts)
	default:
		return 1
	}
}

func isBackgroundLoad(kind workload.Kind) bool {
	switch kind {
	case workload.KindBulk, workload.KindUpload, workload.KindSink, workload.KindSlowDownload:
		return true
	default:
		return false
	}
}

func (r *Report) checkGoodput(records []workload.Record, criteria Criteria) {
	if criteria.GoodputTask == "" {
		return
	}
	r.GoodputTask = criteria.GoodputTask
	var bytes, durationUS int64
	for _, record := range records {
		if record.Task != criteria.GoodputTask || record.Error != "" || record.DurationUS <= 0 {
			continue
		}
		bytes += record.Bytes
		durationUS += record.DurationUS
	}
	if bytes == 0 || durationUS == 0 {
		r.addIssue("goodput_missing", fmt.Sprintf("task %q has no usable goodput record", criteria.GoodputTask))
		return
	}
	r.GoodputBitsPerSecond = float64(bytes) * 8 * 1_000_000 / float64(durationUS)
	if criteria.MinGoodputBitsPerSecond > 0 && r.GoodputBitsPerSecond < criteria.MinGoodputBitsPerSecond {
		r.addIssue("goodput_below_floor",
			fmt.Sprintf("task %q goodput %.3f Mbit/s is below the %.3f Mbit/s floor",
				criteria.GoodputTask, r.GoodputBitsPerSecond/1_000_000,
				criteria.MinGoodputBitsPerSecond/1_000_000))
	}
	if criteria.ExpectedGoodputBitsPerSecond > 0 {
		tolerance := criteria.GoodputToleranceFraction
		if tolerance <= 0 {
			tolerance = 0.10
		}
		delta := math.Abs(r.GoodputBitsPerSecond-criteria.ExpectedGoodputBitsPerSecond) /
			criteria.ExpectedGoodputBitsPerSecond
		if delta > tolerance {
			r.addIssue("goodput_outside_calibration",
				fmt.Sprintf("task %q goodput %.3f Mbit/s differs from the %.3f Mbit/s calibration by %.1f%%",
					criteria.GoodputTask, r.GoodputBitsPerSecond/1_000_000,
					criteria.ExpectedGoodputBitsPerSecond/1_000_000, delta*100))
		}
	}
}

func (r *Report) checkCPU(samples []CPUSample, criteria Criteria) {
	r.CPUSamples = len(samples)
	if len(samples) == 0 {
		if criteria.RequireCPUSamples {
			r.addIssue("cpu_samples_missing", "the run has no whole-host CPU samples")
		}
		return
	}
	var high int
	for _, sample := range samples {
		if sample.BusyPercent > r.MaxCPUPercent {
			r.MaxCPUPercent = sample.BusyPercent
		}
		if criteria.CPUThresholdPercent > 0 && sample.BusyPercent > criteria.CPUThresholdPercent {
			high++
		}
	}
	r.HighCPUFraction = float64(high) / float64(len(samples))
	if criteria.CPUThresholdPercent > 0 && r.HighCPUFraction > criteria.MaxHighCPUFraction {
		r.addIssue("cpu_saturated",
			fmt.Sprintf("CPU exceeded %.1f%% in %.1f%% of samples (allowed %.1f%%)",
				criteria.CPUThresholdPercent, r.HighCPUFraction*100,
				criteria.MaxHighCPUFraction*100))
	}
}

func (r *Report) addIssue(code, message string) {
	r.Issues = append(r.Issues, Issue{Code: code, Message: message})
}
