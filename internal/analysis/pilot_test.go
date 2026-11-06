package analysis

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/workload"
)

func pilotScenario() *workload.Scenario {
	return &workload.Scenario{
		Name:     "pilot",
		Duration: workload.Duration(90 * time.Second),
		Tasks: []workload.Task{
			{Name: "bulk", Kind: workload.KindBulk, Target: "target:80", Bytes: 512 << 20},
			{
				Name: "slow", Kind: workload.KindSlowDownload, Target: "target:80",
				Bytes: 512 << 20, ReadChunk: 16 << 10,
				ReadPhases: []workload.ReadPhase{{Delay: workload.Duration(50 * time.Millisecond)}},
			},
			{
				Name: "interactive", Kind: workload.KindInteractive, Target: "target:80",
				Bytes: 4 << 10, Count: 2,
			},
		},
	}
}

func healthyPilotInput() Input {
	return Input{
		Scenario: pilotScenario(),
		Records: []workload.Record{
			{Task: "bulk", Kind: string(workload.KindBulk), DurationUS: 10_000_000, Bytes: 50_000_000, Censored: true},
			{Task: "slow", Kind: string(workload.KindSlowDownload), DurationUS: 10_000_000, Bytes: 1 << 20, Censored: true},
			{Task: "interactive", Kind: string(workload.KindInteractive), Sequence: 1, DurationUS: 10_000, Bytes: 4 << 10},
			{Task: "interactive", Kind: string(workload.KindInteractive), Sequence: 2, DurationUS: 12_000, Bytes: 4 << 10},
		},
		Events: []telemetry.Event{{Event: telemetry.EventConnectionBlocked}},
		CPU: []CPUSample{
			{BusyPercent: 45}, {BusyPercent: 52}, {BusyPercent: 48},
			{BusyPercent: 55}, {BusyPercent: 50}, {BusyPercent: 49},
			{BusyPercent: 51}, {BusyPercent: 54}, {BusyPercent: 48},
			{BusyPercent: 50},
		},
	}
}

func pilotCriteria() Criteria {
	return Criteria{
		RequireConnectionContention: true,
		MinOperationSuccessRatio:    1,
		GoodputTask:                 "bulk",
		MinGoodputBitsPerSecond:     30_000_000,
		RequireCPUSamples:           true,
		CPUThresholdPercent:         80,
		MaxHighCPUFraction:          0.10,
	}
}

func TestCheckPilotAcceptsAHealthyContendedRun(t *testing.T) {
	report := CheckPilot(healthyPilotInput(), pilotCriteria())
	if !report.Valid {
		t.Fatalf("valid = false, issues = %+v", report.Issues)
	}
	if report.ConnectionBlocked != 1 {
		t.Errorf("connection blocked = %d, want 1", report.ConnectionBlocked)
	}
	if report.FlowControlViolations != 0 {
		t.Errorf("flow-control violations = %d, want 0", report.FlowControlViolations)
	}
	if report.GoodputBitsPerSecond != 40_000_000 {
		t.Errorf("goodput = %.0f, want 40000000", report.GoodputBitsPerSecond)
	}
	if report.HighCPUFraction != 0 {
		t.Errorf("high CPU fraction = %.3f, want 0", report.HighCPUFraction)
	}
	if len(report.Tasks) != 3 {
		t.Fatalf("task checks = %d, want 3", len(report.Tasks))
	}
}

func TestCheckPilotRequiresRealConnectionContention(t *testing.T) {
	input := healthyPilotInput()
	input.Events = nil

	report := CheckPilot(input, pilotCriteria())
	assertIssue(t, report, "no_connection_contention")
}

func TestCheckPilotRejectsAFlowControlViolation(t *testing.T) {
	input := healthyPilotInput()
	input.Events = append(input.Events, telemetry.Event{Event: telemetry.EventFlowControlViolation})

	report := CheckPilot(input, pilotCriteria())
	assertIssue(t, report, "flow_control_violation")
}

func TestCheckPilotRejectsRuntimeInvariantFailureFromEitherEndpoint(t *testing.T) {
	for _, role := range []string{"agent", "gateway"} {
		t.Run(role, func(t *testing.T) {
			input := healthyPilotInput()
			input.AgentStatus, input.GatewayStatus = &StatusSnapshot{}, &StatusSnapshot{}
			status, err := LoadStatus(strings.NewReader(
				`{"invariant_violation":"receiver accounting"}` + "\n" + `{"counters":{}}` + "\n"))
			if err != nil {
				t.Fatal(err)
			}
			if role == "agent" {
				input.AgentStatus = &status
			} else {
				input.GatewayStatus = &status
			}
			report := CheckPilot(input, pilotCriteria())
			assertIssue(t, report, "runtime_invariant_violation")
			if !report.RuntimeStatusChecked || !strings.Contains(report.Issues[0].Message, role) {
				t.Fatalf("status evidence = %+v", report)
			}
		})
	}
}

func TestCheckPilotReportsRuntimeStatusCoverage(t *testing.T) {
	input := healthyPilotInput()
	if report := CheckPilot(input, pilotCriteria()); report.RuntimeStatusChecked || !report.Valid {
		t.Fatalf("legacy run without runtime status = %+v", report)
	}
	input.AgentStatus, input.GatewayStatus = &StatusSnapshot{}, &StatusSnapshot{}
	if report := CheckPilot(input, pilotCriteria()); !report.RuntimeStatusChecked || !report.Valid {
		t.Fatalf("healthy runtime status = %+v", report)
	}
}

func TestCheckPilotRejectsMissingOrFailedTaskOperations(t *testing.T) {
	input := healthyPilotInput()
	input.Records = input.Records[:2]

	report := CheckPilot(input, pilotCriteria())
	assertIssue(t, report, "task_incomplete")

	input = healthyPilotInput()
	input.Records[2].Error = "reset"
	report = CheckPilot(input, pilotCriteria())
	assertIssue(t, report, "task_failure")
}

func TestCheckPilotAcceptsCensoredLoadButNotCensoredInteractiveWork(t *testing.T) {
	input := healthyPilotInput()
	input.Records[2].Censored = true

	report := CheckPilot(input, pilotCriteria())
	assertIssue(t, report, "task_incomplete")

	input = healthyPilotInput()
	input.Records[0].Censored = true
	input.Records[1].Censored = true
	report = CheckPilot(input, pilotCriteria())
	if !report.Valid {
		t.Fatalf("censored background load made the run invalid: %+v", report.Issues)
	}
}

func TestCheckPilotRejectsSustainedCPUPressure(t *testing.T) {
	input := healthyPilotInput()
	input.CPU[0].BusyPercent = 91
	input.CPU[1].BusyPercent = 92

	report := CheckPilot(input, pilotCriteria())
	assertIssue(t, report, "cpu_saturated")
	if report.HighCPUFraction != 0.2 {
		t.Errorf("high CPU fraction = %.3f, want 0.2", report.HighCPUFraction)
	}
}

func TestCheckPilotRequiresCPUSamplesWhenRequested(t *testing.T) {
	input := healthyPilotInput()
	input.CPU = nil

	report := CheckPilot(input, pilotCriteria())
	assertIssue(t, report, "cpu_samples_missing")
}

func TestCheckPilotAppliesGoodputFloor(t *testing.T) {
	input := healthyPilotInput()
	input.Records[0].Bytes = 10_000_000

	report := CheckPilot(input, pilotCriteria())
	assertIssue(t, report, "goodput_below_floor")
}

func TestCheckPilotCalibratesAgainstWindowOverRTT(t *testing.T) {
	input := healthyPilotInput()
	// 64 KiB / 80 ms = 6,553,600 bit/s.
	input.Records[0].Bytes = 8_192_000
	input.Records[0].DurationUS = 10_000_000
	criteria := pilotCriteria()
	criteria.MinGoodputBitsPerSecond = 0
	criteria.ExpectedGoodputBitsPerSecond = 6_553_600
	criteria.GoodputToleranceFraction = 0.10

	report := CheckPilot(input, criteria)
	if !report.Valid {
		t.Fatalf("calibration rejected: %+v", report.Issues)
	}

	input.Records[0].Bytes = 16_384_000
	report = CheckPilot(input, criteria)
	assertIssue(t, report, "goodput_outside_calibration")
}

func TestLoadJSONLines(t *testing.T) {
	records, err := LoadRecords(strings.NewReader(
		`{"time_ns":1,"task":"bulk","kind":"bulk","duration_us":10,"bytes":20,"censored":true}` + "\n"))
	if err != nil {
		t.Fatalf("load records: %v", err)
	}
	if len(records) != 1 || !records[0].Censored {
		t.Fatalf("records = %+v, want one censored record", records)
	}

	events, err := LoadEvents(
		strings.NewReader(`{"time_ns":1,"event":"connection_blocked"}`+"\n"),
		strings.NewReader(`{"time_ns":2,"event":"window_update"}`+"\n"),
	)
	if err != nil {
		t.Fatalf("load events: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}

	cpu, err := LoadCPU(strings.NewReader(
		`{"time_ns":1,"busy_percent":42.5}` + "\n"))
	if err != nil {
		t.Fatalf("load CPU: %v", err)
	}
	if len(cpu) != 1 || cpu[0].BusyPercent != 42.5 {
		t.Fatalf("CPU = %+v, want one 42.5%% sample", cpu)
	}
}

func TestLoadJSONLinesRejectsMalformedInput(t *testing.T) {
	if _, err := LoadRecords(strings.NewReader("not-json\n")); err == nil {
		t.Fatal("malformed records were accepted")
	}
	if _, err := LoadEvents(strings.NewReader("{}\n")); err == nil {
		t.Fatal("an event without a name was accepted")
	}
	if _, err := LoadCPU(bytes.NewBufferString(`{"busy_percent":101}` + "\n")); err == nil {
		t.Fatal("CPU above 100% was accepted")
	}
}

func assertIssue(t *testing.T, report Report, code string) {
	t.Helper()
	if report.Valid {
		t.Fatalf("report is valid, want issue %q", code)
	}
	for _, issue := range report.Issues {
		if issue.Code == code {
			return
		}
	}
	t.Fatalf("issues = %+v, want code %q", report.Issues, code)
}
