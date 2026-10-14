package analysis

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/workload"
)

func simultaneousTaskInput() MetricInput {
	base := int64(time.Second)
	return MetricInput{
		Scenario: &workload.Scenario{
			Name: "fast-slow", Duration: workload.Duration(10 * time.Second),
			Tasks: []workload.Task{
				{Name: "fast", Kind: workload.KindBulk, Target: "h:1", Bytes: 1000},
				{Name: "slow", Kind: workload.KindSlowDownload, Target: "h:1", Bytes: 1000},
			},
		},
		Records: []workload.Record{
			{TimeNS: base, Task: "fast", Kind: "bulk", DurationUS: 10_000_000, Bytes: 900},
			{TimeNS: base, Task: "slow", Kind: "slow-download", DurationUS: 10_000_000, Bytes: 100},
		},
		Events: []telemetry.Event{
			{TimeNS: base + 10, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 1, NewWindow: 64},
			{TimeNS: base + 20, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 3, NewWindow: 64},
			{TimeNS: base + int64(time.Second), Event: telemetry.EventDataConsumed, Role: "agent", StreamID: 1, Bytes: 100, Consumed: 100},
			{TimeNS: base + int64(2*time.Second), Event: telemetry.EventDataConsumed, Role: "agent", StreamID: 3, Bytes: 900, Consumed: 900},
		},
		MemoryBudget: 128,
	}
}

func TestSimultaneousDifferentTasksRemainUnlabelledWithoutVerifiedMapping(t *testing.T) {
	input := simultaneousTaskInput()
	got, err := AnalyzeRun(input)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.TaskAssignmentWarnings) != 1 {
		t.Fatalf("assignment warnings = %v", got.TaskAssignmentWarnings)
	}
	for _, stream := range got.Streams {
		if stream.Task != "" {
			t.Fatalf("ambiguous stream silently labelled: %+v", stream)
		}
	}
	if _, err := MetricValue(got, "stream:agent:slow:mean_commitment"); err == nil {
		t.Fatal("ambiguous per-task stream metric was selectable")
	}
	if value, err := MetricValue(got, "task:slow:bytes"); err != nil || value != 100 {
		t.Fatalf("independent application metric = %v, %v", value, err)
	}
}

func TestVerifiedMappingHandlesReversedSimultaneousOpeningOrder(t *testing.T) {
	input := simultaneousTaskInput()
	before, err := AnalyzeRun(input)
	if err != nil {
		t.Fatal(err)
	}
	input.TaskStreams = []TaskStreamMapping{
		{Role: "agent", StreamID: 1, Task: "slow"},
		{Role: "agent", StreamID: 3, Task: "fast"},
	}
	got, err := AnalyzeRun(input)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.TaskAssignmentWarnings) != 0 || !reflect.DeepEqual(got.TaskStreams, input.TaskStreams) {
		t.Fatalf("assignment provenance = %v, %v", got.TaskAssignmentWarnings, got.TaskStreams)
	}
	if got.Streams[0].Task != "slow" || got.Streams[0].BytesConsumed != 100 ||
		got.Streams[1].Task != "fast" || got.Streams[1].BytesConsumed != 900 {
		t.Fatalf("reversed stream identities = %+v", got.Streams)
	}
	for i, stream := range got.Streams {
		stream.Task = ""
		if !reflect.DeepEqual(stream, before.Streams[i]) {
			t.Fatalf("mapping changed a measured value: before=%+v, after=%+v", before.Streams[i], stream)
		}
	}
	for _, point := range got.Series {
		if (point.StreamID == 1 && point.Task != "slow") || (point.StreamID == 3 && point.Task != "fast") {
			t.Fatalf("series identity = %+v", point)
		}
	}
	if !reflect.DeepEqual(got.Tasks, before.Tasks) || got.Connection != before.Connection || got.Control != before.Control {
		t.Fatal("mapping changed independent run metrics")
	}
}

func TestTaskStreamMappingRejectsInvalidAndPartialAssignments(t *testing.T) {
	for _, tc := range []struct {
		name string
		maps []TaskStreamMapping
	}{
		{"unknown-task", []TaskStreamMapping{{Role: "agent", StreamID: 1, Task: "missing"}}},
		{"wrong-role", []TaskStreamMapping{{Role: "gateway", StreamID: 1, Task: "slow"}}},
		{"missing-stream", []TaskStreamMapping{{Role: "agent", StreamID: 9, Task: "slow"}}},
		{"zero-stream", []TaskStreamMapping{{Role: "agent", Task: "slow"}}},
		{"duplicate-stream", []TaskStreamMapping{{Role: "agent", StreamID: 1, Task: "slow"}, {Role: "agent", StreamID: 1, Task: "fast"}}},
		{"duplicate-persistent-task", []TaskStreamMapping{{Role: "agent", StreamID: 1, Task: "slow"}, {Role: "agent", StreamID: 3, Task: "slow"}}},
		{"partial-simultaneous-group", []TaskStreamMapping{{Role: "agent", StreamID: 1, Task: "slow"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := simultaneousTaskInput()
			input.TaskStreams = tc.maps
			if _, err := AnalyzeRun(input); err == nil {
				t.Fatal("invalid mapping was accepted")
			}
		})
	}
}

func TestEquivalentSimultaneousTasksKeepInterchangeableLabels(t *testing.T) {
	input := simultaneousTaskInput()
	input.Scenario.Tasks[1] = input.Scenario.Tasks[0]
	input.Scenario.Tasks[1].Name = "slow"
	got, err := AnalyzeRun(input)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.TaskAssignmentWarnings) != 0 || got.Streams[0].Task != "fast" || got.Streams[1].Task != "slow" {
		t.Fatalf("equivalent-task assignments = %v, %+v", got.TaskAssignmentWarnings, got.Streams)
	}
	input.Scenario.Tasks[1].Bytes++
	got, err = AnalyzeRun(input)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.TaskAssignmentWarnings) == 0 || got.Streams[0].Task != "" || got.Streams[1].Task != "" {
		t.Fatal("different transfer sizes were treated as equivalent")
	}
}

func TestTaskAssignmentPreservesPerOperationRequestStarts(t *testing.T) {
	base := int64(time.Second)
	scenario := &workload.Scenario{Tasks: []workload.Task{
		{Name: "small", Kind: workload.KindRequests}, {Name: "large", Kind: workload.KindRequests},
	}}
	records := []workload.Record{{Task: "small", TimeNS: base + 100}, {Task: "large", TimeNS: base}, {Task: "small", TimeNS: base + 200}}
	events := []telemetry.Event{
		{TimeNS: base, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 1},
		{TimeNS: base + 100, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 3},
		{TimeNS: base + 200, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 5},
	}
	got, warnings, err := assignTasks(scenario, records, events, base, nil)
	if err != nil || len(warnings) != 0 || got[streamKey{"agent", 1}] != "large" || got[streamKey{"agent", 3}] != "small" || got[streamKey{"agent", 5}] != "small" {
		t.Fatalf("request assignments = %v, %v, %v", got, warnings, err)
	}
}

func TestLoadTaskStreamsRejectsMalformedUnboundedOrUnknownInput(t *testing.T) {
	valid := `[{"role":"agent","stream_id":1,"task":"slow"}]`
	got, err := LoadTaskStreams(strings.NewReader(valid))
	if err != nil || len(got) != 1 || got[0].Task != "slow" {
		t.Fatalf("valid mapping = %v, %v", got, err)
	}
	for _, raw := range []string{
		`[]`, `null`, `{}`, valid + valid,
		`[{"role":"agent","stream_id":1,"task":"slow","typo":true}]`,
		strings.Repeat(" ", (1<<20)+1),
	} {
		if _, err := LoadTaskStreams(strings.NewReader(raw)); err == nil {
			t.Fatalf("invalid mapping accepted: %.80q", raw)
		}
	}
}
