package analysis

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/workload"
)

func TestAnalyzeRunReconstructsStreamAndTaskMetrics(t *testing.T) {
	base := int64(time.Second)
	scenario := &workload.Scenario{
		Name: "one", Duration: workload.Duration(10 * time.Second),
		Tasks: []workload.Task{{Name: "bulk", Kind: workload.KindBulk, Target: "127.0.0.1:9080", Bytes: 1000}},
	}
	records := []workload.Record{{
		TimeNS: base, Task: "bulk", Kind: string(workload.KindBulk), DurationUS: 10_000_000, Bytes: 1000,
	}}
	events := []telemetry.Event{
		{TimeNS: base, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 1, NewWindow: 64},
		{TimeNS: base + int64(time.Second), Event: telemetry.EventDataReceived, Role: "agent", StreamID: 1, Bytes: 100, Buffered: 100},
		{TimeNS: base + int64(3*time.Second), Event: telemetry.EventDataConsumed, Role: "agent", StreamID: 1, Bytes: 50, Buffered: 50, AgeUS: 200_000},
		{TimeNS: base + int64(4*time.Second), Event: telemetry.EventWindowIncrease, Role: "agent", StreamID: 1, OldWindow: 64, NewWindow: 128},
		{TimeNS: base + int64(5*time.Second), Event: telemetry.EventStreamBlocked, Role: "agent", StreamID: 1},
		{TimeNS: base + int64(7*time.Second), Event: telemetry.EventWindowUpdate, Role: "agent", StreamID: 1, NewWindow: 128},
		{TimeNS: base + int64(8*time.Second), Event: telemetry.EventDataConsumed, Role: "agent", StreamID: 1, Bytes: 50, Buffered: 0, AgeUS: 100_000},
		{TimeNS: base + int64(9*time.Second), Event: telemetry.EventWindowDecrease, Role: "agent", StreamID: 1, OldWindow: 128, NewWindow: 64},
		{TimeNS: base + int64(9*time.Second), Event: telemetry.EventConnectionBlocked, Role: "agent"},
		{TimeNS: base + int64(10*time.Second), Event: telemetry.EventStreamClose, Role: "agent", StreamID: 1, OldWindow: 64},
		{TimeNS: base + int64(10*time.Second), Event: telemetry.EventStreamClose, Role: "agent", StreamID: 1, Target: "10.10.2.2:9080", Limit: 25},
	}
	status := &StatusSnapshot{Counters: telemetry.Snapshot{
		TxDataBytes: 1000, TxControlBytes: 100, TxControlFrames: 10,
	}}
	gatewayStatus := &StatusSnapshot{Counters: telemetry.Snapshot{
		TxDataBytes: 2000, TxControlBytes: 200, TxControlFrames: 20,
	}}

	got, err := AnalyzeRun(MetricInput{
		Scenario: scenario, Records: records, Events: events, MemoryBudget: 200,
		AgentStatus: status, GatewayStatus: gatewayStatus,
	})
	if err != nil {
		t.Fatalf("analyze: %v", err)
	}
	if len(got.Tasks) != 1 {
		t.Fatalf("tasks = %+v", got.Tasks)
	}
	task := got.Tasks[0]
	if task.Task != "bulk" || task.Completed != 1 || task.Bytes != 1000 || task.GoodputBitsPerSecond != 800 {
		t.Fatalf("task = %+v", task)
	}
	if len(got.Streams) != 1 {
		t.Fatalf("streams = %+v", got.Streams)
	}
	stream := got.Streams[0]
	if stream.Task != "bulk" || stream.Role != "agent" || stream.StreamID != 1 {
		t.Fatalf("stream identity = %+v", stream)
	}
	if stream.ActiveSeconds != 10 || stream.BytesReceived != 100 || stream.BytesConsumed != 100 {
		t.Errorf("stream transfer = %+v", stream)
	}
	if stream.PeakBuffered != 100 || stream.MeanBuffered != 45 || stream.P95Buffered != 100 || stream.BufferByteSeconds != 450 {
		t.Errorf("buffer metrics = %+v", stream)
	}
	if stream.MaxBudgetShare != 0.5 {
		t.Errorf("max budget share = %f, want 0.5", stream.MaxBudgetShare)
	}
	if stream.MedianQueueAgeUS != 100_000 || stream.P95QueueAgeUS != 200_000 || stream.P99QueueAgeUS != 200_000 || stream.MaxQueueAgeUS != 200_000 {
		t.Errorf("age metrics = %+v", stream)
	}
	if stream.BlockedSeconds != 2 || stream.BlockedRatio != 0.2 {
		t.Errorf("blocked metrics = %+v", stream)
	}
	if stream.InitialWindow != 64 || stream.PeakWindow != 128 || stream.FinalWindow != 64 ||
		stream.WindowIncreases != 1 || stream.WindowDecreases != 1 || stream.DirectionChanges != 1 || stream.OscillationAmplitude != 64 {
		t.Errorf("window metrics = %+v", stream)
	}
	if stream.ResidualAuthorization != 25 || stream.Target != "10.10.2.2:9080" {
		t.Errorf("close metrics = %+v", stream)
	}
	if got.Connection.ConnectionBlocked != 1 || got.Connection.FlowControlViolations != 0 {
		t.Errorf("connection = %+v", got.Connection)
	}
	if got.Control.DataBytes != 3000 || got.Control.ControlBytes != 300 || got.Control.ControlFrames != 30 {
		t.Errorf("control = %+v", got.Control)
	}
	if got.Control.ControlByteFraction != float64(300)/3300 {
		t.Errorf("control fraction = %f", got.Control.ControlByteFraction)
	}
}

func TestAnalyzeRunSeparatesCommitmentFromBufferedPayload(t *testing.T) {
	base := int64(time.Second)
	scenario := &workload.Scenario{
		Name: "one", Duration: workload.Duration(10 * time.Second),
		Tasks: []workload.Task{{Name: "bulk", Kind: workload.KindBulk, Target: "127.0.0.1:9080", Bytes: 1000}},
	}
	records := []workload.Record{{
		TimeNS: base, Task: "bulk", Kind: string(workload.KindBulk), DurationUS: 4_000_000, Bytes: 1000,
	}}
	// A stream authorised to 1000 that buffers almost nothing: the budget is
	// held by credit the sender may still use, not by queued payload.
	events := []telemetry.Event{
		{TimeNS: base, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 1, NewWindow: 1000, Limit: 1000},
		{TimeNS: base + int64(time.Second), Event: telemetry.EventDataReceived, Role: "agent", StreamID: 1, Bytes: 10, Buffered: 10},
		{TimeNS: base + int64(2*time.Second), Event: telemetry.EventDataConsumed, Role: "agent", StreamID: 1, Bytes: 10, Buffered: 0, Consumed: 10},
		{TimeNS: base + int64(3*time.Second), Event: telemetry.EventWindowUpdate, Role: "agent", StreamID: 1, NewWindow: 1000, Limit: 1010, Consumed: 10},
		{TimeNS: base + int64(4*time.Second), Event: telemetry.EventStreamClose, Role: "agent", StreamID: 1, Target: "10.10.2.2:9080", Limit: 5},
	}
	got, err := AnalyzeRun(MetricInput{
		Scenario: scenario, Records: records, Events: events, MemoryBudget: 2000,
		AgentStatus: &StatusSnapshot{}, GatewayStatus: &StatusSnapshot{},
	})
	if err != nil {
		t.Fatalf("analyze: %v", err)
	}
	stream := got.Streams[0]
	if stream.PeakBuffered != 10 {
		t.Fatalf("peak buffered = %d, want 10", stream.PeakBuffered)
	}
	if stream.PeakCommitment != 1000 {
		t.Fatalf("peak commitment = %d, want 1000", stream.PeakCommitment)
	}
	if stream.MaxCommitmentShare != 0.5 {
		t.Fatalf("max commitment share = %f, want 0.5", stream.MaxCommitmentShare)
	}
	// Occupancy would report this stream as nearly free; commitment does not.
	if stream.CommitmentByteSeconds <= stream.BufferByteSeconds*10 {
		t.Fatalf("commitment %f did not dominate buffered %f",
			stream.CommitmentByteSeconds, stream.BufferByteSeconds)
	}
	if stream.PeakCommitment < stream.PeakBuffered {
		t.Fatal("commitment fell below buffered payload, which E_i >= B_i forbids")
	}
	// stream_close reports L_i - R_i and must not be read as an absolute limit.
	if stream.ResidualAuthorization != 5 {
		t.Fatalf("residual authorisation = %d, want 5", stream.ResidualAuthorization)
	}
}

func TestAnalyzeRunRejectsMissingInputsAndUnorderedEvents(t *testing.T) {
	if _, err := AnalyzeRun(MetricInput{}); err == nil {
		t.Fatal("empty input was accepted")
	}
	scenario := &workload.Scenario{Name: "x", Duration: workload.Duration(time.Second), Tasks: []workload.Task{{Name: "b", Kind: workload.KindBulk, Target: "h:1", Bytes: 1}}}
	events := []telemetry.Event{
		{TimeNS: 2, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 1},
		{TimeNS: 1, Event: telemetry.EventDataReceived, Role: "agent", StreamID: 1},
	}
	if _, err := AnalyzeRun(MetricInput{Scenario: scenario, Records: []workload.Record{{TimeNS: 1, Task: "b"}}, Events: events, MemoryBudget: 1}); err == nil {
		t.Fatal("unordered events were accepted")
	}
}

func TestAnalyzeRunMapsOverlappingStreamIDsByRole(t *testing.T) {
	base := int64(time.Second)
	scenario := &workload.Scenario{
		Name: "directions", Duration: workload.Duration(5 * time.Second),
		Tasks: []workload.Task{
			{Name: "download", Kind: workload.KindBulk, Target: "h:1", Bytes: 1},
			{Name: "upload", Kind: workload.KindUpload, Target: "h:1", Bytes: 1},
		},
	}
	records := []workload.Record{
		{TimeNS: base, Task: "download", Kind: "bulk", DurationUS: 1000, Bytes: 1},
		{TimeNS: base, Task: "upload", Kind: "upload", DurationUS: 1000, Bytes: 1},
	}
	events := []telemetry.Event{
		{TimeNS: base, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 1, NewWindow: 64},
		{TimeNS: base, Event: telemetry.EventStreamOpen, Role: "gateway", StreamID: 1, NewWindow: 64},
		{TimeNS: base + int64(time.Second), Event: telemetry.EventStreamClose, Role: "agent", StreamID: 1},
		{TimeNS: base + int64(time.Second), Event: telemetry.EventStreamClose, Role: "gateway", StreamID: 1},
	}
	got, err := AnalyzeRun(MetricInput{Scenario: scenario, Records: records, Events: events, MemoryBudget: 128})
	if err != nil {
		t.Fatalf("analyze: %v", err)
	}
	byRole := map[string]string{}
	for _, stream := range got.Streams {
		byRole[stream.Role] = stream.Task
	}
	if byRole["agent"] != "download" || byRole["gateway"] != "upload" {
		t.Fatalf("stream tasks by role = %v", byRole)
	}
}

func TestConnectionWindowUpdateEndsBlockedIntervals(t *testing.T) {
	base := int64(time.Second)
	scenario := &workload.Scenario{
		Name: "connection", Duration: workload.Duration(5 * time.Second),
		Tasks: []workload.Task{{Name: "bulk", Kind: workload.KindBulk, Target: "h:1", Bytes: 1}},
	}
	records := []workload.Record{{TimeNS: base, Task: "bulk", Kind: "bulk", DurationUS: 5_000_000, Bytes: 1}}
	events := []telemetry.Event{
		{TimeNS: base, Event: telemetry.EventStreamOpen, Role: "agent", StreamID: 1, NewWindow: 64},
		{TimeNS: base + int64(time.Second), Event: telemetry.EventStreamBlocked, Role: "agent", StreamID: 1},
		{TimeNS: base + int64(3*time.Second), Event: telemetry.EventWindowUpdate, Role: "agent", StreamID: 0},
		{TimeNS: base + int64(5*time.Second), Event: telemetry.EventStreamClose, Role: "agent", StreamID: 1},
	}
	got, err := AnalyzeRun(MetricInput{Scenario: scenario, Records: records, Events: events, MemoryBudget: 128})
	if err != nil {
		t.Fatalf("analyze: %v", err)
	}
	if got.Streams[0].BlockedSeconds != 2 || got.Streams[0].BlockedRatio != 0.4 {
		t.Fatalf("blocked metrics = %+v", got.Streams[0])
	}
}

func TestPairedBootstrapIsDeterministicAndExcludesZeroForPositiveDifferences(t *testing.T) {
	baseline := []float64{1, 2, 3, 4, 5}
	candidate := []float64{2, 4, 6, 8, 10}
	first, err := PairedBootstrap(baseline, candidate, 123, 10_000, 0.95)
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	second, err := PairedBootstrap(baseline, candidate, 123, 10_000, 0.95)
	if err != nil {
		t.Fatalf("second bootstrap: %v", err)
	}
	if !reflect.DeepEqual(first, second) {
		t.Fatal("same seed produced a different interval")
	}
	if first.Estimate != 3 || first.Lower <= 0 || first.Upper < first.Lower || first.Pairs != 5 {
		t.Fatalf("bootstrap = %+v", first)
	}
}

func TestPairedBootstrapRejectsUnpairedOrNonFiniteData(t *testing.T) {
	if _, err := PairedBootstrap([]float64{1}, []float64{1, 2}, 1, 10, 0.95); err == nil {
		t.Fatal("unpaired samples were accepted")
	}
	if _, err := PairedBootstrap([]float64{1}, []float64{1}, 1, 0, 0.95); err == nil {
		t.Fatal("zero resamples were accepted")
	}
}

func TestPairedBootstrapRatioReportsMedianSlowdown(t *testing.T) {
	isolated := []float64{100, 200, 400}
	mixed := []float64{200, 600, 800}
	got, err := PairedBootstrapRatio(isolated, mixed, 5, 5000, 0.95)
	if err != nil {
		t.Fatalf("ratio bootstrap: %v", err)
	}
	if got.Estimate != 2 || got.Lower <= 0 || got.Upper < got.Lower {
		t.Fatalf("ratio bootstrap = %+v", got)
	}
	if _, err := PairedBootstrapRatio([]float64{0}, []float64{1}, 1, 10, 0.95); err == nil {
		t.Fatal("zero isolated value was accepted")
	}
}

func TestSummarizeValuesReportsMedianIQRAndP95(t *testing.T) {
	got, err := SummarizeValues([]float64{1, 2, 3, 4, 100})
	if err != nil {
		t.Fatalf("summarize: %v", err)
	}
	if got.Count != 5 || got.Median != 3 || got.Q1 != 2 || got.Q3 != 4 || got.IQR != 2 || got.P95 != 100 {
		t.Fatalf("summary = %+v", got)
	}
}

func TestSummarizeValuesRejectsEmptyOrNonFiniteInput(t *testing.T) {
	if _, err := SummarizeValues(nil); err == nil {
		t.Fatal("empty values were accepted")
	}
	if _, err := SummarizeValues([]float64{math.NaN()}); err == nil {
		t.Fatal("NaN was accepted")
	}
}

func TestLoadStatusUsesTheLastCompleteSnapshot(t *testing.T) {
	status, err := LoadStatus(strings.NewReader(
		`{"counters":{"tx_data_bytes":10,"tx_control_bytes":2}}` + "\n" +
			`{"counters":{"tx_data_bytes":20,"tx_control_bytes":3}}` + "\n"))
	if err != nil {
		t.Fatalf("load status: %v", err)
	}
	if status.Counters.TxDataBytes != 20 || status.Counters.TxControlBytes != 3 {
		t.Fatalf("status = %+v", status)
	}
}

func TestLoadStatusRetainsInvariantFailureAcrossSnapshots(t *testing.T) {
	for _, log := range []string{
		`{"invariant_violation":"S_i exceeds L_i"}` + "\n" + `{"counters":{"tx_data_bytes":20}}`,
		`{"counters":{"tx_data_bytes":20}}` + "\n" + `{"invariant_violation":"S_i exceeds L_i"}`,
		`{"invariant_violation":"S_i exceeds L_i"}`,
	} {
		status, err := LoadStatus(strings.NewReader(log + "\n"))
		if err != nil {
			t.Fatalf("load status: %v", err)
		}
		if status.InvariantViolation != "S_i exceeds L_i" {
			t.Fatalf("invariant failure was lost: %+v", status)
		}
		if strings.Contains(log, "counters") && status.Counters.TxDataBytes != 20 {
			t.Fatalf("last complete counters were lost: %+v", status)
		}
	}
}

func TestLoadStatusRejectsLogsWithoutSnapshotOrFailure(t *testing.T) {
	for _, log := range []string{"", "{}\n", "{\"counters\":null}\n", "not-json\n"} {
		if _, err := LoadStatus(strings.NewReader(log)); err == nil {
			t.Fatalf("accepted status log %q without a snapshot or invariant failure", log)
		}
	}
}

func TestAnalyzeRunRetainsRuntimeInvariantFailure(t *testing.T) {
	input := healthyPilotInput()
	status, err := LoadStatus(strings.NewReader(
		`{"invariant_violation":"receiver accounting"}` + "\n" + `{"counters":{}}` + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	metrics, err := AnalyzeRun(MetricInput{
		Scenario: input.Scenario, Records: input.Records, Events: input.Events,
		MemoryBudget: 2 << 20, AgentStatus: &status, GatewayStatus: &StatusSnapshot{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !metrics.RuntimeStatusChecked || len(metrics.StatusIssues) != 1 ||
		metrics.StatusIssues[0].Code != "runtime_invariant_violation" {
		t.Fatalf("runtime invariant evidence was lost: %+v", metrics)
	}
}
