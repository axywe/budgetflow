package analysis

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/workload"
)

// StatusSnapshot is the part of a tunnel status record used offline.
type StatusSnapshot struct {
	Counters           telemetry.Snapshot `json:"counters"`
	InvariantViolation string             `json:"invariant_violation,omitempty"`
}

// MetricInput is all data needed to reconstruct one run.
type MetricInput struct {
	Scenario      *workload.Scenario
	Records       []workload.Record
	Events        []telemetry.Event
	MemoryBudget  uint64
	AgentStatus   *StatusSnapshot
	GatewayStatus *StatusSnapshot
	TaskStreams   []TaskStreamMapping
}

// RunMetrics is the offline measurement of one run.
type RunMetrics struct {
	Scenario               string              `json:"scenario"`
	Tasks                  []TaskMetrics       `json:"tasks"`
	Streams                []StreamMetrics     `json:"streams"`
	Series                 []SeriesPoint       `json:"series,omitempty"`
	Connection             ConnectionMetrics   `json:"connection"`
	Control                ControlMetrics      `json:"control"`
	TaskStreams            []TaskStreamMapping `json:"task_streams,omitempty"`
	TaskAssignmentWarnings []string            `json:"task_assignment_warnings,omitempty"`
	StatusIssues           []Issue             `json:"status_issues,omitempty"`
	RuntimeStatusChecked   bool                `json:"runtime_status_checked"`
}

// SeriesPoint is one plot-ready state change aligned to the workload start.
type SeriesPoint struct {
	OffsetUS   int64  `json:"offset_us"`
	Event      string `json:"event"`
	Role       string `json:"role"`
	StreamID   uint32 `json:"stream_id,omitempty"`
	Task       string `json:"task,omitempty"`
	Buffered   uint64 `json:"buffered,omitempty"`
	Commitment uint64 `json:"commitment,omitempty"`
	Window     uint64 `json:"window,omitempty"`
	Budget     uint64 `json:"budget,omitempty"`
	AgeUS      int64  `json:"age_us,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

// TaskMetrics are application-level measurements from workload records.
type TaskMetrics struct {
	Task       string `json:"task"`
	Kind       string `json:"kind"`
	Operations int    `json:"operations"`
	Completed  int    `json:"completed"`
	Censored   int    `json:"censored"`
	Failures   int    `json:"failures"`
	Bytes      int64  `json:"bytes"`

	ActiveSeconds        float64 `json:"active_seconds"`
	GoodputBitsPerSecond float64 `json:"goodput_bits_per_second"`
	MedianDurationUS     int64   `json:"median_duration_us"`
	P95DurationUS        int64   `json:"p95_duration_us"`
	P99DurationUS        int64   `json:"p99_duration_us"`
	MaxDurationUS        int64   `json:"max_duration_us"`
}

// WindowResidence is time spent at one target-window level.
type WindowResidence struct {
	Window  uint64  `json:"window"`
	Seconds float64 `json:"seconds"`
}

// StreamMetrics are measurements reconstructed for one endpoint direction.
type StreamMetrics struct {
	Role     string `json:"role"`
	StreamID uint32 `json:"stream_id"`
	Task     string `json:"task,omitempty"`
	Target   string `json:"target,omitempty"`

	ActiveSeconds float64 `json:"active_seconds"`
	BytesReceived uint64  `json:"bytes_received"`
	BytesConsumed uint64  `json:"bytes_consumed"`

	PeakBuffered      uint64  `json:"peak_buffered"`
	MeanBuffered      float64 `json:"mean_buffered"`
	P95Buffered       uint64  `json:"p95_buffered"`
	BufferByteSeconds float64 `json:"buffer_byte_seconds"`
	MaxBudgetShare    float64 `json:"max_budget_share"`

	// Authorised commitment E_i = L_i - C_i: payload buffered plus credit the
	// sender may still use. It is what the connection budget actually holds,
	// and it is not the same quantity as the buffered payload above.
	PeakCommitment        uint64  `json:"peak_commitment"`
	MeanCommitment        float64 `json:"mean_commitment"`
	P95Commitment         uint64  `json:"p95_commitment"`
	CommitmentByteSeconds float64 `json:"commitment_byte_seconds"`
	MaxCommitmentShare    float64 `json:"max_commitment_share"`

	MedianQueueAgeUS int64 `json:"median_queue_age_us"`
	P95QueueAgeUS    int64 `json:"p95_queue_age_us"`
	P99QueueAgeUS    int64 `json:"p99_queue_age_us"`
	MaxQueueAgeUS    int64 `json:"max_queue_age_us"`

	BlockedSeconds float64 `json:"blocked_seconds"`
	BlockedRatio   float64 `json:"blocked_ratio"`

	InitialWindow        uint64            `json:"initial_window"`
	PeakWindow           uint64            `json:"peak_window"`
	FinalWindow          uint64            `json:"final_window"`
	WindowIncreases      int               `json:"window_increases"`
	WindowDecreases      int               `json:"window_decreases"`
	WindowResets         int               `json:"window_resets"`
	DirectionChanges     int               `json:"direction_changes"`
	OscillationAmplitude uint64            `json:"oscillation_amplitude"`
	WindowResidence      []WindowResidence `json:"window_residence,omitempty"`

	ResidualAuthorization uint64 `json:"residual_authorization"`
}

// ConnectionMetrics are run-wide correctness and contention signals.
type ConnectionMetrics struct {
	ConnectionBlocked     uint64 `json:"connection_blocked"`
	StreamBlocked         uint64 `json:"stream_blocked"`
	FlowControlViolations uint64 `json:"flow_control_violations"`
	WindowUpdates         uint64 `json:"window_updates"`
}

// ControlMetrics are final frame counters from both endpoints.
type ControlMetrics struct {
	DataBytes           uint64  `json:"data_bytes"`
	ControlBytes        uint64  `json:"control_bytes"`
	ControlFrames       uint64  `json:"control_frames"`
	ControlByteFraction float64 `json:"control_byte_fraction"`
	ControlFramesPerMiB float64 `json:"control_frames_per_mib"`
	MaxStreamData       uint64  `json:"max_stream_data"`
	MaxData             uint64  `json:"max_data"`
	StreamBlocked       uint64  `json:"stream_blocked"`
	ConnectionBlocked   uint64  `json:"connection_blocked"`
}

type streamKey struct {
	role string
	id   uint32
}

type occupancySegment struct {
	value    uint64
	duration int64
}

type streamAccumulator struct {
	metrics  StreamMetrics
	start    int64
	end      int64
	last     int64
	buffer   uint64
	segments []occupancySegment
	ages     []int64

	limit              uint64
	consumed           uint64
	commitment         uint64
	commitmentSegments []occupancySegment

	blockedSince int64
	blockedNanos int64

	windowCurrent uint64
	windowMin     uint64
	windowMax     uint64
	windowLast    int64
	windowNanos   map[uint64]int64
	lastDirection int
}

// AnalyzeRun reconstructs task, stream, connection and control measurements.
func AnalyzeRun(input MetricInput) (RunMetrics, error) {
	if input.Scenario == nil || len(input.Records) == 0 || len(input.Events) == 0 || input.MemoryBudget == 0 {
		return RunMetrics{}, errors.New("analysis: scenario, records, events and memory budget are required")
	}
	lastByRole := make(map[string]int64)
	for _, event := range input.Events {
		if previous, ok := lastByRole[event.Role]; ok && event.TimeNS < previous {
			return RunMetrics{}, fmt.Errorf("analysis: events for role %q are out of order", event.Role)
		}
		lastByRole[event.Role] = event.TimeNS
	}

	result := RunMetrics{
		Scenario:             input.Scenario.Name,
		StatusIssues:         runtimeInvariantIssues(input.AgentStatus, input.GatewayStatus),
		RuntimeStatusChecked: input.AgentStatus != nil && input.GatewayStatus != nil,
	}
	result.Tasks = taskMetrics(input.Records)
	origin := inferRunStart(input.Records)
	taskByStream, warnings, err := assignTasks(input.Scenario, input.Records, input.Events, origin, input.TaskStreams)
	if err != nil {
		return RunMetrics{}, err
	}
	result.TaskStreams = slices.Clone(input.TaskStreams)
	result.TaskAssignmentWarnings = warnings
	streams := make(map[streamKey]*streamAccumulator)
	state := func(event telemetry.Event) *streamAccumulator {
		key := streamKey{role: event.Role, id: event.StreamID}
		current := streams[key]
		if current == nil {
			current = &streamAccumulator{
				metrics:     StreamMetrics{Role: event.Role, StreamID: event.StreamID, Task: taskByStream[key]},
				windowNanos: make(map[uint64]int64),
			}
			streams[key] = current
		}
		return current
	}

	for _, event := range input.Events {
		switch event.Event {
		case telemetry.EventConnectionBlocked:
			result.Connection.ConnectionBlocked++
		case telemetry.EventStreamBlocked:
			result.Connection.StreamBlocked++
		case telemetry.EventFlowControlViolation:
			result.Connection.FlowControlViolations++
		case telemetry.EventWindowUpdate:
			result.Connection.WindowUpdates++
		}
		if event.StreamID == 0 {
			if event.Event == telemetry.EventWindowUpdate {
				for key, current := range streams {
					if key.role == event.Role && current.blockedSince > 0 {
						current.blockedNanos += event.TimeNS - current.blockedSince
						current.blockedSince = 0
					}
				}
			}
			if seriesEvent(event.Event) {
				result.Series = append(result.Series, SeriesPoint{
					OffsetUS: (event.TimeNS - origin) / 1000, Event: event.Event,
					Role: event.Role, Budget: event.Budget, AgeUS: event.AgeUS, Reason: event.Reason,
				})
			}
			continue
		}
		current := state(event)
		current.advance(event.TimeNS)
		switch event.Event {
		case telemetry.EventStreamOpen:
			if current.start == 0 {
				current.start = event.TimeNS
				current.last = event.TimeNS
			}
			if event.NewWindow > 0 && current.windowCurrent == 0 {
				current.windowCurrent = event.NewWindow
				current.metrics.InitialWindow = event.NewWindow
				current.windowMin = event.NewWindow
				current.windowMax = event.NewWindow
				current.windowLast = event.TimeNS
			}
			current.setLimit(event.Limit)
		case telemetry.EventDataReceived:
			current.metrics.BytesReceived += event.Bytes
			current.setBuffer(event.Buffered)
		case telemetry.EventDataConsumed:
			current.metrics.BytesConsumed += event.Bytes
			current.setBuffer(event.Buffered)
			current.setConsumed(event.Consumed)
			if event.AgeUS > 0 {
				current.ages = append(current.ages, event.AgeUS)
			}
		case telemetry.EventStreamBlocked:
			if current.blockedSince == 0 {
				current.blockedSince = event.TimeNS
			}
		case telemetry.EventWindowUpdate:
			if current.blockedSince > 0 {
				current.blockedNanos += event.TimeNS - current.blockedSince
				current.blockedSince = 0
			}
			if current.windowCurrent == 0 && event.NewWindow > 0 {
				current.windowCurrent = event.NewWindow
				current.windowMin = event.NewWindow
				current.windowMax = event.NewWindow
				current.windowLast = event.TimeNS
			}
			current.setConsumed(event.Consumed)
			current.setLimit(event.Limit)
		case telemetry.EventWindowIncrease:
			current.transitionWindow(event.TimeNS, event.NewWindow, 1)
			current.metrics.WindowIncreases++
		case telemetry.EventWindowDecrease:
			current.transitionWindow(event.TimeNS, event.NewWindow, -1)
			current.metrics.WindowDecreases++
		case telemetry.EventWindowReset:
			direction := 0
			if event.NewWindow < event.OldWindow {
				direction = -1
			}
			current.transitionWindow(event.TimeNS, event.NewWindow, direction)
			current.metrics.WindowResets++
		case telemetry.EventStreamClose:
			if event.TimeNS > current.end {
				current.end = event.TimeNS
			}
			if event.Target != "" {
				current.metrics.Target = event.Target
				current.metrics.ResidualAuthorization = event.Limit
			}
			if current.blockedSince > 0 {
				current.blockedNanos += event.TimeNS - current.blockedSince
				current.blockedSince = 0
			}
		}
		if seriesEvent(event.Event) {
			result.Series = append(result.Series, SeriesPoint{
				OffsetUS: (event.TimeNS - origin) / 1000, Event: event.Event,
				Role: event.Role, StreamID: event.StreamID, Task: current.metrics.Task,
				Buffered: current.buffer, Commitment: current.commitment,
				Window: current.windowCurrent,
				Budget: event.Budget, AgeUS: event.AgeUS, Reason: event.Reason,
			})
		}
	}

	for _, current := range streams {
		current.finish(input.MemoryBudget)
		result.Streams = append(result.Streams, current.metrics)
	}
	slices.SortFunc(result.Streams, func(a, b StreamMetrics) int {
		if role := cmp.Compare(a.Role, b.Role); role != 0 {
			return role
		}
		return cmp.Compare(a.StreamID, b.StreamID)
	})
	slices.SortFunc(result.Series, func(a, b SeriesPoint) int {
		if offset := cmp.Compare(a.OffsetUS, b.OffsetUS); offset != 0 {
			return offset
		}
		if role := cmp.Compare(a.Role, b.Role); role != 0 {
			return role
		}
		return cmp.Compare(a.StreamID, b.StreamID)
	})
	result.Control = combineControl(input.AgentStatus, input.GatewayStatus)
	return result, nil
}

func (s *streamAccumulator) advance(now int64) {
	if s.start == 0 || s.last == 0 || now <= s.last {
		return
	}
	duration := now - s.last
	s.segments = append(s.segments, occupancySegment{value: s.buffer, duration: duration})
	s.metrics.BufferByteSeconds += float64(s.buffer) * float64(duration) / float64(time.Second)
	s.commitmentSegments = append(s.commitmentSegments, occupancySegment{value: s.commitment, duration: duration})
	s.metrics.CommitmentByteSeconds += float64(s.commitment) * float64(duration) / float64(time.Second)
	s.last = now
}

func (s *streamAccumulator) setBuffer(value uint64) {
	s.buffer = value
	if value > s.metrics.PeakBuffered {
		s.metrics.PeakBuffered = value
	}
}

// setLimit and setConsumed take the two halves of E_i from the events that
// carry them; stream_close reports L_i - R_i instead and must not be used here.
func (s *streamAccumulator) setLimit(limit uint64) {
	if limit > s.limit {
		s.limit = limit
	}
	s.recomputeCommitment()
}

func (s *streamAccumulator) setConsumed(consumed uint64) {
	if consumed > s.consumed {
		s.consumed = consumed
	}
	s.recomputeCommitment()
}

func (s *streamAccumulator) recomputeCommitment() {
	if s.limit <= s.consumed {
		s.commitment = 0
		return
	}
	s.commitment = s.limit - s.consumed
	if s.commitment > s.metrics.PeakCommitment {
		s.metrics.PeakCommitment = s.commitment
	}
}

func (s *streamAccumulator) transitionWindow(now int64, window uint64, direction int) {
	if s.windowCurrent > 0 && s.windowLast > 0 && now >= s.windowLast {
		s.windowNanos[s.windowCurrent] += now - s.windowLast
	}
	if direction != 0 && s.lastDirection != 0 && direction != s.lastDirection {
		s.metrics.DirectionChanges++
	}
	if direction != 0 {
		s.lastDirection = direction
	}
	s.windowCurrent = window
	s.windowLast = now
	if s.windowMin == 0 || window < s.windowMin {
		s.windowMin = window
	}
	if window > s.windowMax {
		s.windowMax = window
	}
}

func (s *streamAccumulator) finish(memoryBudget uint64) {
	if s.end == 0 {
		s.end = s.last
	}
	if s.end > s.last {
		s.advance(s.end)
	}
	if s.blockedSince > 0 && s.end > s.blockedSince {
		s.blockedNanos += s.end - s.blockedSince
	}
	if s.windowCurrent > 0 && s.windowLast > 0 && s.end >= s.windowLast {
		s.windowNanos[s.windowCurrent] += s.end - s.windowLast
	}
	activeNanos := s.end - s.start
	if activeNanos > 0 {
		s.metrics.ActiveSeconds = float64(activeNanos) / float64(time.Second)
		s.metrics.MeanBuffered = s.metrics.BufferByteSeconds / s.metrics.ActiveSeconds
		s.metrics.MeanCommitment = s.metrics.CommitmentByteSeconds / s.metrics.ActiveSeconds
		s.metrics.BlockedSeconds = float64(s.blockedNanos) / float64(time.Second)
		s.metrics.BlockedRatio = float64(s.blockedNanos) / float64(activeNanos)
	}
	s.metrics.P95Buffered = weightedOccupancyPercentile(s.segments, 0.95)
	s.metrics.P95Commitment = weightedOccupancyPercentile(s.commitmentSegments, 0.95)
	if memoryBudget > 0 {
		s.metrics.MaxBudgetShare = float64(s.metrics.PeakBuffered) / float64(memoryBudget)
		s.metrics.MaxCommitmentShare = float64(s.metrics.PeakCommitment) / float64(memoryBudget)
	}
	slices.Sort(s.ages)
	s.metrics.MedianQueueAgeUS = intPercentile(s.ages, 0.50)
	s.metrics.P95QueueAgeUS = intPercentile(s.ages, 0.95)
	s.metrics.P99QueueAgeUS = intPercentile(s.ages, 0.99)
	s.metrics.MaxQueueAgeUS = intPercentile(s.ages, 1)
	s.metrics.PeakWindow = s.windowMax
	s.metrics.FinalWindow = s.windowCurrent
	if s.windowMax >= s.windowMin {
		s.metrics.OscillationAmplitude = s.windowMax - s.windowMin
	}
	for window, nanos := range s.windowNanos {
		s.metrics.WindowResidence = append(s.metrics.WindowResidence, WindowResidence{
			Window: window, Seconds: float64(nanos) / float64(time.Second),
		})
	}
	slices.SortFunc(s.metrics.WindowResidence, func(a, b WindowResidence) int {
		return cmp.Compare(a.Window, b.Window)
	})
}

func taskMetrics(records []workload.Record) []TaskMetrics {
	byTask := make(map[string]*TaskMetrics)
	durations := make(map[string][]int64)
	for _, record := range records {
		metric := byTask[record.Task]
		if metric == nil {
			metric = &TaskMetrics{Task: record.Task, Kind: record.Kind}
			byTask[record.Task] = metric
		}
		metric.Operations++
		metric.Bytes += record.Bytes
		if record.DurationUS > 0 && record.Error == "" {
			metric.ActiveSeconds += float64(record.DurationUS) / 1_000_000
		}
		switch {
		case record.Error != "":
			metric.Failures++
		case record.Censored:
			metric.Censored++
		default:
			metric.Completed++
			durations[record.Task] = append(durations[record.Task], record.DurationUS)
		}
	}
	out := make([]TaskMetrics, 0, len(byTask))
	for task, metric := range byTask {
		if metric.ActiveSeconds > 0 {
			metric.GoodputBitsPerSecond = float64(metric.Bytes) * 8 / metric.ActiveSeconds
		}
		values := durations[task]
		slices.Sort(values)
		metric.MedianDurationUS = intPercentile(values, 0.50)
		metric.P95DurationUS = intPercentile(values, 0.95)
		metric.P99DurationUS = intPercentile(values, 0.99)
		metric.MaxDurationUS = intPercentile(values, 1)
		out = append(out, *metric)
	}
	slices.SortFunc(out, func(a, b TaskMetrics) int { return cmp.Compare(a.Task, b.Task) })
	return out
}

func inferRunStart(records []workload.Record) int64 {
	starts := make([]int64, 0, len(records))
	for _, record := range records {
		if record.TimeNS > 0 {
			starts = append(starts, record.TimeNS-record.OffsetUS*1000)
		}
	}
	if len(starts) == 0 {
		return 0
	}
	slices.Sort(starts)
	return starts[len(starts)/2]
}

func assignTasksBySchedule(scenario *workload.Scenario, records []workload.Record, events []telemetry.Event,
	runStart int64) map[streamKey]string {
	if runStart == 0 {
		return nil
	}
	type expected struct {
		task string
		role string
		at   int64
	}
	var expectedStreams []expected
	for _, task := range scenario.Tasks {
		role := receiveRole(task.Kind)
		if role == "" {
			continue
		}
		if task.Kind == workload.KindRequests {
			for _, record := range records {
				if record.Task == task.Name {
					expectedStreams = append(expectedStreams, expected{task: task.Name, role: role, at: record.TimeNS})
				}
			}
			continue
		}
		expectedStreams = append(expectedStreams, expected{
			task: task.Name, role: role, at: runStart + int64(time.Duration(task.Start)),
		})
	}
	type candidate struct {
		id   uint32
		role string
		at   int64
	}
	var candidates []candidate
	for _, event := range events {
		if event.Event == telemetry.EventStreamOpen {
			candidates = append(candidates, candidate{id: event.StreamID, role: event.Role, at: event.TimeNS})
		}
	}
	slices.SortFunc(expectedStreams, func(a, b expected) int { return cmp.Compare(a.at, b.at) })
	assigned := make(map[streamKey]string)
	used := make(map[streamKey]bool)
	for _, want := range expectedStreams {
		best, bestDelta := -1, int64(math.MaxInt64)
		for i, candidate := range candidates {
			key := streamKey{role: candidate.role, id: candidate.id}
			if used[key] || candidate.role != want.role {
				continue
			}
			delta := candidate.at - want.at
			if delta < 0 {
				delta = -delta
			}
			if delta < bestDelta {
				best, bestDelta = i, delta
			}
		}
		if best >= 0 {
			key := streamKey{role: candidates[best].role, id: candidates[best].id}
			assigned[key] = want.task
			used[key] = true
		}
	}
	return assigned
}

func seriesEvent(event string) bool {
	switch event {
	case telemetry.EventStreamOpen, telemetry.EventStreamClose,
		telemetry.EventDataReceived, telemetry.EventDataConsumed,
		telemetry.EventStreamBlocked, telemetry.EventConnectionBlocked,
		telemetry.EventWindowUpdate, telemetry.EventWindowIncrease,
		telemetry.EventWindowDecrease, telemetry.EventWindowReset:
		return true
	default:
		return false
	}
}

func receiveRole(kind workload.Kind) string {
	switch kind {
	case workload.KindBulk, workload.KindSlowDownload, workload.KindRequests,
		workload.KindInteractive, workload.KindSSH:
		return "agent"
	case workload.KindUpload, workload.KindSink, workload.KindBursty:
		return "gateway"
	default:
		return ""
	}
}

func weightedOccupancyPercentile(segments []occupancySegment, q float64) uint64 {
	var total int64
	for _, segment := range segments {
		if segment.duration > 0 {
			total += segment.duration
		}
	}
	if total == 0 {
		return 0
	}
	sort.Slice(segments, func(i, j int) bool { return segments[i].value < segments[j].value })
	target := int64(math.Ceil(float64(total) * q))
	var cumulative int64
	for _, segment := range segments {
		cumulative += segment.duration
		if cumulative >= target {
			return segment.value
		}
	}
	return segments[len(segments)-1].value
}

func intPercentile(sorted []int64, q float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(q*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func combineControl(statuses ...*StatusSnapshot) ControlMetrics {
	var result ControlMetrics
	for _, status := range statuses {
		if status == nil {
			continue
		}
		counter := status.Counters
		result.DataBytes += counter.TxDataBytes
		result.ControlBytes += counter.TxControlBytes
		result.ControlFrames += counter.TxControlFrames
		result.MaxStreamData += counter.MaxStreamData
		result.MaxData += counter.MaxData
		result.StreamBlocked += counter.StreamBlocked
		result.ConnectionBlocked += counter.ConnectionBlocked
	}
	wireBytes := result.DataBytes + result.ControlBytes
	if wireBytes > 0 {
		result.ControlByteFraction = float64(result.ControlBytes) / float64(wireBytes)
	}
	if result.DataBytes > 0 {
		result.ControlFramesPerMiB = float64(result.ControlFrames) / (float64(result.DataBytes) / (1 << 20))
	}
	return result
}

// LoadStatus keeps the last counters and first invariant failure in the log.
func LoadStatus(r io.Reader) (StatusSnapshot, error) {
	var status StatusSnapshot
	seen, snapshot := false, false
	err := scanJSONLines(r, func(line []byte) error {
		var record struct {
			Counters           *telemetry.Snapshot `json:"counters"`
			InvariantViolation string              `json:"invariant_violation"`
		}
		if err := jsonUnmarshal(line, &record); err != nil {
			return err
		}
		seen = true
		if record.Counters != nil {
			status.Counters = *record.Counters
			snapshot = true
		}
		if status.InvariantViolation == "" {
			status.InvariantViolation = record.InvariantViolation
		}
		return nil
	})
	if err != nil {
		return StatusSnapshot{}, err
	}
	if !seen {
		return StatusSnapshot{}, errors.New("analysis: status log is empty")
	}
	if !snapshot && status.InvariantViolation == "" {
		return StatusSnapshot{}, errors.New("analysis: status log has no complete snapshot")
	}
	return status, nil
}

func jsonUnmarshal(data []byte, value any) error {
	return json.Unmarshal(data, value)
}
