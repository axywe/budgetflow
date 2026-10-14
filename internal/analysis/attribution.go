package analysis

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"

	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/workload"
)

// TaskStreamMapping supplies an independently verified receiving-stream identity.
type TaskStreamMapping struct {
	Role     string `json:"role"`
	StreamID uint32 `json:"stream_id"`
	Task     string `json:"task"`
}

// LoadTaskStreams reads a bounded, strict JSON array of receiving-stream identities.
func LoadTaskStreams(r io.Reader) ([]TaskStreamMapping, error) {
	const maxMappingBytes = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(r, maxMappingBytes+1))
	if err != nil {
		return nil, fmt.Errorf("analysis: read task-stream mapping: %w", err)
	}
	if len(raw) > maxMappingBytes {
		return nil, errors.New("analysis: task-stream mapping exceeds 1 MiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var mappings []TaskStreamMapping
	if err := decoder.Decode(&mappings); err != nil {
		return nil, fmt.Errorf("analysis: decode task-stream mapping: %w", err)
	}
	if len(mappings) == 0 {
		return nil, errors.New("analysis: task-stream mapping is empty")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("analysis: task-stream mapping must contain one JSON array")
	}
	return mappings, nil
}

func assignTasks(scenario *workload.Scenario, records []workload.Record, events []telemetry.Event,
	runStart int64, mappings []TaskStreamMapping) (map[streamKey]string, []string, error) {
	assigned := assignTasksBySchedule(scenario, records, events, runStart)
	if assigned == nil {
		assigned = make(map[streamKey]string)
	}
	tasks := make(map[string]workload.Task)
	for _, task := range scenario.Tasks {
		tasks[task.Name] = task
	}
	opened := make(map[streamKey]bool)
	for _, event := range events {
		if event.Event == telemetry.EventStreamOpen {
			opened[streamKey{role: event.Role, id: event.StreamID}] = true
		}
	}
	explicit := make(map[streamKey]string)
	mappedTasks := make(map[string]int)
	for _, mapping := range mappings {
		key := streamKey{role: mapping.Role, id: mapping.StreamID}
		task, ok := tasks[mapping.Task]
		if !ok {
			return nil, nil, fmt.Errorf("analysis: mapped task %q is absent from the scenario", mapping.Task)
		}
		if receiveRole(task.Kind) == "" || mapping.Role != receiveRole(task.Kind) {
			return nil, nil, fmt.Errorf("analysis: mapped task %q has incompatible receiver role %q", mapping.Task, mapping.Role)
		}
		if mapping.StreamID == 0 || !opened[key] {
			return nil, nil, fmt.Errorf("analysis: mapped stream %s/%d has no stream_open event", mapping.Role, mapping.StreamID)
		}
		if _, ok := explicit[key]; ok {
			return nil, nil, fmt.Errorf("analysis: duplicate mapping for stream %s/%d", mapping.Role, mapping.StreamID)
		}
		if mappedTasks[mapping.Task] > 0 && task.Kind != workload.KindRequests {
			return nil, nil, fmt.Errorf("analysis: persistent task %q is mapped to multiple streams", mapping.Task)
		}
		explicit[key] = mapping.Task
		mappedTasks[mapping.Task]++
	}

	// Simultaneous goroutines need not open their streams in scenario order.
	ambiguous := make(map[string]bool)
	for i, a := range scenario.Tasks {
		if receiveRole(a.Kind) == "" || a.Kind == workload.KindRequests {
			continue
		}
		for _, b := range scenario.Tasks[i+1:] {
			if b.Kind == workload.KindRequests || a.Start != b.Start || receiveRole(a.Kind) != receiveRole(b.Kind) {
				continue
			}
			if !equivalentTasks(a, b) {
				ambiguous[a.Name] = true
				ambiguous[b.Name] = true
			}
		}
	}
	for name := range ambiguous {
		if mappedTasks[name] == 0 {
			continue
		}
		for other := range ambiguous {
			if tasks[name].Start == tasks[other].Start && receiveRole(tasks[name].Kind) == receiveRole(tasks[other].Kind) && mappedTasks[other] == 0 {
				return nil, nil, fmt.Errorf("analysis: task-stream mapping is incomplete for simultaneous tasks; task %q is missing", other)
			}
		}
	}
	for key, task := range assigned {
		if ambiguous[task] || (mappedTasks[task] > 0 && tasks[task].Kind != workload.KindRequests) {
			delete(assigned, key)
		}
	}
	for key, task := range explicit {
		assigned[key] = task
	}
	var unresolved []string
	for task := range ambiguous {
		if mappedTasks[task] == 0 {
			unresolved = append(unresolved, task)
		}
	}
	slices.Sort(unresolved)
	var warnings []string
	if len(unresolved) > 0 {
		warnings = append(warnings, fmt.Sprintf("simultaneous distinct tasks have no verified stream identity: %v; supply a task-stream mapping", unresolved))
	}
	return assigned, warnings, nil
}

func equivalentTasks(a, b workload.Task) bool {
	a.Name, b.Name = "", ""
	return reflect.DeepEqual(a, b)
}
