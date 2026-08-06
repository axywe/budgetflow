package analysis

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"

	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/workload"
)

const maxJSONLine = 1 << 20

// LoadRecords reads workload records from one JSON Lines stream.
func LoadRecords(r io.Reader) ([]workload.Record, error) {
	var records []workload.Record
	err := scanJSONLines(r, func(line []byte) error {
		var record workload.Record
		if err := json.Unmarshal(line, &record); err != nil {
			return err
		}
		if record.Task == "" {
			return fmt.Errorf("record has no task")
		}
		records = append(records, record)
		return nil
	})
	return records, err
}

// LoadEvents reads and combines tunnel events from JSON Lines streams.
func LoadEvents(readers ...io.Reader) ([]telemetry.Event, error) {
	var events []telemetry.Event
	for source, r := range readers {
		err := scanJSONLines(r, func(line []byte) error {
			var event telemetry.Event
			if err := json.Unmarshal(line, &event); err != nil {
				return err
			}
			if event.Event == "" {
				return fmt.Errorf("event has no name")
			}
			events = append(events, event)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("event source %d: %w", source+1, err)
		}
	}
	return events, nil
}

// LoadCPU reads whole-host CPU utilisation samples from a JSON Lines stream.
func LoadCPU(r io.Reader) ([]CPUSample, error) {
	var samples []CPUSample
	err := scanJSONLines(r, func(line []byte) error {
		var sample CPUSample
		if err := json.Unmarshal(line, &sample); err != nil {
			return err
		}
		if math.IsNaN(sample.BusyPercent) || math.IsInf(sample.BusyPercent, 0) ||
			sample.BusyPercent < 0 || sample.BusyPercent > 100 {
			return fmt.Errorf("CPU busy percent %.3f is outside 0..100", sample.BusyPercent)
		}
		samples = append(samples, sample)
		return nil
	})
	return samples, err
}

func scanJSONLines(r io.Reader, consume func([]byte) error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 4096), maxJSONLine)
	line := 0
	for scanner.Scan() {
		line++
		if len(scanner.Bytes()) == 0 {
			continue
		}
		if err := consume(scanner.Bytes()); err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return nil
}
