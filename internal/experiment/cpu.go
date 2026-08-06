package experiment

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
)

// CPUStat is one aggregate line from Linux /proc/stat.
type CPUStat struct {
	Total uint64
	Idle  uint64
}

// CPUSample is one whole-host utilisation sample written beside a run.
type CPUSample struct {
	TimeNS      int64   `json:"time_ns"`
	BusyPercent float64 `json:"busy_percent"`
}

// ParseCPUStat reads the aggregate CPU counters from Linux /proc/stat.
func ParseCPUStat(r io.Reader) (CPUStat, error) {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) == 0 || fields[0] != "cpu" {
			continue
		}
		if len(fields) < 5 {
			return CPUStat{}, errors.New("experiment: aggregate CPU line has too few counters")
		}
		values := make([]uint64, 0, len(fields)-1)
		for _, field := range fields[1:] {
			value, err := strconv.ParseUint(field, 10, 64)
			if err != nil {
				return CPUStat{}, fmt.Errorf("experiment: invalid CPU counter %q: %w", field, err)
			}
			values = append(values, value)
		}
		var total uint64
		for _, value := range values {
			total += value
		}
		idle := values[3]
		if len(values) > 4 {
			idle += values[4]
		}
		return CPUStat{Total: total, Idle: idle}, nil
	}
	if err := scanner.Err(); err != nil {
		return CPUStat{}, err
	}
	return CPUStat{}, errors.New("experiment: aggregate CPU line not found")
}

// BusyPercent computes aggregate utilisation between two samples.
func BusyPercent(before, after CPUStat) float64 {
	if after.Total <= before.Total || after.Idle < before.Idle {
		return 0
	}
	total := after.Total - before.Total
	idle := after.Idle - before.Idle
	if idle >= total {
		return 0
	}
	return float64(total-idle) / float64(total) * 100
}

// SampleCPU writes whole-host utilisation to path until ctx ends.
func SampleCPU(ctx context.Context, path string, interval time.Duration) error {
	if interval <= 0 {
		interval = time.Second
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	encoder := json.NewEncoder(file)

	previous, err := readCPUStat("/proc/stat")
	if err != nil {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-ticker.C:
			current, err := readCPUStat("/proc/stat")
			if err != nil {
				return err
			}
			if err := encoder.Encode(CPUSample{
				TimeNS: now.UnixNano(), BusyPercent: BusyPercent(previous, current),
			}); err != nil {
				return err
			}
			previous = current
		}
	}
}

func readCPUStat(path string) (CPUStat, error) {
	file, err := os.Open(path)
	if err != nil {
		return CPUStat{}, err
	}
	defer file.Close()
	return ParseCPUStat(file)
}
