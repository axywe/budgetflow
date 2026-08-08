package experiment

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// RSSSample is one resident-set observation of the measured processes.
//
// RSS is a supporting system metric only. It is not a measurement of the
// protocol-level commitment the thesis studies, and nothing in the flow
// controller is instrumented to produce it: the harness reads /proc from
// outside, so the measured binaries stay byte-identical.
type RSSSample struct {
	TimeNS int64             `json:"time_ns"`
	Bytes  map[string]uint64 `json:"bytes"`
}

// ProcessRSS returns the resident set of every named process, summed over the
// matching processes. names maps a label to the executable path to match.
func ProcessRSS(procRoot string, names map[string]string) (map[string]uint64, error) {
	entries, err := os.ReadDir(procRoot)
	if err != nil {
		return nil, err
	}
	out := make(map[string]uint64, len(names))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(procRoot, entry.Name(), "cmdline"))
		if err != nil {
			continue // the process exited between the listing and the read
		}
		command := strings.ReplaceAll(string(raw), "\x00", " ")
		for label, executable := range names {
			if !strings.Contains(command, executable) {
				continue
			}
			bytes, err := readRSSBytes(filepath.Join(procRoot, entry.Name(), "status"))
			if err != nil {
				continue
			}
			out[label] += bytes
		}
	}
	return out, nil
}

// ParseRSSBytes reads VmRSS from the contents of a Linux /proc/<pid>/status.
func ParseRSSBytes(text string) (uint64, error) {
	scanner := bufio.NewScanner(strings.NewReader(text))
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 {
			return 0, errors.New("experiment: malformed VmRSS line")
		}
		value, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, fmt.Errorf("experiment: invalid VmRSS %q: %w", fields[1], err)
		}
		switch strings.ToLower(fields[2]) {
		case "kb":
			return value * 1024, nil
		default:
			return 0, fmt.Errorf("experiment: unsupported VmRSS unit %q", fields[2])
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, err
	}
	return 0, errors.New("experiment: VmRSS not found")
}

// SampleRSS writes the resident set of the named processes to path until ctx
// ends. The first record is the pre-workload baseline.
func SampleRSS(ctx context.Context, path string, interval time.Duration, names map[string]string) error {
	if interval <= 0 {
		interval = time.Second
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	encoder := json.NewEncoder(file)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-ticker.C:
			bytes, err := ProcessRSS("/proc", names)
			if err != nil {
				return err
			}
			if err := encoder.Encode(RSSSample{TimeNS: now.UnixNano(), Bytes: bytes}); err != nil {
				return err
			}
		}
	}
}

// WriteRSSBaseline records one sample taken before the measured workload
// starts, so later samples can be reported relative to it.
func WriteRSSBaseline(path string, names map[string]string) error {
	bytes, err := ProcessRSS("/proc", names)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	return json.NewEncoder(file).Encode(RSSSample{TimeNS: time.Now().UnixNano(), Bytes: bytes})
}

// rssTargets names the processes whose memory is worth attributing.
func rssTargets(binDir string) map[string]string {
	names := make(map[string]string, 5)
	for _, name := range []string{"agent", "gateway", "workload", "demo-server", "slow-sink"} {
		names[name] = filepath.Join(binDir, name)
	}
	return names
}

func readRSSBytes(path string) (uint64, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	return ParseRSSBytes(string(raw))
}
