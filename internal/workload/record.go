package workload

import (
	"bufio"
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"time"
)

// Record is one completed application operation. Completion times are measured
// here rather than in the tunnel: only the client knows when a request is
// finished from the application's point of view.
type Record struct {
	TimeNS   int64  `json:"time_ns"`
	Scenario string `json:"scenario,omitempty"`
	Policy   string `json:"policy,omitempty"`
	Task     string `json:"task"`
	Kind     string `json:"kind,omitempty"`
	Sequence int    `json:"sequence,omitempty"`

	// OffsetUS is the start of the operation relative to the start of the run,
	// which is what aligns a record with the tunnel event log.
	OffsetUS   int64 `json:"offset_us"`
	DurationUS int64 `json:"duration_us"`
	Bytes      int64 `json:"bytes,omitempty"`

	Censored bool   `json:"censored,omitempty"`
	Error    string `json:"error,omitempty"`
}

// Recorder receives operation records. Implementations must be safe for
// concurrent use: every task reports from its own goroutine.
type Recorder interface {
	Record(Record)
	Close() error
}

// JSONLRecorder writes records as JSON Lines.
type JSONLRecorder struct {
	nowFn func() time.Time

	mu       sync.Mutex
	w        *bufio.Writer
	closer   io.Closer
	enc      *json.Encoder
	defaults Record
	closed   bool
}

// NewRecorder writes records to w, filling in the scenario and policy of
// defaults. If w implements io.Closer it is closed by Close.
func NewRecorder(w io.Writer, defaults Record) *JSONLRecorder {
	bw := bufio.NewWriterSize(w, 32<<10)
	r := &JSONLRecorder{
		nowFn:    time.Now,
		w:        bw,
		enc:      json.NewEncoder(bw),
		defaults: defaults,
	}
	if c, ok := w.(io.Closer); ok {
		r.closer = c
	}
	return r
}

// NewFileRecorder creates or truncates path and writes the records to it.
func NewFileRecorder(path string, defaults Record) (*JSONLRecorder, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	return NewRecorder(f, defaults), nil
}

// Record appends one operation.
func (r *JSONLRecorder) Record(rec Record) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	if rec.TimeNS == 0 {
		rec.TimeNS = r.nowFn().UnixNano()
	}
	if rec.Scenario == "" {
		rec.Scenario = r.defaults.Scenario
	}
	if rec.Policy == "" {
		rec.Policy = r.defaults.Policy
	}
	_ = r.enc.Encode(&rec)
}

// Close flushes the records and closes the underlying file.
func (r *JSONLRecorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	err := r.w.Flush()
	if r.closer != nil {
		if cerr := r.closer.Close(); err == nil {
			err = cerr
		}
	}
	return err
}

// TaskSummary aggregates the operations of one task, so that a run can be
// checked at a glance before the offline analysis runs.
type TaskSummary struct {
	Task     string `json:"task"`
	Kind     string `json:"kind,omitempty"`
	Count    int    `json:"count"`
	Censored int    `json:"censored"`
	Errors   int    `json:"errors"`
	Bytes    int64  `json:"bytes"`
	MedianUS int64  `json:"median_us"`
	P95US    int64  `json:"p95_us"`
	MaxUS    int64  `json:"max_us"`
}

// String renders the summary as one console line.
func (s TaskSummary) String() string {
	return fmt.Sprintf("%-16s %-12s count=%d censored=%d errors=%d bytes=%d median=%s p95=%s max=%s",
		s.Task, s.Kind, s.Count, s.Censored, s.Errors, s.Bytes,
		time.Duration(s.MedianUS)*time.Microsecond,
		time.Duration(s.P95US)*time.Microsecond,
		time.Duration(s.MaxUS)*time.Microsecond)
}

// Summarize aggregates records per task. Percentiles cover the successful
// operations only, because a failed operation has no completion time.
func Summarize(records []Record) []TaskSummary {
	type bucket struct {
		summary   TaskSummary
		durations []int64
	}
	buckets := make(map[string]*bucket)
	for _, r := range records {
		b := buckets[r.Task]
		if b == nil {
			b = &bucket{summary: TaskSummary{Task: r.Task, Kind: r.Kind}}
			buckets[r.Task] = b
		}
		b.summary.Count++
		b.summary.Bytes += r.Bytes
		if r.Error != "" {
			b.summary.Errors++
			continue
		}
		if r.Censored {
			b.summary.Censored++
			continue
		}
		b.durations = append(b.durations, r.DurationUS)
	}

	out := make([]TaskSummary, 0, len(buckets))
	for _, b := range buckets {
		slices.Sort(b.durations)
		b.summary.MedianUS = percentile(b.durations, 0.50)
		b.summary.P95US = percentile(b.durations, 0.95)
		b.summary.MaxUS = percentile(b.durations, 1)
		out = append(out, b.summary)
	}
	slices.SortFunc(out, func(a, b TaskSummary) int { return cmp.Compare(a.Task, b.Task) })
	return out
}

// percentile returns the nearest-rank percentile of a sorted slice.
func percentile(sorted []int64, q float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(q*float64(len(sorted)-1) + 0.5)
	return sorted[rank]
}
