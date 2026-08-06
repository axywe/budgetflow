package workload

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestRecorderWritesOneJSONLinePerOperation(t *testing.T) {
	var buf bytes.Buffer
	rec := NewRecorder(&buf, Record{Scenario: "main", Policy: "adaptive"})

	rec.Record(Record{Task: "bulk", Kind: string(KindBulk), DurationUS: 120, Bytes: 4096})
	rec.Record(Record{Task: "ssh", Kind: string(KindInteractive), Sequence: 2, Error: "reset"})
	if err := rec.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("lines = %d, want 2", len(lines))
	}

	var first Record
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if first.Scenario != "main" || first.Policy != "adaptive" {
		t.Errorf("defaults not applied: %+v", first)
	}
	if first.TimeNS == 0 {
		t.Error("time_ns = 0, want the record to be timestamped")
	}
	if first.Bytes != 4096 {
		t.Errorf("bytes = %d, want 4096", first.Bytes)
	}

	var second Record
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if second.Error != "reset" {
		t.Errorf("error = %q, want %q", second.Error, "reset")
	}
}

func TestRecorderIsSafeAfterClose(t *testing.T) {
	var buf bytes.Buffer
	rec := NewRecorder(&buf, Record{})
	if err := rec.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	rec.Record(Record{Task: "late"})
	if err := rec.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if strings.Contains(buf.String(), "late") {
		t.Fatal("a record was written after Close")
	}
}

func TestSummarize(t *testing.T) {
	records := []Record{
		{Task: "req", Kind: string(KindRequests), DurationUS: 300, Bytes: 100},
		{Task: "req", Kind: string(KindRequests), DurationUS: 100, Bytes: 100},
		{Task: "req", Kind: string(KindRequests), DurationUS: 200, Bytes: 100},
		{Task: "req", Kind: string(KindRequests), DurationUS: 900, Error: "timeout"},
		{Task: "bulk", Kind: string(KindBulk), DurationUS: 1000, Bytes: 1 << 20, Censored: true},
	}

	got := Summarize(records)
	if len(got) != 2 {
		t.Fatalf("summaries = %d, want 2", len(got))
	}
	if got[0].Task != "bulk" || got[1].Task != "req" {
		t.Fatalf("summaries not sorted by task: %+v", got)
	}

	req := got[1]
	if req.Count != 4 {
		t.Errorf("count = %d, want 4", req.Count)
	}
	if req.Errors != 1 {
		t.Errorf("errors = %d, want 1", req.Errors)
	}
	if req.Bytes != 300 {
		t.Errorf("bytes = %d, want 300", req.Bytes)
	}
	// Percentiles are taken over successful operations only; a failed
	// operation has no meaningful completion time.
	if req.MedianUS != 200 {
		t.Errorf("median = %d, want 200", req.MedianUS)
	}
	if req.P95US != 300 {
		t.Errorf("p95 = %d, want 300", req.P95US)
	}
	if req.MaxUS != 300 {
		t.Errorf("max = %d, want 300", req.MaxUS)
	}
	bulk := got[0]
	if bulk.Censored != 1 || bulk.Errors != 0 {
		t.Errorf("bulk summary = %+v, want one censored operation and no failure", bulk)
	}
	if bulk.MedianUS != 0 {
		t.Errorf("bulk median = %d, want no completion-time percentile for censored data", bulk.MedianUS)
	}
}

func TestSummarizeWithoutSuccessfulOperations(t *testing.T) {
	got := Summarize([]Record{{Task: "a", DurationUS: 5, Error: "refused"}})
	if len(got) != 1 {
		t.Fatalf("summaries = %d, want 1", len(got))
	}
	if got[0].Count != 1 || got[0].Errors != 1 {
		t.Fatalf("summary = %+v, want one failed operation", got[0])
	}
	if got[0].MedianUS != 0 || got[0].P95US != 0 {
		t.Fatalf("summary = %+v, want zero percentiles", got[0])
	}
}

func TestSummaryString(t *testing.T) {
	s := TaskSummary{Task: "bulk", Kind: string(KindBulk), Count: 1, Censored: 1, Bytes: 1 << 20, MedianUS: int64(time.Second / time.Microsecond)}
	text := s.String()
	for _, want := range []string{"bulk", "censored=1"} {
		if !strings.Contains(text, want) {
			t.Errorf("summary %q missing %q", text, want)
		}
	}
}
