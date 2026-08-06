package telemetry

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// closableBuffer lets the test observe that the logger closed its sink.
type closableBuffer struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	closed bool
}

func (b *closableBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *closableBuffer) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return nil
}

func (b *closableBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func decodeLines(t *testing.T, raw string) []Event {
	t.Helper()
	var events []Event
	dec := json.NewDecoder(bytes.NewReader([]byte(raw)))
	for dec.More() {
		var e Event
		if err := dec.Decode(&e); err != nil {
			t.Fatalf("decode event log: %v", err)
		}
		events = append(events, e)
	}
	return events
}

func TestJSONLoggerAppliesDefaultsAndTimestamps(t *testing.T) {
	sink := &closableBuffer{}
	logger := NewJSONLogger(sink, Event{Policy: "adaptive", Role: "gateway"})
	fixed := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	logger.SetClock(func() time.Time { return fixed })

	logger.Record(Event{Event: EventWindowIncrease, StreamID: 5, OldWindow: 64, NewWindow: 128})
	logger.Record(Event{Event: EventStreamOpen, StreamID: 7, Policy: "static-small", Role: "agent"})
	if err := logger.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	events := decodeLines(t, sink.String())
	if len(events) != 2 {
		t.Fatalf("logged %d events, want 2", len(events))
	}
	if events[0].Policy != "adaptive" || events[0].Role != "gateway" {
		t.Fatalf("defaults not applied: %+v", events[0])
	}
	if events[0].TimeNS != fixed.UnixNano() {
		t.Fatalf("timestamp = %d, want %d", events[0].TimeNS, fixed.UnixNano())
	}
	if events[1].Policy != "static-small" || events[1].Role != "agent" {
		t.Fatalf("explicit fields were overwritten: %+v", events[1])
	}
	if events[0].NewWindow != 128 || events[0].StreamID != 5 {
		t.Fatalf("payload lost: %+v", events[0])
	}
}

func TestJSONLoggerCloseIsIdempotentAndDropsLateEvents(t *testing.T) {
	sink := &closableBuffer{}
	logger := NewJSONLogger(sink, Event{})
	logger.Record(Event{Event: EventStreamOpen})

	if err := logger.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if !sink.closed {
		t.Fatal("the underlying sink was not closed")
	}
	if err := logger.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}

	logger.Record(Event{Event: EventStreamClose})
	if got := logger.Dropped(); got != 1 {
		t.Fatalf("dropped = %d, want 1", got)
	}
	if n := len(decodeLines(t, sink.String())); n != 1 {
		t.Fatalf("logged %d events after close, want 1", n)
	}
}

func TestFileLoggerWritesToDisk(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	logger, err := NewFileLogger(path, Event{Policy: "growth-only"})
	if err != nil {
		t.Fatalf("new file logger: %v", err)
	}
	logger.Record(Event{Event: EventRTTSample, SRTTUS: 1234})
	if err := logger.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	events := decodeLines(t, string(raw))
	if len(events) != 1 || events[0].SRTTUS != 1234 || events[0].Policy != "growth-only" {
		t.Fatalf("file contents: %q", raw)
	}
}

func TestFileLoggerReportsAnUnusablePath(t *testing.T) {
	if _, err := NewFileLogger(filepath.Join(t.TempDir(), "missing", "events.jsonl"), Event{}); err == nil {
		t.Fatal("an unwritable path must be reported")
	}
}

func TestJSONLoggerIsSafeForConcurrentUse(t *testing.T) {
	sink := &closableBuffer{}
	logger := NewJSONLogger(sink, Event{})

	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(id uint32) {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				logger.Record(Event{Event: EventDataConsumed, StreamID: id, Bytes: uint64(i)})
			}
		}(uint32(w + 1))
	}
	wg.Wait()
	if err := logger.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if n := len(decodeLines(t, sink.String())); n != 400 {
		t.Fatalf("logged %d events, want 400", n)
	}
}

func TestCountersSnapshotAndOverhead(t *testing.T) {
	c := &Counters{}
	c.TxControlBytes.Add(2048)
	c.TxControlFrames.Add(64)
	c.RxDataBytes.Add(4 << 20)
	c.MaxStreamData.Add(3)
	c.StreamsOpened.Add(2)

	snap := c.Snapshot()
	if snap.TxControlBytes != 2048 || snap.RxDataBytes != 4<<20 || snap.MaxStreamData != 3 {
		t.Fatalf("snapshot: %+v", snap)
	}
	if got := snap.ControlBytesPerMiB(); got != 512 {
		t.Fatalf("control bytes per MiB = %v, want 512", got)
	}
	if got := (Snapshot{}).ControlBytesPerMiB(); got != 0 {
		t.Fatalf("overhead without payload = %v, want 0", got)
	}
}

func TestCountersWrapCountsWindowChanges(t *testing.T) {
	c := &Counters{}
	sink := &closableBuffer{}
	inner := NewJSONLogger(sink, Event{})
	recorder := c.Wrap(inner)

	recorder.Record(Event{Event: EventWindowIncrease})
	recorder.Record(Event{Event: EventWindowIncrease})
	recorder.Record(Event{Event: EventWindowDecrease})
	recorder.Record(Event{Event: EventWindowReset})
	recorder.Record(Event{Event: EventDataReceived})
	if err := recorder.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	snap := c.Snapshot()
	if snap.WindowIncreases != 2 || snap.WindowDecreases != 1 || snap.WindowResets != 1 {
		t.Fatalf("window counters: %+v", snap)
	}
	if n := len(decodeLines(t, sink.String())); n != 5 {
		t.Fatalf("forwarded %d events, want 5", n)
	}
	if !sink.closed {
		t.Fatal("Close was not forwarded to the inner recorder")
	}
}

func TestWrapWithoutInnerRecorderStillCounts(t *testing.T) {
	c := &Counters{}
	recorder := c.Wrap(nil)
	recorder.Record(Event{Event: EventWindowIncrease})
	if err := recorder.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := c.Snapshot().WindowIncreases; got != 1 {
		t.Fatalf("window increases = %d, want 1", got)
	}
}

func TestNopRecorderDiscardsEverything(t *testing.T) {
	r := Nop()
	r.Record(Event{Event: EventStreamOpen})
	if err := r.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
