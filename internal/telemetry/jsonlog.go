package telemetry

import (
	"bufio"
	"encoding/json"
	"io"
	"os"
	"sync"
	"time"
)

// JSONLogger writes events as JSON Lines.
//
// Records are buffered and flushed periodically so that logging does not sit on
// the fast path of the flow controller. Dropped records are counted instead of
// blocking the caller, and the drop count is reported by Dropped.
type JSONLogger struct {
	nowFn func() time.Time

	mu      sync.Mutex
	w       *bufio.Writer
	closer  io.Closer
	enc     *json.Encoder
	dropped uint64
	closed  bool

	defaults Event
}

// NewJSONLogger writes events to w. If w implements io.Closer it is closed by
// Close.
func NewJSONLogger(w io.Writer, defaults Event) *JSONLogger {
	bw := bufio.NewWriterSize(w, 64<<10)
	l := &JSONLogger{
		nowFn:    time.Now,
		w:        bw,
		enc:      json.NewEncoder(bw),
		defaults: defaults,
	}
	if c, ok := w.(io.Closer); ok {
		l.closer = c
	}
	return l
}

// NewFileLogger creates or truncates path and writes the event log to it.
func NewFileLogger(path string, defaults Event) (*JSONLogger, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return nil, err
	}
	return NewJSONLogger(f, defaults), nil
}

// SetClock overrides the timestamp source; used by deterministic tests.
func (l *JSONLogger) SetClock(now func() time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.nowFn = now
}

// Record appends one event to the log.
func (l *JSONLogger) Record(e Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		l.dropped++
		return
	}
	if e.TimeNS == 0 {
		e.TimeNS = l.nowFn().UnixNano()
	}
	if e.Policy == "" {
		e.Policy = l.defaults.Policy
	}
	if e.Role == "" {
		e.Role = l.defaults.Role
	}
	if err := l.enc.Encode(&e); err != nil {
		l.dropped++
	}
}

// Dropped reports how many events could not be written.
func (l *JSONLogger) Dropped() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.dropped
}

// Flush writes buffered records to the underlying writer.
func (l *JSONLogger) Flush() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Flush()
}

// Close flushes the log and closes the underlying file.
func (l *JSONLogger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	err := l.w.Flush()
	if l.closer != nil {
		if cerr := l.closer.Close(); err == nil {
			err = cerr
		}
	}
	return err
}
