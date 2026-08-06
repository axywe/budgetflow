package testutil

import (
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"syscall"
	"time"
)

// Pipe returns a synchronous in-memory connection pair. It is enough to drive
// a whole tunnel connection in a unit test, because the tunnel keeps exactly
// one reader and one writer per connection.
func Pipe() (net.Conn, net.Conn) { return net.Pipe() }

// ErrListenNotPermitted reports that the environment refuses to bind a
// listening socket. Sandboxes do that, and a test that needs a real socket
// should skip instead of failing there.
var ErrListenNotPermitted = errors.New("testutil: binding a listener is not permitted")

// ListenLocal binds a loopback listener on an arbitrary free port.
func ListenLocal() (net.Listener, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err == nil {
		return l, nil
	}
	if errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.EACCES) {
		return nil, fmt.Errorf("%w: %w", ErrListenNotPermitted, err)
	}
	return nil, err
}

// SlowWriter accepts data at a bounded rate. It reproduces a local receiver
// that reads slowly, which is the condition the adaptive policy has to detect.
type SlowWriter struct {
	// Chunk is the number of bytes accepted per interval.
	Chunk int
	// Interval is the pause between two accepted chunks.
	Interval time.Duration
	// Sleep is the pause implementation; it defaults to time.Sleep and can be
	// replaced in tests.
	Sleep func(time.Duration)

	mu      sync.Mutex
	written int64
}

// Write implements io.Writer.
func (w *SlowWriter) Write(p []byte) (int, error) {
	chunk := w.Chunk
	if chunk <= 0 {
		chunk = 16 << 10
	}
	sleep := w.Sleep
	if sleep == nil {
		sleep = time.Sleep
	}
	total := 0
	for total < len(p) {
		n := len(p) - total
		if n > chunk {
			n = chunk
		}
		total += n
		w.mu.Lock()
		w.written += int64(n)
		w.mu.Unlock()
		if w.Interval > 0 {
			sleep(w.Interval)
		}
	}
	return total, nil
}

// Written reports how many bytes were accepted so far.
func (w *SlowWriter) Written() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written
}

// BlockingWriter blocks every write until Release is called. It is used to
// verify that a stalled local write is detected as a slow consumer.
type BlockingWriter struct {
	mu       sync.Mutex
	cond     *sync.Cond
	released bool
	closed   bool
	written  int64
}

// NewBlockingWriter returns a writer that blocks until released.
func NewBlockingWriter() *BlockingWriter {
	w := &BlockingWriter{}
	w.cond = sync.NewCond(&w.mu)
	return w
}

// Write implements io.Writer.
func (w *BlockingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for !w.released && !w.closed {
		w.cond.Wait()
	}
	if w.closed {
		return 0, io.ErrClosedPipe
	}
	w.written += int64(len(p))
	return len(p), nil
}

// Release lets pending and future writes through.
func (w *BlockingWriter) Release() {
	w.mu.Lock()
	w.released = true
	w.mu.Unlock()
	w.cond.Broadcast()
}

// Close fails pending and future writes.
func (w *BlockingWriter) Close() error {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	w.cond.Broadcast()
	return nil
}

// Written reports how many bytes were accepted so far.
func (w *BlockingWriter) Written() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.written
}

// ErrShortWriter is returned by ShortWriter after its budget is exhausted.
var ErrShortWriter = errors.New("testutil: short writer budget exhausted")

// ShortWriter accepts at most Budget bytes and then fails, so that partial
// write handling can be tested.
type ShortWriter struct {
	Budget int
}

// Write implements io.Writer.
func (w *ShortWriter) Write(p []byte) (int, error) {
	if w.Budget <= 0 {
		return 0, ErrShortWriter
	}
	n := len(p)
	if n > w.Budget {
		n = w.Budget
	}
	w.Budget -= n
	if n < len(p) {
		return n, ErrShortWriter
	}
	return n, nil
}
