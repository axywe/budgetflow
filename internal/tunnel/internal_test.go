package tunnel

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/testutil"
)

func TestRTTEstimatorFoldsSamples(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	// A nil recorder must be replaced by the no-op one.
	r := newRTTEstimator(clock, 100*time.Millisecond, nil)

	if got := r.SRTT(); got != 100*time.Millisecond {
		t.Fatalf("initial SRTT = %v", got)
	}

	first := r.nextToken()
	clock.Advance(40 * time.Millisecond)
	r.onPong(first)
	if got := r.SRTT(); got != 40*time.Millisecond {
		t.Fatalf("SRTT after the first sample = %v, want the sample itself", got)
	}

	second := r.nextToken()
	clock.Advance(80 * time.Millisecond)
	r.onPong(second)
	// EWMA with alpha 1/8: 7/8*40ms + 1/8*80ms = 45ms.
	if got := r.SRTT(); got != 45*time.Millisecond {
		t.Fatalf("SRTT after the second sample = %v, want 45ms", got)
	}

	// A token that was never sent, or was already answered, changes nothing.
	r.onPong(second)
	r.onPong(9999)
	if got := r.SRTT(); got != 45*time.Millisecond {
		t.Fatalf("SRTT changed on an unknown token: %v", got)
	}
}

func TestRTTEstimatorIgnoresAZeroSample(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	r := newRTTEstimator(clock, 30*time.Millisecond, telemetry.Nop())

	token := r.nextToken()
	r.onPong(token) // the clock did not advance
	if got := r.SRTT(); got != 30*time.Millisecond {
		t.Fatalf("SRTT = %v, want the initial estimate", got)
	}
}

func TestRTTEstimatorBoundsThePendingSet(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	r := newRTTEstimator(nil, 10*time.Millisecond, nil)
	r.clock = clock

	first := r.nextToken()
	for i := 0; i < maxPendingPings; i++ {
		r.nextToken()
	}
	r.mu.Lock()
	pending := len(r.pending)
	r.mu.Unlock()
	if pending > maxPendingPings {
		t.Fatalf("the pending set grew to %d entries", pending)
	}

	// The dropped token is simply ignored when its answer arrives late.
	clock.Advance(time.Second)
	r.onPong(first)
	if got := r.SRTT(); got != 10*time.Millisecond {
		t.Fatalf("a dropped token still updated the estimate: %v", got)
	}
}

func TestNewRTTEstimatorFillsItsDependencies(t *testing.T) {
	r := newRTTEstimator(nil, 0, nil)
	if r.clock == nil || r.events == nil {
		t.Fatal("the estimator must supply its own clock and recorder")
	}
	if got := r.SRTT(); got != 0 {
		t.Fatalf("SRTT = %v, want the given initial value", got)
	}
}

func TestStreamTableRejectsDuplicatesAndClosedTables(t *testing.T) {
	c := &Conn{cfg: DefaultConfig(RoleClient)}
	table := newStreamTable()

	first := newStream(c, 1, "a:1")
	if !table.add(first) {
		t.Fatal("the first registration must succeed")
	}
	if table.add(newStream(c, 1, "b:2")) {
		t.Fatal("a duplicate identifier must be rejected")
	}
	if got := table.get(1); got != first {
		t.Fatal("the original stream must stay registered")
	}

	remaining := table.closeAll()
	if len(remaining) != 1 {
		t.Fatalf("closeAll returned %d streams, want 1", len(remaining))
	}
	if table.add(newStream(c, 3, "c:3")) {
		t.Fatal("a closed table must refuse new streams")
	}
	if got := table.remove(99); got != nil {
		t.Fatal("removing an unknown stream must return nil")
	}
}

// brokenConn fails every write, which is how a dead transport looks to the
// frame writer.
type brokenConn struct {
	net.Conn
	closed chan struct{}
}

func newBrokenConn() *brokenConn {
	local, _ := net.Pipe()
	return &brokenConn{Conn: local, closed: make(chan struct{})}
}

func (c *brokenConn) Write([]byte) (int, error) { return 0, errors.New("transport is gone") }

func (c *brokenConn) Read(p []byte) (int, error) {
	<-c.closed
	return 0, net.ErrClosed
}

func (c *brokenConn) Close() error {
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	return c.Conn.Close()
}

func TestWriteFailureTearsDownTheConnection(t *testing.T) {
	raw := newBrokenConn()
	cfg := DefaultConfig(RoleClient)
	cfg.Flow = flow.DefaultConfig()

	conn, err := NewConn(raw, cfg)
	if err != nil {
		t.Fatalf("NewConn: %v", err)
	}
	conn.Start()

	// The very first frame is the connection level window announcement, so the
	// writer fails immediately and must terminate the connection.
	done := make(chan error, 1)
	go func() { done <- conn.Wait() }()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Wait must report the transport failure")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the connection did not shut down after a write failure")
	}
}
