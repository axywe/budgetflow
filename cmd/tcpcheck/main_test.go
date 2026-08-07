package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
)

func TestWaitForTCPReturnsWhenTheListenerIsReady(t *testing.T) {
	listener, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := waitForTCP(ctx, listener.Addr().String(), 5*time.Millisecond, dialTCP); err != nil {
		t.Fatalf("wait: %v", err)
	}
}

func TestWaitForTCPStopsAtContextDeadline(t *testing.T) {
	listener, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	address := listener.Addr().String()
	_ = listener.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err = waitForTCP(ctx, address, 5*time.Millisecond, dialTCP)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait = %v, want context deadline", err)
	}
}

func TestWaitForTCPRejectsMalformedAddress(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := waitForTCP(ctx, "missing-port", time.Millisecond, dialTCP); err == nil {
		t.Fatal("malformed address was accepted")
	}
}

// A handshake on the shaped path outlasts the retry interval; an attempt that
// inherited the interval as its deadline could never complete.
func TestWaitForTCPGivesEachAttemptTheOverallDeadline(t *testing.T) {
	const interval = 5 * time.Millisecond
	const overall = time.Second

	ctx, cancel := context.WithTimeout(context.Background(), overall)
	defer cancel()

	var attempts int
	dial := func(attemptCtx context.Context, _ string) error {
		attempts++
		deadline, ok := attemptCtx.Deadline()
		if !ok {
			t.Fatal("attempt has no deadline")
		}
		if remaining := time.Until(deadline); remaining <= interval {
			t.Fatalf("attempt deadline in %s, want the overall budget of %s", remaining, overall)
		}
		if attempts == 1 {
			return errors.New("listener not ready")
		}
		return nil
	}

	if err := waitForTCP(ctx, "10.0.0.1:8443", interval, dial); err != nil {
		t.Fatalf("wait: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
}
