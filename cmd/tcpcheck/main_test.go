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
	if err := waitForTCP(ctx, listener.Addr().String(), 5*time.Millisecond); err != nil {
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
	err = waitForTCP(ctx, address, 5*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait = %v, want context deadline", err)
	}
}

func TestWaitForTCPRejectsMalformedAddress(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := waitForTCP(ctx, "missing-port", time.Millisecond); err == nil {
		t.Fatal("malformed address was accepted")
	}
}
