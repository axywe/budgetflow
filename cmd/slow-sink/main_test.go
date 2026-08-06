package main

import (
	"errors"
	"net"
	"testing"

	"github.com/clawud/budgetflow/internal/testutil"
)

func TestListenerPassesConnectionsThroughAndReportsFailures(t *testing.T) {
	base, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("skipping: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	wrapped := listener{Listener: base, bufferSize: 32 << 10}

	accepted := make(chan net.Conn, 1)
	errs := make(chan error, 1)
	go func() {
		conn, err := wrapped.Accept()
		if err != nil {
			errs <- err
			return
		}
		accepted <- conn
	}()

	client, err := net.Dial("tcp", base.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer client.Close()

	select {
	case conn := <-accepted:
		defer conn.Close()
		if _, ok := conn.(*net.TCPConn); !ok {
			t.Fatalf("accepted connection has type %T", conn)
		}
	case err := <-errs:
		t.Fatalf("accept: %v", err)
	}

	_ = base.Close()
	if _, err := wrapped.Accept(); err == nil {
		t.Fatal("a closed listener must report an error")
	}
}
