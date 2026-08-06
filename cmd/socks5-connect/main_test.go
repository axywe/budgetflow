package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
)

func startEchoProxy(t *testing.T) string {
	t.Helper()
	listener, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		var greeting [3]byte
		if _, err := io.ReadFull(conn, greeting[:]); err != nil {
			return
		}
		_, _ = conn.Write([]byte{0x05, 0x00})

		var header [4]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		switch header[3] {
		case 0x01:
			_, _ = io.CopyN(io.Discard, conn, 4)
		case 0x04:
			_, _ = io.CopyN(io.Discard, conn, 16)
		case 0x03:
			var length [1]byte
			if _, err := io.ReadFull(conn, length[:]); err != nil {
				return
			}
			_, _ = io.CopyN(io.Discard, conn, int64(length[0]))
		default:
			return
		}
		var port [2]byte
		if _, err := io.ReadFull(conn, port[:]); err != nil {
			return
		}
		if binary.BigEndian.Uint16(port[:]) != 2222 {
			return
		}
		_, _ = conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0, 0})
		_, _ = io.Copy(conn, conn)
	}()
	return listener.Addr().String()
}

func TestRunRelaysStandardInputAndOutputThroughSOCKS5(t *testing.T) {
	proxy := startEchoProxy(t)
	var out bytes.Buffer
	err := run(context.Background(), bytes.NewBufferString("ssh-bytes"), &out, options{
		proxy:   proxy,
		target:  "target.example:2222",
		timeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if got := out.String(); got != "ssh-bytes" {
		t.Fatalf("output = %q, want %q", got, "ssh-bytes")
	}
}

func TestRunRequiresProxyAndTarget(t *testing.T) {
	tests := []options{
		{target: "target.example:22"},
		{proxy: "127.0.0.1:1080"},
		{proxy: "127.0.0.1:1080", target: "missing-port"},
	}
	for _, opts := range tests {
		var out bytes.Buffer
		if err := run(context.Background(), bytes.NewReader(nil), &out, opts); err == nil {
			t.Errorf("run(%+v) succeeded", opts)
		}
	}
}

func TestRunHonoursCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var out bytes.Buffer
	err := run(ctx, bytes.NewReader(nil), &out, options{
		proxy: "127.0.0.1:1", target: "target.example:22", timeout: time.Second,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("run = %v, want context.Canceled", err)
	}
}
