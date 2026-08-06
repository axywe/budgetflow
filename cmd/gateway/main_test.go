package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/cli"
	"github.com/clawud/budgetflow/internal/protocol"
	"github.com/clawud/budgetflow/internal/testutil"
	"github.com/clawud/budgetflow/internal/tunnel"
)

func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("skipping: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return l
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func flowFlagsFor(t *testing.T, args ...string) *cli.FlowFlags {
	t.Helper()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := cli.RegisterFlow(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatalf("parse: %v", err)
	}
	return f
}

// gatewayPair runs serveTunnel over an in-memory transport, so the test drives
// the same path as the binary.
func gatewayPair(t *testing.T, opts options) *tunnel.Conn {
	t.Helper()

	clientRaw, serverRaw := testutil.Pipe()
	client, err := tunnel.NewConn(clientRaw, tunnel.DefaultConfig(tunnel.RoleClient))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	client.Start()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		serveTunnel(ctx, discardLogger(), serverRaw, tunnel.DefaultConfig(tunnel.RoleServer), opts)
	}()
	t.Cleanup(func() {
		cancel()
		_ = client.Close()
		<-done
	})
	return client
}

func startEcho(t *testing.T) string {
	t.Helper()
	l := listenLocal(t)
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	return l.Addr().String()
}

func TestGatewayConnectsAStreamToItsTarget(t *testing.T) {
	target := startEcho(t)
	client := gatewayPair(t, options{dialTimeout: 5 * time.Second, socketBuffer: 32 << 10})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.Open(ctx, target)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer stream.Close()

	payload := testutil.Payload(128<<10, 1)
	go func() {
		_, _ = stream.Write(payload)
		_ = stream.CloseWrite()
	}()
	got, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(got) != len(payload) {
		t.Fatalf("echoed %d bytes, want %d", len(got), len(payload))
	}
	if err := client.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestGatewayRejectsAnUnreachableTarget(t *testing.T) {
	// Bind and release an address so that connecting to it is refused.
	closed := listenLocal(t)
	address := closed.Addr().String()
	_ = closed.Close()

	client := gatewayPair(t, options{dialTimeout: 2 * time.Second})

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, err := client.Open(ctx, address)
	if err == nil {
		t.Fatal("expected the open to fail")
	}
	var openErr *tunnel.OpenError
	if !errors.As(err, &openErr) {
		t.Fatalf("error = %v, want an OpenError", err)
	}
	if openErr.Code != protocol.ErrorConnectFailed {
		t.Fatalf("error code = %s, want %s", openErr.Code, protocol.ErrorConnectFailed)
	}
}

func TestPrintStatusEmitsSnapshotsUntilCancelled(t *testing.T) {
	raw, peer := testutil.Pipe()
	t.Cleanup(func() {
		_ = raw.Close()
		_ = peer.Close()
	})
	conn, err := tunnel.NewConn(raw, tunnel.DefaultConfig(tunnel.RoleServer))
	if err != nil {
		t.Fatalf("NewConn: %v", err)
	}

	stdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdout = w
	defer func() { os.Stdout = stdout }()

	lines := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(r)
		if scanner.Scan() {
			lines <- scanner.Text()
		}
		close(lines)
		_, _ = io.Copy(io.Discard, r)
	}()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		printStatus(ctx, conn, time.Millisecond)
	}()

	var first string
	select {
	case first = <-lines:
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("no snapshot was printed")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("printStatus did not stop with the context")
	}
	_ = w.Close()
	_ = r.Close()

	var snapshot tunnel.Snapshot
	if err := json.Unmarshal([]byte(first), &snapshot); err != nil {
		t.Fatalf("snapshot is not valid JSON: %v", err)
	}
	if snapshot.Role != "gateway" {
		t.Fatalf("snapshot role = %q", snapshot.Role)
	}
}

func TestRunReportsAnUnusableConfiguration(t *testing.T) {
	dir := t.TempDir()

	t.Run("missing key material", func(t *testing.T) {
		err := run(discardLogger(), "127.0.0.1:0", "absent-cert.pem", "absent-key.pem", dir,
			options{}, flowFlagsFor(t))
		if err == nil {
			t.Fatal("a missing certificate must be reported")
		}
	})

	t.Run("invalid window range", func(t *testing.T) {
		err := run(discardLogger(), "127.0.0.1:0", "", "", dir, options{},
			flowFlagsFor(t, "-min-window", "2MiB", "-max-window", "1MiB"))
		if err == nil {
			t.Fatal("an invalid window range must be reported")
		}
	})

	t.Run("invalid listen address", func(t *testing.T) {
		err := run(discardLogger(), "127.0.0.1:99999", "", "", dir, options{}, flowFlagsFor(t))
		if err == nil {
			t.Fatal("an invalid listen address must be reported")
		}
	})
}
