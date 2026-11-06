package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/cli"
	"github.com/clawud/budgetflow/internal/testutil"
	"github.com/clawud/budgetflow/internal/tunnel"
)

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

func TestDialerOpensAndReportsFailures(t *testing.T) {
	clientRaw, serverRaw := testutil.Pipe()
	client, err := tunnel.NewConn(clientRaw, tunnel.DefaultConfig(tunnel.RoleClient))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	server, err := tunnel.NewConn(serverRaw, tunnel.DefaultConfig(tunnel.RoleServer))
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	client.Start()
	server.Start()
	defer client.Close()
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	go func() {
		for {
			s, err := server.Accept(ctx)
			if err != nil {
				return
			}
			if s.Target() == "refused:80" {
				_ = s.Reject(2, "connection refused")
				continue
			}
			go func() {
				defer s.Close()
				if err := s.Accept(); err != nil {
					return
				}
				_, _ = io.Copy(s, s)
				_ = s.CloseWrite()
			}()
		}
	}()

	d := dialer{conn: client}
	stream, err := d.Open(ctx, "echo:80")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := stream.Write([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatalf("close write: %v", err)
	}
	got, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "hello" {
		t.Fatalf("echo = %q", got)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	if _, err := d.Open(ctx, "refused:80"); err == nil {
		t.Fatal("a rejected stream must be reported to the SOCKS5 front end")
	}
}

func testOptions() options {
	return options{listen: "127.0.0.1:0", gateway: "127.0.0.1:1", serverName: "localhost"}
}

func TestRunReportsAnUnusableConfiguration(t *testing.T) {
	t.Run("invalid window range", func(t *testing.T) {
		err := run(discardLogger(), testOptions(),
			flowFlagsFor(t, "-min-window", "2MiB", "-max-window", "1MiB"))
		if err == nil {
			t.Fatal("an invalid window range must be reported")
		}
	})

	t.Run("broken certificate pin", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "garbage.pem")
		if err := os.WriteFile(path, []byte("not a certificate"), 0o600); err != nil {
			t.Fatalf("write: %v", err)
		}
		opts := testOptions()
		opts.caFile = path
		if err := run(discardLogger(), opts, flowFlagsFor(t)); err == nil {
			t.Fatal("an unusable CA file must be reported")
		}
	})

	t.Run("unreachable gateway", func(t *testing.T) {
		l, err := testutil.ListenLocal()
		if errors.Is(err, testutil.ErrListenNotPermitted) {
			t.Skipf("skipping: %v", err)
		}
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		address := l.Addr().String()
		_ = l.Close()

		opts := testOptions()
		opts.gateway = address
		opts.insecure = true
		err = run(discardLogger(), opts, flowFlagsFor(t))
		if err == nil {
			t.Fatal("an unreachable gateway must be reported")
		}
		var opErr *net.OpError
		if !errors.As(err, &opErr) {
			t.Fatalf("error = %v, want a dial failure", err)
		}
	})
}

func TestListenerFixesTheBufferOfAcceptedConnections(t *testing.T) {
	base, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("skipping: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	wrapped := listener{Listener: base, bufferSize: 32 << 10, logger: discardLogger()}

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
		if _, err := client.Write([]byte("payload")); err != nil {
			t.Fatalf("write: %v", err)
		}
		buf := make([]byte, 7)
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatalf("set deadline: %v", err)
		}
		if _, err := io.ReadFull(conn, buf); err != nil {
			t.Fatalf("read: %v", err)
		}
		if string(buf) != "payload" {
			t.Fatalf("payload = %q, want %q", buf, "payload")
		}
	case err := <-errs:
		t.Fatalf("accept: %v", err)
	}

	_ = base.Close()
	if _, err := wrapped.Accept(); err == nil {
		t.Fatal("a closed listener must report an error")
	}
}

func TestListenerWithoutASizeLeavesTheConnectionAlone(t *testing.T) {
	base, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("skipping: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer base.Close()
	wrapped := listener{Listener: base}

	go func() {
		conn, err := net.Dial("tcp", base.Addr().String())
		if err == nil {
			defer conn.Close()
			time.Sleep(50 * time.Millisecond)
		}
	}()

	conn, err := wrapped.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer conn.Close()
	if _, ok := conn.(*net.TCPConn); !ok {
		t.Fatalf("accepted connection has type %T", conn)
	}
}
