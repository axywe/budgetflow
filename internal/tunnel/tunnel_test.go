package tunnel_test

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/testutil"
	"github.com/clawud/budgetflow/internal/tunnel"
)

// pair wires an agent and a gateway over an in-memory connection.
func pair(t *testing.T, policy string) (*tunnel.Conn, *tunnel.Conn) {
	t.Helper()

	clientRaw, serverRaw := testutil.Pipe()

	flowCfg := flow.DefaultConfig()
	flowCfg.MemoryBudget = 256 << 10
	flowCfg.MinWindow = 16 << 10
	flowCfg.MaxWindow = 64 << 10
	flowCfg.CreditQuantum = 4 << 10

	clientCfg := tunnel.DefaultConfig(tunnel.RoleClient)
	clientCfg.Policy = policy
	clientCfg.Flow = flowCfg
	serverCfg := tunnel.DefaultConfig(tunnel.RoleServer)
	serverCfg.Policy = policy
	serverCfg.Flow = flowCfg

	client, err := tunnel.NewConn(clientRaw, clientCfg)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	server, err := tunnel.NewConn(serverRaw, serverCfg)
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	client.Start()
	server.Start()
	t.Cleanup(func() {
		_ = client.Close()
		_ = server.Close()
	})
	return client, server
}

// echoGateway accepts every inbound stream and echoes it back.
func echoGateway(ctx context.Context, server *tunnel.Conn) {
	for {
		s, err := server.Accept(ctx)
		if err != nil {
			return
		}
		go func(s *tunnel.Stream) {
			defer s.Close()
			if err := s.Accept(); err != nil {
				return
			}
			_, _ = io.Copy(s, s)
			_ = s.CloseWrite()
		}(s)
	}
}

func TestStreamTransfersPayloadUnderFlowControl(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, server := pair(t, "adaptive")
	go echoGateway(ctx, server)

	stream, err := client.Open(ctx, "target.internal:80")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if stream.Target() != "target.internal:80" {
		t.Fatalf("target = %q", stream.Target())
	}

	// The payload is far larger than the connection budget, so the transfer
	// can only complete if window updates keep flowing.
	payload := testutil.Payload(2<<20, 11)
	writeErr := make(chan error, 1)
	go func() {
		_, err := stream.Write(payload)
		if err != nil {
			writeErr <- err
			return
		}
		writeErr <- stream.CloseWrite()
	}()

	got, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("write: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("echoed %d bytes, expected %d identical bytes", len(got), len(payload))
	}
	if err := client.CheckInvariants(); err != nil {
		t.Fatalf("client invariants: %v", err)
	}
	if err := server.CheckInvariants(); err != nil {
		t.Fatalf("server invariants: %v", err)
	}
}

func TestConcurrentStreamsShareTheBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, server := pair(t, "growth-only")
	go echoGateway(ctx, server)

	const streams = 4
	const size = 256 << 10

	errs := make(chan error, streams)
	for i := 0; i < streams; i++ {
		go func(seed uint64) {
			s, err := client.Open(ctx, "target.internal:80")
			if err != nil {
				errs <- err
				return
			}
			defer s.Close()
			payload := testutil.Payload(size, seed)
			go func() {
				_, _ = s.Write(payload)
				_ = s.CloseWrite()
			}()
			got, err := io.ReadAll(s)
			if err != nil {
				errs <- err
				return
			}
			if !bytes.Equal(got, payload) {
				errs <- io.ErrUnexpectedEOF
				return
			}
			errs <- nil
		}(uint64(i))
	}
	for i := 0; i < streams; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("stream %d: %v", i, err)
		}
	}

	snap := client.Snapshot()
	if snap.Receive.Committed > snap.Receive.Budget {
		t.Fatalf("committed %d bytes exceeds the budget %d",
			snap.Receive.Committed, snap.Receive.Budget)
	}
	if err := client.CheckInvariants(); err != nil {
		t.Fatalf("client invariants: %v", err)
	}
}

func TestRejectedStreamReportsTheReason(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, server := pair(t, "static-small")
	go func() {
		s, err := server.Accept(ctx)
		if err != nil {
			return
		}
		_ = s.Reject(3, "connection refused")
	}()

	if _, err := client.Open(ctx, "unreachable.internal:80"); err == nil {
		t.Fatal("expected the open to fail")
	}
}

func TestSlowLocalReceiverDoesNotStallOtherStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, server := pair(t, "adaptive")

	slow := &testutil.SlowWriter{Chunk: 4 << 10, Interval: 2 * time.Millisecond}
	fast := &bytes.Buffer{}
	sinks := make(chan io.Writer, 2)
	sinks <- slow
	sinks <- fast

	go func() {
		for {
			s, err := server.Accept(ctx)
			if err != nil {
				return
			}
			sink := <-sinks
			go func(s *tunnel.Stream, w io.Writer) {
				defer s.Close()
				if err := s.Accept(); err != nil {
					return
				}
				_, _ = io.Copy(w, s)
			}(s, sink)
		}
	}()

	slowStream, err := client.Open(ctx, "slow.internal:80")
	if err != nil {
		t.Fatalf("open slow: %v", err)
	}
	go func() {
		_, _ = slowStream.Write(testutil.Payload(512<<10, 21))
		_ = slowStream.CloseWrite()
	}()

	fastStream, err := client.Open(ctx, "fast.internal:80")
	if err != nil {
		t.Fatalf("open fast: %v", err)
	}
	payload := testutil.Payload(512<<10, 22)
	done := make(chan error, 1)
	go func() {
		_, err := fastStream.Write(payload)
		if err != nil {
			done <- err
			return
		}
		done <- fastStream.CloseWrite()
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("fast stream: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("the fast stream was blocked by the slow receiver")
	}

	if err := client.CheckInvariants(); err != nil {
		t.Fatalf("client invariants: %v", err)
	}
	_ = slowStream.Close()
	_ = fastStream.Close()
}
