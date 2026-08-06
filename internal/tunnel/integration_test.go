package tunnel_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/socks5"
	"github.com/clawud/budgetflow/internal/testutil"
	"github.com/clawud/budgetflow/internal/tunnel"
)

// tunnelDialer adapts the tunnel to the SOCKS5 front end, exactly as the agent
// binary does.
type tunnelDialer struct{ conn *tunnel.Conn }

func (d tunnelDialer) Open(ctx context.Context, address string) (socks5.Stream, error) {
	s, err := d.conn.Open(ctx, address)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// listenLocal binds a loopback listener, skipping the test when the
// environment forbids it.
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

// startTargetEcho runs the target server of the testbed.
func startTargetEcho(t *testing.T) string {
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

// runGateway connects every accepted stream to its target, as the gateway
// binary does.
func runGateway(ctx context.Context, server *tunnel.Conn) {
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		stream, err := server.Accept(ctx)
		if err != nil {
			return
		}
		wg.Add(1)
		go func(s *tunnel.Stream) {
			defer wg.Done()
			defer s.Close()

			target, err := net.Dial("tcp", s.Target())
			if err != nil {
				_ = s.Reject(2, err.Error())
				return
			}
			defer target.Close()
			if err := s.Accept(); err != nil {
				return
			}

			var inner sync.WaitGroup
			inner.Add(2)
			go func() {
				defer inner.Done()
				_, _ = io.Copy(target, s)
				if tcp, ok := target.(*net.TCPConn); ok {
					_ = tcp.CloseWrite()
				}
			}()
			go func() {
				defer inner.Done()
				_, _ = io.Copy(s, target)
				_ = s.CloseWrite()
			}()
			inner.Wait()
		}(stream)
	}
}

// socks5Connect performs the client side handshake against the agent.
func socks5Connect(t *testing.T, proxy, target string) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", proxy)
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	if _, err := conn.Write([]byte{5, 1, 0}); err != nil {
		t.Fatalf("greeting: %v", err)
	}
	if _, err := io.ReadFull(conn, make([]byte, 2)); err != nil {
		t.Fatalf("greeting reply: %v", err)
	}

	host, portText, err := net.SplitHostPort(target)
	if err != nil {
		t.Fatalf("split target: %v", err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("port: %v", err)
	}
	req := []byte{5, 1, 0, 3, byte(len(host))}
	req = append(req, host...)
	req = binary.BigEndian.AppendUint16(req, uint16(port))
	if _, err := conn.Write(req); err != nil {
		t.Fatalf("request: %v", err)
	}
	reply := make([]byte, 10)
	if _, err := io.ReadFull(conn, reply); err != nil {
		t.Fatalf("request reply: %v", err)
	}
	if reply[1] != 0 {
		t.Fatalf("connect refused with code %d", reply[1])
	}
	return conn
}

// TestEndToEndThroughSocks5 exercises the whole path of the system: SOCKS5
// front end, logical stream, flow control, gateway and target server.
func TestEndToEndThroughSocks5(t *testing.T) {
	for _, policy := range []string{"static-small", "static-large", "growth-only", "adaptive"} {
		t.Run(policy, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			targetAddr := startTargetEcho(t)
			client, server := pair(t, policy)

			gatewayDone := make(chan struct{})
			go func() {
				defer close(gatewayDone)
				runGateway(ctx, server)
			}()

			proxy := listenLocal(t)
			agent := &socks5.Server{
				Dialer: tunnelDialer{conn: client},
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			}
			agentDone := make(chan struct{})
			go func() {
				defer close(agentDone)
				_ = agent.Serve(ctx, proxy)
			}()

			// Several concurrent connections of different sizes, as the mixed
			// workload of the evaluation does.
			sizes := []int{4 << 10, 256 << 10, 1 << 20, 16}
			var wg sync.WaitGroup
			for i, size := range sizes {
				wg.Add(1)
				go func(i, size int) {
					defer wg.Done()
					conn := socks5Connect(t, proxy.Addr().String(), targetAddr)
					defer conn.Close()

					payload := testutil.Payload(size, uint64(i))
					go func() {
						_, _ = conn.Write(payload)
						_ = conn.(*net.TCPConn).CloseWrite()
					}()
					got, err := io.ReadAll(conn)
					if err != nil {
						t.Errorf("size %d: read: %v", size, err)
						return
					}
					if len(got) != size {
						t.Errorf("size %d: echoed %d bytes", size, len(got))
					}
				}(i, size)
			}
			wg.Wait()

			if err := client.CheckInvariants(); err != nil {
				t.Fatalf("agent invariants: %v", err)
			}
			if err := server.CheckInvariants(); err != nil {
				t.Fatalf("gateway invariants: %v", err)
			}
			snap := client.Snapshot()
			if snap.Receive.Committed > snap.Receive.Budget {
				t.Fatalf("committed %d exceeds the budget %d",
					snap.Receive.Committed, snap.Receive.Budget)
			}
			if snap.Counters.RxDataBytes == 0 || snap.Counters.TxDataBytes == 0 {
				t.Fatalf("no payload was accounted: %+v", snap.Counters)
			}

			cancel()
			<-agentDone
			<-gatewayDone
		})
	}
}

// TestBufferedDataStaysWithinTheWindowWhileTheLocalWriteStalls covers the
// consumption rule of the model: bytes count as released only after the local
// socket accepted them, so a stalled write must not let the queue grow past
// the announced window.
func TestBufferedDataStaysWithinTheWindowWhileTheLocalWriteStalls(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	clientCfg := tunnel.DefaultConfig(tunnel.RoleClient)
	clientCfg.Policy = "adaptive"
	clientCfg.Flow = smallFlow()
	serverCfg := tunnel.DefaultConfig(tunnel.RoleServer)
	serverCfg.Policy = "adaptive"
	serverCfg.Flow = smallFlow()

	client, server := pairWith(t, clientCfg, serverCfg)

	sink := testutil.NewBlockingWriter()
	copied := make(chan int64, 1)
	go func() {
		s, err := server.Accept(ctx)
		if err != nil {
			return
		}
		if err := s.Accept(); err != nil {
			return
		}
		defer s.Close()
		n, _ := io.Copy(sink, s)
		copied <- n
	}()

	stream, err := client.Open(ctx, "slow:80")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	const total = 512 << 10
	go func() {
		_, _ = stream.Write(testutil.Payload(total, 17))
		_ = stream.CloseWrite()
	}()

	// The local write never completes, so the receiver must stop at its window.
	eventually(t, 10*time.Second, "the receive queue to fill", func() bool {
		return server.Snapshot().Receive.Buffered > 0
	})
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap := server.Snapshot()
		if snap.Receive.Buffered > snap.Receive.Budget {
			t.Fatalf("buffered %d exceeds the budget %d", snap.Receive.Buffered, snap.Receive.Budget)
		}
		for _, s := range snap.Receive.Streams {
			if s.Buffered > serverCfg.Flow.MaxWindow {
				t.Fatalf("stream %d buffered %d beyond W_max %d",
					s.StreamID, s.Buffered, serverCfg.Flow.MaxWindow)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if sink.Written() != 0 {
		t.Fatalf("the blocked sink accepted %d bytes", sink.Written())
	}

	sink.Release()
	select {
	case n := <-copied:
		if n != total {
			t.Fatalf("delivered %d bytes, want %d", n, total)
		}
	case <-ctx.Done():
		t.Fatal("the transfer did not finish after the sink was released")
	}
	if err := server.CheckInvariants(); err != nil {
		t.Fatalf("server invariants: %v", err)
	}
}

// TestSlowConsumerKeepsAShortStreamResponsive is the scenario the thesis is
// about: a stream whose local receiver reads slowly must not stop a short
// stream from completing.
func TestSlowConsumerKeepsAShortStreamResponsive(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	clientCfg := tunnel.DefaultConfig(tunnel.RoleClient)
	clientCfg.Policy = "adaptive"
	clientCfg.Flow = smallFlow()
	serverCfg := tunnel.DefaultConfig(tunnel.RoleServer)
	serverCfg.Policy = "adaptive"
	serverCfg.Flow = smallFlow()

	client, server := pairWith(t, clientCfg, serverCfg)

	go func() {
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
				if s.Target() == "slow:80" {
					_, _ = io.Copy(&testutil.SlowWriter{
						Chunk:    4 << 10,
						Interval: 20 * time.Millisecond,
					}, s)
					return
				}
				_, _ = io.Copy(s, s)
				_ = s.CloseWrite()
			}(s)
		}
	}()

	slow, err := client.Open(ctx, "slow:80")
	if err != nil {
		t.Fatalf("open slow: %v", err)
	}
	go func() {
		_, _ = slow.Write(testutil.Payload(1<<20, 31))
		_ = slow.CloseWrite()
	}()

	// While the slow stream is backing up, a short exchange must still finish.
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	short, err := client.Open(ctx, "echo:80")
	if err != nil {
		t.Fatalf("open short: %v", err)
	}
	request := testutil.Payload(1024, 32)
	go func() {
		_, _ = short.Write(request)
		_ = short.CloseWrite()
	}()
	got, err := io.ReadAll(short)
	if err != nil {
		t.Fatalf("short stream: %v", err)
	}
	if len(got) != len(request) {
		t.Fatalf("short stream echoed %d bytes, want %d", len(got), len(request))
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("the short stream took %v behind a slow consumer", elapsed)
	}

	snap := server.Snapshot()
	if snap.Receive.Committed > snap.Receive.Budget {
		t.Fatalf("committed %d exceeds the budget %d",
			snap.Receive.Committed, snap.Receive.Budget)
	}
	if err := server.CheckInvariants(); err != nil {
		t.Fatalf("server invariants: %v", err)
	}
	_ = slow.Close()
	_ = short.Close()
}
