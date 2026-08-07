package tunnel_test

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/protocol"
	"github.com/clawud/budgetflow/internal/testutil"
	"github.com/clawud/budgetflow/internal/tunnel"
)

// pairWith wires two endpoints with explicit configurations.
func pairWith(t *testing.T, clientCfg, serverCfg tunnel.Config) (*tunnel.Conn, *tunnel.Conn) {
	t.Helper()
	clientRaw, serverRaw := testutil.Pipe()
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

func smallFlow() flow.Config {
	cfg := flow.DefaultConfig()
	cfg.MemoryBudget = 128 << 10
	cfg.MinWindow = 16 << 10
	cfg.MaxWindow = 32 << 10
	cfg.CreditQuantum = 4 << 10
	return cfg
}

// eventually polls until the condition holds or the deadline passes.
func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestHalfCloseDeliversTheRemainingData(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, server := pair(t, "static-small")

	served := make(chan error, 1)
	go func() {
		s, err := server.Accept(ctx)
		if err != nil {
			served <- err
			return
		}
		if err := s.Accept(); err != nil {
			served <- err
			return
		}
		// Read the request to its end, then answer and close.
		got, err := io.ReadAll(s)
		if err != nil {
			served <- err
			return
		}
		if string(got) != "request" {
			served <- errors.New("unexpected request " + string(got))
			return
		}
		if _, err := s.Write([]byte("response")); err != nil {
			served <- err
			return
		}
		served <- s.CloseWrite()
	}()

	stream, err := client.Open(ctx, "target:80")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := stream.Write([]byte("request")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatalf("close write: %v", err)
	}
	// Writing after the half close must be refused.
	if _, err := stream.Write([]byte("more")); !errors.Is(err, tunnel.ErrStreamClosed) {
		t.Fatalf("write after CloseWrite = %v, want %v", err, tunnel.ErrStreamClosed)
	}

	got, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(got) != "response" {
		t.Fatalf("response = %q", got)
	}
	if err := <-served; err != nil {
		t.Fatalf("gateway: %v", err)
	}

	// Both directions finished, so the stream state must have been released.
	eventually(t, 5*time.Second, "the stream to be released", func() bool {
		return len(client.Snapshot().Receive.Streams) == 0
	})
	if err := client.CheckInvariants(); err != nil {
		t.Fatalf("client invariants: %v", err)
	}
}

func TestResetAbortsBothDirections(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, server := pair(t, "static-small")
	go func() {
		s, err := server.Accept(ctx)
		if err != nil {
			return
		}
		if err := s.Accept(); err != nil {
			return
		}
		_, _ = s.Write([]byte("partial"))
		time.Sleep(20 * time.Millisecond)
		_ = s.Reset(protocol.ErrorInternal)
	}()

	stream, err := client.Open(ctx, "target:80")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := io.ReadAll(stream); err == nil {
		t.Fatal("a reset stream must report an error to the reader")
	}
	if _, err := stream.Write([]byte("x")); err == nil {
		t.Fatal("a reset stream must refuse further writes")
	}
	eventually(t, 5*time.Second, "the reset stream to be released", func() bool {
		return len(client.Snapshot().Receive.Streams) == 0
	})
}

func TestClosingTheConnectionFailsLiveStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, server := pair(t, "static-small")
	go func() {
		s, err := server.Accept(ctx)
		if err != nil {
			return
		}
		_ = s.Accept()
		// Never read, so the client eventually blocks on flow control.
		<-ctx.Done()
	}()

	stream, err := client.Open(ctx, "target:80")
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	readErr := make(chan error, 1)
	go func() {
		_, err := io.ReadAll(stream)
		readErr <- err
	}()
	writeErr := make(chan error, 1)
	go func() {
		_, err := stream.Write(testutil.Payload(4<<20, 1))
		writeErr <- err
	}()

	time.Sleep(50 * time.Millisecond)
	if err := client.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	select {
	case err := <-readErr:
		if !errors.Is(err, tunnel.ErrConnClosed) {
			t.Fatalf("read error = %v, want %v", err, tunnel.ErrConnClosed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked reader was not released")
	}
	select {
	case err := <-writeErr:
		if !errors.Is(err, tunnel.ErrConnClosed) {
			t.Fatalf("write error = %v, want %v", err, tunnel.ErrConnClosed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked writer was not released")
	}

	if _, err := client.Open(ctx, "target:80"); err == nil {
		t.Fatal("opening a stream on a closed connection must fail")
	}
	if err := client.Wait(); err == nil {
		t.Fatal("Wait must report why the connection ended")
	}
}

func TestOpenRespectsContextCancellation(t *testing.T) {
	client, _ := pair(t, "static-small")

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	// Nobody accepts on the gateway side, so the open cannot complete.
	_, err := client.Open(ctx, "target:80")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("open error = %v, want %v", err, context.DeadlineExceeded)
	}
	eventually(t, 5*time.Second, "the abandoned stream to be released", func() bool {
		return len(client.Snapshot().Receive.Streams) == 0
	})
}

func TestAcceptRespectsContextCancellation(t *testing.T) {
	_, server := pair(t, "static-small")
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := server.Accept(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("accept error = %v, want %v", err, context.DeadlineExceeded)
	}
}

func TestStreamIdentifiersFollowTheRoleParity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, server := pair(t, "static-small")
	go echoGateway(ctx, server)

	seen := map[uint32]bool{}
	for i := 0; i < 4; i++ {
		s, err := client.Open(ctx, "target:80")
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		if s.ID()%2 != 1 {
			t.Fatalf("the agent allocated the even identifier %d", s.ID())
		}
		if seen[s.ID()] {
			t.Fatalf("identifier %d was allocated twice", s.ID())
		}
		seen[s.ID()] = true
		_ = s.Close()
	}
}

func TestReadReturnsPartialChunks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, server := pair(t, "static-small")
	go echoGateway(ctx, server)

	stream, err := client.Open(ctx, "target:80")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	payload := testutil.Payload(4096, 5)
	go func() {
		_, _ = stream.Write(payload)
		_ = stream.CloseWrite()
	}()

	var got []byte
	buf := make([]byte, 7)
	for {
		n, err := stream.Read(buf)
		got = append(got, buf[:n]...)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if n > len(buf) {
			t.Fatalf("Read returned %d bytes into a %d byte buffer", n, len(buf))
		}
	}
	if len(got) != len(payload) {
		t.Fatalf("read %d bytes, want %d", len(got), len(payload))
	}
	if _, err := stream.Read(nil); err != nil {
		t.Fatalf("reading into an empty buffer: %v", err)
	}
}

func TestABlockedStreamReportsItToThePeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	clientCfg := tunnel.DefaultConfig(tunnel.RoleClient)
	clientCfg.Policy = "static-small"
	clientCfg.Flow = smallFlow()
	clientCfg.SendQueueBytes = 8 << 10
	serverCfg := tunnel.DefaultConfig(tunnel.RoleServer)
	serverCfg.Policy = "static-small"
	serverCfg.Flow = smallFlow()

	client, server := pairWith(t, clientCfg, serverCfg)

	go func() {
		s, err := server.Accept(ctx)
		if err != nil {
			return
		}
		_ = s.Accept()
		<-ctx.Done() // accepted but never drained
	}()

	stream, err := client.Open(ctx, "target:80")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	go func() { _, _ = stream.Write(testutil.Payload(1<<20, 9)) }()

	eventually(t, 10*time.Second, "the blocked signal", func() bool {
		return client.Snapshot().Counters.StreamBlocked > 0
	})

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
	if err := server.CheckInvariants(); err != nil {
		t.Fatalf("server invariants: %v", err)
	}
	if err := client.CheckInvariants(); err != nil {
		t.Fatalf("client invariants: %v", err)
	}
}

func TestGatewayRejectsWhenTheAcceptBacklogIsFull(t *testing.T) {
	clientCfg := tunnel.DefaultConfig(tunnel.RoleClient)
	clientCfg.Flow = smallFlow()
	serverCfg := tunnel.DefaultConfig(tunnel.RoleServer)
	serverCfg.Flow = smallFlow()
	serverCfg.AcceptBacklog = 1

	client, server := pairWith(t, clientCfg, serverCfg)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// The first open fills the backlog and stays pending: nobody accepts it.
	go func() {
		blocking, cancelBlocking := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancelBlocking()
		_, _ = client.Open(blocking, "first:80")
	}()
	eventually(t, 5*time.Second, "the backlog to fill", func() bool {
		return len(server.Snapshot().Receive.Streams) == 1
	})

	_, err := client.Open(ctx, "second:80")
	var openErr *tunnel.OpenError
	if !errors.As(err, &openErr) {
		t.Fatalf("open error = %v, want an OpenError", err)
	}
	if openErr.Code != protocol.ErrorRefused {
		t.Fatalf("error code = %s, want %s", openErr.Code, protocol.ErrorRefused)
	}
	if !strings.Contains(openErr.Error(), "backlog") {
		t.Fatalf("error message = %q", openErr.Error())
	}
}

func TestRTTEstimateFollowsTheControlLoop(t *testing.T) {
	clientCfg := tunnel.DefaultConfig(tunnel.RoleClient)
	clientCfg.Flow = smallFlow()
	clientCfg.PingInterval = 10 * time.Millisecond
	clientCfg.InitialRTT = 500 * time.Millisecond
	serverCfg := tunnel.DefaultConfig(tunnel.RoleServer)
	serverCfg.Flow = smallFlow()
	serverCfg.PingInterval = time.Hour

	client, _ := pairWith(t, clientCfg, serverCfg)

	if got := client.Snapshot().SRTT; got != clientCfg.InitialRTT {
		t.Fatalf("initial SRTT = %v, want %v", got, clientCfg.InitialRTT)
	}
	eventually(t, 10*time.Second, "an RTT measurement", func() bool {
		srtt := client.Snapshot().SRTT
		return srtt > 0 && srtt < clientCfg.InitialRTT
	})
}

func TestNewConnRejectsAnUnusableConfiguration(t *testing.T) {
	a, b := testutil.Pipe()
	defer a.Close()
	defer b.Close()

	cfg := tunnel.DefaultConfig(tunnel.RoleClient)
	cfg.Policy = "magic"
	if _, err := tunnel.NewConn(a, cfg); err == nil {
		t.Fatal("an unknown policy must be rejected")
	}

	cfg = tunnel.DefaultConfig(tunnel.RoleClient)
	cfg.Flow.MaxWindow = cfg.Flow.MinWindow / 2
	if _, err := tunnel.NewConn(a, cfg); err == nil {
		t.Fatal("an invalid window range must be rejected")
	}
}

func TestZeroConfigurationFallsBackToTheDefaults(t *testing.T) {
	a, b := testutil.Pipe()
	defer a.Close()
	defer b.Close()

	conn, err := tunnel.NewConn(a, tunnel.Config{})
	if err != nil {
		t.Fatalf("NewConn: %v", err)
	}
	defer conn.Close()
	if conn.Policy() != "static-small" {
		t.Fatalf("policy = %q, want the default", conn.Policy())
	}
	snap := conn.Snapshot()
	if snap.Receive.Budget != flow.DefaultConfig().MemoryBudget {
		t.Fatalf("budget = %d, want the default", snap.Receive.Budget)
	}
	if snap.Role != "agent" {
		t.Fatalf("role = %q", snap.Role)
	}
}

func TestOversizedTargetAddressIsRejected(t *testing.T) {
	client, _ := pair(t, "static-small")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	long := strings.Repeat("a", protocol.MaxControlPayload+1)
	if _, err := client.Open(ctx, long); !errors.Is(err, tunnel.ErrProtocol) {
		t.Fatalf("open error = %v, want %v", err, tunnel.ErrProtocol)
	}
}

func TestGoroutinesAreReleasedAfterClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	runtime.GC()
	before := runtime.NumGoroutine()

	clientRaw, serverRaw := testutil.Pipe()
	clientCfg := tunnel.DefaultConfig(tunnel.RoleClient)
	clientCfg.Flow = smallFlow()
	serverCfg := tunnel.DefaultConfig(tunnel.RoleServer)
	serverCfg.Flow = smallFlow()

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

	gatewayDone := make(chan struct{})
	go func() {
		defer close(gatewayDone)
		echoGateway(ctx, server)
	}()

	for i := 0; i < 5; i++ {
		s, err := client.Open(ctx, "target:80")
		if err != nil {
			t.Fatalf("open %d: %v", i, err)
		}
		payload := testutil.Payload(64<<10, uint64(i))
		go func() {
			_, _ = s.Write(payload)
			_ = s.CloseWrite()
		}()
		if _, err := io.ReadAll(s); err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		_ = s.Close()
	}

	_ = client.Close()
	_ = server.Close()
	_ = client.Wait()
	_ = server.Wait()
	<-gatewayDone

	eventually(t, 10*time.Second, "the goroutines to be released", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= before+2
	})
}

// rawPeer speaks the wire protocol directly, so that the tests can produce
// frames a correct implementation would never send.
type rawPeer struct {
	conn   net.Conn
	enc    *protocol.Encoder
	frames chan *protocol.Frame
	failed chan error
}

func newRawPeer(conn net.Conn) *rawPeer {
	p := &rawPeer{
		conn:   conn,
		enc:    protocol.NewEncoder(conn),
		frames: make(chan *protocol.Frame, 4096),
		failed: make(chan error, 1),
	}
	dec := protocol.NewDecoder(conn)
	go func() {
		for {
			f, err := dec.Decode()
			if err != nil {
				p.failed <- err
				close(p.frames)
				return
			}
			select {
			case p.frames <- f:
			default:
			}
		}
	}()
	return p
}

func (p *rawPeer) send(t *testing.T, f *protocol.Frame) {
	t.Helper()
	if err := p.enc.Encode(f); err != nil {
		t.Fatalf("send %s: %v", f.Type, err)
	}
}

func (p *rawPeer) awaitFailure(t *testing.T, what string) {
	t.Helper()
	select {
	case <-p.failed:
	case <-time.After(10 * time.Second):
		t.Fatalf("the connection was not closed after %s", what)
	}
}

func TestFlowControlViolationClosesTheConnection(t *testing.T) {
	clientRaw, serverRaw := testutil.Pipe()
	cfg := tunnel.DefaultConfig(tunnel.RoleServer)
	cfg.Flow = smallFlow()
	cfg.Policy = "static-small"

	server, err := tunnel.NewConn(serverRaw, cfg)
	if err != nil {
		t.Fatalf("server: %v", err)
	}
	server.Start()
	defer server.Close()

	peer := newRawPeer(clientRaw)
	defer clientRaw.Close()

	peer.send(t, protocol.Open(1, "target:80"))
	// The gateway announced W_min; sending twice as much is a violation.
	window := int(cfg.Flow.MinWindow)
	peer.send(t, protocol.Data(1, 0, make([]byte, window)))
	peer.send(t, protocol.Data(1, uint64(window), make([]byte, window)))

	peer.awaitFailure(t, "a flow-control violation")
}

func TestUnexpectedOpenOnTheAgentIsAProtocolError(t *testing.T) {
	clientRaw, serverRaw := testutil.Pipe()
	cfg := tunnel.DefaultConfig(tunnel.RoleClient)
	cfg.Flow = smallFlow()

	client, err := tunnel.NewConn(clientRaw, cfg)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	client.Start()
	defer client.Close()

	peer := newRawPeer(serverRaw)
	defer serverRaw.Close()

	peer.send(t, protocol.Open(2, "target:80"))
	peer.awaitFailure(t, "an OPEN frame sent to the agent")
}

func TestDataFramesRespectTheConfiguredQuantum(t *testing.T) {
	clientRaw, serverRaw := testutil.Pipe()
	cfg := tunnel.DefaultConfig(tunnel.RoleClient)
	cfg.Flow = smallFlow()
	cfg.MaxDataFrame = 1024

	client, err := tunnel.NewConn(clientRaw, cfg)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	client.Start()
	defer client.Close()

	peer := newRawPeer(serverRaw)
	defer serverRaw.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	opened := make(chan *tunnel.Stream, 1)
	openErr := make(chan error, 1)
	go func() {
		s, err := client.Open(ctx, "target:80")
		if err != nil {
			openErr <- err
			return
		}
		opened <- s
	}()

	for {
		select {
		case f, ok := <-peer.frames:
			if !ok {
				t.Fatal("the connection closed before OPEN arrived")
			}
			if f.Type == protocol.FrameOpen && f.StreamID == 1 {
				goto openReceived
			}
		case <-ctx.Done():
			t.Fatal("OPEN did not arrive")
		}
	}

openReceived:
	// Answer the open and grant generous credit.
	peer.send(t, protocol.MaxData(1<<30))
	peer.send(t, protocol.OpenOK(1))
	peer.send(t, protocol.MaxStreamData(1, 1<<30))

	var stream *tunnel.Stream
	select {
	case stream = <-opened:
	case err := <-openErr:
		t.Fatalf("open: %v", err)
	case <-ctx.Done():
		t.Fatal("the open did not complete")
	}

	const total = 32 << 10
	go func() {
		_, _ = stream.Write(testutil.Payload(total, 3))
		_ = stream.CloseWrite()
	}()

	var received int
	var maxPayload int
	var frames int
	for received < total {
		select {
		case f, ok := <-peer.frames:
			if !ok {
				t.Fatal("the connection closed before the transfer finished")
			}
			if f.Type != protocol.FrameData {
				continue
			}
			frames++
			received += len(f.Payload)
			if len(f.Payload) > maxPayload {
				maxPayload = len(f.Payload)
			}
		case <-ctx.Done():
			t.Fatalf("received only %d of %d bytes", received, total)
		}
	}
	if maxPayload > cfg.MaxDataFrame {
		t.Fatalf("a DATA frame carried %d bytes, the quantum is %d", maxPayload, cfg.MaxDataFrame)
	}
	if frames < total/cfg.MaxDataFrame {
		t.Fatalf("%d frames for %d bytes, want at least %d", frames, total, total/cfg.MaxDataFrame)
	}
}

func TestControlFramesOvertakeQueuedPayload(t *testing.T) {
	clientRaw, serverRaw := testutil.Pipe()
	cfg := tunnel.DefaultConfig(tunnel.RoleClient)
	cfg.Flow = smallFlow()
	cfg.MaxDataFrame = 512
	cfg.PingInterval = 5 * time.Millisecond

	client, err := tunnel.NewConn(clientRaw, cfg)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	client.Start()
	defer client.Close()

	peer := newRawPeer(serverRaw)
	defer serverRaw.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	opened := make(chan *tunnel.Stream, 1)
	go func() {
		s, err := client.Open(ctx, "target:80")
		if err == nil {
			opened <- s
		}
	}()

	for {
		select {
		case f, ok := <-peer.frames:
			if !ok {
				t.Fatal("the connection closed before OPEN arrived")
			}
			if f.Type == protocol.FrameOpen && f.StreamID == 1 {
				goto openReceived
			}
		case <-ctx.Done():
			t.Fatal("OPEN did not arrive")
		}
	}

openReceived:
	peer.send(t, protocol.MaxData(1<<30))
	peer.send(t, protocol.OpenOK(1))
	peer.send(t, protocol.MaxStreamData(1, 1<<30))

	var stream *tunnel.Stream
	select {
	case stream = <-opened:
	case <-ctx.Done():
		t.Fatal("the open did not complete")
	}

	go func() {
		_, _ = stream.Write(testutil.Payload(256<<10, 4))
	}()

	// While a large transfer is in flight, the periodic pings must still be
	// written; control frames are never held back by queued payload.
	var pongs atomic.Int64
	deadline := time.Now().Add(10 * time.Second)
	for pongs.Load() < 3 && time.Now().Before(deadline) {
		select {
		case f, ok := <-peer.frames:
			if !ok {
				t.Fatal("the connection closed early")
			}
			if f.Type == protocol.FramePing {
				pongs.Add(1)
			}
		case <-time.After(time.Second):
		}
	}
	if pongs.Load() < 3 {
		t.Fatalf("only %d pings arrived during a bulk transfer", pongs.Load())
	}
}

func TestPingIsAnsweredWithPong(t *testing.T) {
	clientRaw, serverRaw := testutil.Pipe()
	cfg := tunnel.DefaultConfig(tunnel.RoleClient)
	cfg.Flow = smallFlow()
	cfg.PingInterval = time.Hour

	client, err := tunnel.NewConn(clientRaw, cfg)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	client.Start()
	defer client.Close()

	peer := newRawPeer(serverRaw)
	defer serverRaw.Close()

	peer.send(t, protocol.Ping(4242))
	deadline := time.After(10 * time.Second)
	for {
		select {
		case f, ok := <-peer.frames:
			if !ok {
				t.Fatal("the connection closed before answering")
			}
			if f.Type != protocol.FramePong {
				continue
			}
			if f.Offset != 4242 {
				t.Fatalf("pong token = %d, want 4242", f.Offset)
			}
			return
		case <-deadline:
			t.Fatal("the ping was not answered")
		}
	}
}

// TestFramesForUnknownStreamsAreTolerated covers the frames that arrive after
// the local side already released a stream. They must be absorbed without
// tearing down the connection, and the connection credit they hold must be
// returned.
func TestFramesForUnknownStreamsAreTolerated(t *testing.T) {
	clientRaw, serverRaw := testutil.Pipe()
	cfg := tunnel.DefaultConfig(tunnel.RoleClient)
	cfg.Flow = smallFlow()
	cfg.PingInterval = time.Hour

	client, err := tunnel.NewConn(clientRaw, cfg)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	client.Start()
	defer client.Close()

	peer := newRawPeer(serverRaw)
	defer serverRaw.Close()

	const unknown = 4242
	peer.send(t, protocol.ConnectionBlocked(1<<20))
	peer.send(t, protocol.OpenOK(unknown))
	peer.send(t, protocol.OpenError(unknown, protocol.ErrorInternal, "late"))
	peer.send(t, protocol.MaxStreamData(unknown, 1<<20))
	peer.send(t, protocol.Fin(unknown, 0))
	peer.send(t, protocol.Data(unknown, 0, make([]byte, 1024)))
	peer.send(t, protocol.Reset(unknown, protocol.ErrorInternal, 0))

	// The connection must still be alive and still answering control frames.
	peer.send(t, protocol.Ping(7))
	deadline := time.After(10 * time.Second)
	for {
		select {
		case f, ok := <-peer.frames:
			if !ok {
				t.Fatal("the connection was torn down by frames for unknown streams")
			}
			if f.Type == protocol.FramePong && f.Offset == 7 {
				if err := client.CheckInvariants(); err != nil {
					t.Fatalf("invariants: %v", err)
				}
				snap := client.Snapshot()
				if snap.Receive.Committed > snap.Receive.Budget {
					t.Fatalf("committed %d exceeds the budget %d",
						snap.Receive.Committed, snap.Receive.Budget)
				}
				return
			}
		case <-deadline:
			t.Fatal("the connection stopped answering")
		}
	}
}
