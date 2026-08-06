package socks5

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
)

func TestReadGreetingSelectsNoAuthentication(t *testing.T) {
	rw := &readWriter{r: bytes.NewReader([]byte{version5, 2, 0x02, authNone})}
	if err := readGreeting(rw); err != nil {
		t.Fatalf("readGreeting: %v", err)
	}
	if got := rw.w.Bytes(); !bytes.Equal(got, []byte{version5, authNone}) {
		t.Fatalf("reply = %v", got)
	}
}

func TestReadGreetingRejectsUnsupportedInput(t *testing.T) {
	t.Run("version", func(t *testing.T) {
		rw := &readWriter{r: bytes.NewReader([]byte{0x04, 1, authNone})}
		if err := readGreeting(rw); !errors.Is(err, ErrVersion) {
			t.Fatalf("err = %v, want %v", err, ErrVersion)
		}
	})
	t.Run("no acceptable method", func(t *testing.T) {
		rw := &readWriter{r: bytes.NewReader([]byte{version5, 1, 0x02})}
		if err := readGreeting(rw); !errors.Is(err, ErrNoMethod) {
			t.Fatalf("err = %v, want %v", err, ErrNoMethod)
		}
		if got := rw.w.Bytes(); !bytes.Equal(got, []byte{version5, authNoAcceptable}) {
			t.Fatalf("reply = %v", got)
		}
	})
	t.Run("truncated", func(t *testing.T) {
		rw := &readWriter{r: bytes.NewReader([]byte{version5, 3, authNone})}
		if err := readGreeting(rw); err == nil {
			t.Fatal("a truncated method list must be rejected")
		}
	})
	t.Run("empty", func(t *testing.T) {
		rw := &readWriter{r: bytes.NewReader(nil)}
		if err := readGreeting(rw); err == nil {
			t.Fatal("an empty greeting must be rejected")
		}
	})
}

func request(atyp byte, addr []byte, port uint16) []byte {
	out := []byte{version5, cmdConnect, 0x00, atyp}
	out = append(out, addr...)
	return binary.BigEndian.AppendUint16(out, port)
}

func TestReadRequestDecodesEveryAddressType(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		want string
	}{
		{"ipv4", request(atypIPv4, []byte{10, 0, 0, 7}, 8080), "10.0.0.7:8080"},
		{"ipv6", request(atypIPv6, net.ParseIP("2001:db8::1").To16(), 443), "[2001:db8::1]:443"},
		{"domain", request(atypDomain, append([]byte{11}, []byte("example.com")...), 22), "example.com:22"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := readRequest(bytes.NewReader(tc.raw))
			if err != nil {
				t.Fatalf("readRequest: %v", err)
			}
			if req.Address != tc.want {
				t.Fatalf("address = %q, want %q", req.Address, tc.want)
			}
			if req.Command != cmdConnect {
				t.Fatalf("command = %d", req.Command)
			}
			if !strings.Contains(req.String(), tc.want) {
				t.Fatalf("description = %q", req.String())
			}
		})
	}
}

func TestReadRequestRejectsMalformedInput(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		want error
	}{
		{"version", []byte{0x04, cmdConnect, 0, atypIPv4, 1, 2, 3, 4, 0, 80}, ErrVersion},
		{"address type", request(0x09, []byte{1, 2, 3, 4}, 80), ErrAddressType},
		{"empty domain", request(atypDomain, []byte{0}, 80), ErrMalformedHost},
		{"invalid domain", request(atypDomain, append([]byte{5}, []byte("a b/c")...), 80), ErrMalformedHost},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := readRequest(bytes.NewReader(tc.raw)); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}

	full := request(atypIPv4, []byte{1, 2, 3, 4}, 80)
	for _, n := range []int{0, 2, 4, 6, len(full) - 1} {
		if _, err := readRequest(bytes.NewReader(full[:n])); err == nil {
			t.Fatalf("truncation at %d bytes was accepted", n)
		}
	}
	domain := request(atypDomain, append([]byte{11}, []byte("example.com")...), 22)
	if _, err := readRequest(bytes.NewReader(domain[:6])); err == nil {
		t.Fatal("a truncated domain must be rejected")
	}
	if _, err := readRequest(bytes.NewReader(domain[:4])); err == nil {
		t.Fatal("a missing domain length must be rejected")
	}
	ipv6 := request(atypIPv6, net.ParseIP("2001:db8::1").To16(), 443)
	if _, err := readRequest(bytes.NewReader(ipv6[:10])); err == nil {
		t.Fatal("a truncated IPv6 address must be rejected")
	}
}

func TestWriteReplyUsesTheUnspecifiedBoundAddress(t *testing.T) {
	var buf bytes.Buffer
	if err := writeReply(&buf, replySuccess); err != nil {
		t.Fatalf("writeReply: %v", err)
	}
	want := []byte{version5, replySuccess, 0x00, atypIPv4, 0, 0, 0, 0, 0, 0}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("reply = %v, want %v", buf.Bytes(), want)
	}
}

func TestReplyCodeForMapsFailures(t *testing.T) {
	timeout := &net.OpError{Op: "dial", Err: timeoutError{}}
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	cases := []struct {
		err  error
		want byte
	}{
		{nil, replySuccess},
		{ErrCommand, replyCommandNotSupported},
		{ErrAddressType, replyAddressNotSupported},
		{timeout, replyHostUnreachable},
		{refused, replyConnectionRefused},
		{errors.New("other"), replyGeneralFailure},
	}
	for _, tc := range cases {
		if got := replyCodeFor(tc.err); got != tc.want {
			t.Fatalf("replyCodeFor(%v) = %d, want %d", tc.err, got, tc.want)
		}
	}
}

type timeoutError struct{}

func (timeoutError) Error() string { return "timeout" }
func (timeoutError) Timeout() bool { return true }

func TestValidDomainRejectsControlCharacters(t *testing.T) {
	if !validDomain("host-1.example_test.com") {
		t.Fatal("a legal host name was rejected")
	}
	for _, host := range []string{"", strings.Repeat("a", 256), "a b", "a/b", "a\x00b"} {
		if validDomain(host) {
			t.Fatalf("host %q was accepted", host)
		}
	}
}

// readWriter joins a reader and a recording writer into one io.ReadWriter.
type readWriter struct {
	r io.Reader
	w bytes.Buffer
}

func (rw *readWriter) Read(p []byte) (int, error)  { return rw.r.Read(p) }
func (rw *readWriter) Write(p []byte) (int, error) { return rw.w.Write(p) }

// echoDialer hands out streams connected to a real TCP echo service, so that
// the half close of a stream behaves like the tunnel stream it stands in for.
type echoDialer struct {
	target    string
	err       error
	mu        sync.Mutex
	addresses []string
}

func (d *echoDialer) Open(_ context.Context, address string) (Stream, error) {
	d.mu.Lock()
	d.addresses = append(d.addresses, address)
	d.mu.Unlock()
	if d.err != nil {
		return nil, d.err
	}
	conn, err := net.Dial("tcp", d.target)
	if err != nil {
		return nil, err
	}
	return conn.(*net.TCPConn), nil
}

func (d *echoDialer) seen() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.addresses...)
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

// startEcho runs a TCP echo service for the duration of the test.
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

func startServer(t *testing.T, dialer Dialer) (string, context.CancelFunc) {
	t.Helper()
	l := listenLocal(t)
	ctx, cancel := context.WithCancel(context.Background())
	srv := &Server{
		Dialer:           dialer,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
		HandshakeTimeout: 5 * time.Second,
		DialTimeout:      5 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx, l)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return l.Addr().String(), cancel
}

// negotiate performs the client side handshake and returns the reply code.
func negotiate(t *testing.T, addr, target string, command byte) (net.Conn, byte) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	if _, err := conn.Write([]byte{version5, 1, authNone}); err != nil {
		t.Fatalf("greeting: %v", err)
	}
	reply := make([]byte, 2)
	if _, err := io.ReadFull(conn, reply); err != nil {
		t.Fatalf("greeting reply: %v", err)
	}
	if reply[0] != version5 || reply[1] != authNone {
		t.Fatalf("greeting reply = %v", reply)
	}

	host, portText, err := net.SplitHostPort(target)
	if err != nil {
		t.Fatalf("split target: %v", err)
	}
	var port uint16
	for _, c := range portText {
		port = port*10 + uint16(c-'0')
	}
	raw := []byte{version5, command, 0x00, atypDomain, byte(len(host))}
	raw = append(raw, host...)
	raw = binary.BigEndian.AppendUint16(raw, port)
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("request: %v", err)
	}

	answer := make([]byte, 10)
	if _, err := io.ReadFull(conn, answer); err != nil {
		t.Fatalf("request reply: %v", err)
	}
	return conn, answer[1]
}

func TestServerRelaysThroughTheTunnel(t *testing.T) {
	dialer := &echoDialer{target: startEcho(t)}
	addr, _ := startServer(t, dialer)

	conn, code := negotiate(t, addr, "echo.internal:80", cmdConnect)
	defer conn.Close()
	if code != replySuccess {
		t.Fatalf("reply code = %d, want success", code)
	}

	if _, err := conn.Write([]byte("hello tunnel")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, len("hello tunnel"))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "hello tunnel" {
		t.Fatalf("echo = %q", buf)
	}
	if got := dialer.seen(); len(got) != 1 || got[0] != "echo.internal:80" {
		t.Fatalf("dialed %v", got)
	}
}

func TestServerForwardsTheHalfClose(t *testing.T) {
	addr, _ := startServer(t, &echoDialer{target: startEcho(t)})

	conn, code := negotiate(t, addr, "echo.internal:80", cmdConnect)
	defer conn.Close()
	if code != replySuccess {
		t.Fatalf("reply code = %d", code)
	}
	if _, err := conn.Write([]byte("half")); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := conn.(*net.TCPConn).CloseWrite(); err != nil {
		t.Fatalf("close write: %v", err)
	}
	got, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read all: %v", err)
	}
	if string(got) != "half" {
		t.Fatalf("received %q, want %q", got, "half")
	}
}

func TestServerRejectsUnsupportedCommands(t *testing.T) {
	addr, _ := startServer(t, &echoDialer{target: startEcho(t)})
	conn, code := negotiate(t, addr, "echo.internal:80", 0x02) // BIND
	defer conn.Close()
	if code != replyCommandNotSupported {
		t.Fatalf("reply code = %d, want %d", code, replyCommandNotSupported)
	}
}

func TestServerReportsADialFailure(t *testing.T) {
	dialer := &echoDialer{err: &net.OpError{Op: "dial", Err: errors.New("refused")}}
	addr, _ := startServer(t, dialer)
	conn, code := negotiate(t, addr, "down.internal:80", cmdConnect)
	defer conn.Close()
	if code != replyConnectionRefused {
		t.Fatalf("reply code = %d, want %d", code, replyConnectionRefused)
	}
}

func TestServerClosesConnectionsWithABadGreeting(t *testing.T) {
	addr, _ := startServer(t, &echoDialer{target: startEcho(t)})
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte{0x04, 1, authNone}); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}
	// The server drops the connection; depending on the platform that surfaces
	// as a clean EOF or as a reset, but never as payload.
	n, err := conn.Read(make([]byte, 16))
	if n != 0 {
		t.Fatalf("server answered %d bytes to an unsupported version", n)
	}
	if err == nil {
		t.Fatal("the connection was not terminated")
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("the connection stayed open: %v", err)
	}
}

func TestServeStopsWhenTheContextIsCancelled(t *testing.T) {
	l := listenLocal(t)
	ctx, cancel := context.WithCancel(context.Background())
	srv := &Server{Dialer: &echoDialer{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}

	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, l) }()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve returned %v, want nil after cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop after cancellation")
	}
}

func TestServeReportsAListenerFailure(t *testing.T) {
	l := listenLocal(t)
	_ = l.Close()

	srv := &Server{Dialer: &echoDialer{}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := srv.Serve(context.Background(), l); err == nil {
		t.Fatal("a broken listener must be reported")
	}
}

func TestServerReportsAMalformedRequest(t *testing.T) {
	addr, _ := startServer(t, &echoDialer{target: startEcho(t)})
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("deadline: %v", err)
	}

	if _, err := conn.Write([]byte{version5, 1, authNone}); err != nil {
		t.Fatalf("greeting: %v", err)
	}
	if _, err := io.ReadFull(conn, make([]byte, 2)); err != nil {
		t.Fatalf("greeting reply: %v", err)
	}
	// An unsupported address type is answered with a general failure.
	if _, err := conn.Write([]byte{version5, cmdConnect, 0x00, 0x09, 1, 2, 3, 4, 0, 80}); err != nil {
		t.Fatalf("request: %v", err)
	}
	reply := make([]byte, 10)
	if _, err := io.ReadFull(conn, reply); err != nil {
		t.Fatalf("request reply: %v", err)
	}
	if reply[1] != replyGeneralFailure {
		t.Fatalf("reply code = %d, want %d", reply[1], replyGeneralFailure)
	}
}

func TestServeInstallsItsDefaults(t *testing.T) {
	l := listenLocal(t)
	ctx, cancel := context.WithCancel(context.Background())
	srv := &Server{Dialer: &echoDialer{}}

	done := make(chan error, 1)
	go func() { done <- srv.Serve(ctx, l) }()
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop")
	}
	if srv.Logger == nil || srv.HandshakeTimeout == 0 || srv.DialTimeout == 0 {
		t.Fatalf("defaults were not installed: %+v", srv)
	}
}
