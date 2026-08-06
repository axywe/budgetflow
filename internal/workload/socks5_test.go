package workload

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
)

// socks5Request is what a fake proxy decoded from one client handshake.
type socks5Request struct {
	methods []byte
	command byte
	atyp    byte
	host    string
	port    uint16
}

// fakeProxy is a SOCKS5 front end that records the client handshake and then
// answers with a fixed reply code. It exists to drive the client through
// answers a correct proxy never produces.
type fakeProxy struct {
	listener net.Listener
	reply    byte
	// version overrides the version byte of both server messages.
	version byte
	// truncate closes the connection after the greeting reply.
	truncate bool
	// echo relays the payload back once the reply is sent.
	echo bool

	requests chan socks5Request
}

func startFakeProxy(t *testing.T, p *fakeProxy) *fakeProxy {
	t.Helper()
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	p.listener = l
	p.requests = make(chan socks5Request, 4)
	if p.version == 0 {
		p.version = 0x05
	}
	t.Cleanup(func() { _ = l.Close() })

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(conn)
		}
	}()
	return p
}

func (p *fakeProxy) address() string { return p.listener.Addr().String() }

func (p *fakeProxy) serve(conn net.Conn) {
	defer conn.Close()

	header := make([]byte, 2)
	if _, err := io.ReadFull(conn, header); err != nil {
		return
	}
	methods := make([]byte, int(header[1]))
	if _, err := io.ReadFull(conn, methods); err != nil {
		return
	}
	if _, err := conn.Write([]byte{p.version, 0x00}); err != nil {
		return
	}
	if p.truncate {
		return
	}

	req := socks5Request{methods: methods}
	head := make([]byte, 4)
	if _, err := io.ReadFull(conn, head); err != nil {
		return
	}
	req.command, req.atyp = head[1], head[3]
	switch head[3] {
	case 0x01:
		buf := make([]byte, 4)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		req.host = net.IP(buf).String()
	case 0x04:
		buf := make([]byte, 16)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		req.host = net.IP(buf).String()
	case 0x03:
		var length [1]byte
		if _, err := io.ReadFull(conn, length[:]); err != nil {
			return
		}
		buf := make([]byte, int(length[0]))
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		req.host = string(buf)
	default:
		return
	}
	var port [2]byte
	if _, err := io.ReadFull(conn, port[:]); err != nil {
		return
	}
	req.port = binary.BigEndian.Uint16(port[:])
	p.requests <- req

	// A bound address the client must consume before the payload starts.
	reply := []byte{p.version, p.reply, 0x00, 0x01, 127, 0, 0, 1, 0x1F, 0x90}
	if _, err := conn.Write(reply); err != nil {
		return
	}
	if p.echo {
		_, _ = io.Copy(conn, conn)
	}
}

func TestDialerSendsConnectRequest(t *testing.T) {
	tests := []struct {
		name    string
		address string
		atyp    byte
		host    string
		port    uint16
	}{
		{name: "domain", address: "target.example:8080", atyp: 0x03, host: "target.example", port: 8080},
		{name: "ipv4", address: "10.0.0.7:443", atyp: 0x01, host: "10.0.0.7", port: 443},
		{name: "ipv6", address: "[::1]:9000", atyp: 0x04, host: "::1", port: 9000},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			proxy := startFakeProxy(t, &fakeProxy{})
			d := &Dialer{Proxy: proxy.address(), Timeout: 2 * time.Second}

			conn, err := d.DialContext(context.Background(), "tcp", tc.address)
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer conn.Close()

			req := <-proxy.requests
			if req.command != 0x01 {
				t.Errorf("command = %#x, want CONNECT", req.command)
			}
			if req.atyp != tc.atyp {
				t.Errorf("address type = %#x, want %#x", req.atyp, tc.atyp)
			}
			if req.host != tc.host {
				t.Errorf("host = %q, want %q", req.host, tc.host)
			}
			if req.port != tc.port {
				t.Errorf("port = %d, want %d", req.port, tc.port)
			}
			if len(req.methods) != 1 || req.methods[0] != 0x00 {
				t.Errorf("methods = %v, want no authentication only", req.methods)
			}
		})
	}
}

func TestDialerConsumesBoundAddressBeforePayload(t *testing.T) {
	proxy := startFakeProxy(t, &fakeProxy{echo: true})
	d := &Dialer{Proxy: proxy.address(), Timeout: 2 * time.Second}

	conn, err := d.DialContext(context.Background(), "tcp", "target.example:80")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 4)
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "ping" {
		t.Fatalf("payload = %q, want %q; the reply was not fully consumed", buf, "ping")
	}
}

func TestDialerReportsReplyCode(t *testing.T) {
	proxy := startFakeProxy(t, &fakeProxy{reply: 0x05})
	d := &Dialer{Proxy: proxy.address(), Timeout: 2 * time.Second}

	_, err := d.DialContext(context.Background(), "tcp", "target.example:80")
	if err == nil {
		t.Fatal("dial succeeded, want a refused reply")
	}
	var replyErr *ReplyError
	if !errors.As(err, &replyErr) {
		t.Fatalf("error = %v, want a *ReplyError", err)
	}
	if replyErr.Code != 0x05 {
		t.Errorf("code = %#x, want %#x", replyErr.Code, 0x05)
	}
	if !strings.Contains(replyErr.Error(), "refused") {
		t.Errorf("message = %q, want it to name the reply", replyErr.Error())
	}
}

func TestDialerRejectsWrongVersion(t *testing.T) {
	proxy := startFakeProxy(t, &fakeProxy{version: 0x04})
	d := &Dialer{Proxy: proxy.address(), Timeout: 2 * time.Second}

	_, err := d.DialContext(context.Background(), "tcp", "target.example:80")
	if !errors.Is(err, ErrProxyVersion) {
		t.Fatalf("error = %v, want ErrProxyVersion", err)
	}
}

func TestDialerFailsOnTruncatedHandshake(t *testing.T) {
	proxy := startFakeProxy(t, &fakeProxy{truncate: true})
	d := &Dialer{Proxy: proxy.address(), Timeout: 2 * time.Second}

	if _, err := d.DialContext(context.Background(), "tcp", "target.example:80"); err == nil {
		t.Fatal("dial succeeded on a truncated handshake")
	}
}

func TestDialerRejectsOversizedHost(t *testing.T) {
	proxy := startFakeProxy(t, &fakeProxy{})
	d := &Dialer{Proxy: proxy.address(), Timeout: 2 * time.Second}

	address := net.JoinHostPort(strings.Repeat("a", 256), "80")
	if _, err := d.DialContext(context.Background(), "tcp", address); err == nil {
		t.Fatal("dial succeeded with a host longer than the wire format allows")
	}
}

func TestDialerWithoutProxyDialsDirectly(t *testing.T) {
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer l.Close()
	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}()

	d := &Dialer{Timeout: 2 * time.Second}
	conn, err := d.DialContext(context.Background(), "tcp", l.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("direct")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 6)
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "direct" {
		t.Fatalf("payload = %q, want %q", buf, "direct")
	}
}

func TestDialerHonoursCancelledContext(t *testing.T) {
	proxy := startFakeProxy(t, &fakeProxy{})
	d := &Dialer{Proxy: proxy.address(), Timeout: 2 * time.Second}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := d.DialContext(ctx, "tcp", "target.example:80"); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
}
