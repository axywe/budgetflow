// Package workload drives reproducible application load through the tunnel.
// The scenario, not the tunnel, decides what traffic exists and when, so that
// every policy under test sees exactly the same sequence of application
// actions. Completion times are measured here, at the application, because the
// tunnel cannot see when an operation is finished from the client's point of
// view.
package workload

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"
)

const (
	socksVersion = 0x05
	socksNoAuth  = 0x00
	socksConnect = 0x01

	atypIPv4   = 0x01
	atypDomain = 0x03
	atypIPv6   = 0x04
)

// Handshake errors.
var (
	ErrProxyVersion = errors.New("workload: proxy answered with an unsupported SOCKS version")
	ErrProxyAuth    = errors.New("workload: proxy refused no-authentication access")
	ErrHostTooLong  = errors.New("workload: host does not fit the SOCKS5 address field")
)

// ReplyError is a CONNECT refused by the proxy.
type ReplyError struct {
	Code    byte
	Address string
}

func (e *ReplyError) Error() string {
	return fmt.Sprintf("workload: connect to %s failed: %s (%#x)", e.Address, replyText(e.Code), e.Code)
}

func replyText(code byte) string {
	switch code {
	case 0x01:
		return "general failure"
	case 0x02:
		return "connection not allowed"
	case 0x03:
		return "network unreachable"
	case 0x04:
		return "host unreachable"
	case 0x05:
		return "connection refused"
	case 0x06:
		return "TTL expired"
	case 0x07:
		return "command not supported"
	case 0x08:
		return "address type not supported"
	default:
		return "unknown reply"
	}
}

// Dialer opens connections through a SOCKS5 proxy. An empty Proxy dials the
// target directly, which is how an isolated baseline run is measured against
// the same code path.
type Dialer struct {
	Proxy   string
	Timeout time.Duration
}

// DialContext implements the dial function of net/http.Transport.
func (d *Dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if d.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, d.Timeout)
		defer cancel()
	}
	var nd net.Dialer
	if d.Proxy == "" {
		return nd.DialContext(ctx, network, address)
	}

	request, err := connectRequest(address)
	if err != nil {
		return nil, err
	}
	conn, err := nd.DialContext(ctx, "tcp", d.Proxy)
	if err != nil {
		return nil, fmt.Errorf("workload: dial proxy %s: %w", d.Proxy, err)
	}

	// The handshake inherits the deadline of ctx; the relay phase must not.
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })

	if err := handshake(conn, request, address); err != nil {
		stop()
		_ = conn.Close()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, err
	}
	if !stop() {
		_ = conn.Close()
		return nil, ctx.Err()
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func handshake(conn net.Conn, request []byte, address string) error {
	if _, err := conn.Write([]byte{socksVersion, 0x01, socksNoAuth}); err != nil {
		return fmt.Errorf("workload: send greeting: %w", err)
	}
	var greeting [2]byte
	if _, err := io.ReadFull(conn, greeting[:]); err != nil {
		return fmt.Errorf("workload: read greeting reply: %w", err)
	}
	if greeting[0] != socksVersion {
		return fmt.Errorf("%w: %#x", ErrProxyVersion, greeting[0])
	}
	if greeting[1] != socksNoAuth {
		return ErrProxyAuth
	}

	if _, err := conn.Write(request); err != nil {
		return fmt.Errorf("workload: send connect: %w", err)
	}
	var reply [4]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		return fmt.Errorf("workload: read connect reply: %w", err)
	}
	if reply[0] != socksVersion {
		return fmt.Errorf("%w: %#x", ErrProxyVersion, reply[0])
	}
	if reply[1] != 0x00 {
		return &ReplyError{Code: reply[1], Address: address}
	}
	return discardBoundAddress(conn, reply[3])
}

// discardBoundAddress consumes the bound address of the reply. Leaving it in
// the stream would prepend it to the first application bytes.
func discardBoundAddress(conn net.Conn, atyp byte) error {
	var length int
	switch atyp {
	case atypIPv4:
		length = net.IPv4len + 2
	case atypIPv6:
		length = net.IPv6len + 2
	case atypDomain:
		var size [1]byte
		if _, err := io.ReadFull(conn, size[:]); err != nil {
			return fmt.Errorf("workload: read bound address: %w", err)
		}
		length = int(size[0]) + 2
	default:
		return fmt.Errorf("workload: proxy replied with address type %#x", atyp)
	}
	if _, err := io.CopyN(io.Discard, conn, int64(length)); err != nil {
		return fmt.Errorf("workload: read bound address: %w", err)
	}
	return nil
}

// connectRequest encodes one CONNECT request for address.
func connectRequest(address string) ([]byte, error) {
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("workload: invalid target address %q: %w", address, err)
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		return nil, fmt.Errorf("workload: invalid port in %q: %w", address, err)
	}

	buf := make([]byte, 0, 4+1+len(host)+2)
	buf = append(buf, socksVersion, socksConnect, 0x00)
	switch ip := net.ParseIP(host); {
	case ip == nil:
		if len(host) == 0 || len(host) > 255 {
			return nil, fmt.Errorf("%w: %d bytes", ErrHostTooLong, len(host))
		}
		buf = append(buf, atypDomain, byte(len(host)))
		buf = append(buf, host...)
	case ip.To4() != nil:
		buf = append(buf, atypIPv4)
		buf = append(buf, ip.To4()...)
	default:
		buf = append(buf, atypIPv6)
		buf = append(buf, ip.To16()...)
	}
	return binary.BigEndian.AppendUint16(buf, uint16(port)), nil
}
