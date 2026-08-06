// Package socks5 implements the subset of SOCKS5 the agent needs: no
// authentication and the CONNECT command. Every accepted connection becomes
// one logical tunnel stream.
package socks5

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
)

const (
	version5         = 0x05
	authNone         = 0x00
	authNoAcceptable = 0xFF

	cmdConnect = 0x01

	atypIPv4   = 0x01
	atypDomain = 0x03
	atypIPv6   = 0x04
)

// Reply codes of RFC 1928.
const (
	replySuccess             = 0x00
	replyGeneralFailure      = 0x01
	replyHostUnreachable     = 0x04
	replyConnectionRefused   = 0x05
	replyCommandNotSupported = 0x07
	replyAddressNotSupported = 0x08
)

// Protocol errors.
var (
	ErrVersion       = errors.New("socks5: unsupported protocol version")
	ErrNoMethod      = errors.New("socks5: no acceptable authentication method")
	ErrCommand       = errors.New("socks5: unsupported command")
	ErrAddressType   = errors.New("socks5: unsupported address type")
	ErrMalformedHost = errors.New("socks5: malformed destination host")
)

// Request is a decoded SOCKS5 request.
type Request struct {
	Command byte
	Address string
}

// readGreeting performs the method negotiation and selects "no
// authentication". The agent is expected to listen on a loopback address.
func readGreeting(rw io.ReadWriter) error {
	header := make([]byte, 2)
	if _, err := io.ReadFull(rw, header); err != nil {
		return err
	}
	if header[0] != version5 {
		return ErrVersion
	}
	methods := make([]byte, int(header[1]))
	if _, err := io.ReadFull(rw, methods); err != nil {
		return err
	}
	for _, m := range methods {
		if m == authNone {
			_, err := rw.Write([]byte{version5, authNone})
			return err
		}
	}
	_, _ = rw.Write([]byte{version5, authNoAcceptable})
	return ErrNoMethod
}

// readRequest decodes one SOCKS5 request. Lengths are bounded by the wire
// format itself, so no unbounded allocation is possible.
func readRequest(r io.Reader) (*Request, error) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	if header[0] != version5 {
		return nil, ErrVersion
	}

	var host string
	switch header[3] {
	case atypIPv4:
		buf := make([]byte, net.IPv4len)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		host = net.IP(buf).String()
	case atypIPv6:
		buf := make([]byte, net.IPv6len)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		host = net.IP(buf).String()
	case atypDomain:
		var length [1]byte
		if _, err := io.ReadFull(r, length[:]); err != nil {
			return nil, err
		}
		if length[0] == 0 {
			return nil, ErrMalformedHost
		}
		buf := make([]byte, int(length[0]))
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		host = string(buf)
		if !validDomain(host) {
			return nil, ErrMalformedHost
		}
	default:
		return nil, ErrAddressType
	}

	var port [2]byte
	if _, err := io.ReadFull(r, port[:]); err != nil {
		return nil, err
	}
	return &Request{
		Command: header[1],
		Address: net.JoinHostPort(host, strconv.Itoa(int(binary.BigEndian.Uint16(port[:])))),
	}, nil
}

// writeReply answers a request. The bound address is reported as 0.0.0.0:0
// because the tunnel, not the agent, owns the outbound socket.
func writeReply(w io.Writer, code byte) error {
	_, err := w.Write([]byte{version5, code, 0x00, atypIPv4, 0, 0, 0, 0, 0, 0})
	return err
}

// replyCodeFor maps a dial failure onto a SOCKS5 reply code.
func replyCodeFor(err error) byte {
	switch {
	case err == nil:
		return replySuccess
	case errors.Is(err, ErrCommand):
		return replyCommandNotSupported
	case errors.Is(err, ErrAddressType):
		return replyAddressNotSupported
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		if opErr.Timeout() {
			return replyHostUnreachable
		}
		return replyConnectionRefused
	}
	return replyGeneralFailure
}

func validDomain(host string) bool {
	if host == "" || len(host) > 255 {
		return false
	}
	for i := 0; i < len(host); i++ {
		c := host[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '.' || c == '-' || c == '_' || c == ':':
		default:
			return false
		}
	}
	return true
}

func (r *Request) String() string {
	return fmt.Sprintf("socks5 request cmd=%d address=%s", r.Command, r.Address)
}
