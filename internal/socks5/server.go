package socks5

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"
)

// Stream is the tunnel side of a proxied connection.
type Stream interface {
	io.ReadWriteCloser
	// CloseWrite ends the sending direction without closing the stream, so
	// that a half closed TCP connection is forwarded as such.
	CloseWrite() error
}

// Dialer opens a logical stream to address through the tunnel.
type Dialer interface {
	Open(ctx context.Context, address string) (Stream, error)
}

// Server is the SOCKS5 front end of the agent.
type Server struct {
	// Dialer opens the tunnel stream for each accepted connection.
	Dialer Dialer
	// HandshakeTimeout bounds the negotiation phase so that a stalled client
	// cannot hold a connection open indefinitely.
	HandshakeTimeout time.Duration
	// DialTimeout bounds the stream open.
	DialTimeout time.Duration
	Logger      *slog.Logger
}

// Serve accepts connections until the listener fails or ctx is cancelled.
func (s *Server) Serve(ctx context.Context, l net.Listener) error {
	if s.Logger == nil {
		s.Logger = slog.Default()
	}
	if s.HandshakeTimeout <= 0 {
		s.HandshakeTimeout = 10 * time.Second
	}
	if s.DialTimeout <= 0 {
		s.DialTimeout = 30 * time.Second
	}

	go func() {
		<-ctx.Done()
		_ = l.Close()
	}()

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.handle(ctx, conn)
		}()
	}
}

func (s *Server) handle(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	if err := conn.SetDeadline(time.Now().Add(s.HandshakeTimeout)); err != nil {
		return
	}
	if err := readGreeting(conn); err != nil {
		s.Logger.Debug("socks5 greeting failed", "error", err)
		return
	}
	req, err := readRequest(conn)
	if err != nil {
		s.Logger.Debug("socks5 request failed", "error", err)
		_ = writeReply(conn, replyGeneralFailure)
		return
	}
	if req.Command != cmdConnect {
		_ = writeReply(conn, replyCommandNotSupported)
		return
	}

	dialCtx, cancel := context.WithTimeout(ctx, s.DialTimeout)
	stream, err := s.Dialer.Open(dialCtx, req.Address)
	cancel()
	if err != nil {
		s.Logger.Debug("tunnel open failed", "address", req.Address, "error", err)
		_ = writeReply(conn, replyCodeFor(err))
		return
	}
	defer stream.Close()

	if err := writeReply(conn, replySuccess); err != nil {
		return
	}
	// The handshake deadline must not apply to the relay phase.
	if err := conn.SetDeadline(time.Time{}); err != nil {
		return
	}

	relay(conn, stream)
}

// relay copies both directions and forwards the half close of either side.
func relay(local net.Conn, remote Stream) {
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		_, _ = io.Copy(remote, local)
		_ = remote.CloseWrite()
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(local, remote)
		if cw, ok := local.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
			return
		}
		_ = local.Close()
	}()

	wg.Wait()
}
