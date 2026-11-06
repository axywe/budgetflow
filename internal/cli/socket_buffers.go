package cli

import (
	"fmt"
	"log/slog"
	"net"
)

// ConfigureSocketBuffers fixes and records the buffers of one local TCP socket.
func ConfigureSocketBuffers(conn *net.TCPConn, requested int, role string, logger *slog.Logger) error {
	if requested < 0 {
		return fmt.Errorf("cli: socket buffer must not be negative: %d", requested)
	}
	if requested == 0 {
		return nil
	}
	if err := conn.SetWriteBuffer(requested); err != nil {
		return fmt.Errorf("cli: set socket send buffer: %w", err)
	}
	if err := conn.SetReadBuffer(requested); err != nil {
		return fmt.Errorf("cli: set socket receive buffer: %w", err)
	}
	send, receive, err := socketBufferSizes(conn)
	if err != nil {
		return fmt.Errorf("cli: read effective socket buffers: %w", err)
	}
	logger.Info("socket buffers configured", "role", role, "requested", requested,
		"effective_sndbuf", send, "effective_rcvbuf", receive)
	return nil
}
