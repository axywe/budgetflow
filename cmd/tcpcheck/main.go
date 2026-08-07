// Command tcpcheck waits until a TCP listener accepts connections. The lab
// harness runs it inside network namespaces for deterministic readiness checks.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"time"
)

func main() {
	address := flag.String("address", "", "TCP address to probe")
	timeout := flag.Duration("timeout", 10*time.Second, "maximum wait")
	interval := flag.Duration("interval", 50*time.Millisecond, "delay between attempts")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := waitForTCP(ctx, *address, *interval, dialTCP); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// dialAttempt establishes one connection and closes it again.
type dialAttempt func(ctx context.Context, address string) error

func dialTCP(ctx context.Context, address string) error {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return err
	}
	return conn.Close()
}

func waitForTCP(ctx context.Context, address string, interval time.Duration, dial dialAttempt) error {
	if _, _, err := net.SplitHostPort(address); err != nil {
		return fmt.Errorf("tcpcheck: invalid address %q: %w", address, err)
	}
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	for {
		// One attempt is bounded by the overall deadline, never by the retry
		// interval: on a shaped path the handshake outlasts the interval.
		if err := dial(ctx, address); err == nil {
			return nil
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
