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
	if err := waitForTCP(ctx, *address, *interval); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func waitForTCP(ctx context.Context, address string, interval time.Duration) error {
	if _, _, err := net.SplitHostPort(address); err != nil {
		return fmt.Errorf("tcpcheck: invalid address %q: %w", address, err)
	}
	if interval <= 0 {
		interval = 50 * time.Millisecond
	}
	var dialer net.Dialer
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, interval)
		conn, err := dialer.DialContext(attemptCtx, "tcp", address)
		cancel()
		if err == nil {
			_ = conn.Close()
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
