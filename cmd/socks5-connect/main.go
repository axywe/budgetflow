// Command socks5-connect bridges standard input and output to one target
// through SOCKS5. OpenSSH uses it as a ProxyCommand for real interactive-load
// measurements.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/clawud/budgetflow/internal/workload"
)

type options struct {
	proxy   string
	target  string
	timeout time.Duration
}

func main() {
	proxy := flag.String("proxy", "", "SOCKS5 proxy address")
	timeout := flag.Duration("timeout", 30*time.Second, "connect and handshake timeout")
	flag.Parse()
	if flag.NArg() != 2 {
		fmt.Fprintln(os.Stderr, "usage: socks5-connect -proxy host:port target-host target-port")
		os.Exit(2)
	}

	target := net.JoinHostPort(flag.Arg(0), flag.Arg(1))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Stdin, os.Stdout, options{proxy: *proxy, target: target, timeout: *timeout}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, in io.Reader, out io.Writer, opts options) error {
	if opts.proxy == "" {
		return errors.New("socks5-connect: -proxy is required")
	}
	if _, _, err := net.SplitHostPort(opts.target); err != nil {
		return fmt.Errorf("socks5-connect: invalid target %q: %w", opts.target, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	dialer := workload.Dialer{Proxy: opts.proxy, Timeout: opts.timeout}
	conn, err := dialer.DialContext(ctx, "tcp", opts.target)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	upload := make(chan error, 1)
	go func() {
		_, err := io.Copy(conn, in)
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		upload <- err
	}()
	_, downloadErr := io.Copy(out, conn)
	_ = conn.Close()
	uploadErr := <-upload
	if err := ctx.Err(); err != nil {
		return err
	}
	if downloadErr != nil && !errors.Is(downloadErr, net.ErrClosed) {
		return downloadErr
	}
	if uploadErr != nil && !errors.Is(uploadErr, net.ErrClosed) {
		return uploadErr
	}
	return nil
}
