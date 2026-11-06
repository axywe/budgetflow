// Command agent is the local endpoint of the tunnel. It exposes a SOCKS5 proxy
// to the applications, turns every accepted connection into a logical stream
// and multiplexes all of them over a single TLS connection to the gateway.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/clawud/budgetflow/internal/cli"
	"github.com/clawud/budgetflow/internal/socks5"
	"github.com/clawud/budgetflow/internal/tunnel"
)

func main() {
	var opts options
	flag.StringVar(&opts.listen, "listen", "127.0.0.1:1080", "SOCKS5 listen address")
	flag.StringVar(&opts.gateway, "gateway", "127.0.0.1:8443", "gateway address")
	flag.StringVar(&opts.serverName, "server-name", "localhost", "expected TLS server name")
	flag.StringVar(&opts.caFile, "ca", "", "PEM file with the certificate to trust")
	flag.BoolVar(&opts.insecure, "insecure", false, "skip TLS verification (testbed only)")
	flag.IntVar(&opts.socketBuffer, "socket-buffer", 0,
		"fix the buffers of the accepted SOCKS5 connections in bytes")
	flag.DurationVar(&opts.statusEvery, "status", 0, "print a state snapshot at this interval")
	flowFlags := cli.RegisterFlow(flag.CommandLine)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(logger, opts, flowFlags); err != nil {
		logger.Error("agent stopped", "error", err)
		os.Exit(1)
	}
}

// options are the agent settings that are not flow-control parameters.
type options struct {
	listen       string
	gateway      string
	serverName   string
	caFile       string
	insecure     bool
	socketBuffer int
	statusEvery  time.Duration
}

func run(logger *slog.Logger, opts options, flowFlags *cli.FlowFlags) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, recorder, err := flowFlags.TunnelConfig(tunnel.RoleClient)
	if err != nil {
		return err
	}
	defer recorder.Close()

	tlsCfg, err := cli.ClientTLS(opts.caFile, opts.serverName, opts.insecure)
	if err != nil {
		return err
	}
	if opts.insecure {
		logger.Warn("TLS verification disabled; use only in the testbed")
	}

	raw, err := tls.Dial("tcp", opts.gateway, tlsCfg)
	if err != nil {
		return err
	}
	conn, err := tunnel.NewConn(raw, cfg)
	if err != nil {
		_ = raw.Close()
		return err
	}
	conn.Start()
	defer conn.Close()

	logger.Info("tunnel established",
		"gateway", opts.gateway, "policy", conn.Policy(),
		"budget", cfg.Flow.MemoryBudget, "min_window", cfg.Flow.MinWindow,
		"max_window", cfg.Flow.MaxWindow)

	if opts.statusEvery > 0 {
		go func() {
			if err := printStatus(ctx, conn, opts.statusEvery); err != nil {
				logger.Error("status check failed", "error", err)
				_ = conn.Close()
				stop()
			}
		}()
	}

	l, err := net.Listen("tcp", opts.listen)
	if err != nil {
		return err
	}
	defer l.Close()
	logger.Info("socks5 listening", "address", l.Addr().String(),
		"socket_buffer", opts.socketBuffer)

	srv := &socks5.Server{Dialer: dialer{conn: conn}, Logger: logger}
	return srv.Serve(ctx, listener{Listener: l, bufferSize: opts.socketBuffer, logger: logger})
}

// listener fixes the buffers of every accepted SOCKS5 connection. Consumption
// is counted when the local socket accepts the bytes, so an auto-tuned buffer
// here would release credit for data the application has not read yet.
type listener struct {
	net.Listener
	bufferSize int
	logger     *slog.Logger
}

func (l listener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		if err := cli.ConfigureSocketBuffers(tcp, l.bufferSize, "agent", l.logger); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	return conn, nil
}

// dialer adapts the tunnel to the SOCKS5 front end.
type dialer struct {
	conn *tunnel.Conn
}

func (d dialer) Open(ctx context.Context, address string) (socks5.Stream, error) {
	s, err := d.conn.Open(ctx, address)
	if err != nil {
		return nil, err
	}
	return s, nil
}

func printStatus(ctx context.Context, conn *tunnel.Conn, every time.Duration) error {
	return cli.PrintStatus(ctx, conn, every, os.Stdout)
}
