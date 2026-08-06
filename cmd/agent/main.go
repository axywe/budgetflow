// Command agent is the local endpoint of the tunnel. It exposes a SOCKS5 proxy
// to the applications, turns every accepted connection into a logical stream
// and multiplexes all of them over a single TLS connection to the gateway.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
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
	listen := flag.String("listen", "127.0.0.1:1080", "SOCKS5 listen address")
	gateway := flag.String("gateway", "127.0.0.1:8443", "gateway address")
	serverName := flag.String("server-name", "localhost", "expected TLS server name")
	caFile := flag.String("ca", "", "PEM file with the certificate to trust")
	insecure := flag.Bool("insecure", false, "skip TLS verification (testbed only)")
	statusEvery := flag.Duration("status", 0, "print a state snapshot at this interval")
	flowFlags := cli.RegisterFlow(flag.CommandLine)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(logger, *listen, *gateway, *serverName, *caFile, *insecure, *statusEvery, flowFlags); err != nil {
		logger.Error("agent stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger, listen, gateway, serverName, caFile string,
	insecure bool, statusEvery time.Duration, flowFlags *cli.FlowFlags) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, recorder, err := flowFlags.TunnelConfig(tunnel.RoleClient)
	if err != nil {
		return err
	}
	defer recorder.Close()

	tlsCfg, err := cli.ClientTLS(caFile, serverName, insecure)
	if err != nil {
		return err
	}
	if insecure {
		logger.Warn("TLS verification disabled; use only in the testbed")
	}

	raw, err := tls.Dial("tcp", gateway, tlsCfg)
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
		"gateway", gateway, "policy", conn.Policy(),
		"budget", cfg.Flow.MemoryBudget, "min_window", cfg.Flow.MinWindow,
		"max_window", cfg.Flow.MaxWindow)

	if statusEvery > 0 {
		go printStatus(ctx, conn, statusEvery)
	}

	l, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	defer l.Close()
	logger.Info("socks5 listening", "address", l.Addr().String())

	srv := &socks5.Server{Dialer: dialer{conn: conn}, Logger: logger}
	return srv.Serve(ctx, l)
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

func printStatus(ctx context.Context, conn *tunnel.Conn, every time.Duration) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	enc := json.NewEncoder(os.Stdout)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = enc.Encode(conn.Snapshot())
		}
	}
}
