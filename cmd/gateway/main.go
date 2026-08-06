// Command gateway is the remote endpoint of the tunnel. It terminates the TLS
// connection, demultiplexes the logical streams and connects each of them to
// its target server.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/clawud/budgetflow/internal/cli"
	"github.com/clawud/budgetflow/internal/protocol"
	"github.com/clawud/budgetflow/internal/tunnel"
)

type options struct {
	dialTimeout  time.Duration
	socketBuffer int
	statusEvery  time.Duration
}

func main() {
	listen := flag.String("listen", "127.0.0.1:8443", "TLS listen address")
	certFile := flag.String("cert", "", "server certificate (PEM)")
	keyFile := flag.String("key", "", "server private key (PEM)")
	tlsDir := flag.String("tls-dir", ".tls", "directory for the generated testbed certificate")
	dialTimeout := flag.Duration("dial-timeout", 10*time.Second, "outbound connection timeout")
	socketBuffer := flag.Int("socket-buffer", 0,
		"fix the outbound socket send buffer in bytes, so that the kernel buffer cannot hide a slow receiver")
	statusEvery := flag.Duration("status", 0, "print a state snapshot at this interval")
	flowFlags := cli.RegisterFlow(flag.CommandLine)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	opts := options{dialTimeout: *dialTimeout, socketBuffer: *socketBuffer, statusEvery: *statusEvery}
	if err := run(logger, *listen, *certFile, *keyFile, *tlsDir, opts, flowFlags); err != nil {
		logger.Error("gateway stopped", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger, listen, certFile, keyFile, tlsDir string,
	opts options, flowFlags *cli.FlowFlags) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if certFile == "" || keyFile == "" {
		var err error
		certFile, keyFile, err = cli.EnsureTestbedCert(tlsDir, []string{"localhost", "127.0.0.1", "::1"})
		if err != nil {
			return err
		}
		logger.Warn("using a generated self-signed certificate", "cert", certFile)
	}
	tlsCfg, err := cli.ServerTLS(certFile, keyFile)
	if err != nil {
		return err
	}

	cfg, recorder, err := flowFlags.TunnelConfig(tunnel.RoleServer)
	if err != nil {
		return err
	}
	defer recorder.Close()

	l, err := tls.Listen("tcp", listen, tlsCfg)
	if err != nil {
		return err
	}
	defer l.Close()
	logger.Info("gateway listening", "address", l.Addr().String(), "policy", cfg.Policy)

	go func() {
		<-ctx.Done()
		_ = l.Close()
	}()

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		raw, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			serveTunnel(ctx, logger, raw, cfg, opts)
		}()
	}
}

func serveTunnel(ctx context.Context, logger *slog.Logger, raw net.Conn,
	cfg tunnel.Config, opts options) {
	conn, err := tunnel.NewConn(raw, cfg)
	if err != nil {
		logger.Error("tunnel setup failed", "error", err)
		_ = raw.Close()
		return
	}
	conn.Start()
	defer conn.Close()
	logger.Info("tunnel accepted", "peer", raw.RemoteAddr().String(), "policy", conn.Policy())

	if opts.statusEvery > 0 {
		go printStatus(ctx, conn, opts.statusEvery)
	}

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		stream, err := conn.Accept(ctx)
		if err != nil {
			logger.Info("tunnel closed", "peer", raw.RemoteAddr().String(), "error", err)
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			handleStream(ctx, logger, stream, opts)
		}()
	}
}

func handleStream(ctx context.Context, logger *slog.Logger, stream *tunnel.Stream, opts options) {
	defer stream.Close()

	dialCtx, cancel := context.WithTimeout(ctx, opts.dialTimeout)
	defer cancel()

	var d net.Dialer
	target, err := d.DialContext(dialCtx, "tcp", stream.Target())
	if err != nil {
		logger.Debug("outbound dial failed", "target", stream.Target(), "error", err)
		_ = stream.Reject(protocol.ErrorConnectFailed, err.Error())
		return
	}
	defer target.Close()

	if tcp, ok := target.(*net.TCPConn); ok && opts.socketBuffer > 0 {
		// Fixing the kernel send buffer keeps a slow application from being
		// hidden behind an auto-tuned socket buffer.
		_ = tcp.SetWriteBuffer(opts.socketBuffer)
		_ = tcp.SetReadBuffer(opts.socketBuffer)
	}

	if err := stream.Accept(); err != nil {
		return
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		// WriteTo accounts the bytes as released only after the target socket
		// accepted them, which is the consumption definition of the model.
		_, _ = io.Copy(target, stream)
		if tcp, ok := target.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
	}()
	go func() {
		defer wg.Done()
		_, _ = io.Copy(stream, target)
		_ = stream.CloseWrite()
	}()
	wg.Wait()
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
			if err := conn.CheckInvariants(); err != nil && !errors.Is(err, context.Canceled) {
				_ = enc.Encode(map[string]string{"invariant_violation": err.Error()})
			}
			_ = enc.Encode(conn.Snapshot())
		}
	}
}
