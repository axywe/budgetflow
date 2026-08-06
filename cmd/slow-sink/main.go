// Command slow-sink is the reproducible slow receiver of the testbed. It
// accepts TCP connections and reads them in fixed chunks with a fixed pause
// between reads, so that the back pressure a stream experiences is a property
// of the experiment rather than of the machine it runs on.
package main

import (
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:9101", "listen address")
	control := flag.String("control", "", "serve the rate control endpoint on this address")
	chunk := flag.Int("chunk", 16<<10, "read size in bytes")
	delay := flag.Duration("delay", 50*time.Millisecond, "pause after every read")
	report := flag.Duration("report", 5*time.Second, "throughput report interval")
	socketBuffer := flag.Int("socket-buffer", 0, "fix the receive buffer in bytes")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	l, err := net.Listen("tcp", *listen)
	if err != nil {
		logger.Error("listen failed", "error", err)
		os.Exit(1)
	}
	defer l.Close()
	logger.Info("slow sink listening", "address", l.Addr().String(),
		"chunk", *chunk, "delay", delay.String())

	rate := newRateControl(*delay)
	if *control != "" {
		mux := http.NewServeMux()
		mux.Handle("/rate", rate)
		srv := &http.Server{
			Addr:              *control,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		cl, err := net.Listen("tcp", *control)
		if err != nil {
			logger.Error("control listen failed", "error", err)
			os.Exit(1)
		}
		logger.Info("rate control listening", "address", cl.Addr().String())
		go func() {
			if err := srv.Serve(cl); err != nil && err != http.ErrServerClosed {
				logger.Error("rate control stopped", "error", err)
			}
		}()
	}

	var total atomic.Int64
	if *report > 0 {
		go func() {
			ticker := time.NewTicker(*report)
			defer ticker.Stop()
			previous := int64(0)
			for range ticker.C {
				current := total.Load()
				logger.Info("slow sink progress",
					"total_bytes", current,
					"bytes_per_second", float64(current-previous)/report.Seconds())
				previous = current
			}
		}()
	}

	wrapped := listener{Listener: l, bufferSize: *socketBuffer}
	err = testutil.ServeSlowSink(wrapped, testutil.SlowSinkConfig{
		ChunkSize: *chunk,
		DelayFn:   rate.delay,
	}, func(n int) { total.Add(int64(n)) })
	if err != nil {
		logger.Error("slow sink stopped", "error", err)
		os.Exit(1)
	}
}

// listener fixes the receive buffer of every accepted connection.
type listener struct {
	net.Listener
	bufferSize int
}

func (l listener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tcp, ok := conn.(*net.TCPConn); ok && l.bufferSize > 0 {
		_ = tcp.SetReadBuffer(l.bufferSize)
	}
	return conn, nil
}
