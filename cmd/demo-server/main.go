// Command demo-server is the target HTTP server of the testbed. It serves the
// bulk and short objects of the workloads and provides an upload sink, so that
// the experiments do not depend on external services.
package main

import (
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:9080", "listen address")
	maxSize := flag.Int64("max-size", 1<<30, "largest object that may be requested")
	readTimeout := flag.Duration("read-timeout", 60*time.Second, "request read timeout")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	srv := &http.Server{
		Addr:              *listen,
		Handler:           newMux(*maxSize),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       *readTimeout,
	}
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		logger.Error("listen failed", "error", err)
		os.Exit(1)
	}
	logger.Info("demo server listening", "address", l.Addr().String())
	if err := srv.Serve(l); err != nil && err != http.ErrServerClosed {
		logger.Error("demo server stopped", "error", err)
		os.Exit(1)
	}
}

// newMux builds the endpoints of the testbed target server.
func newMux(maxSize int64) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /bulk", func(w http.ResponseWriter, r *http.Request) {
		size, err := parseSize(r.URL.Query().Get("size"), 64<<20, maxSize)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		chunk := testutil.Payload(64<<10, 1)
		for sent := int64(0); sent < size; {
			n := int64(len(chunk))
			if remaining := size - sent; remaining < n {
				n = remaining
			}
			if _, err := w.Write(chunk[:n]); err != nil {
				return
			}
			sent += n
		}
	})
	mux.HandleFunc("GET /small", func(w http.ResponseWriter, r *http.Request) {
		size, err := parseSize(r.URL.Query().Get("size"), 4<<10, 1<<20)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(testutil.Payload(int(size), 2))
	})
	mux.HandleFunc("POST /upload", func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, strconv.FormatInt(n, 10)+"\n")
	})
	return mux
}

func parseSize(raw string, fallback, max int64) (int64, error) {
	if raw == "" {
		return fallback, nil
	}
	size, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || size < 0 {
		return 0, errInvalidSize
	}
	if size > max {
		return 0, errSizeTooLarge
	}
	return size, nil
}

var (
	errInvalidSize  = errorString("invalid size")
	errSizeTooLarge = errorString("requested size exceeds the configured maximum")
)

type errorString string

func (e errorString) Error() string { return string(e) }
