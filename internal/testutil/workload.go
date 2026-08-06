package testutil

import (
	"io"
	"math/rand/v2"
	"net"
	"time"
)

// Payload returns n deterministic bytes. The same seed always produces the
// same bytes, so a run can be replayed exactly.
func Payload(n int, seed uint64) []byte {
	r := rand.New(rand.NewPCG(seed, 0x9E3779B97F4A7C15))
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = byte(r.UintN(256))
	}
	return buf
}

// SlowSinkConfig describes a target server that reads at a bounded rate.
type SlowSinkConfig struct {
	// ChunkSize is the read size.
	ChunkSize int
	// Delay is the pause after every read.
	Delay time.Duration
	// DelayFn overrides Delay for each read, so that a scenario can change the
	// receiver's rate in the middle of a run.
	DelayFn func() time.Duration
}

// ServeSlowSink accepts connections and reads them at the configured rate.
// It is the reproducible back pressure source of the experiments: the local
// receiver, not the network, is the bottleneck.
func ServeSlowSink(l net.Listener, cfg SlowSinkConfig, onBytes func(n int)) error {
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = 16 << 10
	}
	delay := func() time.Duration { return cfg.Delay }
	if cfg.DelayFn != nil {
		delay = cfg.DelayFn
	}
	for {
		conn, err := l.Accept()
		if err != nil {
			return err
		}
		go func() {
			defer conn.Close()
			buf := make([]byte, cfg.ChunkSize)
			for {
				n, err := conn.Read(buf)
				if n > 0 && onBytes != nil {
					onBytes(n)
				}
				if err != nil {
					return
				}
				if d := delay(); d > 0 {
					time.Sleep(d)
				}
			}
		}()
	}
}

// Burst describes one burst of a bursty workload: a payload followed by a
// pause. It reproduces the interactive traffic pattern that must not be
// mistaken for a slow consumer.
type Burst struct {
	Bytes int
	Pause time.Duration
}

// WriteBursts writes the given bursts to w.
func WriteBursts(w io.Writer, bursts []Burst, seed uint64) error {
	for i, b := range bursts {
		if _, err := w.Write(Payload(b.Bytes, seed+uint64(i))); err != nil {
			return err
		}
		if b.Pause > 0 {
			time.Sleep(b.Pause)
		}
	}
	return nil
}
