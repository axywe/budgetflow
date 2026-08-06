package testutil

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFakeClockAdvancesAndSets(t *testing.T) {
	c := NewFakeClock(time.Time{})
	start := c.Now()
	if start.IsZero() {
		t.Fatal("a zero start time must fall back to a fixed date")
	}
	c.Advance(90 * time.Second)
	if got := c.Now().Sub(start); got != 90*time.Second {
		t.Fatalf("advanced by %v, want 90s", got)
	}
	target := time.Date(2030, 5, 4, 3, 2, 1, 0, time.UTC)
	c.Set(target)
	if !c.Now().Equal(target) {
		t.Fatalf("Now = %v, want %v", c.Now(), target)
	}
}

func TestFakeClockIsSafeForConcurrentUse(t *testing.T) {
	c := NewFakeClock(time.Time{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				c.Advance(time.Millisecond)
				_ = c.Now()
			}
		}()
	}
	wg.Wait()
	if got := c.Now().Sub(NewFakeClock(time.Time{}).Now()); got != 800*time.Millisecond {
		t.Fatalf("total advance = %v, want 800ms", got)
	}
}

func TestPayloadIsDeterministic(t *testing.T) {
	a := Payload(1024, 7)
	b := Payload(1024, 7)
	c := Payload(1024, 8)
	if len(a) != 1024 {
		t.Fatalf("length = %d, want 1024", len(a))
	}
	if !bytes.Equal(a, b) {
		t.Fatal("the same seed must produce the same payload")
	}
	if bytes.Equal(a, c) {
		t.Fatal("different seeds must produce different payloads")
	}
	if len(Payload(0, 1)) != 0 {
		t.Fatal("a zero length payload must be empty")
	}
}

func TestSlowWriterAcceptsEverythingInChunks(t *testing.T) {
	var pauses atomic.Int64
	w := &SlowWriter{
		Chunk:    16,
		Interval: time.Millisecond,
		Sleep:    func(time.Duration) { pauses.Add(1) },
	}
	n, err := w.Write(make([]byte, 64))
	if err != nil || n != 64 {
		t.Fatalf("Write = (%d, %v), want (64, nil)", n, err)
	}
	if got := pauses.Load(); got != 4 {
		t.Fatalf("paused %d times, want 4", got)
	}
	if got := w.Written(); got != 64 {
		t.Fatalf("Written = %d, want 64", got)
	}
}

func TestSlowWriterUsesDefaultChunkWithoutPause(t *testing.T) {
	w := &SlowWriter{}
	n, err := w.Write(make([]byte, 1024))
	if err != nil || n != 1024 {
		t.Fatalf("Write = (%d, %v), want (1024, nil)", n, err)
	}
}

func TestBlockingWriterBlocksUntilReleased(t *testing.T) {
	w := NewBlockingWriter()
	done := make(chan error, 1)
	go func() {
		_, err := w.Write(make([]byte, 32))
		done <- err
	}()

	select {
	case <-done:
		t.Fatal("the write completed before Release")
	case <-time.After(50 * time.Millisecond):
	}

	w.Release()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("write after release: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the write did not complete after Release")
	}
	if got := w.Written(); got != 32 {
		t.Fatalf("Written = %d, want 32", got)
	}
}

func TestBlockingWriterFailsPendingWritesOnClose(t *testing.T) {
	w := NewBlockingWriter()
	done := make(chan error, 1)
	go func() {
		_, err := w.Write([]byte("x"))
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("write error = %v, want %v", err, io.ErrClosedPipe)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the write did not fail after Close")
	}
}

func TestShortWriterStopsAtItsBudget(t *testing.T) {
	w := &ShortWriter{Budget: 10}
	n, err := w.Write(make([]byte, 6))
	if n != 6 || err != nil {
		t.Fatalf("first write = (%d, %v)", n, err)
	}
	n, err = w.Write(make([]byte, 6))
	if n != 4 || !errors.Is(err, ErrShortWriter) {
		t.Fatalf("second write = (%d, %v), want (4, %v)", n, err, ErrShortWriter)
	}
	if _, err := w.Write([]byte{1}); !errors.Is(err, ErrShortWriter) {
		t.Fatalf("third write error = %v", err)
	}
}

func TestServeSlowSinkFollowsADynamicDelay(t *testing.T) {
	l, err := ListenLocal()
	if errors.Is(err, ErrListenNotPermitted) {
		t.Skipf("skipping: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer l.Close()

	var asked atomic.Int64
	go func() {
		_ = ServeSlowSink(l, SlowSinkConfig{
			ChunkSize: 128,
			Delay:     time.Hour, // must be ignored while DelayFn is set
			DelayFn:   func() time.Duration { asked.Add(1); return 0 },
		}, nil)
	}()

	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write(make([]byte, 512)); err != nil {
		t.Fatalf("write: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for asked.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if asked.Load() == 0 {
		t.Fatal("DelayFn was never consulted; the rate cannot be changed during a run")
	}
}

func TestServeSlowSinkReadsAtABoundedRate(t *testing.T) {
	l, err := ListenLocal()
	if errors.Is(err, ErrListenNotPermitted) {
		t.Skipf("skipping: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	var read atomic.Int64
	served := make(chan error, 1)
	go func() {
		served <- ServeSlowSink(l, SlowSinkConfig{ChunkSize: 128, Delay: time.Millisecond},
			func(n int) { read.Add(int64(n)) })
	}()

	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := conn.Write(make([]byte, 4096)); err != nil {
		t.Fatalf("write: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for read.Load() < 4096 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := read.Load(); got != 4096 {
		t.Fatalf("sink read %d bytes, want 4096", got)
	}
	_ = conn.Close()

	_ = l.Close()
	select {
	case err := <-served:
		if err == nil {
			t.Fatal("ServeSlowSink must report the listener error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ServeSlowSink did not return after the listener closed")
	}
}

func TestWriteBurstsWritesEveryBurst(t *testing.T) {
	var buf bytes.Buffer
	bursts := []Burst{{Bytes: 100}, {Bytes: 200}, {Bytes: 50}}
	if err := WriteBursts(&buf, bursts, 3); err != nil {
		t.Fatalf("WriteBursts: %v", err)
	}
	if buf.Len() != 350 {
		t.Fatalf("wrote %d bytes, want 350", buf.Len())
	}
	if err := WriteBursts(&ShortWriter{Budget: 10}, bursts, 3); err == nil {
		t.Fatal("expected the writer error to be reported")
	}
}

func TestPipeConnectsBothEnds(t *testing.T) {
	a, b := Pipe()
	defer a.Close()
	defer b.Close()

	go func() { _, _ = a.Write([]byte("ping")) }()
	buf := make([]byte, 4)
	if _, err := io.ReadFull(b, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "ping" {
		t.Fatalf("read %q", buf)
	}
}
