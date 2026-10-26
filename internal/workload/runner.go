package workload

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
)

// chunkSize is the write size of the raw tasks. It is larger than the DATA
// frame so that the tunnel, not the application, decides how traffic is cut up.
const chunkSize = 64 << 10

// Runner executes a scenario against one endpoint. The same runner, the same
// scenario and the same seed produce the same sequence of application actions
// for every policy under test.
type Runner struct {
	Scenario *Scenario
	// Dialer reaches the targets, through the SOCKS5 front end of the agent or
	// directly for an isolated baseline.
	Dialer *Dialer
	// Recorder receives every operation as it completes. The caller owns it.
	Recorder Recorder
	// SSH configures real OpenSSH tasks.
	SSH    SSHConfig
	Logger *slog.Logger
}

// runState is the shared state of one run.
type runState struct {
	start    time.Time
	recorder Recorder

	mu      sync.Mutex
	records []Record
}

func (s *runState) add(rec Record) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, rec)
	if s.recorder != nil {
		s.recorder.Record(rec)
	}
}

// Run executes every task on its own goroutine at its scheduled offset and
// returns once all of them have finished or the scenario duration has elapsed.
// A failed operation is recorded and does not fail the run; only a cancelled
// parent context does.
func (r *Runner) Run(ctx context.Context) ([]Record, error) {
	if r.Scenario == nil {
		return nil, fmt.Errorf("%w: no scenario", ErrInvalidScenario)
	}
	if err := r.Scenario.Validate(); err != nil {
		return nil, err
	}
	if r.Dialer == nil {
		r.Dialer = &Dialer{}
	}
	if r.Logger == nil {
		r.Logger = slog.Default()
	}

	runCtx, cancel := context.WithTimeout(ctx, time.Duration(r.Scenario.Duration))
	defer cancel()

	state := &runState{start: time.Now(), recorder: r.Recorder}
	var wg sync.WaitGroup
	for i := range r.Scenario.Tasks {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			r.runTask(runCtx, state, &r.Scenario.Tasks[index], index)
		}(i)
	}
	wg.Wait()

	if err := ctx.Err(); err != nil {
		return state.records, err
	}
	return state.records, nil
}

func (r *Runner) runTask(ctx context.Context, state *runState, task *Task, index int) {
	if !sleep(ctx, time.Duration(task.Start)) {
		return
	}
	rng := newRNG(r.Scenario.Seed, uint64(index))
	r.Logger.Debug("workload task started", "task", task.Name, "kind", string(task.Kind))

	switch task.Kind {
	case KindBulk:
		r.runBulk(ctx, state, task)
	case KindUpload:
		r.runUpload(ctx, state, task)
	case KindSink:
		r.runSink(ctx, state, task)
	case KindRequests:
		r.runSeries(ctx, state, task, rng, false)
	case KindInteractive:
		r.runSeries(ctx, state, task, rng, true)
	case KindBursty:
		r.runBursty(ctx, state, task)
	case KindSlowDownload:
		r.runSlowDownload(ctx, state, task)
	case KindSSH:
		r.runSSH(ctx, state, task, index)
	case KindSinkRate:
		r.runSinkRate(ctx, state, task)
	}
}

// operation times one application operation and records it.
func (r *Runner) operation(ctx context.Context, state *runState, task *Task, sequence int, fn func() (int64, error)) error {
	begin := time.Now()
	n, err := fn()
	rec := Record{
		TimeNS:     begin.UnixNano(),
		Task:       task.Name,
		Kind:       string(task.Kind),
		Sequence:   sequence,
		OffsetUS:   begin.Sub(state.start).Microseconds(),
		DurationUS: time.Since(begin).Microseconds(),
		Bytes:      n,
	}
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) &&
		(errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed)) {
		rec.Censored = true
	} else if err != nil {
		rec.Error = err.Error()
		r.Logger.Warn("workload operation failed",
			"task", task.Name, "sequence", sequence, "error", err)
	}
	state.add(rec)
	return err
}

func (r *Runner) runBulk(ctx context.Context, state *runState, task *Task) {
	client := r.client(false)
	defer client.CloseIdleConnections()

	_ = r.operation(ctx, state, task, 0, func() (int64, error) {
		return r.get(ctx, client, task.url())
	})
}

func (r *Runner) runUpload(ctx context.Context, state *runState, task *Task) {
	client := r.client(false)
	defer client.CloseIdleConnections()

	_ = r.operation(ctx, state, task, 0, func() (int64, error) {
		body := newPayloadReader(ctx, int64(task.Bytes), task.Rate)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, task.url(), body)
		if err != nil {
			return 0, err
		}
		req.ContentLength = int64(task.Bytes)
		req.Header.Set("Content-Type", "application/octet-stream")
		resp, err := client.Do(req)
		if err != nil {
			return body.sent, err
		}
		defer resp.Body.Close()
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			return body.sent, err
		}
		if resp.StatusCode != http.StatusOK {
			return body.sent, fmt.Errorf("workload: upload answered %s", resp.Status)
		}
		return body.sent, nil
	})
}

func (r *Runner) runSlowDownload(ctx context.Context, state *runState, task *Task) {
	client := r.client(false)
	defer client.CloseIdleConnections()

	_ = r.operation(ctx, state, task, 0, func() (int64, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, task.url(), nil)
		if err != nil {
			return 0, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return 0, fmt.Errorf("workload: slow download answered %s", resp.Status)
		}

		started := state.start.Add(time.Duration(task.Start))
		buf := make([]byte, int(task.ReadChunk))
		var received int64
		for received < int64(task.Bytes) {
			n, err := resp.Body.Read(buf)
			received += int64(n)
			if err == io.EOF && received == int64(task.Bytes) {
				return received, nil
			}
			if err != nil {
				return received, err
			}
			if received >= int64(task.Bytes) {
				return received, nil
			}
			if n > 0 && !sleep(ctx, task.readDelay(time.Since(started))) {
				return received, ctx.Err()
			}
		}
		return received, nil
	})
}

// runSink writes to the slow receiver over a raw connection. A zero size means
// "until the run ends", which is the normal way this task finishes.
func (r *Runner) runSink(ctx context.Context, state *runState, task *Task) {
	_ = r.operation(ctx, state, task, 0, func() (int64, error) {
		conn, err := r.Dialer.DialContext(ctx, "tcp", task.Target)
		if err != nil {
			return 0, err
		}
		defer conn.Close()
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		defer stop()

		chunk := testutil.Payload(chunkSize, r.Scenario.Seed)
		limit := int64(task.Bytes)
		var sent int64
		start := time.Now()
		for limit == 0 || sent < limit {
			block := chunk
			if limit > 0 && limit-sent < int64(len(block)) {
				block = block[:limit-sent]
			}
			n, err := conn.Write(block)
			sent += int64(n)
			if err != nil {
				if ctx.Err() != nil {
					return sent, ctx.Err()
				}
				return sent, err
			}
			if wait := pace(sent, task.Rate, time.Since(start)); wait > 0 && !sleep(ctx, wait) {
				break
			}
			if ctx.Err() != nil {
				break
			}
		}
		if ctx.Err() != nil {
			return sent, ctx.Err()
		}
		return sent, nil
	})
}

// runSeries issues one short operation after another. When reuse is set the
// whole series shares one connection, which is the interactive stream whose
// command latency is the primary metric of the main scenario.
func (r *Runner) runSeries(ctx context.Context, state *runState, task *Task, rng *rand.Rand, reuse bool) {
	client := r.client(reuse)
	defer client.CloseIdleConnections()

	target := task.url()
	for i := 0; i < task.Count; i++ {
		if i > 0 && !sleep(ctx, task.pause(rng)) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		_ = r.operation(ctx, state, task, i+1, func() (int64, error) {
			return r.get(ctx, client, target)
		})
	}
}

func (r *Runner) runBursty(ctx context.Context, state *runState, task *Task) {
	conn, err := r.Dialer.DialContext(ctx, "tcp", task.Target)
	if err != nil {
		_ = r.operation(ctx, state, task, 1, func() (int64, error) { return 0, err })
		return
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	chunk := testutil.Payload(chunkSize, r.Scenario.Seed)
	for i, burst := range task.Bursts {
		err := r.operation(ctx, state, task, i+1, func() (int64, error) {
			return writeN(conn, chunk, int64(burst.Bytes))
		})
		if err != nil {
			return
		}
		if !sleep(ctx, time.Duration(burst.Pause)) {
			return
		}
	}
}

// runSinkRate changes the receiver's rate in the middle of the run. It dials
// the control endpoint directly, never through the proxy: the rate change is
// part of the experiment setup and must not appear as a stream in the run it
// is changing.
func (r *Runner) runSinkRate(ctx context.Context, state *runState, task *Task) {
	client := &http.Client{
		Transport: &http.Transport{
			DialContext:       (&net.Dialer{Timeout: r.Dialer.Timeout}).DialContext,
			DisableKeepAlives: true,
		},
	}
	defer client.CloseIdleConnections()

	_ = r.operation(ctx, state, task, 0, func() (int64, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, task.url(), nil)
		if err != nil {
			return 0, err
		}
		resp, err := client.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		n, err := io.Copy(io.Discard, resp.Body)
		if err != nil {
			return n, err
		}
		if resp.StatusCode != http.StatusOK {
			return n, fmt.Errorf("workload: rate control answered %s", resp.Status)
		}
		return n, nil
	})
}

// get performs one request and reads the whole body, because an operation is
// complete only when the last byte has arrived.
func (r *Runner) get(ctx context.Context, client *http.Client, url string) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	n, err := io.Copy(io.Discard, resp.Body)
	if err != nil {
		return n, err
	}
	if resp.StatusCode != http.StatusOK {
		return n, fmt.Errorf("workload: %s answered %s", url, resp.Status)
	}
	return n, nil
}

// client builds an HTTP client over the tunnel. A reused connection is one
// tunnel stream for the whole series; otherwise every operation opens its own.
func (r *Runner) client(reuse bool) *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			DialContext:         r.Dialer.DialContext,
			DisableKeepAlives:   !reuse,
			DisableCompression:  true,
			MaxConnsPerHost:     1,
			MaxIdleConnsPerHost: 1,
			IdleConnTimeout:     0,
		},
	}
}

// payloadReader produces deterministic bytes at a bounded rate.
type payloadReader struct {
	ctx       context.Context
	chunk     []byte
	remaining int64
	rate      ByteSize
	sent      int64
	start     time.Time
}

func newPayloadReader(ctx context.Context, size int64, rate ByteSize) *payloadReader {
	return &payloadReader{
		ctx:       ctx,
		chunk:     testutil.Payload(chunkSize, 3),
		remaining: size,
		rate:      rate,
		start:     time.Now(),
	}
}

func (p *payloadReader) Read(b []byte) (int, error) {
	if p.remaining <= 0 {
		return 0, io.EOF
	}
	if wait := pace(p.sent, p.rate, time.Since(p.start)); wait > 0 && !sleep(p.ctx, wait) {
		return 0, p.ctx.Err()
	}
	n := len(b)
	if int64(n) > p.remaining {
		n = int(p.remaining)
	}
	if n > len(p.chunk) {
		n = len(p.chunk)
	}
	copy(b[:n], p.chunk[:n])
	p.remaining -= int64(n)
	p.sent += int64(n)
	return n, nil
}

// writeN writes total bytes by repeating chunk.
func writeN(w io.Writer, chunk []byte, total int64) (int64, error) {
	var sent int64
	for sent < total {
		block := chunk
		if total-sent < int64(len(block)) {
			block = block[:total-sent]
		}
		n, err := w.Write(block)
		sent += int64(n)
		if err != nil {
			return sent, err
		}
	}
	return sent, nil
}

// pace returns how long to wait before sending more so that the average rate
// stays at or below rate. A zero rate does not limit.
func pace(sent int64, rate ByteSize, elapsed time.Duration) time.Duration {
	if rate == 0 || sent <= 0 {
		return 0
	}
	target := time.Duration(float64(sent) / float64(rate) * float64(time.Second))
	if target > elapsed {
		return target - elapsed
	}
	return 0
}

// pause returns the next randomised pause of a repeated task.
func (t *Task) pause(rng *rand.Rand) time.Duration {
	low, high := time.Duration(t.MinPause), time.Duration(t.MaxPause)
	if high <= low {
		return low
	}
	return low + time.Duration(rng.Int64N(int64(high-low)+1))
}

// url builds the request target. An explicit path wins, so a scenario can be
// pointed at a real server instead of the demo server.
func (t *Task) url() string {
	path := t.Path
	if path == "" {
		switch t.Kind {
		case KindBulk, KindSlowDownload:
			path = "/bulk?size=" + strconv.FormatUint(uint64(t.Bytes), 10)
		case KindUpload:
			path = "/upload"
		case KindSinkRate:
			path = "/rate?delay=" + time.Duration(*t.Delay).String()
		default:
			path = "/small?size=" + strconv.FormatUint(uint64(t.Bytes), 10)
		}
	}
	return "http://" + t.Target + path
}

func (t *Task) readDelay(elapsed time.Duration) time.Duration {
	delay := time.Duration(t.ReadPhases[0].Delay)
	for i := 1; i < len(t.ReadPhases); i++ {
		if elapsed < time.Duration(t.ReadPhases[i].After) {
			break
		}
		delay = time.Duration(t.ReadPhases[i].Delay)
	}
	return delay
}

// newRNG returns the pause generator of one task. Deriving it from the
// scenario seed and the task index keeps a replay identical even though the
// tasks run concurrently.
func newRNG(seed, stream uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, stream))
}

// sleep waits for d and reports whether it completed instead of being cut
// short by the end of the run.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
