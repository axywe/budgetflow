package workload

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
)

// testServer is the target of the runner tests: the endpoints of the testbed
// demo server plus a count of the connections it accepted, which is how a test
// tells "one stream reused" from "one stream per operation".
type testServer struct {
	address     string
	connections atomic.Int64
}

func startTestServer(t *testing.T) *testServer {
	t.Helper()
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	s := &testServer{address: l.Addr().String()}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /bulk", func(w http.ResponseWriter, r *http.Request) {
		size, _ := strconv.ParseInt(r.URL.Query().Get("size"), 10, 64)
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		_, _ = w.Write(make([]byte, size))
	})
	mux.HandleFunc("GET /small", func(w http.ResponseWriter, r *http.Request) {
		size, _ := strconv.ParseInt(r.URL.Query().Get("size"), 10, 64)
		_, _ = w.Write(make([]byte, size))
	})
	mux.HandleFunc("POST /upload", func(w http.ResponseWriter, r *http.Request) {
		n, _ := io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, strconv.FormatInt(n, 10))
	})

	srv := &http.Server{
		Handler: mux,
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew {
				s.connections.Add(1)
			}
		},
	}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })
	return s
}

// startRawServer accepts raw connections and counts the bytes they carry.
func startRawServer(t *testing.T, delay time.Duration) (address string, received *atomic.Int64) {
	t.Helper()
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = l.Close() })

	var total atomic.Int64
	go func() {
		_ = testutil.ServeSlowSink(l, testutil.SlowSinkConfig{ChunkSize: 16 << 10, Delay: delay},
			func(n int) { total.Add(int64(n)) })
	}()
	return l.Addr().String(), &total
}

func runScenario(t *testing.T, s *Scenario) []Record {
	t.Helper()
	r := &Runner{
		Scenario: s,
		Dialer:   &Dialer{Timeout: 5 * time.Second},
		Logger:   slog.New(slog.DiscardHandler),
	}
	records, err := r.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	return records
}

// waitFor lets the last bytes of a closed connection reach the server before
// the count is asserted.
func waitFor(t *testing.T, counter *atomic.Int64, want int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for counter.Load() < want && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := counter.Load(); got != want {
		t.Errorf("server received %d, want %d", got, want)
	}
}

func recordsOf(records []Record, task string) []Record {
	var out []Record
	for _, r := range records {
		if r.Task == task {
			out = append(out, r)
		}
	}
	return out
}

func TestRunnerRejectsInvalidScenario(t *testing.T) {
	r := &Runner{Scenario: &Scenario{Name: "broken"}}
	if _, err := r.Run(context.Background()); !errors.Is(err, ErrInvalidScenario) {
		t.Fatalf("run = %v, want ErrInvalidScenario", err)
	}
}

func TestRunnerBulkTransfersTheWholeObject(t *testing.T) {
	srv := startTestServer(t)
	records := runScenario(t, &Scenario{
		Name:     "bulk",
		Duration: Duration(10 * time.Second),
		Tasks: []Task{{
			Name: "download", Kind: KindBulk, Target: srv.address, Bytes: 256 << 10,
		}},
	})

	got := recordsOf(records, "download")
	if len(got) != 1 {
		t.Fatalf("records = %d, want 1", len(got))
	}
	if got[0].Error != "" {
		t.Fatalf("error = %q, want none", got[0].Error)
	}
	if got[0].Bytes != 256<<10 {
		t.Errorf("bytes = %d, want %d", got[0].Bytes, 256<<10)
	}
	if got[0].DurationUS <= 0 {
		t.Errorf("duration = %d, want a positive completion time", got[0].DurationUS)
	}
}

func TestRunnerUploadSendsTheWholeBody(t *testing.T) {
	srv := startTestServer(t)
	records := runScenario(t, &Scenario{
		Name:     "upload",
		Duration: Duration(10 * time.Second),
		Tasks: []Task{{
			Name: "post", Kind: KindUpload, Target: srv.address, Bytes: 128 << 10,
		}},
	})

	got := recordsOf(records, "post")
	if len(got) != 1 || got[0].Error != "" {
		t.Fatalf("records = %+v, want one successful upload", got)
	}
	if got[0].Bytes != 128<<10 {
		t.Errorf("bytes = %d, want %d", got[0].Bytes, 128<<10)
	}
}

func TestRunnerSlowDownloadReadsTheWholeObjectOnOneConnection(t *testing.T) {
	srv := startTestServer(t)
	records := runScenario(t, &Scenario{
		Name:     "slow-download",
		Duration: Duration(10 * time.Second),
		Tasks: []Task{{
			Name: "slow", Kind: KindSlowDownload, Target: srv.address,
			Bytes: 64 << 10, ReadChunk: 16 << 10,
			ReadPhases: []ReadPhase{{Delay: Duration(time.Millisecond)}},
		}},
	})

	got := recordsOf(records, "slow")
	if len(got) != 1 || got[0].Error != "" {
		t.Fatalf("records = %+v, want one successful slow download", got)
	}
	if got[0].Bytes != 64<<10 {
		t.Errorf("bytes = %d, want %d", got[0].Bytes, 64<<10)
	}
	if connections := srv.connections.Load(); connections != 1 {
		t.Errorf("connections = %d, want one held stream", connections)
	}
}

func TestRunnerSlowDownloadUsesScheduledTaskTimeForReadPhases(t *testing.T) {
	srv := startTestServer(t)
	for _, tc := range []struct {
		name  string
		start time.Duration
		first time.Duration
		last  time.Duration
	}{
		{name: "setup crossed phase boundary", start: 30 * time.Minute, first: time.Hour},
		{name: "task offset retained", start: time.Hour, last: time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			r := &Runner{Dialer: &Dialer{}, Logger: slog.New(slog.DiscardHandler)}
			state := &runState{start: time.Now().Add(-time.Hour)}
			task := &Task{
				Name: "slow", Kind: KindSlowDownload, Target: srv.address,
				Start: Duration(tc.start), Bytes: 2, ReadChunk: 1,
				ReadPhases: []ReadPhase{
					{Delay: Duration(tc.first)},
					{After: Duration(time.Minute), Delay: Duration(tc.last)},
				},
			}
			r.runSlowDownload(ctx, state, task)
			if len(state.records) != 1 || state.records[0].Error != "" ||
				state.records[0].Censored || state.records[0].Bytes != 2 {
				t.Fatalf("records = %+v, want a complete download in the scheduled phase", state.records)
			}
		})
	}
}

func TestRunnerMarksSlowDownloadCutOffByTheScenarioAsCensored(t *testing.T) {
	srv := startTestServer(t)
	records := runScenario(t, &Scenario{
		Name:     "censored",
		Duration: Duration(40 * time.Millisecond),
		Tasks: []Task{{
			Name: "slow", Kind: KindSlowDownload, Target: srv.address,
			Bytes: 1 << 20, ReadChunk: 16 << 10,
			ReadPhases: []ReadPhase{{Delay: Duration(20 * time.Millisecond)}},
		}},
	})

	got := recordsOf(records, "slow")
	if len(got) != 1 {
		t.Fatalf("records = %d, want one", len(got))
	}
	if !got[0].Censored {
		t.Fatalf("record = %+v, want a censored transfer", got[0])
	}
	if got[0].Error != "" {
		t.Errorf("error = %q, want scenario expiry separated from failure", got[0].Error)
	}
	if got[0].Bytes == 0 || got[0].Bytes >= 1<<20 {
		t.Errorf("bytes = %d, want a useful partial transfer", got[0].Bytes)
	}
}

func TestReadDelayChangesAtConfiguredOffsets(t *testing.T) {
	task := Task{ReadPhases: []ReadPhase{
		{Delay: Duration(50 * time.Millisecond)},
		{After: Duration(35 * time.Second), Delay: Duration(200 * time.Millisecond)},
		{After: Duration(55 * time.Second), Delay: Duration(50 * time.Millisecond)},
	}}
	tests := []struct {
		elapsed time.Duration
		want    time.Duration
	}{
		{elapsed: 0, want: 50 * time.Millisecond},
		{elapsed: 35*time.Second - 1, want: 50 * time.Millisecond},
		{elapsed: 35 * time.Second, want: 200 * time.Millisecond},
		{elapsed: 54 * time.Second, want: 200 * time.Millisecond},
		{elapsed: 55 * time.Second, want: 50 * time.Millisecond},
	}
	for _, tc := range tests {
		if got := task.readDelay(tc.elapsed); got != tc.want {
			t.Errorf("delay at %s = %s, want %s", tc.elapsed, got, tc.want)
		}
	}
}

func TestRunnerRequestsUseOneConnectionPerOperation(t *testing.T) {
	srv := startTestServer(t)
	records := runScenario(t, &Scenario{
		Name:     "short",
		Duration: Duration(10 * time.Second),
		Tasks: []Task{{
			Name: "requests", Kind: KindRequests, Target: srv.address,
			Bytes: 4 << 10, Count: 3, MaxPause: Duration(time.Millisecond),
		}},
	})

	got := recordsOf(records, "requests")
	if len(got) != 3 {
		t.Fatalf("records = %d, want 3", len(got))
	}
	for i, r := range got {
		if r.Sequence != i+1 {
			t.Errorf("record %d has sequence %d, want %d", i, r.Sequence, i+1)
		}
		if r.Error != "" {
			t.Errorf("record %d failed: %s", i, r.Error)
		}
		if r.Bytes != 4<<10 {
			t.Errorf("record %d bytes = %d, want %d", i, r.Bytes, 4<<10)
		}
	}
	if n := srv.connections.Load(); n != 3 {
		t.Errorf("connections = %d, want 3: every short operation needs its own stream", n)
	}
}

func TestRunnerInteractiveKeepsOneConnection(t *testing.T) {
	srv := startTestServer(t)
	records := runScenario(t, &Scenario{
		Name:     "interactive",
		Duration: Duration(10 * time.Second),
		Tasks: []Task{{
			Name: "ssh", Kind: KindInteractive, Target: srv.address,
			Bytes: 1 << 10, Count: 4,
			MinPause: Duration(time.Millisecond), MaxPause: Duration(2 * time.Millisecond),
		}},
	})

	got := recordsOf(records, "ssh")
	if len(got) != 4 {
		t.Fatalf("records = %d, want 4", len(got))
	}
	if n := srv.connections.Load(); n != 1 {
		t.Errorf("connections = %d, want 1: the interactive task must hold one stream", n)
	}
}

func TestRunnerSinkWritesUntilTheRunEnds(t *testing.T) {
	address, received := startRawServer(t, 5*time.Millisecond)
	records := runScenario(t, &Scenario{
		Name:     "sink",
		Duration: Duration(150 * time.Millisecond),
		Tasks: []Task{{
			Name: "slow", Kind: KindSink, Target: address,
		}},
	})

	got := recordsOf(records, "slow")
	if len(got) != 1 {
		t.Fatalf("records = %d, want 1", len(got))
	}
	if got[0].Error != "" {
		t.Fatalf("error = %q, want none: reaching the end of the run is not a failure", got[0].Error)
	}
	if got[0].Bytes == 0 {
		t.Error("bytes = 0, want the sink to have received data")
	}
	if received.Load() == 0 {
		t.Error("the server received nothing")
	}
}

func TestRunnerSinkStopsAtTheRequestedSize(t *testing.T) {
	address, received := startRawServer(t, 0)
	records := runScenario(t, &Scenario{
		Name:     "sink",
		Duration: Duration(10 * time.Second),
		Tasks: []Task{{
			Name: "slow", Kind: KindSink, Target: address, Bytes: 64 << 10,
		}},
	})

	got := recordsOf(records, "slow")
	if len(got) != 1 || got[0].Error != "" {
		t.Fatalf("records = %+v, want one successful transfer", got)
	}
	if got[0].Bytes != 64<<10 {
		t.Errorf("bytes = %d, want %d", got[0].Bytes, 64<<10)
	}
	waitFor(t, received, 64<<10)
}

func TestRunnerBurstyWritesEveryBurst(t *testing.T) {
	address, received := startRawServer(t, 0)
	records := runScenario(t, &Scenario{
		Name:     "bursty",
		Duration: Duration(10 * time.Second),
		Tasks: []Task{{
			Name: "burst", Kind: KindBursty, Target: address,
			Bursts: []Burst{
				{Bytes: 16 << 10, Pause: Duration(2 * time.Millisecond)},
				{Bytes: 16 << 10, Pause: Duration(2 * time.Millisecond)},
				{Bytes: 32 << 10},
			},
		}},
	})

	got := recordsOf(records, "burst")
	if len(got) != 3 {
		t.Fatalf("records = %d, want one per burst", len(got))
	}
	var total int64
	for _, r := range got {
		total += r.Bytes
	}
	if total != 64<<10 {
		t.Errorf("recorded bytes = %d, want %d", total, 64<<10)
	}
	waitFor(t, received, 64<<10)
}

func TestRunnerStartsTasksAtTheirOffset(t *testing.T) {
	srv := startTestServer(t)
	records := runScenario(t, &Scenario{
		Name:     "timeline",
		Duration: Duration(5 * time.Second),
		Tasks: []Task{
			{Name: "first", Kind: KindBulk, Target: srv.address, Bytes: 1 << 10},
			{Name: "second", Kind: KindBulk, Start: Duration(60 * time.Millisecond), Target: srv.address, Bytes: 1 << 10},
			{Name: "third", Kind: KindBulk, Start: Duration(120 * time.Millisecond), Target: srv.address, Bytes: 1 << 10},
		},
	})

	offsets := map[string]int64{}
	for _, r := range records {
		offsets[r.Task] = r.OffsetUS
	}
	if len(offsets) != 3 {
		t.Fatalf("tasks reported = %d, want 3", len(offsets))
	}
	// A task may start late on a loaded machine, never early.
	if offsets["second"] < 60_000 {
		t.Errorf("second started at %dus, want at least 60000us", offsets["second"])
	}
	if offsets["third"] < 120_000 {
		t.Errorf("third started at %dus, want at least 120000us", offsets["third"])
	}
	if offsets["first"] > offsets["second"] || offsets["second"] > offsets["third"] {
		t.Errorf("tasks did not start in timeline order: %v", offsets)
	}
}

func TestRunnerRecordsFailures(t *testing.T) {
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	address := l.Addr().String()
	_ = l.Close() // nothing listens on this address any more

	records := runScenario(t, &Scenario{
		Name:     "failure",
		Duration: Duration(5 * time.Second),
		Tasks: []Task{{
			Name: "download", Kind: KindBulk, Target: address, Bytes: 1 << 10,
		}},
	})

	got := recordsOf(records, "download")
	if len(got) != 1 {
		t.Fatalf("records = %d, want 1: a failed operation is still data", len(got))
	}
	if got[0].Error == "" {
		t.Fatal("error is empty, want the failure to be recorded")
	}
}

func TestRunnerForwardsRecordsToTheRecorder(t *testing.T) {
	srv := startTestServer(t)
	sink := &captureRecorder{}
	r := &Runner{
		Scenario: &Scenario{
			Name:     "capture",
			Duration: Duration(5 * time.Second),
			Tasks: []Task{{
				Name: "requests", Kind: KindRequests, Target: srv.address, Bytes: 512, Count: 2,
			}},
		},
		Dialer:   &Dialer{Timeout: 5 * time.Second},
		Recorder: sink,
	}
	records, err := r.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(sink.records) != len(records) {
		t.Fatalf("recorder saw %d records, run returned %d", len(sink.records), len(records))
	}
	if sink.closed {
		t.Error("the runner closed a recorder it does not own")
	}
}

func TestRunnerReturnsContextError(t *testing.T) {
	srv := startTestServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	r := &Runner{
		Scenario: &Scenario{
			Name:     "cancelled",
			Duration: Duration(5 * time.Second),
			Tasks: []Task{{
				Name: "late", Kind: KindBulk, Start: Duration(time.Second),
				Target: srv.address, Bytes: 1 << 10,
			}},
		},
		Dialer: &Dialer{Timeout: time.Second},
	}
	if _, err := r.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("run = %v, want context.Canceled", err)
	}
}

func TestRunnerSinkRateBypassesTheProxy(t *testing.T) {
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("listening not permitted: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	queries := make(chan string, 2)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries <- r.URL.RequestURI()
		_, _ = io.WriteString(w, `{"delay":"200ms"}`)
	})}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })

	delay := Duration(200 * time.Millisecond)
	r := &Runner{
		Scenario: &Scenario{
			Name:     "rates",
			Duration: Duration(5 * time.Second),
			Tasks: []Task{{
				Name: "slow-down", Kind: KindSinkRate, Target: l.Addr().String(), Delay: &delay,
			}},
		},
		// A rate change is an experiment control action; routing it through the
		// tunnel would add a stream to the run being measured.
		Dialer: &Dialer{Proxy: "127.0.0.1:1", Timeout: 2 * time.Second},
		Logger: slog.New(slog.DiscardHandler),
	}
	records, err := r.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}

	got := recordsOf(records, "slow-down")
	if len(got) != 1 {
		t.Fatalf("records = %d, want 1", len(got))
	}
	if got[0].Error != "" {
		t.Fatalf("error = %q, want none despite the unusable proxy", got[0].Error)
	}

	select {
	case query := <-queries:
		if query != "/rate?delay=200ms" {
			t.Fatalf("request = %q, want /rate?delay=200ms", query)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the control endpoint was never reached")
	}
}

func TestPace(t *testing.T) {
	tests := []struct {
		name    string
		sent    int64
		rate    ByteSize
		elapsed time.Duration
		want    time.Duration
	}{
		{name: "no limit", sent: 1 << 20, rate: 0, elapsed: 0, want: 0},
		{name: "ahead of the rate", sent: 1 << 20, rate: 1 << 20, elapsed: 0, want: time.Second},
		{name: "on the rate", sent: 1 << 20, rate: 1 << 20, elapsed: time.Second, want: 0},
		{name: "behind the rate", sent: 1 << 20, rate: 1 << 20, elapsed: 2 * time.Second, want: 0},
		{name: "half a second ahead", sent: 1 << 19, rate: 1 << 20, elapsed: 0, want: 500 * time.Millisecond},
	}
	for _, tc := range tests {
		if got := pace(tc.sent, tc.rate, tc.elapsed); got != tc.want {
			t.Errorf("%s: pace = %s, want %s", tc.name, got, tc.want)
		}
	}
}

func TestPauseIsBoundedAndReproducible(t *testing.T) {
	task := Task{
		MinPause: Duration(500 * time.Millisecond),
		MaxPause: Duration(1500 * time.Millisecond),
	}
	first := make([]time.Duration, 8)
	for i := range first {
		first[i] = task.pause(newRNG(42, 3))
	}
	for i, d := range first {
		if d < 500*time.Millisecond || d > 1500*time.Millisecond {
			t.Fatalf("pause %d = %s, outside the configured bounds", i, d)
		}
	}

	rng := newRNG(42, 3)
	other := newRNG(42, 3)
	for i := 0; i < 8; i++ {
		if a, b := task.pause(rng), task.pause(other); a != b {
			t.Fatalf("pause %d = %s and %s, want the same seed to replay the same run", i, a, b)
		}
	}
	if task.pause(newRNG(42, 3)) == task.pause(newRNG(99, 3)) {
		t.Log("different seeds produced the same pause; unlikely but not impossible")
	}
}

func TestPauseWithoutBounds(t *testing.T) {
	var task Task
	if d := task.pause(newRNG(1, 1)); d != 0 {
		t.Fatalf("pause = %s, want no pause when none is configured", d)
	}
	fixed := Task{MinPause: Duration(20 * time.Millisecond)}
	if d := fixed.pause(newRNG(1, 1)); d != 20*time.Millisecond {
		t.Fatalf("pause = %s, want the fixed minimum", d)
	}
}

func TestTaskURL(t *testing.T) {
	tests := []struct {
		name string
		task Task
		want string
	}{
		{
			name: "bulk",
			task: Task{Kind: KindBulk, Target: "h:80", Bytes: 1 << 20},
			want: "http://h:80/bulk?size=1048576",
		},
		{
			name: "short object",
			task: Task{Kind: KindRequests, Target: "h:80", Bytes: 4096},
			want: "http://h:80/small?size=4096",
		},
		{
			name: "upload",
			task: Task{Kind: KindUpload, Target: "h:80", Bytes: 4096},
			want: "http://h:80/upload",
		},
		{
			name: "explicit path wins",
			task: Task{Kind: KindBulk, Target: "h:80", Bytes: 1 << 20, Path: "/files/big.bin"},
			want: "http://h:80/files/big.bin",
		},
		{
			name: "sink rate",
			task: Task{Kind: KindSinkRate, Target: "h:9102", Delay: func() *Duration { d := Duration(200 * time.Millisecond); return &d }()},
			want: "http://h:9102/rate?delay=200ms",
		},
	}
	for _, tc := range tests {
		if got := tc.task.url(); got != tc.want {
			t.Errorf("%s: url = %q, want %q", tc.name, got, tc.want)
		}
	}
}

type captureRecorder struct {
	records []Record
	closed  bool
}

func (c *captureRecorder) Record(r Record) { c.records = append(c.records, r) }
func (c *captureRecorder) Close() error    { c.closed = true; return nil }
