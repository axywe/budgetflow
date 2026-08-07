package flow_test

import (
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/testutil"
)

func testConfig() flow.Config {
	cfg := flow.DefaultConfig()
	cfg.MemoryBudget = 512 << 10
	cfg.MinWindow = 16 << 10
	cfg.MaxWindow = 128 << 10
	cfg.CreditQuantum = 4 << 10
	return cfg
}

// fillAndDrain plays one epoch: the peer fills the announced window, reports
// that it is blocked, and the local receiver releases everything quickly.
func fillAndDrain(t *testing.T, r *flow.Receiver, clock *testutil.FakeClock, id uint32) {
	t.Helper()
	snap := streamState(t, r, id)
	pending := snap.MaxOffset - snap.Received
	if pending > 0 {
		if err := r.OnData(id, snap.Received, pending); err != nil {
			t.Fatalf("OnData: %v", err)
		}
	}
	r.OnPeerBlocked(id, snap.MaxOffset)
	clock.Advance(time.Millisecond)
	r.OnConsumed(id, pending)
}

func streamState(t *testing.T, r *flow.Receiver, id uint32) flow.StreamSnapshot {
	t.Helper()
	for _, s := range r.Snapshot().Streams {
		if s.StreamID == id {
			return s
		}
	}
	t.Fatalf("stream %d not found", id)
	return flow.StreamSnapshot{}
}

func TestReceiverRejectsDataBeyondStreamLimit(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewStatic("static-small", cfg.MinWindow)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	limit, err := r.OpenStream(1)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if limit != cfg.MinWindow {
		t.Fatalf("initial limit = %d, want %d", limit, cfg.MinWindow)
	}
	if err := r.OnData(1, 0, limit); err != nil {
		t.Fatalf("OnData within limit: %v", err)
	}
	if err := r.OnData(1, limit, 1); err == nil {
		t.Fatal("expected a flow-control violation beyond the stream limit")
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestConnectionBudgetIsNeverExceeded(t *testing.T) {
	cfg := testConfig()
	cfg.MinWindow = 64 << 10
	cfg.MaxWindow = 128 << 10
	cfg.MemoryBudget = 128 << 10

	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewStatic("static-large", cfg.MaxWindow)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	// Four streams may each be authorised up to their own window, but the
	// connection limit still caps the total authorised payload at M.
	for id := uint32(1); id <= 4; id++ {
		if _, err := r.OpenStream(id); err != nil {
			t.Fatalf("OpenStream(%d): %v", id, err)
		}
	}
	var accepted uint64
	for id := uint32(1); id <= 4; id++ {
		state := streamState(t, r, id)
		if err := r.OnData(id, 0, state.MaxOffset); err != nil {
			continue
		}
		accepted += state.MaxOffset
	}
	if accepted > cfg.MemoryBudget {
		t.Fatalf("accepted %d bytes, budget is %d", accepted, cfg.MemoryBudget)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestAdaptiveGrowsOnRepeatedFastEpochs(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewAdaptive(cfg, clock, flow.FixedRTT(10*time.Millisecond), nil)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if got := policy.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("initial window = %d, want %d", got, cfg.MinWindow)
	}

	// The growth gate requires two consecutive fast epochs per doubling.
	for i := 0; i < cfg.GrowthGate; i++ {
		fillAndDrain(t, r, clock, 1)
	}
	if got := policy.TargetWindow(1); got != 2*cfg.MinWindow {
		t.Fatalf("window after %d fast epochs = %d, want %d", cfg.GrowthGate, got, 2*cfg.MinWindow)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestAdaptiveDoesNotGrowWithoutDemand(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewAdaptive(cfg, clock, flow.FixedRTT(10*time.Millisecond), nil)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	for i := 0; i < 6; i++ {
		state := streamState(t, r, 1)
		pending := state.MaxOffset - state.Received
		if pending > 0 {
			if err := r.OnData(1, state.Received, pending); err != nil {
				t.Fatalf("OnData: %v", err)
			}
		}
		clock.Advance(time.Millisecond)
		r.OnConsumed(1, pending)
	}
	if got := policy.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window grew to %d without a blocked sender", got)
	}
}

func TestAdaptiveBacksOffOnSustainedAccumulation(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewAdaptive(cfg, clock, flow.FixedRTT(10*time.Millisecond), nil)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fillAndDrain(t, r, clock, 1)
	}
	grown := policy.TargetWindow(1)
	if grown <= cfg.MinWindow {
		t.Fatalf("window did not grow: %d", grown)
	}

	// The local receiver stops reading: data stays queued and ages past
	// T_slow, which must reduce the target window.
	state := streamState(t, r, 1)
	if pending := state.MaxOffset - state.Received; pending > 0 {
		if err := r.OnData(1, state.Received, pending); err != nil {
			t.Fatalf("OnData: %v", err)
		}
	}
	clock.Advance(cfg.SlowThreshold(10*time.Millisecond) + time.Millisecond)
	r.Tick()

	if got := policy.TargetWindow(1); got >= grown {
		t.Fatalf("window = %d after sustained accumulation, want less than %d", got, grown)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestGrowthOnlyNeverReducesTheWindow(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewGrowthOnly(cfg, clock, flow.FixedRTT(10*time.Millisecond), nil)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fillAndDrain(t, r, clock, 1)
	}
	grown := policy.TargetWindow(1)

	state := streamState(t, r, 1)
	if pending := state.MaxOffset - state.Received; pending > 0 {
		if err := r.OnData(1, state.Received, pending); err != nil {
			t.Fatalf("OnData: %v", err)
		}
	}
	clock.Advance(10 * cfg.SlowThreshold(10*time.Millisecond))
	r.Tick()

	if got := policy.TargetWindow(1); got != grown {
		t.Fatalf("growth-only window changed from %d to %d", grown, got)
	}
}

func TestClosingAStreamReturnsItsBudget(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewStatic("static-small", cfg.MinWindow)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := r.OnData(1, 0, cfg.MinWindow); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	before := r.Snapshot()
	r.CloseStream(1)
	after := r.Snapshot()

	if after.Consumed <= before.Consumed {
		t.Fatalf("closing the stream did not release its buffered bytes: %d -> %d",
			before.Consumed, after.Consumed)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestSenderCannotExceedAnnouncedLimits(t *testing.T) {
	s := flow.NewSender(nil)
	s.OpenStream(1, 0)
	if _, granted := s.Reserve(1, 4096); granted != 0 {
		t.Fatalf("granted %d bytes without credit", granted)
	}
	s.SetMaxData(8192)
	s.SetStreamLimit(1, 4096)

	offset, granted := s.Reserve(1, 6000)
	if offset != 0 || granted != 4096 {
		t.Fatalf("reserve = (%d, %d), want (0, 4096)", offset, granted)
	}
	if _, granted := s.Reserve(1, 1); granted != 0 {
		t.Fatal("sender exceeded the announced stream limit")
	}
	if err := s.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
	if got := s.Residual(1); got != 0 {
		t.Fatalf("residual credit = %d, want 0", got)
	}
}
