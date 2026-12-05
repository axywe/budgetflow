package flow_test

import (
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/testutil"
)

// grantFor returns the announced limit for a stream, or the connection limit
// when id is zero.
func grantFor(grants []flow.Grant, id uint32) (uint64, bool) {
	for _, g := range grants {
		if g.StreamID == id {
			return g.MaxOffset, true
		}
	}
	return 0, false
}

func newReceiver(t *testing.T, cfg flow.Config, window uint64) (*flow.Receiver, *testutil.FakeClock) {
	t.Helper()
	clock := testutil.NewFakeClock(time.Time{})
	return flow.NewReceiver(cfg, flow.NewStatic("static", window), clock, nil), clock
}

type eventCapture struct {
	mu     sync.Mutex
	events []telemetry.Event
}

func (c *eventCapture) Record(event telemetry.Event) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, event)
}

func (c *eventCapture) Close() error { return nil }

func (c *eventCapture) snapshot() []telemetry.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]telemetry.Event(nil), c.events...)
}

func TestInitialConnectionLimitIsTheBudget(t *testing.T) {
	cfg := testConfig()
	r, _ := newReceiver(t, cfg, cfg.MinWindow)
	if got := r.InitialMaxData(); got != cfg.MemoryBudget {
		t.Fatalf("initial connection limit = %d, want %d", got, cfg.MemoryBudget)
	}
	if got := r.Config().MemoryBudget; got != cfg.MemoryBudget {
		t.Fatalf("Config lost the budget: %d", got)
	}
}

func TestOpenStreamRejectsDuplicateIdentifiers(t *testing.T) {
	cfg := testConfig()
	r, _ := newReceiver(t, cfg, cfg.MinWindow)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if _, err := r.OpenStream(1); !errors.Is(err, flow.ErrDuplicateID) {
		t.Fatalf("second OpenStream = %v, want %v", err, flow.ErrDuplicateID)
	}
}

func TestReceiverReportsAnOffsetGap(t *testing.T) {
	cfg := testConfig()
	r, _ := newReceiver(t, cfg, cfg.MinWindow)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := r.OnData(1, 0, 100); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	err := r.OnData(1, 200, 100)
	if !errors.Is(err, flow.ErrOffsetGap) {
		t.Fatalf("err = %v, want %v", err, flow.ErrOffsetGap)
	}
}

func TestUnknownStreamsAreHandledWithoutPanicking(t *testing.T) {
	cfg := testConfig()
	r, _ := newReceiver(t, cfg, cfg.MinWindow)

	if err := r.OnData(7, 0, 10); !errors.Is(err, flow.ErrUnknownID) {
		t.Fatalf("OnData = %v, want %v", err, flow.ErrUnknownID)
	}
	if grants := r.OnConsumed(7, 10); grants != nil {
		t.Fatalf("OnConsumed = %v, want no grants", grants)
	}
	if grants := r.OnPeerBlocked(7, 10); grants != nil {
		t.Fatalf("OnPeerBlocked = %v, want no grants", grants)
	}
	r.OnLocalWriteBlocked(7, true)
	if grants := r.CloseStream(7); grants != nil {
		t.Fatalf("CloseStream = %v, want no grants", grants)
	}
	if grants := r.Tick(); grants != nil {
		t.Fatalf("Tick without streams = %v", grants)
	}
}

func TestConsumptionIsCappedByReceivedData(t *testing.T) {
	cfg := testConfig()
	r, _ := newReceiver(t, cfg, cfg.MinWindow)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := r.OnData(1, 0, 1000); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	r.OnConsumed(1, 10_000)

	state := streamState(t, r, 1)
	if state.Consumed != 1000 || state.Buffered != 0 {
		t.Fatalf("consumed %d of %d received bytes", state.Consumed, state.Received)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
	if grants := r.OnConsumed(1, 0); grants != nil {
		t.Fatalf("consuming nothing produced %v", grants)
	}
}

func TestWindowUpdateFollowsTheThreshold(t *testing.T) {
	cfg := testConfig()
	r, _ := newReceiver(t, cfg, cfg.MinWindow)
	limit, err := r.OpenStream(1)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := r.OnData(1, 0, limit); err != nil {
		t.Fatalf("OnData: %v", err)
	}

	half := limit / 2
	if grants := r.OnConsumed(1, half); len(grants) != 0 {
		t.Fatalf("update issued at exactly half the window: %v", grants)
	}
	// Credit is replenished on the quantum grid, so an advance that does not
	// reach the next boundary cannot move the limit.
	if grants := r.OnConsumed(1, 1); len(grants) != 0 {
		t.Fatalf("a one byte advance inside the quantum issued %v", grants)
	}
	grants := r.OnConsumed(1, cfg.CreditQuantum-1)
	got, ok := grantFor(grants, 1)
	if !ok {
		t.Fatalf("no update once consumption crossed the next quantum: %v", grants)
	}
	if want := half + cfg.CreditQuantum + cfg.MinWindow; got != want {
		t.Fatalf("announced limit = %d, want the grid base + W_i = %d", got, want)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

// The same total consumption must produce the same grants however the local
// socket split it, or throughput would depend on partial writes. Invariance
// holds because the quantum matches the frame the peer delivers.
func TestCreditReplenishmentIsPartitionInvariant(t *testing.T) {
	cfg := testConfig()
	replay := func(chunks []uint64) []uint64 {
		r, _ := newReceiver(t, cfg, cfg.MinWindow)
		if _, err := r.OpenStream(1); err != nil {
			t.Fatalf("OpenStream: %v", err)
		}
		var limits []uint64
		for _, chunk := range chunks {
			state := streamState(t, r, 1)
			if pending := state.MaxOffset - state.Received; pending > 0 {
				if err := r.OnData(1, state.Received, pending); err != nil {
					t.Fatalf("OnData: %v", err)
				}
			}
			if limit, ok := grantFor(r.OnConsumed(1, chunk), 1); ok {
				limits = append(limits, limit)
			}
		}
		return limits
	}

	frame := cfg.CreditQuantum
	head := frame - frame/4 - 7 // an uneven split, as a real socket produces
	var whole, split []uint64
	for i := 0; i < 12; i++ {
		whole = append(whole, frame)
		split = append(split, head, frame-head)
	}

	wholeLimits, splitLimits := replay(whole), replay(split)
	if len(wholeLimits) == 0 {
		t.Fatal("the whole-frame replay produced no grant")
	}
	if !reflect.DeepEqual(wholeLimits, splitLimits) {
		t.Fatalf("grants differ by partition:\n whole = %v\n split = %v", wholeLimits, splitLimits)
	}
}

func TestConnectionLimitTracksTheBudget(t *testing.T) {
	cfg := testConfig()
	cfg.MemoryBudget = 64 << 10
	cfg.MinWindow = 16 << 10
	cfg.MaxWindow = 32 << 10
	r, _ := newReceiver(t, cfg, cfg.MinWindow)

	limit, err := r.OpenStream(1)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}

	var consumed uint64
	for round := 0; round < 6; round++ {
		state := streamState(t, r, 1)
		pending := state.MaxOffset - state.Received
		if pending > 0 {
			if err := r.OnData(1, state.Received, pending); err != nil {
				t.Fatalf("round %d: OnData: %v", round, err)
			}
		}
		grants := r.OnConsumed(1, pending)
		consumed += pending
		if connLimit, ok := grantFor(grants, 0); ok {
			if connLimit != consumed+cfg.MemoryBudget {
				t.Fatalf("connection limit = %d, want C_sigma + M = %d",
					connLimit, consumed+cfg.MemoryBudget)
			}
		}
		snap := r.Snapshot()
		if snap.Committed > cfg.MemoryBudget {
			t.Fatalf("round %d: committed %d exceeds the budget %d",
				round, snap.Committed, cfg.MemoryBudget)
		}
		if err := r.CheckInvariants(); err != nil {
			t.Fatalf("round %d: invariants: %v", round, err)
		}
	}
	if consumed <= limit {
		t.Fatalf("the test consumed only %d bytes, the window is %d", consumed, limit)
	}
}

func TestConnectionBlockedIsAnsweredOnlyWhenAnUpdateIsDue(t *testing.T) {
	cfg := testConfig()
	cfg.MemoryBudget = 64 << 10
	cfg.MinWindow = 16 << 10
	cfg.MaxWindow = 32 << 10
	r, _ := newReceiver(t, cfg, cfg.MinWindow)

	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	// The whole budget is still authorised, so there is nothing to announce.
	if grants := r.OnConnectionBlocked(cfg.MemoryBudget); len(grants) != 0 {
		t.Fatalf("an untouched budget produced %v", grants)
	}

	// Releasing half the budget is answered immediately by the release path
	// itself, so a later blocked signal has nothing left to announce.
	if _, ok := grantFor(r.DiscardData(cfg.MemoryBudget/2+1), 0); !ok {
		t.Fatal("releasing half the budget produced no connection update")
	}
	if grants := r.OnConnectionBlocked(cfg.MemoryBudget); len(grants) != 0 {
		t.Fatalf("a repeated blocked signal produced %v", grants)
	}
	if snap := r.Snapshot(); snap.Committed != cfg.MemoryBudget {
		t.Fatalf("committed = %d, want the full budget %d", snap.Committed, cfg.MemoryBudget)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

// A slow stream holding exactly half the budget keeps L_sigma - C_sigma at the
// threshold after every other stream has drained. A blocked peer must still be
// answered from the fast releases instead of waiting for the slow stream.
func TestSlowStreamAtHalfBudgetDoesNotStallTheConnection(t *testing.T) {
	cfg := testConfig()
	cfg.MemoryBudget = 64 << 10
	cfg.MinWindow = 16 << 10
	cfg.MaxWindow = 32 << 10
	cfg.CreditQuantum = 4 << 10
	r, _ := newReceiver(t, cfg, cfg.MaxWindow)
	for _, id := range []uint32{1, 3} {
		if _, err := r.OpenStream(id); err != nil {
			t.Fatalf("OpenStream(%d): %v", id, err)
		}
	}
	half := cfg.MemoryBudget / 2
	// Slow stream 1 receives half the budget and never reads it.
	if err := r.OnData(1, 0, half); err != nil {
		t.Fatalf("slow OnData: %v", err)
	}
	// Fast stream 3 receives the other half and releases all of it.
	if err := r.OnData(3, 0, half); err != nil {
		t.Fatalf("fast OnData: %v", err)
	}
	var grants []flow.Grant
	for off := uint64(0); off < half; off += cfg.CreditQuantum {
		grants = append(grants, r.OnConsumed(3, cfg.CreditQuantum)...)
	}
	if _, ok := grantFor(grants, 0); ok {
		t.Fatalf("a connection grant was issued before the peer blocked: %v", grants)
	}
	got, ok := grantFor(r.OnConnectionBlocked(cfg.MemoryBudget), 0)
	if !ok {
		t.Fatal("CONNECTION_BLOCKED after the fast releases produced no connection grant")
	}
	if got != half+cfg.MemoryBudget {
		t.Fatalf("connection limit = %d, want C_sigma + M = %d", got, half+cfg.MemoryBudget)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

// A blocked report for an older limit is stale and must not trigger a grant.
func TestStaleConnectionBlockedIsIgnored(t *testing.T) {
	cfg := testConfig()
	cfg.MemoryBudget = 64 << 10
	cfg.MinWindow = 16 << 10
	cfg.MaxWindow = 32 << 10
	cfg.CreditQuantum = 4 << 10
	r, _ := newReceiver(t, cfg, cfg.MaxWindow)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := r.OnData(1, 0, 8<<10); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	r.OnConsumed(1, 8<<10)
	if grants := r.OnConnectionBlocked(cfg.MemoryBudget - 1); len(grants) != 0 {
		if _, ok := grantFor(grants, 0); ok {
			t.Fatalf("a stale blocked report produced %v", grants)
		}
	}
}

func TestDiscardedDataReturnsConnectionCredit(t *testing.T) {
	cfg := testConfig()
	cfg.MemoryBudget = 64 << 10
	cfg.MinWindow = 16 << 10
	cfg.MaxWindow = 32 << 10
	r, _ := newReceiver(t, cfg, cfg.MinWindow)

	before := r.Snapshot()
	grants := r.DiscardData(cfg.MemoryBudget/2 + 1)
	after := r.Snapshot()

	if after.Consumed != before.Consumed+cfg.MemoryBudget/2+1 {
		t.Fatalf("consumed %d -> %d", before.Consumed, after.Consumed)
	}
	if _, ok := grantFor(grants, 0); !ok {
		t.Fatalf("discarding half the budget produced no update: %v", grants)
	}
	if after.Committed > cfg.MemoryBudget {
		t.Fatalf("committed %d exceeds the budget", after.Committed)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestReceiverClampsThePolicyWindow(t *testing.T) {
	cfg := testConfig()

	tooLarge, _ := newReceiver(t, cfg, cfg.MaxWindow*4)
	limit, err := tooLarge.OpenStream(1)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if limit != cfg.MaxWindow {
		t.Fatalf("initial limit = %d, want the clamp at W_max = %d", limit, cfg.MaxWindow)
	}

	tooSmall, _ := newReceiver(t, cfg, 1)
	limit, err = tooSmall.OpenStream(1)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if limit != cfg.MinWindow {
		t.Fatalf("initial limit = %d, want the clamp at W_min = %d", limit, cfg.MinWindow)
	}
}

func TestSnapshotDescribesEveryStream(t *testing.T) {
	cfg := testConfig()
	r, clock := newReceiver(t, cfg, cfg.MinWindow)
	for id := uint32(1); id <= 3; id += 2 {
		if _, err := r.OpenStream(id); err != nil {
			t.Fatalf("OpenStream(%d): %v", id, err)
		}
	}
	if err := r.OnData(1, 0, 4096); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	clock.Advance(75 * time.Millisecond)
	r.OnPeerBlocked(1, cfg.MinWindow)

	snap := r.Snapshot()
	if snap.Policy != "static" || snap.Budget != cfg.MemoryBudget {
		t.Fatalf("snapshot header: %+v", snap)
	}
	if len(snap.Streams) != 2 {
		t.Fatalf("snapshot lists %d streams, want 2", len(snap.Streams))
	}
	if snap.Buffered != 4096 {
		t.Fatalf("buffered = %d, want 4096", snap.Buffered)
	}
	state := streamState(t, r, 1)
	if !state.PeerBlocked {
		t.Fatal("the blocked signal was not recorded")
	}
	if state.OldestAge != 75*time.Millisecond {
		t.Fatalf("oldest age = %v, want 75ms", state.OldestAge)
	}
	if idle := streamState(t, r, 3); idle.OldestAge != 0 {
		t.Fatalf("an empty queue reported an age of %v", idle.OldestAge)
	}
}

func TestQueueAgeFollowsTheOldestSegment(t *testing.T) {
	cfg := testConfig()
	r, clock := newReceiver(t, cfg, cfg.MinWindow)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}

	if err := r.OnData(1, 0, 1000); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	clock.Advance(100 * time.Millisecond)
	if err := r.OnData(1, 1000, 1000); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	clock.Advance(50 * time.Millisecond)

	if got := streamState(t, r, 1).OldestAge; got != 150*time.Millisecond {
		t.Fatalf("age = %v, want the age of the first segment 150ms", got)
	}
	// Releasing the first segment must expose the age of the second one.
	r.OnConsumed(1, 1000)
	if got := streamState(t, r, 1).OldestAge; got != 50*time.Millisecond {
		t.Fatalf("age = %v, want 50ms after the first segment was released", got)
	}
	r.OnConsumed(1, 1000)
	if got := streamState(t, r, 1).OldestAge; got != 0 {
		t.Fatalf("age = %v, want 0 for an empty queue", got)
	}
}

func TestConsumedEventCarriesReleasedQueueAge(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	events := &eventCapture{}
	r := flow.NewReceiver(cfg, flow.NewStatic("static", cfg.MinWindow), clock, events)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := r.OnData(1, 0, 1024); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	r.OnConsumedWithAge(1, 1024, 250*time.Millisecond)

	var consumed telemetry.Event
	for _, event := range events.snapshot() {
		if event.Event == telemetry.EventDataConsumed {
			consumed = event
		}
	}
	if consumed.AgeUS != 250_000 {
		t.Fatalf("data_consumed age_us = %d, want 250000", consumed.AgeUS)
	}
}

func TestMetricsAccumulateOccupancyAndAge(t *testing.T) {
	cfg := testConfig()
	r, clock := newReceiver(t, cfg, cfg.MinWindow)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}

	if err := r.OnData(1, 0, 8192); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	clock.Advance(time.Second)
	r.OnConsumed(1, 8192)
	r.Metrics().ObserveQueueAge(1, 250*time.Millisecond)
	r.Metrics().ObserveBlocked(1, true)
	clock.Advance(400 * time.Millisecond)
	r.Metrics().ObserveBlocked(1, false)

	metrics := r.Metrics().Snapshot()
	if len(metrics) != 1 {
		t.Fatalf("metrics for %d streams, want 1", len(metrics))
	}
	m := metrics[0]
	if m.PeakBuffered != 8192 {
		t.Fatalf("peak buffered = %d, want 8192", m.PeakBuffered)
	}
	if m.BufferByteSeconds != 8192 {
		t.Fatalf("buffer integral = %v, want 8192 byte seconds", m.BufferByteSeconds)
	}
	if m.MaxQueueAge != 250*time.Millisecond {
		t.Fatalf("max queue age = %v", m.MaxQueueAge)
	}
	if m.BlockedTime != 400*time.Millisecond {
		t.Fatalf("blocked time = %v, want 400ms", m.BlockedTime)
	}
	if m.PeakWindow != cfg.MinWindow {
		t.Fatalf("peak window = %d, want %d", m.PeakWindow, cfg.MinWindow)
	}
}

func TestMetricsReportAnOngoingStall(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	m := flow.NewMetrics(clock)
	m.ObserveBlocked(1, true)
	m.ObserveBlocked(1, true) // repeated marks must not restart the timer
	clock.Advance(300 * time.Millisecond)

	snap := m.Snapshot()
	if len(snap) != 1 || snap[0].BlockedTime != 300*time.Millisecond {
		t.Fatalf("snapshot = %+v", snap)
	}
	m.ObserveBlocked(1, false)
	m.ObserveBlocked(1, false) // ending a stall twice must not double count
	clock.Advance(time.Second)
	if got := m.Snapshot()[0].BlockedTime; got != 300*time.Millisecond {
		t.Fatalf("blocked time = %v, want 300ms", got)
	}
}

func TestMetricsSnapshotIsOrderedByStream(t *testing.T) {
	m := flow.NewMetrics(nil)
	for _, id := range []uint32{7, 1, 5, 3} {
		m.ObserveQueueAge(id, time.Millisecond)
	}
	snap := m.Snapshot()
	for i := 1; i < len(snap); i++ {
		if snap[i-1].StreamID >= snap[i].StreamID {
			t.Fatalf("snapshot is not ordered: %+v", snap)
		}
	}
}

func TestLocalWriteBlockedIsForwardedToThePolicy(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewAdaptive(cfg, clock, flow.FixedRTT(testSRTT), nil)
	r := flow.NewReceiver(cfg, policy, clock, nil)
	obs := observer(t, policy)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fastEpoch(policy, obs, clock, 1)
	}
	grown := policy.TargetWindow(1)

	r.OnLocalWriteBlocked(1, true)
	r.OnLocalWriteBlocked(1, true) // repeated marks keep the original start
	clock.Advance(cfg.SlowThreshold(testSRTT))
	r.Tick()
	if got := policy.TargetWindow(1); got != grown/2 {
		t.Fatalf("window = %d, want %d after a stalled local write", got, grown/2)
	}

	r.OnLocalWriteBlocked(1, false)
	clock.Advance(cfg.SlowThreshold(testSRTT))
	r.Tick()
	if got := policy.TargetWindow(1); got != grown/2 {
		t.Fatalf("window = %d, want no further backoff after the write completed", got)
	}
}

func TestAnnouncedLimitsAreNeverLowered(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewAdaptive(cfg, clock, flow.FixedRTT(testSRTT), nil)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	// Grow the window, then stall so the target window is reduced.
	for i := 0; i < 4; i++ {
		fillAndDrain(t, r, clock, 1)
	}
	highWater := streamState(t, r, 1).MaxOffset

	state := streamState(t, r, 1)
	if pending := state.MaxOffset - state.Received; pending > 0 {
		if err := r.OnData(1, state.Received, pending); err != nil {
			t.Fatalf("OnData: %v", err)
		}
	}
	for i := 0; i < 5; i++ {
		clock.Advance(cfg.SlowThreshold(testSRTT) + time.Millisecond)
		r.Tick()
		if got := streamState(t, r, 1).MaxOffset; got < highWater {
			t.Fatalf("announced limit fell from %d to %d", highWater, got)
		}
	}
	if got := policy.TargetWindow(1); got >= cfg.MinWindow*4 {
		t.Fatalf("target window = %d, want a reduced target", got)
	}
}

func TestReceiverSuppliesItsOwnClock(t *testing.T) {
	cfg := testConfig()
	r := flow.NewReceiver(cfg, flow.NewStatic("static", cfg.MinWindow), nil, nil)
	if _, err := r.OpenStream(1); err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if err := r.OnData(1, 0, 128); err != nil {
		t.Fatalf("OnData: %v", err)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestDiscardingNothingProducesNoUpdate(t *testing.T) {
	cfg := testConfig()
	r, _ := newReceiver(t, cfg, cfg.MinWindow)
	if grants := r.DiscardData(0); grants != nil {
		t.Fatalf("discarding nothing produced %v", grants)
	}
}

func TestReceiverIsSafeForConcurrentUse(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy := flow.NewAdaptive(cfg, clock, flow.FixedRTT(testSRTT), nil)
	r := flow.NewReceiver(cfg, policy, clock, nil)

	const streams = 4
	var workers sync.WaitGroup
	var ticker sync.WaitGroup
	stop := make(chan struct{})

	ticker.Add(1)
	go func() {
		defer ticker.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			r.Tick()
			_ = r.Snapshot()
			if err := r.CheckInvariants(); err != nil {
				t.Errorf("invariants: %v", err)
				return
			}
			clock.Advance(time.Millisecond)
		}
	}()

	for id := uint32(1); id <= streams; id++ {
		workers.Add(1)
		go func(id uint32) {
			defer workers.Done()
			limit, err := r.OpenStream(id)
			if err != nil {
				t.Errorf("OpenStream(%d): %v", id, err)
				return
			}
			var sent uint64
			for i := 0; i < 300; i++ {
				const chunk = 512
				if sent+chunk <= limit {
					if err := r.OnData(id, sent, chunk); err != nil {
						if !errors.Is(err, flow.ErrFlowControl) {
							t.Errorf("stream %d: OnData: %v", id, err)
							return
						}
					} else {
						sent += chunk
					}
				}
				r.OnLocalWriteBlocked(id, i%3 == 0)
				grants := r.OnConsumed(id, chunk)
				if updated, ok := grantFor(grants, id); ok {
					limit = updated
				}
				if grants := r.OnPeerBlocked(id, limit); len(grants) > 0 {
					if updated, ok := grantFor(grants, id); ok {
						limit = updated
					}
				}
			}
			r.CloseStream(id)
		}(id)
	}

	workers.Wait()
	close(stop)
	ticker.Wait()
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("final invariants: %v", err)
	}
}
