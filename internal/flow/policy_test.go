package flow_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/testutil"
)

const testSRTT = 10 * time.Millisecond

// observer exposes the lifecycle hooks a stateful policy implements.
func observer(t *testing.T, p flow.Policy) flow.StreamObserver {
	t.Helper()
	obs, ok := p.(flow.StreamObserver)
	if !ok {
		t.Fatalf("policy %s does not observe streams", p.Name())
	}
	return obs
}

// fastEpoch plays one epoch that satisfies every growth condition: the peer was
// blocked, the buffer is empty and the window was consumed within one control
// round trip.
func fastEpoch(p flow.Policy, obs flow.StreamObserver, clock *testutil.FakeClock, id uint32) {
	p.OnBlocked(id, 0)
	p.OnBuffered(id, 0, 0)
	clock.Advance(time.Millisecond)
	obs.OnGrantDue(id)
	obs.OnWindowUpdate(id, 0)
}

func newAdaptive(clock *testutil.FakeClock) (flow.Config, flow.Policy) {
	cfg := testConfig()
	return cfg, flow.NewAdaptive(cfg, clock, flow.FixedRTT(testSRTT), nil)
}

func TestStaticPolicyKeepsAConstantWindow(t *testing.T) {
	p := flow.NewStatic("static-large", 1<<20)
	if p.Name() != "static-large" {
		t.Fatalf("name = %q", p.Name())
	}
	p.OnBlocked(1, 100)
	p.OnConsumed(1, 100)
	p.OnBuffered(1, 1<<20, time.Hour)
	for _, id := range []uint32{1, 3, 5} {
		if got := p.TargetWindow(id); got != 1<<20 {
			t.Fatalf("stream %d window = %d, want 1 MiB", id, got)
		}
	}
	if _, ok := any(p).(flow.StreamObserver); ok {
		t.Fatal("a static policy must not need per stream state")
	}
}

func TestAdaptiveStartsAtTheMinimumWindow(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)

	obs.OnStreamOpen(1)
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("initial window = %d, want %d", got, cfg.MinWindow)
	}
	// An unknown stream is created lazily at the minimum window.
	if got := p.TargetWindow(99); got != cfg.MinWindow {
		t.Fatalf("lazy window = %d, want %d", got, cfg.MinWindow)
	}
	obs.OnStreamClose(1)
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window after close = %d, want %d", got, cfg.MinWindow)
	}
}

func TestGrowthNeedsRepeatedFastEpochs(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 1; i < cfg.GrowthGate; i++ {
		fastEpoch(p, obs, clock, 1)
		if got := p.TargetWindow(1); got != cfg.MinWindow {
			t.Fatalf("window grew to %d after %d of %d epochs", got, i, cfg.GrowthGate)
		}
	}
	fastEpoch(p, obs, clock, 1)
	if got := p.TargetWindow(1); got != 2*cfg.MinWindow {
		t.Fatalf("window = %d after the gate, want %d", got, 2*cfg.MinWindow)
	}
}

func TestGrowthStopsAtTheMaximumWindow(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 40; i++ {
		fastEpoch(p, obs, clock, 1)
	}
	if got := p.TargetWindow(1); got != cfg.MaxWindow {
		t.Fatalf("window = %d, want the maximum %d", got, cfg.MaxWindow)
	}
}

func TestGrowthRequiresADemandSignal(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 6; i++ {
		p.OnBuffered(1, 0, 0)
		clock.Advance(time.Millisecond)
		obs.OnGrantDue(1)
		obs.OnWindowUpdate(1, 0)
	}
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window grew to %d without a blocked peer", got)
	}
}

func TestGrowthRequiresALowBuffer(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 6; i++ {
		p.OnBlocked(1, 0)
		// Half the window is still queued: the receiver is not keeping up, so
		// the window is not what limits this stream.
		p.OnBuffered(1, cfg.MinWindow/2, 0)
		clock.Advance(time.Millisecond)
		obs.OnGrantDue(1)
		obs.OnWindowUpdate(1, 0)
	}
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window grew to %d with a half full buffer", got)
	}
}

func TestGrowthRequiresAQuicklyConsumedWindow(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 6; i++ {
		p.OnBlocked(1, 0)
		p.OnBuffered(1, 0, 0)
		// The window lasted far longer than a control round trip.
		clock.Advance(cfg.SlowThreshold(testSRTT) * 4)
		obs.OnGrantDue(1)
		obs.OnWindowUpdate(1, 0)
	}
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window grew to %d although the epoch was slow", got)
	}
}

func TestGrowthResetsTheEpochCounterOnAMissedCondition(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	// One fast epoch, then one epoch without demand, then one fast epoch: the
	// gate must not be reached because the evidence was not consecutive.
	fastEpoch(p, obs, clock, 1)
	p.OnBuffered(1, 0, 0)
	clock.Advance(time.Millisecond)
	obs.OnGrantDue(1)
	obs.OnWindowUpdate(1, 0)
	fastEpoch(p, obs, clock, 1)

	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window = %d, want no growth from non consecutive epochs", got)
	}
}

func TestBackoffHalvesOnSustainedAccumulation(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fastEpoch(p, obs, clock, 1)
	}
	grown := p.TargetWindow(1)
	if grown != 4*cfg.MinWindow {
		t.Fatalf("window = %d after two doublings, want %d", grown, 4*cfg.MinWindow)
	}

	threshold := cfg.SlowThreshold(testSRTT)
	clock.Advance(threshold)
	p.OnBuffered(1, grown/2, threshold)
	if got := p.TargetWindow(1); got != grown/2 {
		t.Fatalf("window = %d after backoff, want %d", got, grown/2)
	}

	// A second observation inside the same slow interval must not halve again.
	p.OnBuffered(1, grown/2, threshold)
	if got := p.TargetWindow(1); got != grown/2 {
		t.Fatalf("window = %d, want one reduction per slow interval", got)
	}

	clock.Advance(threshold)
	p.OnBuffered(1, grown/4, threshold)
	if got := p.TargetWindow(1); got != grown/4 {
		t.Fatalf("window = %d after the second interval, want %d", got, grown/4)
	}
}

func TestBackoffIgnoresAShortSpike(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fastEpoch(p, obs, clock, 1)
	}
	grown := p.TargetWindow(1)

	// The queue is full but young: this is a burst, not a slow consumer.
	p.OnBuffered(1, grown, cfg.SlowThreshold(testSRTT)/2)
	if got := p.TargetWindow(1); got != grown {
		t.Fatalf("window = %d, want %d: a short spike must not trigger backoff", got, grown)
	}
}

func TestBackoffFloorsAtTheMinimumWindow(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	threshold := cfg.SlowThreshold(testSRTT)
	for i := 0; i < 10; i++ {
		clock.Advance(threshold)
		p.OnBuffered(1, cfg.MaxWindow, threshold)
	}
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window = %d, want the floor %d", got, cfg.MinWindow)
	}
}

func TestABlockedLocalWriteTriggersBackoff(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fastEpoch(p, obs, clock, 1)
	}
	grown := p.TargetWindow(1)

	obs.OnLocalWriteBlocked(1, true)
	clock.Advance(cfg.SlowThreshold(testSRTT))
	// The queue is nearly empty, so only the stalled write can explain it.
	p.OnBuffered(1, 0, 0)
	if got := p.TargetWindow(1); got != grown/2 {
		t.Fatalf("window = %d, want %d after a stalled local write", got, grown/2)
	}

	obs.OnLocalWriteBlocked(1, false)
	clock.Advance(cfg.SlowThreshold(testSRTT))
	p.OnBuffered(1, 0, 0)
	if got := p.TargetWindow(1); got != grown/2 {
		t.Fatalf("window = %d, want no further backoff once the write completed", got)
	}
}

func TestIdleStreamsFallBackToTheMinimumWindow(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fastEpoch(p, obs, clock, 1)
	}
	if p.TargetWindow(1) <= cfg.MinWindow {
		t.Fatal("the window did not grow")
	}

	clock.Advance(cfg.IdleTimeout)
	p.OnBuffered(1, 0, 0)
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window = %d after the idle timeout, want %d", got, cfg.MinWindow)
	}
}

func TestActivityPreventsTheIdleReset(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fastEpoch(p, obs, clock, 1)
	}
	grown := p.TargetWindow(1)

	for i := 0; i < 4; i++ {
		clock.Advance(cfg.IdleTimeout / 2)
		p.OnConsumed(1, 1024)
		p.OnBuffered(1, 0, 0)
	}
	if got := p.TargetWindow(1); got != grown {
		t.Fatalf("window = %d, want %d: a stream that keeps consuming is not idle", got, grown)
	}
}

func TestGrowthOnlyNeverReducesOrResets(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg := testConfig()
	p := flow.NewGrowthOnly(cfg, clock, flow.FixedRTT(testSRTT), nil)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	if p.Name() != "growth-only" {
		t.Fatalf("name = %q", p.Name())
	}
	for i := 0; i < 2*cfg.GrowthGate; i++ {
		fastEpoch(p, obs, clock, 1)
	}
	grown := p.TargetWindow(1)
	if grown != 4*cfg.MinWindow {
		t.Fatalf("window = %d, want %d", grown, 4*cfg.MinWindow)
	}

	threshold := cfg.SlowThreshold(testSRTT)
	obs.OnLocalWriteBlocked(1, true)
	for i := 0; i < 5; i++ {
		clock.Advance(threshold + cfg.IdleTimeout)
		p.OnBuffered(1, cfg.MaxWindow, threshold*10)
	}
	if got := p.TargetWindow(1); got != grown {
		t.Fatalf("window = %d, want %d: growth-only must never reduce", got, grown)
	}
}

func TestGrowthOnlyAndAdaptiveShareTheGrowthPath(t *testing.T) {
	cfg := testConfig()
	adaptiveClock := testutil.NewFakeClock(time.Time{})
	growthClock := testutil.NewFakeClock(time.Time{})
	adaptive := flow.NewAdaptive(cfg, adaptiveClock, flow.FixedRTT(testSRTT), nil)
	growth := flow.NewGrowthOnly(cfg, growthClock, flow.FixedRTT(testSRTT), nil)
	adaptiveObs := observer(t, adaptive)
	growthObs := observer(t, growth)
	adaptiveObs.OnStreamOpen(1)
	growthObs.OnStreamOpen(1)

	for i := 0; i < 6*cfg.GrowthGate; i++ {
		fastEpoch(adaptive, adaptiveObs, adaptiveClock, 1)
		fastEpoch(growth, growthObs, growthClock, 1)
		if a, g := adaptive.TargetWindow(1), growth.TargetWindow(1); a != g {
			t.Fatalf("step %d: adaptive %d, growth-only %d", i, a, g)
		}
	}
}

func TestPolicyFallsBackToTheMinimumSlowDelayWithoutRTTSamples(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg := testConfig()
	p := flow.NewAdaptive(cfg, clock, flow.FixedRTT(0), nil)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < cfg.GrowthGate; i++ {
		p.OnBlocked(1, 0)
		p.OnBuffered(1, 0, 0)
		clock.Advance(cfg.MinSlowDelay / 2)
		obs.OnGrantDue(1)
		obs.OnWindowUpdate(1, 0)
	}
	if got := p.TargetWindow(1); got != 2*cfg.MinWindow {
		t.Fatalf("window = %d, want growth against the fallback threshold", got)
	}
}

func TestWindowChangesAreClampedToTheConfiguredRange(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg := testConfig()
	// A maximum that is not a power of two multiple of the minimum forces both
	// clamps to be exercised.
	cfg.MinWindow = 16 << 10
	cfg.MaxWindow = 40 << 10
	p := flow.NewAdaptive(cfg, clock, flow.FixedRTT(testSRTT), nil)
	obs := observer(t, p)
	obs.OnStreamOpen(1)

	for i := 0; i < 6*cfg.GrowthGate; i++ {
		fastEpoch(p, obs, clock, 1)
	}
	if got := p.TargetWindow(1); got != cfg.MaxWindow {
		t.Fatalf("window = %d, want the clamp at %d", got, cfg.MaxWindow)
	}

	threshold := cfg.SlowThreshold(testSRTT)
	for i := 0; i < 4; i++ {
		clock.Advance(threshold)
		p.OnBuffered(1, cfg.MaxWindow, threshold)
	}
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window = %d, want the clamp at %d", got, cfg.MinWindow)
	}
}

func TestPolicySuppliesItsOwnDependencies(t *testing.T) {
	cfg := testConfig()
	p := flow.NewAdaptive(cfg, nil, nil, nil)
	obs := observer(t, p)
	obs.OnStreamOpen(1)
	p.OnBlocked(1, 0)
	p.OnConsumed(1, 1)
	p.OnBuffered(1, 0, 0)
	obs.OnGrantDue(1)
	if got := p.TargetWindow(1); got != cfg.MinWindow {
		t.Fatalf("window = %d, want %d", got, cfg.MinWindow)
	}
}

func TestPolicyIsSafeForConcurrentUse(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	cfg, p := newAdaptive(clock)
	obs := observer(t, p)

	var wg sync.WaitGroup
	for id := uint32(1); id <= 6; id++ {
		wg.Add(1)
		go func(id uint32) {
			defer wg.Done()
			obs.OnStreamOpen(id)
			for i := 0; i < 200; i++ {
				p.OnBlocked(id, uint64(i))
				p.OnConsumed(id, 128)
				p.OnBuffered(id, uint64(i%1024), time.Duration(i)*time.Millisecond)
				obs.OnGrantDue(id)
				obs.OnWindowUpdate(id, uint64(i))
				obs.OnLocalWriteBlocked(id, i%2 == 0)
				if w := p.TargetWindow(id); w < cfg.MinWindow || w > cfg.MaxWindow {
					t.Errorf("stream %d: window %d outside [%d, %d]", id, w, cfg.MinWindow, cfg.MaxWindow)
					return
				}
			}
			obs.OnStreamClose(id)
		}(id)
	}
	wg.Wait()
}

func TestNewPolicyBuildsEveryEvaluatedPolicy(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	want := map[string]uint64{
		"static-small": cfg.MinWindow,
		"static-large": cfg.MaxWindow,
		"growth-only":  cfg.MinWindow,
		"adaptive":     cfg.MinWindow,
	}
	names := flow.PolicyNames()
	if len(names) != len(want) {
		t.Fatalf("PolicyNames = %v", names)
	}
	for _, name := range names {
		p, err := flow.NewPolicy(name, cfg, clock, flow.FixedRTT(testSRTT), nil)
		if err != nil {
			t.Fatalf("NewPolicy(%q): %v", name, err)
		}
		if p.Name() != name {
			t.Fatalf("policy %q reports the name %q", name, p.Name())
		}
		if got := p.TargetWindow(1); got != want[name] {
			t.Fatalf("policy %q initial window = %d, want %d", name, got, want[name])
		}
	}

	if _, err := flow.NewPolicy("magic", cfg, clock, nil, nil); err == nil {
		t.Fatal("an unknown policy name must be rejected")
	}
	broken := cfg
	broken.MaxWindow = broken.MinWindow / 2
	if _, err := flow.NewPolicy("adaptive", broken, clock, nil, nil); err == nil {
		t.Fatal("an invalid configuration must be rejected")
	}
}

func TestConfigValidateRejectsUnsafeParameters(t *testing.T) {
	cases := map[string]func(*flow.Config){
		"zero budget":       func(c *flow.Config) { c.MemoryBudget = 0 },
		"zero min window":   func(c *flow.Config) { c.MinWindow = 0 },
		"max below min":     func(c *flow.Config) { c.MaxWindow = c.MinWindow - 1 },
		"max above budget":  func(c *flow.Config) { c.MaxWindow = c.MemoryBudget + 1 },
		"zero growth gate":  func(c *flow.Config) { c.GrowthGate = 0 },
		"threshold zero":    func(c *flow.Config) { c.UpdateThreshold = 0 },
		"threshold one":     func(c *flow.Config) { c.UpdateThreshold = 1 },
		"zero slow factor":  func(c *flow.Config) { c.SlowRTTFactor = 0 },
		"negative slow rtt": func(c *flow.Config) { c.SlowRTTFactor = -1 },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := flow.DefaultConfig()
			mutate(&cfg)
			err := cfg.Validate()
			if err == nil {
				t.Fatal("expected the parameter set to be rejected")
			}
			if !strings.Contains(err.Error(), "invalid configuration") {
				t.Fatalf("error = %v", err)
			}
		})
	}
	if err := flow.DefaultConfig().Validate(); err != nil {
		t.Fatalf("the default configuration must be valid: %v", err)
	}
}

func TestSlowThresholdTakesTheLargerBound(t *testing.T) {
	cfg := flow.DefaultConfig()
	if got := cfg.SlowThreshold(time.Millisecond); got != cfg.MinSlowDelay {
		t.Fatalf("threshold on a fast path = %v, want %v", got, cfg.MinSlowDelay)
	}
	if got := cfg.SlowThreshold(200 * time.Millisecond); got != 400*time.Millisecond {
		t.Fatalf("threshold on a slow path = %v, want 400ms", got)
	}
}

func TestFixedRTTReportsItsValue(t *testing.T) {
	if got := flow.FixedRTT(42 * time.Millisecond).SRTT(); got != 42*time.Millisecond {
		t.Fatalf("SRTT = %v", got)
	}
}

func TestSystemClockAdvances(t *testing.T) {
	c := flow.SystemClock{}
	first := c.Now()
	time.Sleep(time.Millisecond)
	if !c.Now().After(first) {
		t.Fatal("the system clock did not advance")
	}
}
