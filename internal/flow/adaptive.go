package flow

import (
	"sync"
	"time"

	"github.com/clawud/budgetflow/internal/telemetry"
)

// windowFeatures selects which parts of the adaptive rule are active. The
// growth-only baseline and the adaptive policy share one engine so that their
// growth path is identical by construction and any measured difference can
// only come from the backoff and idle rules.
type windowFeatures struct {
	Backoff   bool
	IdleReset bool
}

// windowState is the policy view of a stream. It duplicates none of the
// receiver accounting: it only keeps what the decision rule needs.
type windowState struct {
	window     uint64
	fastEpochs int

	peerBlocked bool
	buffered    uint64
	bufferAge   time.Duration

	writeBlockedSince time.Time
	lastWindowUpdate  time.Time
	lastActivity      time.Time
	lastDecrease      time.Time
}

type windowPolicy struct {
	name     string
	cfg      Config
	clock    Clock
	rtt      RTTSource
	events   telemetry.Recorder
	features windowFeatures

	mu      sync.Mutex
	streams map[uint32]*windowState
}

func newWindowPolicy(name string, cfg Config, clock Clock, rtt RTTSource,
	events telemetry.Recorder, features windowFeatures) *windowPolicy {
	if clock == nil {
		clock = SystemClock{}
	}
	if rtt == nil {
		rtt = FixedRTT(cfg.MinSlowDelay)
	}
	if events == nil {
		events = telemetry.Nop()
	}
	return &windowPolicy{
		name:     name,
		cfg:      cfg,
		clock:    clock,
		rtt:      rtt,
		events:   events,
		features: features,
		streams:  make(map[uint32]*windowState),
	}
}

// NewAdaptive returns the policy under study: geometric growth driven by
// demand and fast release, prospective geometric backoff on sustained
// accumulation, and a fallback to W_min after an idle period.
func NewAdaptive(cfg Config, clock Clock, rtt RTTSource, events telemetry.Recorder) Policy {
	return newWindowPolicy("adaptive", cfg, clock, rtt, events,
		windowFeatures{Backoff: true, IdleReset: true})
}

// Name implements Policy.
func (p *windowPolicy) Name() string { return p.name }

// OnStreamOpen implements StreamObserver.
func (p *windowPolicy) OnStreamOpen(id uint32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.clock.Now()
	p.streams[id] = &windowState{
		window:           p.cfg.MinWindow,
		lastWindowUpdate: now,
		lastActivity:     now,
	}
}

// OnStreamClose implements StreamObserver.
func (p *windowPolicy) OnStreamClose(id uint32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.streams, id)
}

// OnBlocked implements Policy. A blocked peer is the only evidence that the
// stream actually wants a larger window, so growth is gated on it.
func (p *windowPolicy) OnBlocked(id uint32, _ uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.stateLocked(id)
	s.peerBlocked = true
	s.lastActivity = p.clock.Now()
}

// OnConsumed implements Policy.
func (p *windowPolicy) OnConsumed(id uint32, _ uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stateLocked(id).lastActivity = p.clock.Now()
}

// OnBuffered implements Policy. This is where the accumulation and idle
// signals are evaluated: a stream whose local receiver stopped reading emits
// no other event.
func (p *windowPolicy) OnBuffered(id uint32, bytes uint64, age time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.stateLocked(id)
	s.buffered = bytes
	s.bufferAge = age

	now := p.clock.Now()
	threshold := p.cfg.SlowThreshold(p.srtt())

	if p.features.Backoff {
		accumulating := bytes >= s.window/2 && age >= threshold
		writeBlocked := !s.writeBlockedSince.IsZero() && now.Sub(s.writeBlockedSince) >= threshold
		if accumulating || writeBlocked {
			// One reduction per slow interval keeps the reaction proportional
			// to the observation window instead of the tick rate.
			if now.Sub(s.lastDecrease) >= threshold {
				reason := telemetry.ReasonSustainedBuffer
				if writeBlocked {
					reason = telemetry.ReasonLocalWriteBlock
				}
				p.decreaseLocked(id, s, now, reason, age)
			}
			return
		}
	}

	if p.features.IdleReset && s.window > p.cfg.MinWindow &&
		now.Sub(s.lastActivity) >= p.cfg.IdleTimeout {
		old := s.window
		s.window = p.cfg.MinWindow
		s.fastEpochs = 0
		s.lastActivity = now
		p.events.Record(telemetry.Event{
			Event:     telemetry.EventWindowReset,
			Policy:    p.name,
			StreamID:  id,
			OldWindow: old,
			NewWindow: s.window,
			Buffered:  bytes,
			Reason:    telemetry.ReasonIdle,
		})
	}
}

// OnGrantDue implements StreamObserver. The epoch that just ended is fast if
// the peer ran out of credit, the buffer stayed low and the window was
// consumed within a control round trip.
func (p *windowPolicy) OnGrantDue(id uint32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.stateLocked(id)
	now := p.clock.Now()

	if !s.peerBlocked {
		// No demand evidence: a window that was never exhausted does not need
		// to grow, however quickly it was consumed.
		s.fastEpochs = 0
		return
	}
	s.peerBlocked = false

	bufferIsLow := s.buffered <= s.window/4
	consumedQuickly := now.Sub(s.lastWindowUpdate) < p.fastInterval()
	if !bufferIsLow || !consumedQuickly {
		s.fastEpochs = 0
		return
	}

	s.fastEpochs++
	if s.fastEpochs < p.cfg.GrowthGate {
		return
	}
	s.fastEpochs = 0
	if s.window >= p.cfg.MaxWindow {
		return
	}
	old := s.window
	s.window *= 2
	if s.window > p.cfg.MaxWindow {
		s.window = p.cfg.MaxWindow
	}
	p.events.Record(telemetry.Event{
		Event:       telemetry.EventWindowIncrease,
		Policy:      p.name,
		StreamID:    id,
		OldWindow:   old,
		NewWindow:   s.window,
		Buffered:    s.buffered,
		SRTTUS:      p.srtt().Microseconds(),
		PeerBlocked: true,
		Reason:      telemetry.ReasonTwoFastEpochs,
	})
}

// OnWindowUpdate implements StreamObserver.
func (p *windowPolicy) OnWindowUpdate(id uint32, _ uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.stateLocked(id)
	now := p.clock.Now()
	s.lastWindowUpdate = now
	s.lastActivity = now
}

// OnLocalWriteBlocked implements StreamObserver.
func (p *windowPolicy) OnLocalWriteBlocked(id uint32, blocked bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.stateLocked(id)
	if blocked {
		if s.writeBlockedSince.IsZero() {
			s.writeBlockedSince = p.clock.Now()
		}
		return
	}
	s.writeBlockedSince = time.Time{}
	s.lastActivity = p.clock.Now()
}

// TargetWindow implements Policy.
func (p *windowPolicy) TargetWindow(id uint32) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stateLocked(id).window
}

func (p *windowPolicy) decreaseLocked(id uint32, s *windowState, now time.Time,
	reason string, age time.Duration) {
	s.fastEpochs = 0
	s.lastDecrease = now
	if s.window <= p.cfg.MinWindow {
		return
	}
	old := s.window
	s.window /= 2
	if s.window < p.cfg.MinWindow {
		s.window = p.cfg.MinWindow
	}
	p.events.Record(telemetry.Event{
		Event:     telemetry.EventWindowDecrease,
		Policy:    p.name,
		StreamID:  id,
		OldWindow: old,
		NewWindow: s.window,
		Buffered:  s.buffered,
		AgeUS:     age.Microseconds(),
		SRTTUS:    p.srtt().Microseconds(),
		Reason:    reason,
	})
}

func (p *windowPolicy) stateLocked(id uint32) *windowState {
	s, ok := p.streams[id]
	if !ok {
		now := p.clock.Now()
		s = &windowState{window: p.cfg.MinWindow, lastWindowUpdate: now, lastActivity: now}
		p.streams[id] = s
	}
	return s
}

// srtt returns the smoothed control loop RTT, falling back to the minimum slow
// delay before the first measurement.
func (p *windowPolicy) srtt() time.Duration {
	srtt := p.rtt.SRTT()
	if srtt <= 0 {
		return p.cfg.MinSlowDelay
	}
	return srtt
}

// fastInterval is the maximum time between two window updates that still
// counts as "the window limited the sender".
func (p *windowPolicy) fastInterval() time.Duration {
	return time.Duration(float64(p.srtt()) * p.cfg.SlowRTTFactor)
}
