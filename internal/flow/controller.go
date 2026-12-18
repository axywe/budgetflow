// Package flow implements the two level receive flow control of the tunnel:
// an absolute byte limit per logical stream direction and an absolute byte
// limit for the connection as a whole.
//
// Notation follows the thesis:
//
//	S_i      bytes sent by the peer on stream i
//	R_i      bytes received by the tunnel on stream i
//	C_i      bytes handed to the local socket and released from the buffer
//	L_i      absolute offset the receiver has authorised
//	B_i      = R_i - C_i, bytes queued in the receiving process
//	W_i      target window of stream i
//	M        connection memory budget
//
// The safety invariant of the whole system is
//
//	L_sigma - C_sigma <= M
//
// which bounds the authorised but not yet released payload, and therefore the
// application level memory the tunnel is committed to.
package flow

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/clawud/budgetflow/internal/telemetry"
)

// Clock supplies the current time. Tests inject a deterministic clock.
type Clock interface {
	Now() time.Time
}

// SystemClock reads the wall clock.
type SystemClock struct{}

// Now implements Clock.
func (SystemClock) Now() time.Time { return time.Now() }

// RTTSource reports the smoothed round-trip time of the tunnel control loop.
type RTTSource interface {
	SRTT() time.Duration
}

// FixedRTT is an RTTSource with a constant value, used before the first
// measurement and in tests.
type FixedRTT time.Duration

// SRTT implements RTTSource.
func (r FixedRTT) SRTT() time.Duration { return time.Duration(r) }

// Flow control errors. A violation is fatal for the connection: the peer sent
// data it was never authorised to send.
var (
	ErrFlowControl   = errors.New("flow: peer exceeded its receive limit")
	ErrOffsetGap     = errors.New("flow: unexpected stream offset")
	ErrUnknownID     = errors.New("flow: unknown stream")
	ErrDuplicateID   = errors.New("flow: stream already registered")
	ErrInvalidConfig = errors.New("flow: invalid configuration")
)

// Config holds the parameters that are fixed before an experiment run.
type Config struct {
	// MemoryBudget is M, the hard limit on authorised but unreleased payload.
	MemoryBudget uint64
	// MinWindow is W_min, the window every stream starts with.
	MinWindow uint64
	// MaxWindow is W_max, the largest target window a single stream may reach.
	MaxWindow uint64
	// IdleTimeout is T_idle, after which a target window falls back to W_min.
	IdleTimeout time.Duration
	// SlowRTTFactor and MinSlowDelay define T_slow = max(factor*SRTT, delay).
	SlowRTTFactor float64
	MinSlowDelay  time.Duration
	// GrowthGate is the number of consecutive fast epochs required before the
	// target window is doubled.
	GrowthGate int
	// UpdateThreshold is the fraction of the target window below which a new
	// window update is issued.
	UpdateThreshold float64
	// CreditQuantum is the consumed-byte grid that credit is replenished on.
	// Consumption stays byte accurate; only the offset the limit is measured
	// from is snapped, so a partial local write cannot change a grant.
	CreditQuantum uint64
}

// DefaultConfig returns the pre-registered parameter set of the thesis:
// Q = 16 KiB, W_min = 4Q = 64 KiB, W_max = M/2 = 1 MiB, M = 2 MiB.
func DefaultConfig() Config {
	return Config{
		MemoryBudget:    2 << 20,
		MinWindow:       64 << 10,
		MaxWindow:       1 << 20,
		IdleTimeout:     time.Second,
		SlowRTTFactor:   2,
		MinSlowDelay:    100 * time.Millisecond,
		GrowthGate:      2,
		UpdateThreshold: 0.5,
		CreditQuantum:   16 << 10,
	}
}

// Validate rejects parameter sets that would break the memory invariant.
func (c Config) Validate() error {
	switch {
	case c.MemoryBudget == 0:
		return fmt.Errorf("%w: memory budget must be positive", ErrInvalidConfig)
	case c.MinWindow == 0:
		return fmt.Errorf("%w: minimum window must be positive", ErrInvalidConfig)
	case c.MaxWindow < c.MinWindow:
		return fmt.Errorf("%w: maximum window below minimum window", ErrInvalidConfig)
	case c.MaxWindow > c.MemoryBudget:
		return fmt.Errorf("%w: maximum window exceeds memory budget", ErrInvalidConfig)
	case c.GrowthGate < 1:
		return fmt.Errorf("%w: growth gate must be at least one epoch", ErrInvalidConfig)
	case c.UpdateThreshold <= 0 || c.UpdateThreshold >= 1:
		return fmt.Errorf("%w: update threshold must be in (0,1)", ErrInvalidConfig)
	case c.CreditQuantum == 0:
		return fmt.Errorf("%w: credit quantum must be positive", ErrInvalidConfig)
	// A blocked peer that has consumed everything holds less than one quantum
	// off the grid; the grant must still be due, or the stream would stall.
	case float64(c.CreditQuantum) > c.UpdateThreshold*float64(c.MinWindow):
		return fmt.Errorf("%w: credit quantum exceeds the update threshold of the minimum window", ErrInvalidConfig)
	case c.SlowRTTFactor <= 0:
		return fmt.Errorf("%w: slow RTT factor must be positive", ErrInvalidConfig)
	}
	return nil
}

// SlowThreshold is T_slow = max(SlowRTTFactor * srtt, MinSlowDelay).
func (c Config) SlowThreshold(srtt time.Duration) time.Duration {
	scaled := time.Duration(float64(srtt) * c.SlowRTTFactor)
	if scaled < c.MinSlowDelay {
		return c.MinSlowDelay
	}
	return scaled
}

// Policy decides the target window W_i of a stream from the signals that are
// locally available to the tunnel. The four methods are the complete decision
// interface: a policy sees demand (OnBlocked), release rate (OnConsumed) and
// accumulation (OnBuffered), and answers with a target window.
type Policy interface {
	// Name identifies the policy in the event log.
	Name() string
	// OnBlocked reports that the peer ran out of credit at limit while it
	// still had data to send.
	OnBlocked(streamID uint32, limit uint64)
	// OnConsumed reports bytes released from the receive buffer.
	OnConsumed(streamID uint32, bytes uint64)
	// OnBuffered reports the current queue occupancy and the age of its
	// oldest byte.
	OnBuffered(streamID uint32, bytes uint64, age time.Duration)
	// TargetWindow returns the current target window of the stream.
	TargetWindow(streamID uint32) uint64
}

// StreamObserver is implemented by policies that keep per-stream state. The
// receiver calls these hooks in addition to the Policy interface.
type StreamObserver interface {
	// OnStreamOpen registers a new receive direction.
	OnStreamOpen(streamID uint32)
	// OnStreamClose releases the policy state of a stream.
	OnStreamClose(streamID uint32)
	// OnGrantDue is called immediately before a window update is computed:
	// the previously granted window has been consumed down to the update
	// threshold, so the epoch that just ended can be classified.
	OnGrantDue(streamID uint32)
	// OnWindowUpdate reports the limit that was actually announced.
	OnWindowUpdate(streamID uint32, maxOffset uint64)
	// OnLocalWriteBlocked reports that a write to the local socket is in
	// progress (blocked = true) or has completed.
	OnLocalWriteBlocked(streamID uint32, blocked bool)
}

// Grant is a window update that the receiver decided to announce. A zero
// StreamID denotes the connection level limit.
type Grant struct {
	StreamID  uint32
	MaxOffset uint64
}

// ReceiveFlowState is the per stream receive state of the thesis model.
type ReceiveFlowState struct {
	StreamID uint32

	ReceivedOffset uint64 // R_i
	ConsumedOffset uint64 // C_i
	MaxOffset      uint64 // L_i

	TargetWindow uint64 // W_i

	PeerBlocked bool

	LastWindowUpdate time.Time
	LastDataReceived time.Time

	OldestBufferedAt       time.Time
	LocalWriteBlockedSince time.Time

	BufferedBytes uint64 // B_i

	// arrivals keeps the arrival time of each still buffered segment so that
	// the age of the oldest unreleased byte is exact rather than estimated.
	arrivals []arrival
}

type arrival struct {
	endOffset uint64
	at        time.Time
}

// Receiver owns the receive side of one tunnel connection: per stream limits,
// the connection limit and the memory budget invariant.
type Receiver struct {
	cfg      Config
	policy   Policy
	observer StreamObserver
	clock    Clock
	events   telemetry.Recorder
	metrics  *Metrics

	mu            sync.Mutex
	streams       map[uint32]*ReceiveFlowState
	receivedTotal uint64 // R_sigma
	consumedTotal uint64 // C_sigma
	maxData       uint64 // L_sigma

	// connBlocked records a CONNECTION_BLOCKED report at the current limit;
	// consumedAtGrant is C_sigma when the last connection grant was issued.
	connBlocked     bool
	consumedAtGrant uint64
}

// NewReceiver builds a receiver. The connection limit starts at the full
// memory budget, which satisfies L_sigma - C_sigma <= M at time zero.
func NewReceiver(cfg Config, policy Policy, clock Clock, events telemetry.Recorder) *Receiver {
	if clock == nil {
		clock = SystemClock{}
	}
	if events == nil {
		events = telemetry.Nop()
	}
	r := &Receiver{
		cfg:     cfg,
		policy:  policy,
		clock:   clock,
		events:  events,
		metrics: NewMetrics(clock),
		streams: make(map[uint32]*ReceiveFlowState),
		maxData: cfg.MemoryBudget,
	}
	r.observer, _ = policy.(StreamObserver)
	return r
}

// Metrics exposes the per stream accumulators of this receiver.
func (r *Receiver) Metrics() *Metrics { return r.metrics }

// Config returns the parameter set in use.
func (r *Receiver) Config() Config { return r.cfg }

// InitialMaxData is the connection limit announced at connection setup.
func (r *Receiver) InitialMaxData() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.maxData
}

// OpenStream registers a receive direction and returns the initial stream
// limit L_i = W_min that must be announced to the peer.
func (r *Receiver) OpenStream(id uint32) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.streams[id]; ok {
		return 0, ErrDuplicateID
	}
	if r.observer != nil {
		r.observer.OnStreamOpen(id)
	}
	now := r.clock.Now()
	window := r.clampWindow(r.policy.TargetWindow(id))
	s := &ReceiveFlowState{
		StreamID:         id,
		TargetWindow:     window,
		MaxOffset:        window,
		LastWindowUpdate: now,
		LastDataReceived: now,
	}
	r.streams[id] = s
	r.metrics.observeWindow(id, window)
	if r.observer != nil {
		r.observer.OnWindowUpdate(id, s.MaxOffset)
	}
	r.events.Record(telemetry.Event{
		Event:     telemetry.EventStreamOpen,
		StreamID:  id,
		NewWindow: window,
		Limit:     s.MaxOffset,
		Reason:    telemetry.ReasonInitial,
	})
	return s.MaxOffset, nil
}

// CloseStream releases the state of a finished stream.
//
// Whatever the stream still had buffered is counted as released: the memory is
// freed with the stream, so the connection budget it occupied must be returned
// or the peer would lose that credit permanently.
func (r *Receiver) CloseStream(id uint32) []Grant {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.streams[id]
	if !ok {
		return nil
	}
	r.consumedTotal += s.ReceivedOffset - s.ConsumedOffset
	delete(r.streams, id)
	if r.observer != nil {
		r.observer.OnStreamClose(id)
	}
	r.events.Record(telemetry.Event{
		Event:     telemetry.EventStreamClose,
		StreamID:  id,
		OldWindow: s.TargetWindow,
		// Authorisation that never arrived as data, L_i - R_i.
		Limit:    s.MaxOffset - s.ReceivedOffset,
		Received: s.ReceivedOffset,
		Consumed: s.ConsumedOffset,
		Buffered: s.BufferedBytes,
	})
	if g, ok := r.connectionGrantLocked(); ok {
		return []Grant{g}
	}
	return nil
}

// DiscardData accounts for payload that arrived for a stream the receiver no
// longer tracks. The bytes are dropped immediately, so they are counted as
// received and released in the same step and the connection credit they held
// is returned to the peer.
func (r *Receiver) DiscardData(n uint64) []Grant {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.receivedTotal += n
	r.consumedTotal += n
	if g, ok := r.connectionGrantLocked(); ok {
		return []Grant{g}
	}
	return nil
}

// OnData accounts for an arriving DATA frame and enforces both limits.
func (r *Receiver) OnData(id uint32, offset, n uint64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.streams[id]
	if !ok {
		return ErrUnknownID
	}
	if offset != s.ReceivedOffset {
		return fmt.Errorf("%w: stream %d expected offset %d, got %d",
			ErrOffsetGap, id, s.ReceivedOffset, offset)
	}
	end := offset + n
	if end > s.MaxOffset {
		r.recordViolation(s, end, s.MaxOffset, "stream limit")
		return fmt.Errorf("%w: stream %d limit %d, data ends at %d", ErrFlowControl, id, s.MaxOffset, end)
	}
	if r.receivedTotal+n > r.maxData {
		r.recordViolation(s, r.receivedTotal+n, r.maxData, "connection limit")
		return fmt.Errorf("%w: connection limit %d, data ends at %d",
			ErrFlowControl, r.maxData, r.receivedTotal+n)
	}

	now := r.clock.Now()
	s.ReceivedOffset = end
	s.LastDataReceived = now
	r.receivedTotal += n
	if n > 0 {
		s.arrivals = append(s.arrivals, arrival{endOffset: end, at: now})
	}
	r.refreshBufferLocked(s, now)
	r.events.Record(telemetry.Event{
		Event:    telemetry.EventDataReceived,
		StreamID: id,
		Bytes:    n,
		Received: s.ReceivedOffset,
		Buffered: s.BufferedBytes,
		Limit:    s.MaxOffset,
		Budget:   r.maxData - r.consumedTotal,
	})
	return nil
}

// OnConsumed accounts for bytes that were successfully written to the local
// socket and returns the window updates that became due.
func (r *Receiver) OnConsumed(id uint32, n uint64) []Grant {
	return r.OnConsumedWithAge(id, n, 0)
}

// OnConsumedWithAge accounts for released bytes and records their queue age.
func (r *Receiver) OnConsumedWithAge(id uint32, n uint64, age time.Duration) []Grant {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.streams[id]
	if !ok {
		return nil
	}
	if s.ConsumedOffset+n > s.ReceivedOffset {
		n = s.ReceivedOffset - s.ConsumedOffset
	}
	if n == 0 {
		return nil
	}
	now := r.clock.Now()
	s.ConsumedOffset += n
	r.consumedTotal += n
	r.refreshBufferLocked(s, now)

	r.policy.OnConsumed(id, n)
	r.policy.OnBuffered(id, s.BufferedBytes, r.bufferAgeLocked(s, now))

	r.events.Record(telemetry.Event{
		Event:    telemetry.EventDataConsumed,
		StreamID: id,
		Bytes:    n,
		Consumed: s.ConsumedOffset,
		Buffered: s.BufferedBytes,
		Budget:   r.maxData - r.consumedTotal,
		AgeUS:    age.Microseconds(),
	})
	return r.evaluateLocked(s, now)
}

// OnPeerBlocked records a STREAM_BLOCKED frame: the peer has data but no
// stream credit. It is the demand signal that authorises window growth.
func (r *Receiver) OnPeerBlocked(id uint32, limit uint64) []Grant {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.streams[id]
	if !ok {
		return nil
	}
	s.PeerBlocked = true
	r.policy.OnBlocked(id, limit)
	r.events.Record(telemetry.Event{
		Event:       telemetry.EventStreamBlocked,
		StreamID:    id,
		Limit:       limit,
		Buffered:    s.BufferedBytes,
		PeerBlocked: true,
	})
	return r.evaluateLocked(s, r.clock.Now())
}

// OnConnectionBlocked records a CONNECTION_BLOCKED frame.
func (r *Receiver) OnConnectionBlocked(limit uint64) []Grant {
	r.mu.Lock()
	defer r.mu.Unlock()
	// A report for an older limit is stale: the peer will receive the newer
	// limit without further action.
	if limit == r.maxData {
		r.connBlocked = true
	}
	r.events.Record(telemetry.Event{
		Event:  telemetry.EventConnectionBlocked,
		Limit:  limit,
		Budget: r.maxData - r.consumedTotal,
	})
	if g, ok := r.connectionGrantLocked(); ok {
		return []Grant{g}
	}
	return nil
}

// OnLocalWriteBlocked marks the start and the end of a write to the local
// socket. A write that stays in progress for longer than T_slow is the
// strongest evidence that the local receiver, not the network, is the
// bottleneck.
func (r *Receiver) OnLocalWriteBlocked(id uint32, blocked bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.streams[id]
	if !ok {
		return
	}
	now := r.clock.Now()
	if blocked {
		if s.LocalWriteBlockedSince.IsZero() {
			s.LocalWriteBlockedSince = now
		}
	} else {
		s.LocalWriteBlockedSince = time.Time{}
	}
	if r.observer != nil {
		r.observer.OnLocalWriteBlocked(id, blocked)
	}
}

// Tick re-evaluates every stream against the time based signals. It must be
// called periodically: a stream whose local receiver stopped reading produces
// no events at all, and that silence is exactly the condition the adaptive
// policy has to react to.
func (r *Receiver) Tick() []Grant {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.clock.Now()
	var grants []Grant
	for _, s := range r.streams {
		r.refreshBufferLocked(s, now)
		r.policy.OnBuffered(s.StreamID, s.BufferedBytes, r.bufferAgeLocked(s, now))
		grants = append(grants, r.evaluateLocked(s, now)...)
	}
	return grants
}

// evaluateLocked issues the stream and connection window updates that are due.
func (r *Receiver) evaluateLocked(s *ReceiveFlowState, now time.Time) []Grant {
	var grants []Grant

	// Credit is replenished from the consumed offset snapped down to the
	// quantum, so how the local socket partitioned a write cannot change
	// either the moment of the grant or its size.
	base := s.ConsumedOffset - s.ConsumedOffset%r.cfg.CreditQuantum
	committed := s.MaxOffset - base
	threshold := uint64(float64(s.TargetWindow) * r.cfg.UpdateThreshold)
	if committed < threshold {
		if r.observer != nil {
			r.observer.OnGrantDue(s.StreamID)
		}
		previous := s.TargetWindow
		s.TargetWindow = r.clampWindow(r.policy.TargetWindow(s.StreamID))
		desired := base + s.TargetWindow
		// A limit is never lowered: credit that was already announced cannot
		// be revoked. A reduced target only slows down future updates.
		if desired > s.MaxOffset {
			s.MaxOffset = desired
			s.LastWindowUpdate = now
			s.PeerBlocked = false
			if r.observer != nil {
				r.observer.OnWindowUpdate(s.StreamID, desired)
			}
			r.metrics.observeGrant(s.StreamID, s.TargetWindow)
			r.events.Record(telemetry.Event{
				Event:     telemetry.EventWindowUpdate,
				StreamID:  s.StreamID,
				OldWindow: previous,
				NewWindow: s.TargetWindow,
				Limit:     desired,
				Buffered:  s.BufferedBytes,
				Consumed:  s.ConsumedOffset,
				Reason:    telemetry.ReasonThreshold,
			})
			grants = append(grants, Grant{StreamID: s.StreamID, MaxOffset: desired})
		}
	}

	if g, ok := r.connectionGrantLocked(); ok {
		grants = append(grants, g)
	}
	return grants
}

// connectionGrantLocked implements the connection level rule: keep the
// authorised but unreleased volume at the budget, never above it.
func (r *Receiver) connectionGrantLocked() (Grant, bool) {
	committed := r.maxData - r.consumedTotal
	threshold := uint64(float64(r.cfg.MemoryBudget) * r.cfg.UpdateThreshold)
	reason := telemetry.ReasonThreshold
	if committed >= threshold {
		// A blocked peer is answered once a quantum has been released since the
		// previous grant. Without this, payload buffered by slow streams can hold
		// L_sigma - C_sigma at the threshold and stall every stream until a slow
		// reader releases data. One slow stream holding W_max = M/2 is enough;
		// several slow streams can reach it together.
		if !r.connBlocked || r.consumedTotal-r.consumedAtGrant < r.cfg.CreditQuantum {
			return Grant{}, false
		}
		reason = telemetry.ReasonConnectionBlocked
	}
	r.maxData = r.consumedTotal + r.cfg.MemoryBudget
	r.connBlocked = false
	r.consumedAtGrant = r.consumedTotal
	r.events.Record(telemetry.Event{
		Event:  telemetry.EventWindowUpdate,
		Limit:  r.maxData,
		Budget: r.maxData - r.consumedTotal,
		Reason: reason,
	})
	return Grant{StreamID: 0, MaxOffset: r.maxData}, true
}

func (r *Receiver) refreshBufferLocked(s *ReceiveFlowState, now time.Time) {
	for len(s.arrivals) > 0 && s.arrivals[0].endOffset <= s.ConsumedOffset {
		s.arrivals = s.arrivals[1:]
	}
	s.BufferedBytes = s.ReceivedOffset - s.ConsumedOffset
	if len(s.arrivals) > 0 {
		s.OldestBufferedAt = s.arrivals[0].at
	} else {
		s.OldestBufferedAt = time.Time{}
	}
	r.metrics.observeBuffered(s.StreamID, s.BufferedBytes, now)
}

func (r *Receiver) bufferAgeLocked(s *ReceiveFlowState, now time.Time) time.Duration {
	if s.OldestBufferedAt.IsZero() {
		return 0
	}
	return now.Sub(s.OldestBufferedAt)
}

func (r *Receiver) clampWindow(w uint64) uint64 {
	if w < r.cfg.MinWindow {
		return r.cfg.MinWindow
	}
	if w > r.cfg.MaxWindow {
		return r.cfg.MaxWindow
	}
	return w
}

func (r *Receiver) recordViolation(s *ReceiveFlowState, got, limit uint64, detail string) {
	r.events.Record(telemetry.Event{
		Event:    telemetry.EventFlowControlViolation,
		StreamID: s.StreamID,
		Bytes:    got,
		Limit:    limit,
		Reason:   detail,
	})
}

// CheckInvariants verifies the receive side invariants of section 24.1. It is
// used by the property based tests and can be enabled at runtime.
func (r *Receiver) CheckInvariants() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var received, consumed uint64
	for id, s := range r.streams {
		if s.ConsumedOffset > s.ReceivedOffset {
			return fmt.Errorf("stream %d: C_i=%d > R_i=%d", id, s.ConsumedOffset, s.ReceivedOffset)
		}
		if s.ReceivedOffset > s.MaxOffset {
			return fmt.Errorf("stream %d: R_i=%d > L_i=%d", id, s.ReceivedOffset, s.MaxOffset)
		}
		if s.TargetWindow > r.cfg.MaxWindow {
			return fmt.Errorf("stream %d: W_i=%d > W_max=%d", id, s.TargetWindow, r.cfg.MaxWindow)
		}
		received += s.ReceivedOffset
		consumed += s.ConsumedOffset
	}
	if consumed > received {
		return fmt.Errorf("connection: C_sigma=%d > R_sigma=%d", consumed, received)
	}
	if r.maxData-r.consumedTotal > r.cfg.MemoryBudget {
		return fmt.Errorf("connection: L_sigma-C_sigma=%d > M=%d",
			r.maxData-r.consumedTotal, r.cfg.MemoryBudget)
	}
	return nil
}

// StreamSnapshot is the observable receive state of one stream.
type StreamSnapshot struct {
	StreamID     uint32        `json:"stream_id"`
	TargetWindow uint64        `json:"target_window"`
	Buffered     uint64        `json:"buffered"`
	Received     uint64        `json:"received"`
	Consumed     uint64        `json:"consumed"`
	MaxOffset    uint64        `json:"max_offset"`
	PeerBlocked  bool          `json:"peer_blocked"`
	OldestAge    time.Duration `json:"oldest_age"`
}

// Snapshot is the receive state of the whole connection, used by the live
// demonstration view.
type Snapshot struct {
	Policy    string           `json:"policy"`
	Budget    uint64           `json:"budget"`
	MaxData   uint64           `json:"max_data"`
	Consumed  uint64           `json:"consumed"`
	Committed uint64           `json:"committed"`
	Buffered  uint64           `json:"buffered"`
	Streams   []StreamSnapshot `json:"streams"`
}

// Snapshot copies the current receive state.
func (r *Receiver) Snapshot() Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.clock.Now()
	snap := Snapshot{
		Policy:    r.policy.Name(),
		Budget:    r.cfg.MemoryBudget,
		MaxData:   r.maxData,
		Consumed:  r.consumedTotal,
		Committed: r.maxData - r.consumedTotal,
		Buffered:  r.receivedTotal - r.consumedTotal,
	}
	for _, s := range r.streams {
		snap.Streams = append(snap.Streams, StreamSnapshot{
			StreamID:     s.StreamID,
			TargetWindow: s.TargetWindow,
			Buffered:     s.BufferedBytes,
			Received:     s.ReceivedOffset,
			Consumed:     s.ConsumedOffset,
			MaxOffset:    s.MaxOffset,
			PeerBlocked:  s.PeerBlocked,
			OldestAge:    r.bufferAgeLocked(s, now),
		})
	}
	return snap
}

// NewPolicy builds one of the four evaluated policies.
//
//	static-small  fixed W_min
//	static-large  fixed W_max
//	growth-only   geometric growth, never reduced
//	adaptive      geometric growth with prospective backoff and idle reset
func NewPolicy(name string, cfg Config, clock Clock, rtt RTTSource, events telemetry.Recorder) (Policy, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	switch name {
	case "static-small":
		return NewStatic(name, cfg.MinWindow), nil
	case "static-large":
		return NewStatic(name, cfg.MaxWindow), nil
	case "growth-only":
		return NewGrowthOnly(cfg, clock, rtt, events), nil
	case "adaptive":
		return NewAdaptive(cfg, clock, rtt, events), nil
	default:
		return nil, fmt.Errorf("flow: unknown policy %q", name)
	}
}

// PolicyNames lists the policies compared in the evaluation.
func PolicyNames() []string {
	return []string{"static-small", "static-large", "growth-only", "adaptive"}
}
