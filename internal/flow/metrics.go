package flow

import (
	"sort"
	"sync"
	"time"
)

// Metrics accumulates the time dependent quantities of the evaluation that
// cannot be reconstructed from a snapshot: the buffer occupancy integral, the
// peak occupancy, the peak queue age and the time a stream spent blocked by
// flow control.
type Metrics struct {
	clock Clock

	mu      sync.Mutex
	streams map[uint32]*streamMetrics
}

type streamMetrics struct {
	peakBuffered    uint64
	peakWindow      uint64
	grants          uint64
	maxQueueAge     time.Duration
	bufferByteNanos float64

	buffered   uint64
	lastChange time.Time

	blockedTime  time.Duration
	blockedSince time.Time
}

// StreamMetrics is a copy of the accumulators of one stream.
type StreamMetrics struct {
	StreamID uint32 `json:"stream_id"`
	// PeakBuffered is max B_i(t).
	PeakBuffered uint64 `json:"peak_buffered"`
	// BufferByteSeconds is the integral of B_i(t) over time, which separates a
	// short spike from sustained occupancy of the same size.
	BufferByteSeconds float64 `json:"buffer_byte_seconds"`
	// PeakWindow is the largest target window the policy granted.
	PeakWindow uint64 `json:"peak_window"`
	// Grants counts the announced window updates.
	Grants uint64 `json:"grants"`
	// MaxQueueAge is the longest observed age of buffered data.
	MaxQueueAge time.Duration `json:"max_queue_age"`
	// BlockedTime is the time the stream had data to send but no credit.
	BlockedTime time.Duration `json:"blocked_time"`
}

// NewMetrics returns an empty collector.
func NewMetrics(clock Clock) *Metrics {
	if clock == nil {
		clock = SystemClock{}
	}
	return &Metrics{clock: clock, streams: make(map[uint32]*streamMetrics)}
}

func (m *Metrics) stateLocked(id uint32) *streamMetrics {
	s, ok := m.streams[id]
	if !ok {
		s = &streamMetrics{lastChange: m.clock.Now()}
		m.streams[id] = s
	}
	return s
}

// observeBuffered integrates the previous occupancy up to now and records the
// new value.
func (m *Metrics) observeBuffered(id uint32, buffered uint64, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.stateLocked(id)
	if !s.lastChange.IsZero() {
		s.bufferByteNanos += float64(s.buffered) * float64(now.Sub(s.lastChange))
	}
	s.buffered = buffered
	s.lastChange = now
	if buffered > s.peakBuffered {
		s.peakBuffered = buffered
	}
}

func (m *Metrics) observeGrant(id uint32, window uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.stateLocked(id)
	s.grants++
	if window > s.peakWindow {
		s.peakWindow = window
	}
}

// observeWindow records a target window without counting a grant.
func (m *Metrics) observeWindow(id uint32, window uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.stateLocked(id)
	if window > s.peakWindow {
		s.peakWindow = window
	}
}

// ObserveQueueAge records the age of data released from the receive queue.
func (m *Metrics) ObserveQueueAge(id uint32, age time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.stateLocked(id)
	if age > s.maxQueueAge {
		s.maxQueueAge = age
	}
}

// ObserveBlocked marks the start and the end of a flow-control stall on the
// sending side of a stream.
func (m *Metrics) ObserveBlocked(id uint32, blocked bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.stateLocked(id)
	now := m.clock.Now()
	if blocked {
		if s.blockedSince.IsZero() {
			s.blockedSince = now
		}
		return
	}
	if !s.blockedSince.IsZero() {
		s.blockedTime += now.Sub(s.blockedSince)
		s.blockedSince = time.Time{}
	}
}

// Snapshot copies the accumulators, ordered by stream id.
func (m *Metrics) Snapshot() []StreamMetrics {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock.Now()
	out := make([]StreamMetrics, 0, len(m.streams))
	for id, s := range m.streams {
		integral := s.bufferByteNanos
		if !s.lastChange.IsZero() {
			integral += float64(s.buffered) * float64(now.Sub(s.lastChange))
		}
		blocked := s.blockedTime
		if !s.blockedSince.IsZero() {
			blocked += now.Sub(s.blockedSince)
		}
		out = append(out, StreamMetrics{
			StreamID:          id,
			PeakBuffered:      s.peakBuffered,
			BufferByteSeconds: integral / float64(time.Second),
			PeakWindow:        s.peakWindow,
			Grants:            s.grants,
			MaxQueueAge:       s.maxQueueAge,
			BlockedTime:       blocked,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StreamID < out[j].StreamID })
	return out
}
