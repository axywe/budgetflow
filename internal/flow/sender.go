package flow

import (
	"sync"
)

// SendFlowState is the send side view of one stream direction.
type SendFlowState struct {
	StreamID uint32

	Sent      uint64 // S_i
	MaxOffset uint64 // L_i, as announced by the peer

	// blockedAt is the limit for which STREAM_BLOCKED was last reported, so
	// the signal is emitted once per announced limit rather than once per
	// scheduling attempt.
	blockedAt    uint64
	blockedValid bool
}

// Residual is U_i = L_i - S_i, the authorisation the stream never used. A
// large residual after a stream goes idle shows that the receiver granted
// credit too eagerly.
func (s *SendFlowState) Residual() uint64 { return s.MaxOffset - s.Sent }

// Sender enforces the peer announced limits on the sending side. It never
// grants credit; it only refuses to exceed what the peer authorised.
type Sender struct {
	metrics *Metrics

	mu        sync.Mutex
	streams   map[uint32]*SendFlowState
	sentTotal uint64 // S_sigma
	maxData   uint64 // L_sigma

	connBlockedAt    uint64
	connBlockedValid bool
}

// NewSender returns a sender with no connection credit; the peer announces the
// initial connection limit at connection setup.
func NewSender(metrics *Metrics) *Sender {
	return &Sender{metrics: metrics, streams: make(map[uint32]*SendFlowState)}
}

// OpenStream registers a stream with the initial limit announced by the peer.
func (s *Sender) OpenStream(id uint32, limit uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.streams[id]; ok {
		return
	}
	s.streams[id] = &SendFlowState{StreamID: id, MaxOffset: limit}
}

// CloseStream drops the send state and returns the residual credit U_i.
func (s *Sender) CloseStream(id uint32) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[id]
	if !ok {
		return 0
	}
	delete(s.streams, id)
	return st.Residual()
}

// SetStreamLimit applies a MAX_STREAM_DATA frame. Limits are absolute and
// monotonic, so a repeated or reordered frame can never widen the window twice
// or narrow it.
func (s *Sender) SetStreamLimit(id uint32, limit uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[id]
	if !ok || limit <= st.MaxOffset {
		return false
	}
	st.MaxOffset = limit
	st.blockedValid = false
	if s.metrics != nil {
		s.metrics.ObserveBlocked(id, false)
	}
	return true
}

// SetMaxData applies a MAX_DATA frame.
func (s *Sender) SetMaxData(limit uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= s.maxData {
		return false
	}
	s.maxData = limit
	s.connBlockedValid = false
	return true
}

// Available reports how many bytes the stream may send right now: the minimum
// of its own credit and the remaining connection credit.
func (s *Sender) Available(id uint32) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.availableLocked(id)
}

func (s *Sender) availableLocked(id uint32) uint64 {
	st, ok := s.streams[id]
	if !ok {
		return 0
	}
	stream := st.MaxOffset - st.Sent
	conn := s.maxData - s.sentTotal
	if conn < stream {
		return conn
	}
	return stream
}

// Reserve consumes up to n bytes of credit and returns the absolute offset the
// payload must be sent at together with the number of bytes granted.
func (s *Sender) Reserve(id uint32, n uint64) (offset, granted uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[id]
	if !ok {
		return 0, 0
	}
	avail := s.availableLocked(id)
	if avail < n {
		n = avail
	}
	offset = st.Sent
	st.Sent += n
	s.sentTotal += n
	if n > 0 && s.metrics != nil {
		s.metrics.ObserveBlocked(id, false)
	}
	return offset, n
}

// Offset reports S_i, the next offset the stream would send at.
func (s *Sender) Offset(id uint32) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[id]
	if !ok {
		return 0
	}
	return st.Sent
}

// Residual reports U_i = L_i - S_i.
func (s *Sender) Residual(id uint32) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[id]
	if !ok {
		return 0
	}
	return st.Residual()
}

// MarkBlocked reports whether a STREAM_BLOCKED frame should be sent for a
// stream that has data but no credit, and at which limit it is blocked.
func (s *Sender) MarkBlocked(id uint32) (report bool, limit uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.streams[id]
	if !ok {
		return false, 0
	}
	if s.metrics != nil {
		s.metrics.ObserveBlocked(id, true)
	}
	if st.blockedValid && st.blockedAt == st.MaxOffset {
		return false, st.MaxOffset
	}
	st.blockedAt = st.MaxOffset
	st.blockedValid = true
	return true, st.MaxOffset
}

// MarkConnectionBlocked reports whether a CONNECTION_BLOCKED frame is due.
func (s *Sender) MarkConnectionBlocked() (report bool, limit uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.connBlockedValid && s.connBlockedAt == s.maxData {
		return false, s.maxData
	}
	s.connBlockedAt = s.maxData
	s.connBlockedValid = true
	return true, s.maxData
}

// ConnectionAvailable reports the remaining connection credit.
func (s *Sender) ConnectionAvailable() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxData - s.sentTotal
}

// CheckInvariants verifies S_i <= L_i and S_sigma <= L_sigma.
func (s *Sender) CheckInvariants() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, st := range s.streams {
		if st.Sent > st.MaxOffset {
			return &InvariantError{Stream: id, Detail: "S_i > L_i", Got: st.Sent, Limit: st.MaxOffset}
		}
	}
	if s.sentTotal > s.maxData {
		return &InvariantError{Detail: "S_sigma > L_sigma", Got: s.sentTotal, Limit: s.maxData}
	}
	return nil
}

// InvariantError reports a violated flow-control invariant.
type InvariantError struct {
	Stream uint32
	Detail string
	Got    uint64
	Limit  uint64
}

func (e *InvariantError) Error() string {
	return "flow: invariant violated: " + e.Detail
}
