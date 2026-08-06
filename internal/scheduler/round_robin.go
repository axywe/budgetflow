package scheduler

import "sync"

// Source is a stream that can contribute payload to the writer.
type Source interface {
	// StreamID identifies the logical stream.
	StreamID() uint32
	// Ready reports whether the stream has something to send that flow
	// control currently permits.
	Ready() bool
}

// RoundRobin visits ready streams in a fixed rotation. Combined with the
// constant maximum DATA frame size Q it bounds how long one stream can occupy
// the shared frame writer.
type RoundRobin struct {
	mu     sync.Mutex
	order  []Source
	cursor int
}

// NewRoundRobin returns an empty scheduler.
func NewRoundRobin() *RoundRobin { return &RoundRobin{} }

// Add registers a stream. Registering an existing id is a no-op.
func (r *RoundRobin) Add(s Source) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, existing := range r.order {
		if existing.StreamID() == s.StreamID() {
			return
		}
	}
	r.order = append(r.order, s)
}

// Remove deregisters a stream.
func (r *RoundRobin) Remove(id uint32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, s := range r.order {
		if s.StreamID() != id {
			continue
		}
		r.order = append(r.order[:i], r.order[i+1:]...)
		if r.cursor > i {
			r.cursor--
		}
		if len(r.order) == 0 {
			r.cursor = 0
		} else if r.cursor >= len(r.order) {
			r.cursor = 0
		}
		return
	}
}

// Next returns the next ready stream and advances the rotation past it. It
// reports false when no registered stream can send.
func (r *RoundRobin) Next() (Source, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := len(r.order)
	if n == 0 {
		return nil, false
	}
	for i := 0; i < n; i++ {
		idx := (r.cursor + i) % n
		s := r.order[idx]
		if !s.Ready() {
			continue
		}
		r.cursor = (idx + 1) % n
		return s, true
	}
	return nil, false
}

// Len reports the number of registered streams.
func (r *RoundRobin) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.order)
}
