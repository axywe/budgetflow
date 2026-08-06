// Package scheduler contains the frame writer scheduling of the tunnel.
//
// The scheduler is deliberately fixed for every flow-control policy: a single
// round-robin over the streams with a constant maximum DATA frame size, and
// absolute priority for control frames. Keeping it constant is what makes the
// measured differences attributable to the flow-control policy rather than to
// the transmission order.
package scheduler

import (
	"sync"

	"github.com/clawud/budgetflow/internal/protocol"
)

// ControlQueue holds the control frames waiting for the writer.
//
// Control frames never consume flow-control credit and are always written
// before payload, which is what prevents the deadlock where a window update is
// stuck behind the very data it would unblock.
//
// Because limits are absolute, a queued MAX_STREAM_DATA, MAX_DATA or BLOCKED
// frame for the same scope can be coalesced into the newest value instead of
// being queued twice.
type ControlQueue struct {
	mu       sync.Mutex
	items    []*protocol.Frame
	max      int
	closed   bool
	notify   chan struct{}
	dropped  uint64
	coalesce map[coalesceKey]int
}

type coalesceKey struct {
	typ      protocol.FrameType
	streamID uint32
}

// NewControlQueue returns a queue holding at most max frames.
func NewControlQueue(max int) *ControlQueue {
	if max <= 0 {
		max = 1024
	}
	return &ControlQueue{
		max:      max,
		notify:   make(chan struct{}, 1),
		coalesce: make(map[coalesceKey]int),
	}
}

// Notify returns a channel that receives a token whenever a frame is queued.
func (q *ControlQueue) Notify() <-chan struct{} { return q.notify }

// Push enqueues a control frame. It reports false if the queue is closed or
// full.
func (q *ControlQueue) Push(f *protocol.Frame) bool {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return false
	}
	key, canCoalesce := coalescible(f)
	if canCoalesce {
		if idx, exists := q.coalesce[key]; exists {
			if f.Limit > q.items[idx].Limit {
				q.items[idx] = f
			}
			q.mu.Unlock()
			q.wake()
			return true
		}
	}
	if len(q.items) >= q.max {
		q.dropped++
		q.mu.Unlock()
		return false
	}
	if canCoalesce {
		q.coalesce[key] = len(q.items)
	}
	q.items = append(q.items, f)
	q.mu.Unlock()
	q.wake()
	return true
}

// Pop removes the oldest control frame.
func (q *ControlQueue) Pop() (*protocol.Frame, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return nil, false
	}
	f := q.items[0]
	q.items = q.items[1:]
	if key, ok := coalescible(f); ok {
		delete(q.coalesce, key)
	}
	for key, idx := range q.coalesce {
		q.coalesce[key] = idx - 1
	}
	return f, true
}

// Len reports the number of queued control frames.
func (q *ControlQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// Dropped reports how many frames were refused because the queue was full.
func (q *ControlQueue) Dropped() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}

// Close refuses further frames.
func (q *ControlQueue) Close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.wake()
}

func (q *ControlQueue) wake() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func coalescible(f *protocol.Frame) (coalesceKey, bool) {
	switch f.Type {
	case protocol.FrameMaxStreamData, protocol.FrameMaxData,
		protocol.FrameStreamBlocked, protocol.FrameConnectionBlocked:
		return coalesceKey{typ: f.Type, streamID: f.StreamID}, true
	default:
		return coalesceKey{}, false
	}
}
