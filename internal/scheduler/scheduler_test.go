package scheduler

import (
	"testing"

	"github.com/clawud/budgetflow/internal/protocol"
)

type fakeSource struct {
	id    uint32
	ready bool
}

func (f *fakeSource) StreamID() uint32 { return f.id }
func (f *fakeSource) Ready() bool      { return f.ready }

func TestRoundRobinRotatesOverReadyStreams(t *testing.T) {
	r := NewRoundRobin()
	a := &fakeSource{id: 1, ready: true}
	b := &fakeSource{id: 3, ready: false}
	c := &fakeSource{id: 5, ready: true}
	r.Add(a)
	r.Add(b)
	r.Add(c)
	r.Add(a) // duplicate registration must be ignored

	if r.Len() != 3 {
		t.Fatalf("registered %d sources, want 3", r.Len())
	}

	want := []uint32{1, 5, 1, 5}
	for i, expected := range want {
		got, ok := r.Next()
		if !ok {
			t.Fatalf("step %d: no ready stream", i)
		}
		if got.StreamID() != expected {
			t.Fatalf("step %d: stream %d, want %d", i, got.StreamID(), expected)
		}
	}

	a.ready = false
	c.ready = false
	if _, ok := r.Next(); ok {
		t.Fatal("expected no ready stream")
	}
}

func TestControlQueueCoalescesAbsoluteLimits(t *testing.T) {
	q := NewControlQueue(8)
	q.Push(protocol.MaxStreamData(1, 100))
	q.Push(protocol.MaxStreamData(1, 300))
	q.Push(protocol.MaxStreamData(1, 200))

	if q.Len() != 1 {
		t.Fatalf("queued %d frames, want 1 coalesced frame", q.Len())
	}
	f, ok := q.Pop()
	if !ok || f.Limit != 300 {
		t.Fatalf("popped %v, want the highest announced limit", f)
	}

	// After the frame left the queue a new update is queued again.
	q.Push(protocol.MaxStreamData(1, 400))
	if q.Len() != 1 {
		t.Fatalf("queued %d frames after the pop, want 1", q.Len())
	}
}

func TestControlQueueKeepsOrderOfDistinctFrames(t *testing.T) {
	q := NewControlQueue(8)
	q.Push(protocol.Open(1, "target:80"))
	q.Push(protocol.MaxStreamData(1, 100))
	q.Push(protocol.Fin(1, 10))

	for _, want := range []protocol.FrameType{protocol.FrameOpen, protocol.FrameMaxStreamData, protocol.FrameFin} {
		f, ok := q.Pop()
		if !ok || f.Type != want {
			t.Fatalf("popped %v, want %s", f, want)
		}
	}
}
