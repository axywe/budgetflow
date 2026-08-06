package scheduler

import (
	"sync"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/protocol"
)

func TestControlQueueRefusesFramesWhenFull(t *testing.T) {
	q := NewControlQueue(2)
	if !q.Push(protocol.Ping(1)) || !q.Push(protocol.Ping(2)) {
		t.Fatal("the first two frames must be accepted")
	}
	if q.Push(protocol.Ping(3)) {
		t.Fatal("a full queue must refuse further frames")
	}
	if got := q.Dropped(); got != 1 {
		t.Fatalf("dropped = %d, want 1", got)
	}
	if got := q.Len(); got != 2 {
		t.Fatalf("length = %d, want 2", got)
	}
}

func TestControlQueueCoalescingSurvivesAFullQueue(t *testing.T) {
	q := NewControlQueue(1)
	if !q.Push(protocol.MaxStreamData(1, 100)) {
		t.Fatal("the first frame must be accepted")
	}
	// A second scope does not fit, but it must not corrupt the coalescing
	// index of the frame that is already queued.
	if q.Push(protocol.MaxStreamData(3, 100)) {
		t.Fatal("a full queue must refuse a new scope")
	}
	if !q.Push(protocol.MaxStreamData(1, 500)) {
		t.Fatal("an update for a queued scope must coalesce even when full")
	}
	f, ok := q.Pop()
	if !ok || f.StreamID != 1 || f.Limit != 500 {
		t.Fatalf("popped %v, want the coalesced update of stream 1", f)
	}
	if _, ok := q.Pop(); ok {
		t.Fatal("the queue must be empty")
	}
}

func TestControlQueueKeepsTheHighestLimit(t *testing.T) {
	q := NewControlQueue(8)
	q.Push(protocol.MaxData(500))
	q.Push(protocol.MaxData(100))
	f, _ := q.Pop()
	if f.Limit != 500 {
		t.Fatalf("limit = %d, want the highest announced limit 500", f.Limit)
	}
}

func TestControlQueueCoalescesPerScope(t *testing.T) {
	q := NewControlQueue(8)
	q.Push(protocol.MaxStreamData(1, 10))
	q.Push(protocol.MaxStreamData(3, 10))
	q.Push(protocol.MaxData(10))
	q.Push(protocol.StreamBlocked(1, 10))
	q.Push(protocol.ConnectionBlocked(10))
	if got := q.Len(); got != 5 {
		t.Fatalf("length = %d, want 5 distinct scopes", got)
	}
	q.Push(protocol.MaxStreamData(1, 20))
	if got := q.Len(); got != 5 {
		t.Fatalf("length = %d after a repeated scope, want 5", got)
	}
}

func TestControlQueueNotifiesAndCloses(t *testing.T) {
	q := NewControlQueue(4)
	select {
	case <-q.Notify():
		t.Fatal("an empty queue must not signal")
	default:
	}

	q.Push(protocol.Ping(1))
	select {
	case <-q.Notify():
	case <-time.After(time.Second):
		t.Fatal("Push did not signal the writer")
	}

	q.Close()
	if q.Push(protocol.Ping(2)) {
		t.Fatal("a closed queue must refuse frames")
	}
	select {
	case <-q.Notify():
	case <-time.After(time.Second):
		t.Fatal("Close did not wake the writer")
	}
}

func TestControlQueueIsSafeForConcurrentUse(t *testing.T) {
	q := NewControlQueue(4096)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id uint32) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				q.Push(protocol.MaxStreamData(id, uint64(i)))
				q.Push(protocol.Ping(uint64(i)))
			}
		}(uint32(w + 1))
	}
	drained := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, ok := q.Pop(); ok {
				drained++
				continue
			}
			select {
			case <-q.Notify():
			case <-time.After(50 * time.Millisecond):
				return
			}
		}
	}()
	wg.Wait()
	<-done
	if drained == 0 {
		t.Fatal("nothing was drained")
	}
	if got := q.Dropped(); got != 0 {
		t.Fatalf("dropped %d frames unexpectedly", got)
	}
}

func TestRoundRobinRemoveKeepsTheRotationStable(t *testing.T) {
	r := NewRoundRobin()
	a := &fakeSource{id: 1, ready: true}
	b := &fakeSource{id: 3, ready: true}
	c := &fakeSource{id: 5, ready: true}
	r.Add(a)
	r.Add(b)
	r.Add(c)

	first, _ := r.Next()
	if first.StreamID() != 1 {
		t.Fatalf("first = %d, want 1", first.StreamID())
	}
	r.Remove(1)
	if r.Len() != 2 {
		t.Fatalf("length = %d, want 2", r.Len())
	}
	seen := map[uint32]int{}
	for i := 0; i < 4; i++ {
		s, ok := r.Next()
		if !ok {
			t.Fatal("expected a ready stream")
		}
		seen[s.StreamID()]++
	}
	if seen[3] != 2 || seen[5] != 2 {
		t.Fatalf("rotation after removal: %v", seen)
	}

	r.Remove(999) // removing an unknown stream is a no-op
	r.Remove(3)
	r.Remove(5)
	if _, ok := r.Next(); ok {
		t.Fatal("an empty scheduler must not return a source")
	}
	if r.Len() != 0 {
		t.Fatalf("length = %d, want 0", r.Len())
	}
}

func TestRoundRobinResetsTheCursorWhenTheLastStreamGoes(t *testing.T) {
	r := NewRoundRobin()
	for _, id := range []uint32{1, 3, 5} {
		r.Add(&fakeSource{id: id, ready: true})
	}
	// Two rounds leave the cursor on the last entry.
	r.Next()
	r.Next()
	r.Remove(5)

	s, ok := r.Next()
	if !ok || s.StreamID() != 1 {
		t.Fatalf("next after removing the cursor entry = %v, want stream 1", s)
	}
}

func TestRoundRobinSkipsStreamsWithoutCredit(t *testing.T) {
	r := NewRoundRobin()
	blocked := &fakeSource{id: 1, ready: false}
	ready := &fakeSource{id: 3, ready: true}
	r.Add(blocked)
	r.Add(ready)

	for i := 0; i < 5; i++ {
		s, ok := r.Next()
		if !ok || s.StreamID() != 3 {
			t.Fatalf("step %d: got %v, want stream 3", i, ok)
		}
	}
	blocked.ready = true
	counts := map[uint32]int{}
	for i := 0; i < 4; i++ {
		s, _ := r.Next()
		counts[s.StreamID()]++
	}
	if counts[1] != 2 || counts[3] != 2 {
		t.Fatalf("rotation once unblocked: %v", counts)
	}
}
