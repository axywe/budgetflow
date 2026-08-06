package tunnel

import "sync"

// streamTable maps stream identifiers to live streams.
type streamTable struct {
	mu      sync.Mutex
	streams map[uint32]*Stream
	closed  bool
}

func newStreamTable() *streamTable {
	return &streamTable{streams: make(map[uint32]*Stream)}
}

// add registers a stream and reports false if the id is taken or the table is
// closed.
func (t *streamTable) add(s *Stream) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	if _, ok := t.streams[s.id]; ok {
		return false
	}
	t.streams[s.id] = s
	return true
}

func (t *streamTable) get(id uint32) *Stream {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.streams[id]
}

func (t *streamTable) remove(id uint32) *Stream {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.streams[id]
	delete(t.streams, id)
	return s
}

// closeAll marks the table closed and returns every remaining stream so the
// caller can fail them.
func (t *streamTable) closeAll() []*Stream {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	out := make([]*Stream, 0, len(t.streams))
	for id, s := range t.streams {
		out = append(out, s)
		delete(t.streams, id)
	}
	return out
}
