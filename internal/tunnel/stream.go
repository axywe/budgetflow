package tunnel

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/clawud/budgetflow/internal/protocol"
)

// Stream errors.
var (
	ErrStreamClosed = errors.New("tunnel: stream closed")
	ErrStreamReset  = errors.New("tunnel: stream reset by peer")
)

// OpenError reports a rejected stream open.
type OpenError struct {
	Code   protocol.ErrorCode
	Reason string
}

func (e *OpenError) Error() string {
	return fmt.Sprintf("tunnel: open rejected: %s: %s", e.Code, e.Reason)
}

type recvChunk struct {
	data []byte
	at   time.Time
}

// Stream is one logical stream of the tunnel. The two directions are
// independently flow controlled: the receive side is governed by the local
// receiver, the send side by the limits the peer announced.
type Stream struct {
	id     uint32
	conn   *Conn
	target string

	// initialLimit is the receive limit announced to the peer when the stream
	// is opened or accepted.
	initialLimit uint64

	recvMu    sync.Mutex
	recvCond  *sync.Cond
	recvQueue []recvChunk
	recvBytes int
	recvFin   bool
	readDone  bool
	recvErr   error

	sendMu     sync.Mutex
	sendCond   *sync.Cond
	sendBuf    []byte
	sendOff    int
	sendMax    int
	sendClosed bool
	finSent    bool
	sendErr    error

	openCh   chan error
	openOnce sync.Once
}

func newStream(c *Conn, id uint32, target string) *Stream {
	s := &Stream{
		id:      id,
		conn:    c,
		target:  target,
		sendMax: c.cfg.SendQueueBytes,
		openCh:  make(chan error, 1),
	}
	s.recvCond = sync.NewCond(&s.recvMu)
	s.sendCond = sync.NewCond(&s.sendMu)
	return s
}

// ID returns the stream identifier.
func (s *Stream) ID() uint32 { return s.id }

// StreamID implements scheduler.Source.
func (s *Stream) StreamID() uint32 { return s.id }

// Target returns the address the stream was opened for.
func (s *Stream) Target() string { return s.target }

// Accept confirms an inbound stream after the outbound connection has been
// established. It is called by the gateway.
func (s *Stream) Accept() error {
	if !s.conn.control.Push(protocol.OpenOK(s.id)) {
		return ErrConnClosed
	}
	s.conn.control.Push(protocol.MaxStreamData(s.id, s.initialLimit))
	s.conn.sched.Add(s)
	s.conn.wakeWriter()
	return nil
}

// Reject refuses an inbound stream and releases its state.
func (s *Stream) Reject(code protocol.ErrorCode, reason string) error {
	s.conn.control.Push(protocol.OpenError(s.id, code, reason))
	s.conn.destroyStream(s.id, ErrStreamClosed)
	return nil
}

// Read implements io.Reader.
//
// Bytes are accounted as released as soon as they leave the receive queue.
// Prefer WriteTo, which accounts for them only after the local socket accepted
// them and therefore matches the memory model of the thesis exactly.
func (s *Stream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	chunk, at, err := s.take(len(p))
	if chunk == nil {
		return 0, err
	}
	n := copy(p, chunk)
	s.conn.onConsumed(s.id, uint64(n), at)
	return n, nil
}

// WriteTo implements io.WriterTo and is the consumption path of the model:
// bytes count as released only after the local socket accepted them, and the
// duration of the write is the local-write-blocked signal.
func (s *Stream) WriteTo(w io.Writer) (int64, error) {
	var total int64
	for {
		chunk, at, err := s.take(0)
		if chunk == nil {
			return total, err
		}
		s.conn.onLocalWrite(s.id, true)
		n, werr := w.Write(chunk)
		s.conn.onLocalWrite(s.id, false)
		if n > 0 {
			s.conn.onConsumed(s.id, uint64(n), at)
			total += int64(n)
		}
		if werr != nil {
			return total, werr
		}
		if n < len(chunk) {
			return total, io.ErrShortWrite
		}
	}
}

// take removes up to max bytes from the front of the receive queue, blocking
// until data, the end of the stream or an error. max <= 0 takes the whole
// front chunk. A nil chunk with a nil error means end of stream.
func (s *Stream) take(max int) ([]byte, time.Time, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	for len(s.recvQueue) == 0 {
		if s.recvErr != nil {
			return nil, time.Time{}, s.recvErr
		}
		if s.recvFin {
			return nil, time.Time{}, io.EOF
		}
		s.recvCond.Wait()
	}
	front := s.recvQueue[0]
	if max <= 0 || max >= len(front.data) {
		s.recvQueue = s.recvQueue[1:]
		s.recvBytes -= len(front.data)
		return front.data, front.at, nil
	}
	out := front.data[:max]
	s.recvQueue[0].data = front.data[max:]
	s.recvBytes -= max
	return out, front.at, nil
}

// enqueue appends authorised payload to the receive queue. The queue needs no
// bound of its own: it can never hold more than the announced receive window.
func (s *Stream) enqueue(data []byte, at time.Time) {
	s.recvMu.Lock()
	s.recvQueue = append(s.recvQueue, recvChunk{data: data, at: at})
	s.recvBytes += len(data)
	s.recvMu.Unlock()
	s.recvCond.Broadcast()
}

// remoteFin marks the end of the receiving direction.
func (s *Stream) remoteFin() {
	s.recvMu.Lock()
	s.recvFin = true
	s.recvMu.Unlock()
	s.recvCond.Broadcast()
}

// resolveOpen delivers the answer to a pending Open.
func (s *Stream) resolveOpen(err error) {
	s.openOnce.Do(func() { s.openCh <- err })
}

// abort fails both directions of the stream.
func (s *Stream) abort(err error) {
	s.recvMu.Lock()
	if s.recvErr == nil {
		s.recvErr = err
	}
	s.recvQueue = nil
	s.recvBytes = 0
	s.recvMu.Unlock()
	s.recvCond.Broadcast()

	s.sendMu.Lock()
	if s.sendErr == nil {
		s.sendErr = err
	}
	s.sendBuf = nil
	s.sendOff = 0
	s.sendMu.Unlock()
	s.sendCond.Broadcast()

	s.resolveOpen(err)
}

// Write implements io.Writer. It blocks while the bounded send queue is full,
// which propagates back pressure to the local application.
func (s *Stream) Write(p []byte) (int, error) {
	written := 0
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	for written < len(p) {
		for s.pendingLocked() >= s.sendMax && s.sendErr == nil && !s.sendClosed {
			s.sendCond.Wait()
		}
		if s.sendErr != nil {
			return written, s.sendErr
		}
		if s.sendClosed {
			return written, ErrStreamClosed
		}
		s.compactLocked()
		space := s.sendMax - s.pendingLocked()
		n := len(p) - written
		if n > space {
			n = space
		}
		s.sendBuf = append(s.sendBuf, p[written:written+n]...)
		written += n
		s.conn.wakeWriter()
	}
	return written, nil
}

// CloseWrite ends the sending direction. The FIN frame is emitted by the
// writer once the send queue has drained, so it can never overtake data.
func (s *Stream) CloseWrite() error {
	s.sendMu.Lock()
	if s.sendClosed {
		s.sendMu.Unlock()
		return nil
	}
	s.sendClosed = true
	s.sendMu.Unlock()
	s.sendCond.Broadcast()
	s.conn.wakeWriter()
	return nil
}

// Close ends the sending direction and releases the stream state. Data still
// queued for the local application is discarded and its budget is released.
func (s *Stream) Close() error {
	_ = s.CloseWrite()
	s.conn.releaseStream(s.id)
	return nil
}

// Reset aborts the stream in both directions.
func (s *Stream) Reset(code protocol.ErrorCode) error {
	s.conn.control.Push(protocol.Reset(s.id, code, s.conn.send.Offset(s.id)))
	s.conn.wakeWriter()
	s.conn.destroyStream(s.id, ErrStreamReset)
	return nil
}

// Ready implements scheduler.Source.
//
// A stream that has data but no credit is by definition flow-control blocked,
// so this is also where the STREAM_BLOCKED signal originates.
func (s *Stream) Ready() bool {
	s.sendMu.Lock()
	pending := s.pendingLocked()
	finDue := s.sendClosed && pending == 0 && !s.finSent
	s.sendMu.Unlock()

	if finDue {
		return true
	}
	if pending == 0 {
		return false
	}
	if s.conn.send.Available(s.id) == 0 {
		s.conn.reportBlocked(s.id)
		return false
	}
	return true
}

// nextFrame produces the next frame of this stream, at most max payload bytes.
func (s *Stream) nextFrame(max int) *protocol.Frame {
	s.sendMu.Lock()
	pending := s.pendingLocked()
	if pending == 0 {
		if s.sendClosed && !s.finSent {
			s.finSent = true
			s.sendMu.Unlock()
			return protocol.Fin(s.id, s.conn.send.Offset(s.id))
		}
		s.sendMu.Unlock()
		return nil
	}
	n := pending
	if n > max {
		n = max
	}
	offset, granted := s.conn.send.Reserve(s.id, uint64(n))
	if granted == 0 {
		s.sendMu.Unlock()
		return nil
	}
	payload := make([]byte, granted)
	copy(payload, s.sendBuf[s.sendOff:s.sendOff+int(granted)])
	s.sendOff += int(granted)
	s.compactLocked()
	s.sendMu.Unlock()
	s.sendCond.Broadcast()
	return protocol.Data(s.id, offset, payload)
}

func (s *Stream) pendingLocked() int { return len(s.sendBuf) - s.sendOff }

func (s *Stream) compactLocked() {
	if s.sendOff == 0 {
		return
	}
	if s.sendOff == len(s.sendBuf) {
		s.sendBuf = s.sendBuf[:0]
		s.sendOff = 0
		return
	}
	if s.sendOff >= len(s.sendBuf)/2 {
		s.sendBuf = append(s.sendBuf[:0], s.sendBuf[s.sendOff:]...)
		s.sendOff = 0
	}
}
