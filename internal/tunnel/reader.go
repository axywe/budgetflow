package tunnel

import (
	"errors"
	"fmt"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/protocol"
	"github.com/clawud/budgetflow/internal/telemetry"
)

// readLoop is the only reader of the underlying connection. It never blocks on
// a local socket: payload is handed to the per stream queue, which is bounded
// by the announced receive window, so one slow local receiver can never stop
// the whole tunnel from being read.
func (c *Conn) readLoop() {
	defer c.wg.Done()
	for {
		f, err := c.dec.Decode()
		if err != nil {
			c.fail(err)
			return
		}
		if err := c.handleFrame(f); err != nil {
			c.cfg.Events.Record(telemetry.Event{
				Event:    telemetry.EventFlowControlViolation,
				StreamID: f.StreamID,
				Error:    err.Error(),
			})
			c.fail(err)
			return
		}
	}
}

func (c *Conn) handleFrame(f *protocol.Frame) error {
	if f.Type == protocol.FrameData {
		c.cfg.Counters.RxDataFrames.Add(1)
		c.cfg.Counters.RxDataBytes.Add(uint64(len(f.Payload)))
	} else {
		c.cfg.Counters.RxControlFrames.Add(1)
		c.cfg.Counters.RxControlBytes.Add(uint64(protocol.FrameSize(f)))
	}

	switch f.Type {
	case protocol.FrameOpen:
		return c.handleOpen(f)
	case protocol.FrameOpenOK:
		return c.handleOpenOK(f)
	case protocol.FrameOpenError:
		return c.handleOpenError(f)
	case protocol.FrameData:
		return c.handleData(f)
	case protocol.FrameMaxStreamData:
		if c.send.SetStreamLimit(f.StreamID, f.Limit) {
			c.wakeWriter()
		}
		return nil
	case protocol.FrameMaxData:
		if c.send.SetMaxData(f.Limit) {
			c.wakeWriter()
		}
		return nil
	case protocol.FrameStreamBlocked:
		c.pushGrants(c.recv.OnPeerBlocked(f.StreamID, f.Limit))
		return nil
	case protocol.FrameConnectionBlocked:
		c.pushGrants(c.recv.OnConnectionBlocked(f.Limit))
		return nil
	case protocol.FrameFin:
		return c.handleFin(f)
	case protocol.FrameReset:
		c.destroyStream(f.StreamID, &OpenError{Code: f.Code, Reason: "reset by peer"})
		return nil
	case protocol.FramePing:
		c.control.Push(protocol.Pong(f.Offset))
		c.wakeWriter()
		return nil
	case protocol.FramePong:
		c.rtt.onPong(f.Offset)
		return nil
	default:
		return fmt.Errorf("%w: unexpected frame %s", ErrProtocol, f.Type)
	}
}

func (c *Conn) handleOpen(f *protocol.Frame) error {
	if c.cfg.Role != RoleServer {
		return fmt.Errorf("%w: OPEN received by the agent", ErrProtocol)
	}
	s, err := c.registerStream(f.StreamID, string(f.Payload))
	if err != nil {
		return err
	}
	select {
	case c.accept <- s:
		return nil
	default:
		// The gateway cannot keep up with new streams; refuse rather than
		// grow an unbounded queue.
		return s.Reject(protocol.ErrorRefused, "accept backlog full")
	}
}

func (c *Conn) handleOpenOK(f *protocol.Frame) error {
	s := c.table.get(f.StreamID)
	if s == nil {
		return nil
	}
	s.resolveOpen(nil)
	return nil
}

func (c *Conn) handleOpenError(f *protocol.Frame) error {
	s := c.table.get(f.StreamID)
	if s == nil {
		return nil
	}
	s.resolveOpen(&OpenError{Code: f.Code, Reason: string(f.Payload)})
	return nil
}

func (c *Conn) handleData(f *protocol.Frame) error {
	n := uint64(len(f.Payload))
	s := c.table.get(f.StreamID)
	if s == nil {
		// The stream was released locally while this frame was in flight. The
		// bytes are dropped, but the connection budget they occupy has to be
		// returned or the peer would lose credit permanently.
		c.pushGrants(c.recv.DiscardData(n))
		return nil
	}
	if err := c.recv.OnData(f.StreamID, f.Offset, n); err != nil {
		if errors.Is(err, flow.ErrUnknownID) {
			c.pushGrants(c.recv.DiscardData(n))
			return nil
		}
		return err
	}
	if n > 0 {
		s.enqueue(f.Payload, c.cfg.Clock.Now())
	}
	return nil
}

func (c *Conn) handleFin(f *protocol.Frame) error {
	s := c.table.get(f.StreamID)
	if s == nil {
		return nil
	}
	s.remoteFin()
	c.maybeDestroy(s)
	return nil
}
