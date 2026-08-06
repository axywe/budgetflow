package tunnel

import "github.com/clawud/budgetflow/internal/protocol"

// writeLoop is the only writer of the underlying connection.
//
// Priority is strict: every queued control frame is written before any
// payload. This is what keeps a window update from being delayed behind the
// data it is supposed to unblock. Payload is then taken from one ready stream
// at a time, at most MaxDataFrame bytes, in round-robin order.
func (c *Conn) writeLoop() {
	defer c.wg.Done()
	for {
		select {
		case <-c.done:
			return
		default:
		}

		if f, ok := c.control.Pop(); ok {
			if err := c.writeFrame(f); err != nil {
				c.fail(err)
				return
			}
			continue
		}

		if src, ok := c.sched.Next(); ok {
			s, _ := src.(*Stream)
			if s == nil {
				continue
			}
			if f := s.nextFrame(c.cfg.MaxDataFrame); f != nil {
				if err := c.writeFrame(f); err != nil {
					c.fail(err)
					return
				}
				if f.Type == protocol.FrameFin {
					c.maybeDestroy(s)
				}
				continue
			}
		}

		// Nothing can be written right now. Every state change that could make
		// a stream ready wakes this loop again.
		select {
		case <-c.done:
			return
		case <-c.wake:
		case <-c.control.Notify():
		}
	}
}

func (c *Conn) writeFrame(f *protocol.Frame) error {
	if err := c.enc.Encode(f); err != nil {
		return err
	}
	if f.Type == protocol.FrameData {
		c.cfg.Counters.TxDataFrames.Add(1)
		c.cfg.Counters.TxDataBytes.Add(uint64(len(f.Payload)))
		return nil
	}
	c.cfg.Counters.TxControlFrames.Add(1)
	c.cfg.Counters.TxControlBytes.Add(uint64(protocol.FrameSize(f)))
	return nil
}
