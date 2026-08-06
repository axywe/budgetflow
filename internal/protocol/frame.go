package protocol

import "fmt"

// Frame is the decoded form of a tunnel frame. Only the fields defined for the
// frame type are meaningful; Validate enforces that.
type Frame struct {
	Type     FrameType
	Flags    uint8
	StreamID uint32

	// Offset is the absolute logical offset of a DATA frame, the final offset
	// of a FIN or RESET frame, or the token of a PING or PONG frame.
	Offset uint64

	// Limit is the absolute byte limit announced by MAX_STREAM_DATA and
	// MAX_DATA, or the limit a blocked sender ran into.
	Limit uint64

	// Code explains an OPEN_ERROR or RESET.
	Code ErrorCode

	// Payload holds DATA bytes, the target address of an OPEN frame or the
	// human readable reason of an OPEN_ERROR frame.
	Payload []byte
}

func (f *Frame) String() string {
	switch f.Type {
	case FrameData:
		return fmt.Sprintf("DATA(stream=%d, offset=%d, len=%d)", f.StreamID, f.Offset, len(f.Payload))
	case FrameMaxStreamData, FrameStreamBlocked:
		return fmt.Sprintf("%s(stream=%d, limit=%d)", f.Type, f.StreamID, f.Limit)
	case FrameMaxData, FrameConnectionBlocked:
		return fmt.Sprintf("%s(limit=%d)", f.Type, f.Limit)
	case FrameOpen:
		return fmt.Sprintf("OPEN(stream=%d, target=%q)", f.StreamID, string(f.Payload))
	case FrameOpenError, FrameReset:
		return fmt.Sprintf("%s(stream=%d, code=%s)", f.Type, f.StreamID, f.Code)
	default:
		return fmt.Sprintf("%s(stream=%d)", f.Type, f.StreamID)
	}
}

// Validate checks the invariants that the framing layer guarantees to the rest
// of the tunnel: known type, bounded payload and a stream id that matches the
// scope of the frame.
func (f *Frame) Validate() error {
	if !f.Type.Valid() {
		return ErrUnknownType
	}
	switch f.Type {
	case FrameData:
		if len(f.Payload) > MaxDataPayload {
			return ErrPayloadTooLarge
		}
	case FrameOpen, FrameOpenError:
		if len(f.Payload) > MaxControlPayload {
			return ErrPayloadTooLarge
		}
	default:
		if len(f.Payload) != 0 {
			return ErrMalformedFrame
		}
	}
	switch f.Type {
	case FrameMaxData, FrameConnectionBlocked, FramePing, FramePong:
		if f.StreamID != 0 {
			return ErrStreamIDInvalid
		}
	default:
		if f.StreamID == 0 {
			return ErrStreamIDInvalid
		}
	}
	return nil
}

// Open builds a stream open request for the given target address.
func Open(streamID uint32, target string) *Frame {
	return &Frame{Type: FrameOpen, StreamID: streamID, Payload: []byte(target)}
}

// OpenOK confirms that the outbound connection of a stream is established.
func OpenOK(streamID uint32) *Frame {
	return &Frame{Type: FrameOpenOK, StreamID: streamID}
}

// OpenError rejects a stream open request.
func OpenError(streamID uint32, code ErrorCode, reason string) *Frame {
	if len(reason) > MaxControlPayload {
		reason = reason[:MaxControlPayload]
	}
	return &Frame{Type: FrameOpenError, StreamID: streamID, Code: code, Payload: []byte(reason)}
}

// Data builds a DATA frame. The payload is not copied.
func Data(streamID uint32, offset uint64, payload []byte) *Frame {
	return &Frame{Type: FrameData, StreamID: streamID, Offset: offset, Payload: payload}
}

// MaxStreamData announces a new absolute receive limit for one stream.
func MaxStreamData(streamID uint32, limit uint64) *Frame {
	return &Frame{Type: FrameMaxStreamData, StreamID: streamID, Limit: limit}
}

// MaxData announces a new absolute receive limit for the whole connection.
func MaxData(limit uint64) *Frame {
	return &Frame{Type: FrameMaxData, Limit: limit}
}

// StreamBlocked reports that a stream has data to send but no stream credit.
func StreamBlocked(streamID uint32, limit uint64) *Frame {
	return &Frame{Type: FrameStreamBlocked, StreamID: streamID, Limit: limit}
}

// ConnectionBlocked reports that the connection credit is exhausted.
func ConnectionBlocked(limit uint64) *Frame {
	return &Frame{Type: FrameConnectionBlocked, Limit: limit}
}

// Fin closes the sending direction of a stream at its final offset.
func Fin(streamID uint32, finalOffset uint64) *Frame {
	return &Frame{Type: FrameFin, StreamID: streamID, Offset: finalOffset}
}

// Reset aborts a stream.
func Reset(streamID uint32, code ErrorCode, finalOffset uint64) *Frame {
	return &Frame{Type: FrameReset, StreamID: streamID, Code: code, Offset: finalOffset}
}

// Ping carries an opaque token echoed by the peer.
func Ping(token uint64) *Frame {
	return &Frame{Type: FramePing, Offset: token}
}

// Pong echoes a ping token.
func Pong(token uint64) *Frame {
	return &Frame{Type: FramePong, Offset: token}
}
