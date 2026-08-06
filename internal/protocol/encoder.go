package protocol

import (
	"encoding/binary"
	"io"
)

// Encoder serialises frames onto a byte stream.
//
// An Encoder is not safe for concurrent use. The tunnel deliberately owns
// exactly one encoder per connection, driven by a single writer goroutine, so
// that frames are never interleaved on the wire.
type Encoder struct {
	w   io.Writer
	buf []byte
}

// NewEncoder returns an encoder writing to w.
func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{w: w, buf: make([]byte, 0, MaxFrameSize)}
}

// Encode writes one frame. The frame is emitted with a single Write call so
// that a frame is never split across unrelated writes.
func (e *Encoder) Encode(f *Frame) error {
	if err := f.Validate(); err != nil {
		return err
	}

	buf := e.buf[:0]
	buf = append(buf, byte(f.Type), f.Flags)
	buf = binary.BigEndian.AppendUint32(buf, f.StreamID)
	buf = binary.BigEndian.AppendUint32(buf, 0) // length placeholder

	switch f.Type {
	case FrameOpen:
		buf = append(buf, f.Payload...)
	case FrameOpenOK:
	case FrameOpenError:
		buf = binary.BigEndian.AppendUint32(buf, uint32(f.Code))
		buf = append(buf, f.Payload...)
	case FrameData:
		buf = binary.BigEndian.AppendUint64(buf, f.Offset)
		buf = append(buf, f.Payload...)
	case FrameMaxStreamData, FrameMaxData, FrameStreamBlocked, FrameConnectionBlocked:
		buf = binary.BigEndian.AppendUint64(buf, f.Limit)
	case FrameFin, FramePing, FramePong:
		buf = binary.BigEndian.AppendUint64(buf, f.Offset)
	case FrameReset:
		buf = binary.BigEndian.AppendUint32(buf, uint32(f.Code))
		buf = binary.BigEndian.AppendUint64(buf, f.Offset)
	default:
		return ErrUnknownType
	}

	length := len(buf) - HeaderSize
	if length > MaxFrameLength {
		return ErrFrameTooLarge
	}
	binary.BigEndian.PutUint32(buf[6:HeaderSize], uint32(length))
	e.buf = buf

	_, err := e.w.Write(buf)
	return err
}

// FrameSize reports the number of wire bytes a frame occupies. It is used for
// the control-overhead metrics.
func FrameSize(f *Frame) int {
	switch f.Type {
	case FrameOpen:
		return HeaderSize + len(f.Payload)
	case FrameOpenOK:
		return HeaderSize
	case FrameOpenError:
		return HeaderSize + 4 + len(f.Payload)
	case FrameData:
		return HeaderSize + OffsetSize + len(f.Payload)
	case FrameReset:
		return HeaderSize + 12
	default:
		return HeaderSize + 8
	}
}
