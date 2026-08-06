package protocol

import (
	"bufio"
	"encoding/binary"
	"io"
)

// Decoder parses frames from a byte stream.
//
// The decoder refuses any frame whose declared length exceeds the protocol
// maximum before allocating memory for it, so a hostile or broken peer cannot
// force an unbounded allocation.
type Decoder struct {
	r   *bufio.Reader
	hdr [HeaderSize]byte
}

// NewDecoder returns a decoder reading from r.
func NewDecoder(r io.Reader) *Decoder {
	return &Decoder{r: bufio.NewReaderSize(r, 64<<10)}
}

// Decode reads the next frame. The returned frame owns its payload.
func (d *Decoder) Decode() (*Frame, error) {
	if _, err := io.ReadFull(d.r, d.hdr[:]); err != nil {
		return nil, err
	}

	f := &Frame{
		Type:     FrameType(d.hdr[0]),
		Flags:    d.hdr[1],
		StreamID: binary.BigEndian.Uint32(d.hdr[2:6]),
	}
	length := binary.BigEndian.Uint32(d.hdr[6:HeaderSize])
	if length > MaxFrameLength {
		return nil, ErrFrameTooLarge
	}
	if !f.Type.Valid() {
		return nil, ErrUnknownType
	}

	body := make([]byte, length)
	if _, err := io.ReadFull(d.r, body); err != nil {
		return nil, err
	}

	switch f.Type {
	case FrameOpen:
		if len(body) > MaxControlPayload {
			return nil, ErrPayloadTooLarge
		}
		f.Payload = body
	case FrameOpenOK:
		if len(body) != 0 {
			return nil, ErrMalformedFrame
		}
	case FrameOpenError:
		if len(body) < 4 || len(body) > 4+MaxControlPayload {
			return nil, ErrMalformedFrame
		}
		f.Code = ErrorCode(binary.BigEndian.Uint32(body[:4]))
		f.Payload = body[4:]
	case FrameData:
		if len(body) < OffsetSize {
			return nil, ErrMalformedFrame
		}
		f.Offset = binary.BigEndian.Uint64(body[:OffsetSize])
		f.Payload = body[OffsetSize:]
	case FrameMaxStreamData, FrameMaxData, FrameStreamBlocked, FrameConnectionBlocked:
		if len(body) != 8 {
			return nil, ErrMalformedFrame
		}
		f.Limit = binary.BigEndian.Uint64(body)
	case FrameFin, FramePing, FramePong:
		if len(body) != 8 {
			return nil, ErrMalformedFrame
		}
		f.Offset = binary.BigEndian.Uint64(body)
	case FrameReset:
		if len(body) != 12 {
			return nil, ErrMalformedFrame
		}
		f.Code = ErrorCode(binary.BigEndian.Uint32(body[:4]))
		f.Offset = binary.BigEndian.Uint64(body[4:])
	default:
		return nil, ErrUnknownType
	}

	if err := f.Validate(); err != nil {
		return nil, err
	}
	return f, nil
}
