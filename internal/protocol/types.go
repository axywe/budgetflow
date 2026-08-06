// Package protocol implements the binary framing of the multiplexed tunnel.
//
// Frame layout:
//
//	+--------+--------+-----------+----------+
//	| Type   | Flags  | Stream ID | Length   |
//	| 1 byte | 1 byte | 4 bytes   | 4 bytes  |
//	+--------+--------+-----------+----------+
//	| Payload (Length bytes)                 |
//	+----------------------------------------+
//
// All multi-byte fields are big endian. Only DATA frames consume receive
// credit; every other frame type is a control frame and is never delayed by an
// exhausted flow-control window.
package protocol

import (
	"errors"
	"fmt"
)

// FrameType identifies the kind of a tunnel frame.
type FrameType uint8

const (
	// FrameOpen requests a new logical stream for the target address carried
	// in the payload.
	FrameOpen FrameType = 0x01
	// FrameOpenOK reports that the outbound connection was established.
	FrameOpenOK FrameType = 0x02
	// FrameOpenError reports that the outbound connection failed.
	FrameOpenError FrameType = 0x03
	// FrameData carries stream payload at an absolute logical offset.
	FrameData FrameType = 0x04
	// FrameMaxStreamData raises the absolute receive limit of one stream.
	FrameMaxStreamData FrameType = 0x05
	// FrameMaxData raises the absolute receive limit of the whole connection.
	FrameMaxData FrameType = 0x06
	// FrameStreamBlocked reports that a stream has data but no stream credit.
	FrameStreamBlocked FrameType = 0x07
	// FrameConnectionBlocked reports that the connection credit is exhausted.
	FrameConnectionBlocked FrameType = 0x08
	// FrameFin closes one direction of a stream at a final offset.
	FrameFin FrameType = 0x09
	// FrameReset aborts a stream.
	FrameReset FrameType = 0x0A
	// FramePing measures the round-trip time of the control loop.
	FramePing FrameType = 0x0B
	// FramePong answers a ping with the same token.
	FramePong FrameType = 0x0C
)

var frameTypeNames = map[FrameType]string{
	FrameOpen:              "OPEN",
	FrameOpenOK:            "OPEN_OK",
	FrameOpenError:         "OPEN_ERROR",
	FrameData:              "DATA",
	FrameMaxStreamData:     "MAX_STREAM_DATA",
	FrameMaxData:           "MAX_DATA",
	FrameStreamBlocked:     "STREAM_BLOCKED",
	FrameConnectionBlocked: "CONNECTION_BLOCKED",
	FrameFin:               "FIN",
	FrameReset:             "RESET",
	FramePing:              "PING",
	FramePong:              "PONG",
}

func (t FrameType) String() string {
	if name, ok := frameTypeNames[t]; ok {
		return name
	}
	return fmt.Sprintf("UNKNOWN(0x%02x)", uint8(t))
}

// IsControl reports whether frames of this type are exempt from flow control.
func (t FrameType) IsControl() bool { return t != FrameData }

// Valid reports whether the type is defined by this protocol version.
func (t FrameType) Valid() bool {
	_, ok := frameTypeNames[t]
	return ok
}

// Wire size limits. The maximum DATA payload doubles as the scheduler quantum
// Q: it bounds how long a single stream can occupy the shared frame writer.
const (
	// HeaderSize is the fixed size of the frame header in bytes.
	HeaderSize = 10
	// OffsetSize is the size of the absolute offset prefix of a DATA frame.
	OffsetSize = 8
	// MaxDataPayload is the largest application payload of a single DATA frame.
	MaxDataPayload = 16 << 10
	// MaxControlPayload bounds the payload of any control frame.
	MaxControlPayload = 1 << 10
	// MaxFrameLength is the largest legal value of the header Length field.
	MaxFrameLength = OffsetSize + MaxDataPayload
	// MaxFrameSize is the largest legal frame including the header.
	MaxFrameSize = HeaderSize + MaxFrameLength
)

// ErrorCode explains a stream reset or a failed stream open.
type ErrorCode uint32

const (
	ErrorNone             ErrorCode = 0
	ErrorInternal         ErrorCode = 1
	ErrorConnectFailed    ErrorCode = 2
	ErrorFlowControl      ErrorCode = 3
	ErrorProtocol         ErrorCode = 4
	ErrorStreamClosed     ErrorCode = 5
	ErrorConnectionClosed ErrorCode = 6
	ErrorRefused          ErrorCode = 7
)

var errorCodeNames = map[ErrorCode]string{
	ErrorNone:             "NONE",
	ErrorInternal:         "INTERNAL_ERROR",
	ErrorConnectFailed:    "CONNECT_FAILED",
	ErrorFlowControl:      "FLOW_CONTROL_ERROR",
	ErrorProtocol:         "PROTOCOL_ERROR",
	ErrorStreamClosed:     "STREAM_CLOSED",
	ErrorConnectionClosed: "CONNECTION_CLOSED",
	ErrorRefused:          "REFUSED",
}

func (c ErrorCode) String() string {
	if name, ok := errorCodeNames[c]; ok {
		return name
	}
	return fmt.Sprintf("ERROR(%d)", uint32(c))
}

// Framing errors. They are always fatal for the tunnel connection: a peer that
// violates the framing rules cannot be trusted to keep the byte stream in sync.
var (
	ErrUnknownType     = errors.New("protocol: unknown frame type")
	ErrFrameTooLarge   = errors.New("protocol: frame length exceeds maximum")
	ErrMalformedFrame  = errors.New("protocol: malformed frame")
	ErrPayloadTooLarge = errors.New("protocol: payload exceeds type limit")
	ErrStreamIDInvalid = errors.New("protocol: invalid stream id for frame type")
)
