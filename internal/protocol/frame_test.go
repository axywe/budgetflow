package protocol

import (
	"bytes"
	"encoding/binary"
	"io"
	"strings"
	"testing"
)

func TestFrameSizeMatchesEncodedLength(t *testing.T) {
	frames := []*Frame{
		Open(1, "host.internal:22"),
		OpenOK(1),
		OpenError(1, ErrorConnectFailed, "refused"),
		Data(1, 7, bytes.Repeat([]byte{1}, 1234)),
		MaxStreamData(1, 99),
		MaxData(99),
		StreamBlocked(1, 99),
		ConnectionBlocked(99),
		Fin(1, 99),
		Reset(1, ErrorInternal, 99),
		Ping(99),
		Pong(99),
	}
	for _, f := range frames {
		var buf bytes.Buffer
		if err := NewEncoder(&buf).Encode(f); err != nil {
			t.Fatalf("encode %s: %v", f.Type, err)
		}
		if got, want := FrameSize(f), buf.Len(); got != want {
			t.Errorf("%s: FrameSize = %d, encoded %d bytes", f.Type, got, want)
		}
	}
}

func TestEncoderReusesItsBufferAcrossFrames(t *testing.T) {
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	large := Data(1, 0, bytes.Repeat([]byte{0xEE}, MaxDataPayload))
	small := MaxStreamData(1, 42)

	for i := 0; i < 4; i++ {
		if err := enc.Encode(large); err != nil {
			t.Fatalf("encode large: %v", err)
		}
		if err := enc.Encode(small); err != nil {
			t.Fatalf("encode small: %v", err)
		}
	}

	dec := NewDecoder(&buf)
	for i := 0; i < 4; i++ {
		got, err := dec.Decode()
		if err != nil || len(got.Payload) != MaxDataPayload {
			t.Fatalf("round %d: large frame decoded as %v (%d bytes, err %v)",
				i, got.Type, len(got.Payload), err)
		}
		got, err = dec.Decode()
		if err != nil || got.Limit != 42 {
			t.Fatalf("round %d: small frame decoded as %v (limit %d, err %v)",
				i, got.Type, got.Limit, err)
		}
	}
}

func TestValidateRejectsMalformedFrames(t *testing.T) {
	cases := []struct {
		name  string
		frame *Frame
		want  error
	}{
		{"unknown type", &Frame{Type: 0x7F, StreamID: 1}, ErrUnknownType},
		{"oversized data", &Frame{Type: FrameData, StreamID: 1,
			Payload: make([]byte, MaxDataPayload+1)}, ErrPayloadTooLarge},
		{"oversized open", &Frame{Type: FrameOpen, StreamID: 1,
			Payload: make([]byte, MaxControlPayload+1)}, ErrPayloadTooLarge},
		{"payload on limit frame", &Frame{Type: FrameMaxStreamData, StreamID: 1,
			Payload: []byte{1}}, ErrMalformedFrame},
		{"stream frame without id", &Frame{Type: FrameData, StreamID: 0}, ErrStreamIDInvalid},
		{"fin without id", &Frame{Type: FrameFin, StreamID: 0}, ErrStreamIDInvalid},
		{"connection frame with id", &Frame{Type: FrameMaxData, StreamID: 1}, ErrStreamIDInvalid},
		{"ping with id", &Frame{Type: FramePing, StreamID: 3}, ErrStreamIDInvalid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.frame.Validate(); err != tc.want {
				t.Fatalf("Validate = %v, want %v", err, tc.want)
			}
			if err := NewEncoder(io.Discard).Encode(tc.frame); err != tc.want {
				t.Fatalf("Encode = %v, want %v", err, tc.want)
			}
		})
	}
}

// header builds a raw frame header with an explicit body.
func header(typ FrameType, streamID uint32, body []byte) []byte {
	out := []byte{byte(typ), 0}
	out = binary.BigEndian.AppendUint32(out, streamID)
	out = binary.BigEndian.AppendUint32(out, uint32(len(body)))
	return append(out, body...)
}

func TestDecodeRejectsMalformedBodies(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
		want error
	}{
		{"data without offset", header(FrameData, 1, []byte{1, 2, 3}), ErrMalformedFrame},
		{"open_ok with payload", header(FrameOpenOK, 1, []byte{1}), ErrMalformedFrame},
		{"open_error without code", header(FrameOpenError, 1, []byte{1, 2}), ErrMalformedFrame},
		{"max_stream_data short", header(FrameMaxStreamData, 1, []byte{1, 2, 3}), ErrMalformedFrame},
		{"fin short", header(FrameFin, 1, []byte{1}), ErrMalformedFrame},
		{"reset short", header(FrameReset, 1, make([]byte, 11)), ErrMalformedFrame},
		{"ping short", header(FramePing, 0, []byte{1}), ErrMalformedFrame},
		{"data without stream id", header(FrameData, 0, make([]byte, 8)), ErrStreamIDInvalid},
		{"max_data with stream id", header(FrameMaxData, 3, make([]byte, 8)), ErrStreamIDInvalid},
		{"open too large", header(FrameOpen, 1, make([]byte, MaxControlPayload+1)), ErrPayloadTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewDecoder(bytes.NewReader(tc.raw)).Decode(); err != tc.want {
				t.Fatalf("Decode = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestDecodeRejectsTruncatedInput(t *testing.T) {
	full := header(FrameData, 1, append(make([]byte, OffsetSize), 1, 2, 3, 4))

	if _, err := NewDecoder(bytes.NewReader(nil)).Decode(); err != io.EOF {
		t.Fatalf("empty input: err = %v, want %v", err, io.EOF)
	}
	for _, n := range []int{1, HeaderSize - 1, HeaderSize + 1, len(full) - 1} {
		_, err := NewDecoder(bytes.NewReader(full[:n])).Decode()
		if err != io.ErrUnexpectedEOF {
			t.Fatalf("truncation at %d bytes: err = %v, want %v", n, err, io.ErrUnexpectedEOF)
		}
	}
}

func TestOpenErrorTruncatesAnOversizedReason(t *testing.T) {
	f := OpenError(1, ErrorInternal, strings.Repeat("x", MaxControlPayload*2))
	if len(f.Payload) != MaxControlPayload {
		t.Fatalf("reason kept %d bytes, want %d", len(f.Payload), MaxControlPayload)
	}
	if err := NewEncoder(io.Discard).Encode(f); err != nil {
		t.Fatalf("encode: %v", err)
	}
}

func TestZeroLengthDataFrameRoundTrips(t *testing.T) {
	var buf bytes.Buffer
	if err := NewEncoder(&buf).Encode(Data(9, 4096, nil)); err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := NewDecoder(&buf).Decode()
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.StreamID != 9 || got.Offset != 4096 || len(got.Payload) != 0 {
		t.Fatalf("decoded %#v", got)
	}
}

func TestStringsCoverKnownAndUnknownValues(t *testing.T) {
	if got := FrameType(0x7F).String(); !strings.Contains(got, "0x7f") {
		t.Fatalf("unknown frame type rendered as %q", got)
	}
	if got := FrameData.String(); got != "DATA" {
		t.Fatalf("FrameData rendered as %q", got)
	}
	if got := ErrorCode(999).String(); !strings.Contains(got, "999") {
		t.Fatalf("unknown error code rendered as %q", got)
	}
	if got := ErrorFlowControl.String(); got != "FLOW_CONTROL_ERROR" {
		t.Fatalf("ErrorFlowControl rendered as %q", got)
	}

	descriptions := []string{
		Data(1, 2, []byte{1}).String(),
		MaxStreamData(1, 2).String(),
		MaxData(2).String(),
		Open(1, "host:1").String(),
		Reset(1, ErrorInternal, 0).String(),
		Fin(1, 0).String(),
	}
	for _, d := range descriptions {
		if d == "" {
			t.Fatal("frame description must not be empty")
		}
	}
}

func TestEncodeReportsWriterFailure(t *testing.T) {
	err := NewEncoder(failingWriter{}).Encode(Ping(1))
	if err == nil {
		t.Fatal("expected the writer error to be reported")
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
