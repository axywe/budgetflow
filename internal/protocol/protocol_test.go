package protocol

import (
	"bytes"
	"testing"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	frames := []*Frame{
		Open(1, "example.internal:22"),
		OpenOK(1),
		OpenError(3, ErrorConnectFailed, "connection refused"),
		Data(5, 1<<40, bytes.Repeat([]byte{0xAB}, MaxDataPayload)),
		Data(5, 0, nil),
		MaxStreamData(5, 524288),
		MaxData(4 << 20),
		StreamBlocked(5, 524288),
		ConnectionBlocked(4 << 20),
		Fin(7, 4096),
		Reset(7, ErrorFlowControl, 4096),
		Ping(42),
		Pong(42),
	}

	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	for _, f := range frames {
		if err := enc.Encode(f); err != nil {
			t.Fatalf("encode %s: %v", f, err)
		}
	}

	dec := NewDecoder(&buf)
	for _, want := range frames {
		got, err := dec.Decode()
		if err != nil {
			t.Fatalf("decode %s: %v", want, err)
		}
		if got.Type != want.Type || got.StreamID != want.StreamID ||
			got.Offset != want.Offset || got.Limit != want.Limit || got.Code != want.Code {
			t.Fatalf("frame mismatch:\n got %#v\nwant %#v", got, want)
		}
		if !bytes.Equal(got.Payload, want.Payload) {
			t.Fatalf("payload mismatch for %s: got %d bytes, want %d bytes",
				want.Type, len(got.Payload), len(want.Payload))
		}
	}
}

func TestDecodeRejectsOversizedLength(t *testing.T) {
	raw := []byte{byte(FrameData), 0, 0, 0, 0, 5, 0xFF, 0xFF, 0xFF, 0xFF}
	if _, err := NewDecoder(bytes.NewReader(raw)).Decode(); err != ErrFrameTooLarge {
		t.Fatalf("got %v, want %v", err, ErrFrameTooLarge)
	}
}

func TestDecodeRejectsUnknownType(t *testing.T) {
	raw := []byte{0x7F, 0, 0, 0, 0, 5, 0, 0, 0, 0}
	if _, err := NewDecoder(bytes.NewReader(raw)).Decode(); err != ErrUnknownType {
		t.Fatalf("got %v, want %v", err, ErrUnknownType)
	}
}

func TestControlFramesAreExemptFromFlowControl(t *testing.T) {
	if FrameData.IsControl() {
		t.Fatal("DATA must consume receive credit")
	}
	for typ := range frameTypeNames {
		if typ == FrameData {
			continue
		}
		if !typ.IsControl() {
			t.Fatalf("%s must not be subject to flow control", typ)
		}
	}
}
