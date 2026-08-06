package telemetry

import "sync/atomic"

// Counters aggregate the control-plane overhead of a tunnel connection. They
// answer the "control frames per MiB of payload" question of the evaluation
// without replaying the full event log.
type Counters struct {
	TxDataFrames    atomic.Uint64
	TxDataBytes     atomic.Uint64
	TxControlFrames atomic.Uint64
	TxControlBytes  atomic.Uint64

	RxDataFrames    atomic.Uint64
	RxDataBytes     atomic.Uint64
	RxControlFrames atomic.Uint64
	RxControlBytes  atomic.Uint64

	MaxStreamData     atomic.Uint64
	MaxData           atomic.Uint64
	StreamBlocked     atomic.Uint64
	ConnectionBlocked atomic.Uint64

	WindowIncreases atomic.Uint64
	WindowDecreases atomic.Uint64
	WindowResets    atomic.Uint64

	StreamsOpened atomic.Uint64
	StreamsClosed atomic.Uint64
}

// Snapshot is a consistent-enough copy of the counters for reporting.
type Snapshot struct {
	TxDataFrames      uint64 `json:"tx_data_frames"`
	TxDataBytes       uint64 `json:"tx_data_bytes"`
	TxControlFrames   uint64 `json:"tx_control_frames"`
	TxControlBytes    uint64 `json:"tx_control_bytes"`
	RxDataFrames      uint64 `json:"rx_data_frames"`
	RxDataBytes       uint64 `json:"rx_data_bytes"`
	RxControlFrames   uint64 `json:"rx_control_frames"`
	RxControlBytes    uint64 `json:"rx_control_bytes"`
	MaxStreamData     uint64 `json:"max_stream_data"`
	MaxData           uint64 `json:"max_data"`
	StreamBlocked     uint64 `json:"stream_blocked"`
	ConnectionBlocked uint64 `json:"connection_blocked"`
	WindowIncreases   uint64 `json:"window_increases"`
	WindowDecreases   uint64 `json:"window_decreases"`
	WindowResets      uint64 `json:"window_resets"`
	StreamsOpened     uint64 `json:"streams_opened"`
	StreamsClosed     uint64 `json:"streams_closed"`
}

// Snapshot reads the current counter values.
func (c *Counters) Snapshot() Snapshot {
	return Snapshot{
		TxDataFrames:      c.TxDataFrames.Load(),
		TxDataBytes:       c.TxDataBytes.Load(),
		TxControlFrames:   c.TxControlFrames.Load(),
		TxControlBytes:    c.TxControlBytes.Load(),
		RxDataFrames:      c.RxDataFrames.Load(),
		RxDataBytes:       c.RxDataBytes.Load(),
		RxControlFrames:   c.RxControlFrames.Load(),
		RxControlBytes:    c.RxControlBytes.Load(),
		MaxStreamData:     c.MaxStreamData.Load(),
		MaxData:           c.MaxData.Load(),
		StreamBlocked:     c.StreamBlocked.Load(),
		ConnectionBlocked: c.ConnectionBlocked.Load(),
		WindowIncreases:   c.WindowIncreases.Load(),
		WindowDecreases:   c.WindowDecreases.Load(),
		WindowResets:      c.WindowResets.Load(),
		StreamsOpened:     c.StreamsOpened.Load(),
		StreamsClosed:     c.StreamsClosed.Load(),
	}
}

// ControlBytesPerMiB reports the control-plane bytes this endpoint sent per
// MiB of payload it received: the cost of managing incoming data, which is the
// overhead metric of the evaluation.
func (s Snapshot) ControlBytesPerMiB() float64 {
	if s.RxDataBytes == 0 {
		return 0
	}
	return float64(s.TxControlBytes) / (float64(s.RxDataBytes) / (1 << 20))
}

// Wrap returns a recorder that forwards every event to inner and counts the
// window changes on the way, so the counters stay consistent with the event
// log without a second call site in the policies.
func (c *Counters) Wrap(inner Recorder) Recorder {
	if inner == nil {
		inner = Nop()
	}
	return &countingRecorder{inner: inner, counters: c}
}

type countingRecorder struct {
	inner    Recorder
	counters *Counters
}

func (r *countingRecorder) Record(e Event) {
	switch e.Event {
	case EventWindowIncrease:
		r.counters.WindowIncreases.Add(1)
	case EventWindowDecrease:
		r.counters.WindowDecreases.Add(1)
	case EventWindowReset:
		r.counters.WindowResets.Add(1)
	}
	r.inner.Record(e)
}

func (r *countingRecorder) Close() error { return r.inner.Close() }
