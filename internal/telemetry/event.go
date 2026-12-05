// Package telemetry records the decisions of the flow controller as a
// deterministic event log. The event log, not a live metrics endpoint, is the
// primary experimental data source: every window change can be replayed and
// every invariant re-checked offline.
package telemetry

// Event names emitted by the tunnel and the flow controller.
const (
	EventStreamOpen           = "stream_open"
	EventStreamClose          = "stream_close"
	EventDataReceived         = "data_received"
	EventDataConsumed         = "data_consumed"
	EventStreamBlocked        = "stream_blocked"
	EventConnectionBlocked    = "connection_blocked"
	EventWindowUpdate         = "window_update"
	EventWindowIncrease       = "window_increase"
	EventWindowDecrease       = "window_decrease"
	EventWindowReset          = "window_reset"
	EventLocalWriteBlockStart = "local_write_block_start"
	EventLocalWriteBlockEnd   = "local_write_block_end"
	EventFlowControlViolation = "flow_control_violation"
	EventConnectionOpen       = "connection_open"
	EventConnectionClose      = "connection_close"
	EventRTTSample            = "rtt_sample"
)

// Reasons attached to window changes, so that a decision can be attributed to
// the signal that triggered it.
const (
	ReasonTwoFastEpochs   = "two_fast_epochs"
	ReasonSustainedBuffer = "sustained_buffer"
	ReasonLocalWriteBlock = "local_write_block"
	ReasonIdle            = "idle"
	ReasonInitial         = "initial"
	ReasonThreshold       = "threshold"
	// ReasonConnectionBlocked marks a connection grant issued in answer to
	// CONNECTION_BLOCKED under the blocked renewal rule.
	ReasonConnectionBlocked = "connection_blocked"
)

// Event is one line of the JSON Lines event log. Optional fields are omitted
// when empty to keep the log compact.
type Event struct {
	TimeNS int64  `json:"time_ns"`
	Event  string `json:"event"`
	Policy string `json:"policy,omitempty"`
	Role   string `json:"role,omitempty"`

	StreamID uint32 `json:"stream_id,omitempty"`

	OldWindow uint64 `json:"old_window,omitempty"`
	NewWindow uint64 `json:"new_window,omitempty"`

	// Bytes is the size of the observed transfer, Limit the absolute offset
	// limit involved in the event.
	Bytes uint64 `json:"bytes,omitempty"`
	Limit uint64 `json:"limit,omitempty"`

	// Buffered is B_i, Consumed is C_i and Received is R_i at the time of the
	// event; Budget is the remaining connection commitment L_sigma - C_sigma.
	Buffered uint64 `json:"buffered,omitempty"`
	Consumed uint64 `json:"consumed,omitempty"`
	Received uint64 `json:"received,omitempty"`
	Budget   uint64 `json:"budget,omitempty"`

	SRTTUS int64 `json:"srtt_us,omitempty"`
	AgeUS  int64 `json:"age_us,omitempty"`

	PeerBlocked bool   `json:"peer_blocked,omitempty"`
	Reason      string `json:"reason,omitempty"`
	Target      string `json:"target,omitempty"`
	Error       string `json:"error,omitempty"`
}

// Recorder receives events. Implementations must be safe for concurrent use.
type Recorder interface {
	Record(Event)
	Close() error
}

type nopRecorder struct{}

func (nopRecorder) Record(Event) {}
func (nopRecorder) Close() error { return nil }

// Nop returns a recorder that discards every event.
func Nop() Recorder { return nopRecorder{} }
