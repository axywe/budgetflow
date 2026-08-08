package analysis

import "testing"

func TestMetricValueSelectsPrimaryTaskStreamAndConnectionMetrics(t *testing.T) {
	metrics := RunMetrics{
		Tasks: []TaskMetrics{{Task: "ssh", P95DurationUS: 1234}, {Task: "bulk", GoodputBitsPerSecond: 42}},
		Streams: []StreamMetrics{
			{Role: "agent", Task: "bulk", BlockedRatio: 0.2},
			{Role: "agent", Task: "slow-download", PeakBuffered: 100, BufferByteSeconds: 250,
				PeakCommitment: 400, CommitmentByteSeconds: 900},
			{Role: "gateway", Task: "stopper", WindowResets: 1, WindowDecreases: 0,
				PeakWindow: 1 << 20, FinalWindow: 64 << 10, ResidualAuthorization: 64 << 10},
		},
		Connection: ConnectionMetrics{ConnectionBlocked: 7},
		Control:    ControlMetrics{ControlByteFraction: 0.01},
	}
	tests := []struct {
		selector string
		want     float64
	}{
		{selector: "task:ssh:p95_duration_us", want: 1234},
		{selector: "task:bulk:goodput_bps", want: 42},
		{selector: "stream:agent:bulk:blocked_ratio", want: 0.2},
		{selector: "stream:agent:slow-download:peak_buffered", want: 100},
		{selector: "stream:agent:slow-download:buffer_byte_seconds", want: 250},
		{selector: "stream:agent:slow-download:peak_commitment", want: 400},
		{selector: "stream:agent:slow-download:commitment_byte_seconds", want: 900},
		// The idle reset is a distinct event from a window decrease.
		{selector: "stream:gateway:stopper:window_resets", want: 1},
		{selector: "stream:gateway:stopper:window_decreases", want: 0},
		// Retained target and unused credit are separate quantities: scenario 5
		// separates the policies on the first and not on the second.
		{selector: "stream:gateway:stopper:peak_window", want: 1 << 20},
		{selector: "stream:gateway:stopper:final_window", want: 64 << 10},
		{selector: "stream:gateway:stopper:residual_authorization", want: 64 << 10},
		{selector: "connection:connection_blocked", want: 7},
		{selector: "control:control_byte_fraction", want: 0.01},
	}
	for _, tc := range tests {
		got, err := MetricValue(metrics, tc.selector)
		if err != nil {
			t.Errorf("%s: %v", tc.selector, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s = %f, want %f", tc.selector, got, tc.want)
		}
	}
}

func TestMetricValueRejectsUnknownAndAmbiguousMetrics(t *testing.T) {
	metrics := RunMetrics{Streams: []StreamMetrics{
		{Role: "agent", Task: "small", PeakBuffered: 1},
		{Role: "agent", Task: "small", PeakBuffered: 2},
	}}
	for _, selector := range []string{
		"", "task:missing:p95_duration_us", "task:ssh:unknown",
		"stream:agent:small:peak_buffered", "connection:unknown", "bad:value",
	} {
		if _, err := MetricValue(metrics, selector); err == nil {
			t.Errorf("selector %q was accepted", selector)
		}
	}
}
