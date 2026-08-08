package analysis

import (
	"errors"
	"fmt"
	"strings"
)

// MetricValue selects one scalar from run metrics for paired comparison.
func MetricValue(metrics RunMetrics, selector string) (float64, error) {
	parts := strings.Split(selector, ":")
	if len(parts) < 2 {
		return 0, errors.New("analysis: malformed metric selector")
	}
	switch parts[0] {
	case "task":
		if len(parts) != 3 {
			return 0, errors.New("analysis: task selector must be task:name:metric")
		}
		for _, task := range metrics.Tasks {
			if task.Task == parts[1] {
				return taskMetric(task, parts[2])
			}
		}
		return 0, fmt.Errorf("analysis: task %q not found", parts[1])
	case "stream":
		if len(parts) != 4 {
			return 0, errors.New("analysis: stream selector must be stream:role:task:metric")
		}
		var matches []StreamMetrics
		for _, stream := range metrics.Streams {
			if stream.Role == parts[1] && stream.Task == parts[2] {
				matches = append(matches, stream)
			}
		}
		if len(matches) != 1 {
			return 0, fmt.Errorf("analysis: stream selector matched %d streams", len(matches))
		}
		return streamMetric(matches[0], parts[3])
	case "connection":
		if len(parts) != 2 {
			return 0, errors.New("analysis: malformed connection selector")
		}
		switch parts[1] {
		case "connection_blocked":
			return float64(metrics.Connection.ConnectionBlocked), nil
		case "stream_blocked":
			return float64(metrics.Connection.StreamBlocked), nil
		case "flow_control_violations":
			return float64(metrics.Connection.FlowControlViolations), nil
		case "window_updates":
			return float64(metrics.Connection.WindowUpdates), nil
		}
	case "control":
		if len(parts) != 2 {
			return 0, errors.New("analysis: malformed control selector")
		}
		switch parts[1] {
		case "control_byte_fraction":
			return metrics.Control.ControlByteFraction, nil
		case "control_frames_per_mib":
			return metrics.Control.ControlFramesPerMiB, nil
		case "control_bytes":
			return float64(metrics.Control.ControlBytes), nil
		case "control_frames":
			return float64(metrics.Control.ControlFrames), nil
		}
	}
	return 0, fmt.Errorf("analysis: unknown metric selector %q", selector)
}

func taskMetric(task TaskMetrics, metric string) (float64, error) {
	switch metric {
	case "goodput_bps":
		return task.GoodputBitsPerSecond, nil
	case "median_duration_us":
		return float64(task.MedianDurationUS), nil
	case "p95_duration_us":
		return float64(task.P95DurationUS), nil
	case "p99_duration_us":
		return float64(task.P99DurationUS), nil
	case "max_duration_us":
		return float64(task.MaxDurationUS), nil
	case "bytes":
		return float64(task.Bytes), nil
	case "failures":
		return float64(task.Failures), nil
	}
	return 0, fmt.Errorf("analysis: unknown task metric %q", metric)
}

func streamMetric(stream StreamMetrics, metric string) (float64, error) {
	switch metric {
	case "peak_buffered":
		return float64(stream.PeakBuffered), nil
	case "mean_buffered":
		return stream.MeanBuffered, nil
	case "p95_buffered":
		return float64(stream.P95Buffered), nil
	case "buffer_byte_seconds":
		return stream.BufferByteSeconds, nil
	case "peak_commitment":
		return float64(stream.PeakCommitment), nil
	case "mean_commitment":
		return stream.MeanCommitment, nil
	case "p95_commitment":
		return float64(stream.P95Commitment), nil
	case "commitment_byte_seconds":
		return stream.CommitmentByteSeconds, nil
	case "max_commitment_share":
		return stream.MaxCommitmentShare, nil
	case "max_budget_share":
		return stream.MaxBudgetShare, nil
	case "median_queue_age_us":
		return float64(stream.MedianQueueAgeUS), nil
	case "p95_queue_age_us":
		return float64(stream.P95QueueAgeUS), nil
	case "p99_queue_age_us":
		return float64(stream.P99QueueAgeUS), nil
	case "max_queue_age_us":
		return float64(stream.MaxQueueAgeUS), nil
	case "blocked_seconds":
		return stream.BlockedSeconds, nil
	case "blocked_ratio":
		return stream.BlockedRatio, nil
	case "residual_authorization":
		return float64(stream.ResidualAuthorization), nil
	case "peak_window":
		return float64(stream.PeakWindow), nil
	case "final_window":
		return float64(stream.FinalWindow), nil
	case "window_increases":
		return float64(stream.WindowIncreases), nil
	case "window_decreases":
		return float64(stream.WindowDecreases), nil
	case "window_resets":
		return float64(stream.WindowResets), nil
	case "direction_changes":
		return float64(stream.DirectionChanges), nil
	case "oscillation_amplitude":
		return float64(stream.OscillationAmplitude), nil
	}
	return 0, fmt.Errorf("analysis: unknown stream metric %q", metric)
}
