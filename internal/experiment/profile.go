package experiment

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
)

// NetworkProfile is one flat tc profile from experiments/configs.
type NetworkProfile struct {
	Name          string  `json:"name"`
	Purpose       string  `json:"purpose,omitempty"`
	RTTMillis     float64 `json:"rtt_ms"`
	JitterMillis  float64 `json:"rtt_jitter_ms"`
	BandwidthMbit float64 `json:"bandwidth_mbit"`
	LossPercent   float64 `json:"loss_percent"`
	QueuePackets  int     `json:"queue_packets"`
	// QueueMillis is the tbf latency, the longest time a packet may wait at
	// the shaped bottleneck. Zero selects the historical 400 ms.
	QueueMillis float64 `json:"queue_ms,omitempty"`
	Notes       string  `json:"notes,omitempty"`
}

// ParseProfile decodes one network profile and rejects unknown fields.
func ParseProfile(r io.Reader) (NetworkProfile, error) {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	var profile NetworkProfile
	if err := decoder.Decode(&profile); err != nil {
		return NetworkProfile{}, fmt.Errorf("experiment: decode network profile: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return NetworkProfile{}, errors.New("experiment: network profile has trailing JSON")
		}
		return NetworkProfile{}, fmt.Errorf("experiment: decode network profile: %w", err)
	}
	if !safeName(profile.Name) || profile.RTTMillis <= 0 || profile.JitterMillis < 0 ||
		profile.BandwidthMbit < 0 || profile.LossPercent < 0 || profile.LossPercent > 100 ||
		profile.QueuePackets <= 0 || profile.QueueMillis < 0 {
		return NetworkProfile{}, errors.New("experiment: unusable network profile")
	}
	return profile, nil
}

// CalibrationGrant is the credit one window update carries. The receiver
// grants when the outstanding credit falls below UpdateThreshold * W, and
// consumption advances in whole DATA frames, so the grant is quantised to
// the first frame boundary past (1-threshold) * W rather than being W itself.
func CalibrationGrant(window, frame uint64, updateThreshold float64) uint64 {
	if frame == 0 || window == 0 || updateThreshold <= 0 || updateThreshold >= 1 {
		return window
	}
	grant := (uint64(float64(window)*(1-updateThreshold))/frame + 1) * frame
	if grant > window {
		return window
	}
	return grant
}

// CalibrationTargets returns the analytical grant/RTT bounds in Mbit/s,
// capped by a shaped rate when the profile has one. A window-limited stream
// advances by one grant per control-loop round trip, so the grant, not the
// window, is what the pipeline has to reproduce.
func CalibrationTargets(profile NetworkProfile, minWindow, maxWindow, frame uint64, updateThreshold float64) map[string]float64 {
	target := func(window uint64) float64 {
		grant := CalibrationGrant(window, frame, updateThreshold)
		mbps := float64(grant) * 8 / (profile.RTTMillis / 1000) / 1_000_000
		if profile.BandwidthMbit > 0 {
			mbps = math.Min(mbps, profile.BandwidthMbit)
		}
		return mbps
	}
	return map[string]float64{
		"static-small": target(minWindow),
		"static-large": target(maxWindow),
	}
}
