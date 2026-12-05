package experiment

import (
	"strings"
	"testing"
)

func TestParseProfileAndCalibrationTargets(t *testing.T) {
	profile, err := ParseProfile(strings.NewReader(`{
	  "name":"wan","purpose":"test","rtt_ms":80,"rtt_jitter_ms":0,
	  "bandwidth_mbit":50,"loss_percent":0,"queue_packets":1000,"notes":"none"
	}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if profile.Name != "wan" || profile.RTTMillis != 80 || profile.BandwidthMbit != 50 {
		t.Fatalf("profile = %+v", profile)
	}
	targets := CalibrationTargets(profile, 64<<10, 1<<20, 16<<10, 0.5)
	// One 48 KiB grant per 80 ms round trip, not one whole 64 KiB window.
	if targets["static-small"] != 4.9152 {
		t.Errorf("static-small = %.6f, want 4.915200", targets["static-small"])
	}
	if targets["static-large"] != 50 {
		t.Errorf("static-large = %.6f, want 50", targets["static-large"])
	}
}

func TestParseProfileReadsBottleneckQueue(t *testing.T) {
	profile, err := ParseProfile(strings.NewReader(`{
	  "name":"wan-bdp","rtt_ms":80,"rtt_jitter_ms":0,
	  "bandwidth_mbit":50,"loss_percent":0,"queue_packets":1000,"queue_ms":80
	}`))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if profile.QueueMillis != 80 {
		t.Fatalf("queue_ms = %v, want 80", profile.QueueMillis)
	}
	if _, err := ParseProfile(strings.NewReader(`{
	  "name":"wan","rtt_ms":80,"bandwidth_mbit":50,"queue_packets":1000,"queue_ms":-1
	}`)); err == nil {
		t.Fatal("a negative queue_ms was accepted")
	}
}

func TestCalibrationGrantIsQuantisedToWholeFrames(t *testing.T) {
	for _, c := range []struct {
		name      string
		window    uint64
		frame     uint64
		threshold float64
		want      uint64
	}{
		{"pre-registered W_min", 64 << 10, 16 << 10, 0.5, 48 << 10},
		{"pre-registered W_max", 1 << 20, 16 << 10, 0.5, 528 << 10},
		{"grant cannot exceed the window", 16 << 10, 16 << 10, 0.5, 16 << 10},
		{"unusable threshold falls back to the window", 64 << 10, 16 << 10, 0, 64 << 10},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := CalibrationGrant(c.window, c.frame, c.threshold); got != c.want {
				t.Errorf("grant = %d, want %d", got, c.want)
			}
		})
	}
}

func TestCalibrationTargetCannotExceedShapedRate(t *testing.T) {
	profile := NetworkProfile{Name: "wan", RTTMillis: 80, BandwidthMbit: 3}
	targets := CalibrationTargets(profile, 64<<10, 1<<20, 16<<10, 0.5)
	if targets["static-small"] != 3 || targets["static-large"] != 3 {
		t.Fatalf("targets = %v, want both capped at 3", targets)
	}
}

func TestParseProfileRejectsUnknownOrUnusableValues(t *testing.T) {
	inputs := []string{
		`{"name":"wan","rtt_ms":80,"bandwidth_mbit":50,"typo":1}`,
		`{"name":"","rtt_ms":80,"bandwidth_mbit":50}`,
		`{"name":"wan","rtt_ms":0,"bandwidth_mbit":50}`,
		`{"name":"wan","rtt_ms":80,"bandwidth_mbit":-1}`,
		`{"name":"wan","rtt_ms":80,"bandwidth_mbit":50,"loss_percent":-1}`,
	}
	for _, input := range inputs {
		if _, err := ParseProfile(strings.NewReader(input)); err == nil {
			t.Errorf("profile %s was accepted", input)
		}
	}
}
