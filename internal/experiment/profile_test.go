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
	targets := CalibrationTargets(profile, 64<<10, 1<<20)
	if targets["static-small"] != 6.5536 {
		t.Errorf("static-small = %.6f, want 6.553600", targets["static-small"])
	}
	if targets["static-large"] != 50 {
		t.Errorf("static-large = %.6f, want 50", targets["static-large"])
	}
}

func TestCalibrationTargetCannotExceedShapedRate(t *testing.T) {
	profile := NetworkProfile{Name: "wan", RTTMillis: 80, BandwidthMbit: 5}
	targets := CalibrationTargets(profile, 64<<10, 1<<20)
	if targets["static-small"] != 5 || targets["static-large"] != 5 {
		t.Fatalf("targets = %v, want both capped at 5", targets)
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
