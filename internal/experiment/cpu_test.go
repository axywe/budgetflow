package experiment

import (
	"strings"
	"testing"
)

func TestParseCPUStatAndBusyPercent(t *testing.T) {
	before, err := ParseCPUStat(strings.NewReader("cpu  100 20 30 400 10 5 3 2 0 0\ncpu0 1 2 3 4\n"))
	if err != nil {
		t.Fatalf("parse before: %v", err)
	}
	after, err := ParseCPUStat(strings.NewReader("cpu  140 20 50 460 20 10 3 2 0 0\n"))
	if err != nil {
		t.Fatalf("parse after: %v", err)
	}
	// Total delta = 135, idle+iowait delta = 70, busy delta = 65.
	want := 65.0 / 135.0 * 100
	if got := BusyPercent(before, after); got != want {
		t.Fatalf("busy = %.12f, want %.12f", got, want)
	}
}

func TestParseCPUStatRejectsMalformedInput(t *testing.T) {
	for _, input := range []string{"", "cpu0 1 2 3 4\n", "cpu 1 x 3 4\n", "cpu 1 2 3\n"} {
		if _, err := ParseCPUStat(strings.NewReader(input)); err == nil {
			t.Errorf("ParseCPUStat(%q) succeeded", input)
		}
	}
}

func TestBusyPercentRejectsCounterReset(t *testing.T) {
	before := CPUStat{Total: 100, Idle: 50}
	after := CPUStat{Total: 90, Idle: 45}
	if got := BusyPercent(before, after); got != 0 {
		t.Fatalf("busy = %f, want 0 after counter reset", got)
	}
}
