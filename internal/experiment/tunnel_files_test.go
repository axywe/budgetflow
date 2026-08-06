package experiment

import (
	"path/filepath"
	"testing"
)

func TestTunnelFilesSeparateWarmupFromMeasurement(t *testing.T) {
	dir := t.TempDir()
	warmup := tunnelFiles(dir, "warmup-")
	measured := tunnelFiles(dir, "")
	if warmup.AgentEvents == measured.AgentEvents || warmup.GatewayEvents == measured.GatewayEvents ||
		warmup.AgentStatus == measured.AgentStatus || warmup.TLSDir == measured.TLSDir {
		t.Fatalf("warmup and measurement share files: warmup=%+v measured=%+v", warmup, measured)
	}
	if measured.AgentEvents != filepath.Join(dir, "agent.jsonl") ||
		warmup.AgentEvents != filepath.Join(dir, "warmup-agent.jsonl") {
		t.Fatalf("unexpected paths: warmup=%+v measured=%+v", warmup, measured)
	}
}
