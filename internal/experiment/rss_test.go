package experiment

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseRSSBytesReadsVmRSSInKilobytes(t *testing.T) {
	status := "Name:\tagent\nVmPeak:\t  120000 kB\nVmRSS:\t   20480 kB\nThreads:\t12\n"
	got, err := ParseRSSBytes(status)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got != 20480*1024 {
		t.Fatalf("rss = %d, want %d", got, 20480*1024)
	}
}

func TestParseRSSBytesRejectsMissingOrUnsupported(t *testing.T) {
	for _, status := range []string{
		"Name:\tagent\nThreads:\t12\n",
		"VmRSS:\t 20480\n",
		"VmRSS:\t 20480 pages\n",
	} {
		if _, err := ParseRSSBytes(status); err == nil {
			t.Errorf("ParseRSSBytes(%q) succeeded", status)
		}
	}
}

func TestProcessRSSSumsMatchingProcessesByExecutable(t *testing.T) {
	root := t.TempDir()
	write := func(pid, cmdline string, rssKB int) {
		dir := filepath.Join(root, pid)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		// /proc separates cmdline arguments with NUL.
		if err := os.WriteFile(filepath.Join(dir, "cmdline"), []byte(cmdline), 0o600); err != nil {
			t.Fatal(err)
		}
		status := "Name:\tx\nVmRSS:\t" + itoa(rssKB) + " kB\n"
		if err := os.WriteFile(filepath.Join(dir, "status"), []byte(status), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("100", "/bin/agent\x00-listen\x00127.0.0.1:1080", 1024)
	write("101", "/bin/gateway\x00-listen\x0010.10.1.2:8443", 2048)
	write("102", "/bin/agent\x00-listen\x00127.0.0.1:1081", 512)
	write("103", "/usr/sbin/sshd\x00-D", 4096)
	if err := os.MkdirAll(filepath.Join(root, "self"), 0o755); err != nil {
		t.Fatal(err)
	}

	got, err := ProcessRSS(root, map[string]string{"agent": "/bin/agent", "gateway": "/bin/gateway"})
	if err != nil {
		t.Fatalf("process rss: %v", err)
	}
	if got["agent"] != (1024+512)*1024 {
		t.Fatalf("agent rss = %d, want %d", got["agent"], (1024+512)*1024)
	}
	if got["gateway"] != 2048*1024 {
		t.Fatalf("gateway rss = %d, want %d", got["gateway"], 2048*1024)
	}
	if _, ok := got["sshd"]; ok {
		t.Fatal("unrequested process was reported")
	}
}

func TestRSSTargetsCoverTheMeasuredProcesses(t *testing.T) {
	names := rssTargets("/bin")
	for _, want := range []string{"agent", "gateway", "workload"} {
		if names[want] != filepath.Join("/bin", want) {
			t.Fatalf("target %q = %q", want, names[want])
		}
	}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var digits []byte
	for v > 0 {
		digits = append([]byte{byte('0' + v%10)}, digits...)
		v /= 10
	}
	return string(digits)
}
