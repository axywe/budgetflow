package experiment

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/analysis"
)

func TestCheckRunRetainsInvariantFailuresInBothReports(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"scenario.json": `{"name":"pilot","duration":"10s","tasks":[` +
			`{"name":"bulk","kind":"bulk","start":"0s","target":"target:80","bytes":"512MiB"}]}`,
		"records.jsonl": `{"time_ns":10000000000,"task":"bulk","kind":"bulk",` +
			`"duration_us":10000000,"bytes":50000000,"censored":true}` + "\n",
		"agent.jsonl":   `{"event":"connection_blocked","role":"agent"}` + "\n",
		"gateway.jsonl": "",
		"cpu.jsonl":     `{"time_ns":1,"busy_percent":45}` + "\n",
		"agent-status.jsonl": `{"invariant_violation":"receiver accounting"}` + "\n" +
			`{"counters":{"tx_data_bytes":20}}` + "\n",
		"gateway-status.jsonl": `{"counters":{}}` + "\n",
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	lab := Lab{Config: LabConfig{
		ScenarioPath: filepath.Join(dir, "scenario.json"), MemoryBudgetBytes: 2 << 20,
		GoodputTask: "bulk", RequireContention: map[string]bool{"adaptive": true},
	}}
	report, err := lab.checkRun(Run{Dir: dir, Policy: "adaptive"})
	if err != nil {
		t.Fatal(err)
	}
	if report.Valid || !report.RuntimeStatusChecked || len(report.Issues) != 1 ||
		report.Issues[0].Code != "runtime_invariant_violation" {
		t.Fatalf("runcheck = %+v", report)
	}
	var metrics analysis.RunMetrics
	data, err := os.ReadFile(filepath.Join(dir, "analysis.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &metrics); err != nil {
		t.Fatal(err)
	}
	if !metrics.RuntimeStatusChecked || len(metrics.StatusIssues) != 1 ||
		metrics.StatusIssues[0].Code != "runtime_invariant_violation" || metrics.Control.DataBytes != 20 {
		t.Fatalf("analysis lost runtime failure or final counters: %+v", metrics)
	}
	data, err = os.ReadFile(filepath.Join(dir, "runcheck.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &report); err != nil || report.Valid {
		t.Fatalf("persisted runcheck = %+v, %v", report, err)
	}
}

func TestNamespaceCommandDropsPrivilegesForOrdinaryProcesses(t *testing.T) {
	spec, err := NamespaceCommand("ns-agent", "lab-user", "/repo/bin/agent", "-policy", "adaptive")
	if err != nil {
		t.Fatalf("namespace command: %v", err)
	}
	want := CommandSpec{
		Name: "sudo",
		Args: []string{"-n", "ip", "netns", "exec", "ns-agent", "sudo", "-n", "-u", "lab-user", "--",
			"/repo/bin/agent", "-policy", "adaptive"},
	}
	if !reflect.DeepEqual(spec, want) {
		t.Fatalf("spec = %+v, want %+v", spec, want)
	}
}

func TestNamespaceRootCommandDoesNotDropSSHDPrivileges(t *testing.T) {
	spec, err := NamespaceRootCommand("ns-target", "/usr/sbin/sshd", "-D")
	if err != nil {
		t.Fatalf("root command: %v", err)
	}
	want := []string{"-n", "ip", "netns", "exec", "ns-target", "/usr/sbin/sshd", "-D"}
	if spec.Name != "sudo" || !reflect.DeepEqual(spec.Args, want) {
		t.Fatalf("spec = %+v, want sudo %v", spec, want)
	}
}

func TestNamespaceCommandRejectsUnsafeNames(t *testing.T) {
	if _, err := NamespaceCommand("bad namespace", "user", "bin"); err == nil {
		t.Fatal("unsafe namespace was accepted")
	}
	if _, err := NamespaceCommand("ns-agent", "bad user", "bin"); err == nil {
		t.Fatal("unsafe user was accepted")
	}
}

func TestPrepareSSHAssetsGeneratesPrivatePinnedMaterial(t *testing.T) {
	keygen, err := os.Executable()
	if err != nil {
		t.Fatalf("current executable: %v", err)
	}
	// The helper mode below stands in for ssh-keygen while creating valid file
	// shapes; key cryptography itself belongs to OpenSSH, not this package.
	runner := func(ctx context.Context, _ string, args ...string) error {
		return sshKeygenTestHelper(ctx, keygen, args...)
	}
	assets, err := PrepareSSHAssets(context.Background(), t.TempDir(), "10.10.2.2", 2222,
		"lab-user", runner)
	if err != nil {
		t.Fatalf("prepare SSH assets: %v", err)
	}
	for _, path := range []string{assets.ClientKey, assets.HostKey, assets.KnownHosts, assets.Config} {
		if _, err := os.Stat(path); err != nil {
			t.Errorf("missing %s: %v", path, err)
		}
	}
	info, err := os.Stat(assets.ClientKey)
	if err != nil {
		t.Fatalf("stat client key: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("client key mode = %o, want 600", info.Mode().Perm())
	}
	known, _ := os.ReadFile(assets.KnownHosts)
	if !strings.HasPrefix(string(known), "[10.10.2.2]:2222 ssh-ed25519 ") {
		t.Errorf("known_hosts = %q", known)
	}
	config, _ := os.ReadFile(assets.Config)
	if !strings.Contains(string(config), "AllowUsers lab-user") {
		t.Errorf("sshd config does not pin the account:\n%s", config)
	}
}

func TestLabConfigFlowArgsAreExplicitAndSymmetric(t *testing.T) {
	cfg := LabConfig{
		Budget:        "2MiB",
		MinWindow:     "64KiB",
		MaxWindow:     "1MiB",
		FrameSize:     "16KiB",
		SocketBuffer:  65536,
		IdleTimeout:   time.Second,
		MinSlowDelay:  100 * time.Millisecond,
		SlowRTTFactor: 2,
		GrowthGate:    2,
	}
	want := []string{
		"-budget", "2MiB", "-min-window", "64KiB", "-max-window", "1MiB",
		"-frame", "16KiB", "-socket-buffer", "65536",
		"-idle-timeout", "1s", "-slow-delay", "100ms",
		"-slow-rtt-factor", "2", "-growth-gate", "2",
	}
	if got := cfg.flowArgs(); !reflect.DeepEqual(got, want) {
		t.Fatalf("flow args = %v, want %v", got, want)
	}
}

func TestLabConfigValidationRequiresLinuxInputs(t *testing.T) {
	root := t.TempDir()
	for _, path := range []string{
		"bin/agent", "bin/gateway", "bin/workload", "bin/demo-server", "bin/slow-sink",
		"bin/socks5-connect", "bin/tcpcheck", "experiments/netns/setup.sh",
		"experiments/scripts/netem.sh", "scenario.json", "profile.json", "warmup.json",
	} {
		full := filepath.Join(root, path)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("x"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cfg := completeLabConfig(root)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	cfg.LabUser = "bad user"
	if err := cfg.Validate(); err == nil {
		t.Fatal("unsafe lab user was accepted")
	}
}

func completeLabConfig(root string) LabConfig {
	return LabConfig{
		RepoRoot: root, BinDir: filepath.Join(root, "bin"), OutputRoot: filepath.Join(root, "out"),
		ScenarioPath: filepath.Join(root, "scenario.json"), ProfilePath: filepath.Join(root, "profile.json"),
		WarmupScenarioPath: filepath.Join(root, "warmup.json"), LabUser: "lab-user",
		SSHDPath: "/usr/sbin/sshd", SSHPath: "/usr/bin/ssh", SSHKeygenPath: "/usr/bin/ssh-keygen",
		Budget: "2MiB", MemoryBudgetBytes: 2 << 20,
		MinWindow: "64KiB", MaxWindow: "1MiB", FrameSize: "16KiB",
		SocketBuffer: 65536, CPUInterval: time.Second, StartTimeout: 10 * time.Second,
		StopTimeout: 5 * time.Second, SettleDuration: 1500 * time.Millisecond,
		IdleTimeout: time.Second, MinSlowDelay: 100 * time.Millisecond,
		SlowRTTFactor: 2, GrowthGate: 2,
		TargetHost: "10.10.2.2", GatewayHost: "10.10.1.2",
	}
}

func sshKeygenTestHelper(_ context.Context, executable string, args ...string) error {
	var path string
	for i, arg := range args {
		if arg == "-f" && i+1 < len(args) {
			path = args[i+1]
		}
	}
	if path == "" {
		return &testError{"missing -f"}
	}
	if err := os.WriteFile(path, []byte("private"), 0o600); err != nil {
		return err
	}
	return os.WriteFile(path+".pub", []byte("ssh-ed25519 AAAATestKey generated\n"), 0o644)
}
