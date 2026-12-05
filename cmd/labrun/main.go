// Command labrun executes resumable, paired experiment batches on the Linux
// namespace testbed.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/clawud/budgetflow/internal/cli"
	"github.com/clawud/budgetflow/internal/experiment"
	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/workload"
)

type options struct {
	mode        string
	root        string
	binDir      string
	output      string
	scenario    string
	profile     string
	warmup      string
	policies    string
	repetitions int
	maxAttempts int
	seed        uint64
	dryRun      bool
	labUser     string
	sshd        string

	budget       string
	minWindow    string
	maxWindow    string
	frameSize    string
	socketBuffer int

	idleTimeout   time.Duration
	minSlowDelay  time.Duration
	slowRTTFactor float64
	growthGate    int
}

func main() {
	var opts options
	flag.StringVar(&opts.mode, "mode", "batch", "batch or calibrate")
	flag.StringVar(&opts.root, "root", ".", "repository root on the lab")
	flag.StringVar(&opts.binDir, "bin-dir", "", "directory containing Linux binaries")
	flag.StringVar(&opts.output, "out", "", "output root under experiments/out")
	flag.StringVar(&opts.scenario, "scenario", "experiments/scenarios/03-main.json", "scenario file")
	flag.StringVar(&opts.profile, "profile", "experiments/configs/wan.json", "network profile")
	flag.StringVar(&opts.warmup, "warmup", "experiments/scenarios/support/warmup.json", "warm-up scenario")
	flag.StringVar(&opts.policies, "policies", "static-small,static-large,growth-only,adaptive", "comma separated policies")
	flag.IntVar(&opts.repetitions, "repetitions", 0, "paired repetitions; defaults to 20, or 3 for calibration")
	flag.IntVar(&opts.maxAttempts, "max-attempts", 3, "maximum attempts per policy and repetition")
	flag.Uint64Var(&opts.seed, "seed", 1, "policy-order seed")
	flag.BoolVar(&opts.dryRun, "dry-run", false, "print the resumable plan without requiring Linux")
	flag.StringVar(&opts.labUser, "lab-user", "", "account accepted by the isolated sshd")
	flag.StringVar(&opts.sshd, "sshd", "/usr/sbin/sshd", "OpenSSH server executable")
	flag.StringVar(&opts.budget, "budget", "2MiB", "connection memory budget M")
	flag.StringVar(&opts.minWindow, "min-window", "64KiB", "initial stream window")
	flag.StringVar(&opts.maxWindow, "max-window", "1MiB", "maximum stream window")
	flag.StringVar(&opts.frameSize, "frame", "16KiB", "maximum DATA frame")
	flag.IntVar(&opts.socketBuffer, "socket-buffer", 65536, "fixed local socket buffer")
	defaults := flow.DefaultConfig()
	flag.DurationVar(&opts.idleTimeout, "idle-timeout", defaults.IdleTimeout, "idle timeout T_idle")
	flag.DurationVar(&opts.minSlowDelay, "slow-delay", defaults.MinSlowDelay, "minimum slow-consumer threshold")
	flag.Float64Var(&opts.slowRTTFactor, "slow-rtt-factor", defaults.SlowRTTFactor, "RTT multiplier of T_slow")
	flag.IntVar(&opts.growthGate, "growth-gate", defaults.GrowthGate, "consecutive fast epochs required to double the window")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Stdout, opts); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, out io.Writer, opts options) error {
	if opts.mode != "batch" && opts.mode != "calibrate" {
		return fmt.Errorf("labrun: unknown mode %q", opts.mode)
	}
	root, err := filepath.Abs(opts.root)
	if err != nil {
		return err
	}
	resolve := func(path string) string {
		if filepath.IsAbs(path) {
			return path
		}
		return filepath.Join(root, path)
	}
	if opts.mode == "calibrate" {
		opts.scenario = "experiments/scenarios/support/calibration.json"
		opts.policies = "static-small,static-large"
	}
	if opts.repetitions == 0 {
		if opts.mode == "calibrate" {
			opts.repetitions = 3
		} else {
			opts.repetitions = 20
		}
	}
	if opts.binDir == "" {
		opts.binDir = filepath.Join(root, "bin", "linux-amd64")
	} else {
		opts.binDir = resolve(opts.binDir)
	}
	if opts.output == "" {
		opts.output = filepath.Join(root, "experiments", "out")
	} else {
		opts.output = resolve(opts.output)
	}
	ignoredRoot := filepath.Join(root, "experiments", "out")
	if err := ensureOutputPath(ignoredRoot, opts.output); err != nil {
		return err
	}

	profilePath := resolve(opts.profile)
	profileFile, err := os.Open(profilePath)
	if err != nil {
		return err
	}
	profile, err := experiment.ParseProfile(profileFile)
	_ = profileFile.Close()
	if err != nil {
		return err
	}
	scenarioPath := resolve(opts.scenario)
	scenario, err := workload.LoadScenario(scenarioPath)
	if err != nil {
		return err
	}
	policies, err := parsePolicies(opts.policies)
	if err != nil {
		return err
	}
	current, err := user.Current()
	if err != nil {
		return err
	}
	if opts.labUser == "" {
		opts.labUser = current.Username
	}
	sshPath, err := exec.LookPath("ssh")
	if err != nil {
		return err
	}
	keygenPath, err := exec.LookPath("ssh-keygen")
	if err != nil {
		return err
	}
	minWindow, err := parseSize(opts.minWindow)
	if err != nil {
		return err
	}
	maxWindow, err := parseSize(opts.maxWindow)
	if err != nil {
		return err
	}
	frameSize, err := parseSize(opts.frameSize)
	if err != nil {
		return err
	}
	criteria := criteriaFor(opts.mode, profile, minWindow, maxWindow, frameSize)
	memoryBudget, err := parseSize(opts.budget)
	if err != nil {
		return err
	}
	applyScenarioCriteria(&criteria, scenario, maxWindow, memoryBudget)
	primaryGoodputTask := goodputTask(scenario)
	config := experiment.LabConfig{
		RepoRoot: root, BinDir: opts.binDir, OutputRoot: opts.output,
		ScenarioPath: scenarioPath, ProfilePath: profilePath,
		WarmupScenarioPath: resolve(opts.warmup), LabUser: opts.labUser,
		SSHDPath: resolveExecutable(root, opts.sshd), SSHPath: sshPath, SSHKeygenPath: keygenPath,
		Budget: opts.budget, MemoryBudgetBytes: memoryBudget,
		MinWindow: opts.minWindow, MaxWindow: opts.maxWindow,
		FrameSize: opts.frameSize, SocketBuffer: opts.socketBuffer,
		IdleTimeout: opts.idleTimeout, MinSlowDelay: opts.minSlowDelay,
		SlowRTTFactor: opts.slowRTTFactor, GrowthGate: opts.growthGate,
		CPUInterval: time.Second, StartTimeout: 15 * time.Second, StopTimeout: 10 * time.Second,
		SettleDuration: 1500 * time.Millisecond,
		TargetHost:     "10.10.2.2", GatewayHost: "10.10.1.2",
		RequireContention: criteria.RequireContention,
		GoodputTask:       primaryGoodputTask, MinGoodputMbps: criteria.MinGoodputMbps,
		ExpectedGoodputMbps: criteria.ExpectedGoodputMbps,
		GoodputTolerance:    criteria.GoodputTolerance,
		CPUThreshold:        80, MaxHighCPUFraction: 0.10,
	}
	lab := &experiment.Lab{Config: config}
	fingerprint, err := inputFingerprint(config, policies, opts.mode, opts.seed, !opts.dryRun)
	if err != nil {
		return err
	}
	planConfig := experiment.PlanConfig{
		OutputRoot: opts.output, Scenario: scenario.Name, Profile: profile.Name,
		Policies: policies, Repetitions: opts.repetitions, Seed: opts.seed,
		Fingerprint: fingerprint,
	}
	plan, err := experiment.Plan(planConfig)
	if err != nil {
		return err
	}
	if opts.dryRun {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(plan)
	}
	if len(plan) == 0 {
		_, _ = fmt.Fprintln(out, "all planned runs are already valid")
		return nil
	}
	lock, err := experiment.AcquireLabLock(filepath.Join(os.TempDir(), "budgetflow-lab.lock"))
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := lab.Preflight(ctx); err != nil {
		return err
	}
	return experiment.ExecuteUntilValid(ctx, planConfig, lab, opts.maxAttempts)
}

type criteriaConfig struct {
	RequireContention   map[string]bool
	MinGoodputMbps      map[string]float64
	ExpectedGoodputMbps map[string]float64
	GoodputTolerance    float64
	// LinkFloorMbps is the floor from the shaped link alone; StreamFloorCapMbps
	// bounds it by what one stream reaches under the credit-renewal model at
	// the profile's RTT. Both are kept so that sharing can be applied to the
	// link part only.
	LinkFloorMbps      map[string]float64
	StreamFloorCapMbps map[string]float64
}

func criteriaFor(mode string, profile experiment.NetworkProfile, minWindow, maxWindow, frame uint64) criteriaConfig {
	cfg := criteriaConfig{
		RequireContention:   make(map[string]bool),
		MinGoodputMbps:      make(map[string]float64),
		ExpectedGoodputMbps: make(map[string]float64),
		GoodputTolerance:    0.20,
		LinkFloorMbps:       make(map[string]float64),
		StreamFloorCapMbps:  make(map[string]float64),
	}
	if mode == "calibrate" {
		cfg.ExpectedGoodputMbps = experiment.CalibrationTargets(profile, minWindow, maxWindow,
			frame, flow.DefaultConfig().UpdateThreshold)
		cfg.GoodputTolerance = 0.25
		return cfg
	}
	// Aggregate credit only binds when the path constrains the sender. On an
	// unshaped profile the receiver keeps up, so absent contention is the
	// expected result rather than a broken run.
	if profile.BandwidthMbit > 0 {
		cfg.RequireContention["static-large"] = true
		// At long RTTs one static-large stream is limited by credit renewal
		// (one grant per RTT), not by the link, so the floor follows the model.
		streamCap := 0.70 * experiment.CalibrationTargets(profile, minWindow, maxWindow,
			frame, flow.DefaultConfig().UpdateThreshold)["static-large"]
		cfg.LinkFloorMbps["static-large"] = profile.BandwidthMbit * 0.70
		cfg.StreamFloorCapMbps["static-large"] = streamCap
		cfg.MinGoodputMbps["static-large"] = min(profile.BandwidthMbit*0.70, streamCap)
	}
	return cfg
}

func applyScenarioCriteria(cfg *criteriaConfig, scenario *workload.Scenario, maxWindow, budget uint64) {
	if !scenarioCanContend(scenario, maxWindow, budget) {
		cfg.RequireContention["static-large"] = false
	}
	if goodputTask(scenario) == "" {
		cfg.MinGoodputMbps = make(map[string]float64)
		cfg.ExpectedGoodputMbps = make(map[string]float64)
		return
	}
	// The floor is checked on one task, but concurrent bulk streams share the shaped link.
	if shares := bulkTaskCount(scenario); shares > 1 {
		for policy, floor := range cfg.MinGoodputMbps {
			link, hasLink := cfg.LinkFloorMbps[policy]
			streamCap, hasCap := cfg.StreamFloorCapMbps[policy]
			if !hasLink || !hasCap {
				cfg.MinGoodputMbps[policy] = floor / float64(shares)
				continue
			}
			cfg.MinGoodputMbps[policy] = min(link/float64(shares), streamCap)
		}
	}
}

func bulkTaskCount(scenario *workload.Scenario) int {
	count := 0
	for _, task := range scenario.Tasks {
		if task.Kind == workload.KindBulk {
			count++
		}
	}
	return count
}

func scenarioCanContend(scenario *workload.Scenario, maxWindow, budget uint64) bool {
	counts := map[string]uint64{"agent": 0, "gateway": 0}
	for _, task := range scenario.Tasks {
		switch task.Kind {
		case workload.KindBulk, workload.KindSlowDownload, workload.KindRequests,
			workload.KindInteractive, workload.KindSSH:
			counts["agent"]++
		case workload.KindUpload, workload.KindSink, workload.KindBursty:
			counts["gateway"]++
		}
	}
	for _, count := range counts {
		if count > 1 && count*maxWindow >= budget {
			return true
		}
	}
	return false
}

func parsePolicies(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	seen := make(map[string]bool, len(parts))
	allowed := map[string]bool{
		"static-small": true, "static-large": true, "growth-only": true, "adaptive": true,
	}
	policies := make([]string, 0, len(parts))
	for _, part := range parts {
		policy := strings.TrimSpace(part)
		if !allowed[policy] || seen[policy] || strings.ContainsAny(policy, "/\\. \t\r\n") {
			return nil, fmt.Errorf("labrun: unsafe or duplicate policy %q", policy)
		}
		seen[policy] = true
		policies = append(policies, policy)
	}
	if len(policies) == 0 {
		return nil, errors.New("labrun: no policies")
	}
	return policies, nil
}

func ensureOutputPath(base, output string) error {
	base, err := filepath.Abs(base)
	if err != nil {
		return err
	}
	output, err = filepath.Abs(output)
	if err != nil {
		return err
	}
	relative, err := filepath.Rel(base, output)
	if err != nil {
		return err
	}
	if relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return errors.New("labrun: output must remain under experiments/out so generated SSH keys stay ignored")
	}
	return nil
}

func goodputTask(scenario *workload.Scenario) string {
	for _, task := range scenario.Tasks {
		if task.Kind == workload.KindBulk {
			return task.Name
		}
	}
	return ""
}

func parseSize(raw string) (uint64, error) {
	var size cli.ByteSize
	if err := size.Set(raw); err != nil {
		return 0, err
	}
	return uint64(size), nil
}

func resolveExecutable(root, path string) string {
	if filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(root, path)
}

func inputFingerprint(config experiment.LabConfig, policies []string, mode string,
	seed uint64, requireBinaries bool) (string, error) {
	files := map[string]string{
		"scenario":     config.ScenarioPath,
		"profile":      config.ProfilePath,
		"warmup":       config.WarmupScenarioPath,
		"setup-script": filepath.Join(config.RepoRoot, "experiments", "netns", "setup.sh"),
		"netem-script": filepath.Join(config.RepoRoot, "experiments", "scripts", "netem.sh"),
	}
	for _, name := range []string{
		"agent", "gateway", "workload", "demo-server", "slow-sink", "socks5-connect", "tcpcheck",
	} {
		path := filepath.Join(config.BinDir, name)
		if _, err := os.Stat(path); err == nil {
			files["binary-"+name] = path
		} else if requireBinaries {
			return "", err
		}
	}
	for name, path := range map[string]string{
		"ssh": config.SSHPath, "ssh-keygen": config.SSHKeygenPath, "sshd": config.SSHDPath,
	} {
		if _, err := os.Stat(path); err == nil {
			files["tool-"+name] = path
		} else if requireBinaries {
			return "", err
		}
	}
	if requireBinaries {
		for name, path := range map[string]string{
			"machine-id": "/etc/machine-id", "kernel": "/proc/sys/kernel/osrelease",
		} {
			if _, err := os.Stat(path); err == nil {
				files[name] = path
			}
		}
	}
	values := map[string]string{
		"mode": mode, "policies": strings.Join(policies, ","), "seed": strconv.FormatUint(seed, 10),
		"lab-user": config.LabUser, "budget": config.Budget,
		"min-window": config.MinWindow, "max-window": config.MaxWindow,
		"frame": config.FrameSize, "socket-buffer": strconv.Itoa(config.SocketBuffer),
		"idle-timeout": config.IdleTimeout.String(), "slow-delay": config.MinSlowDelay.String(),
		"slow-rtt-factor": formatFloat(config.SlowRTTFactor), "growth-gate": strconv.Itoa(config.GrowthGate),
		"cpu-interval": config.CPUInterval.String(), "cpu-threshold": formatFloat(config.CPUThreshold),
		"settle-duration": config.SettleDuration.String(),
		"max-high-cpu":    formatFloat(config.MaxHighCPUFraction),
		"goodput-task":    config.GoodputTask, "goodput-tolerance": formatFloat(config.GoodputTolerance),
		"target-host": config.TargetHost, "gateway-host": config.GatewayHost,
	}
	// The harness generates the target sshd configuration, so no binary hash covers it.
	sshdConfig, err := experiment.SSHDConfigTemplate()
	if err != nil {
		return "", err
	}
	values["sshd-config"] = sshdConfig
	for _, policy := range policies {
		values["contention-"+policy] = strconv.FormatBool(config.RequireContention[policy])
		values["minimum-goodput-"+policy] = formatFloat(config.MinGoodputMbps[policy])
		values["expected-goodput-"+policy] = formatFloat(config.ExpectedGoodputMbps[policy])
	}
	return experiment.FingerprintInputs(files, values)
}

func formatFloat(value float64) string {
	return strconv.FormatFloat(value, 'g', -1, 64)
}
