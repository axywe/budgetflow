package experiment

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/clawud/budgetflow/internal/analysis"
	"github.com/clawud/budgetflow/internal/workload"
)

const (
	agentNamespace   = "ns-agent"
	gatewayNamespace = "ns-gateway"
	targetNamespace  = "ns-target"
	sshPort          = 2222
)

type tunnelFileSet struct {
	AgentEvents   string
	GatewayEvents string
	AgentStatus   string
	GatewayStatus string
	AgentStderr   string
	GatewayStderr string
	TLSDir        string
}

func tunnelFiles(runDir, prefix string) tunnelFileSet {
	return tunnelFileSet{
		AgentEvents:   filepath.Join(runDir, prefix+"agent.jsonl"),
		GatewayEvents: filepath.Join(runDir, prefix+"gateway.jsonl"),
		AgentStatus:   filepath.Join(runDir, prefix+"agent-status.jsonl"),
		GatewayStatus: filepath.Join(runDir, prefix+"gateway-status.jsonl"),
		AgentStderr:   filepath.Join(runDir, prefix+"agent.stderr.log"),
		GatewayStderr: filepath.Join(runDir, prefix+"gateway.stderr.log"),
		TLSDir:        filepath.Join(runDir, prefix+"tls"),
	}
}

// Lab executes planned runs on the Linux namespace testbed.
type Lab struct {
	Config   LabConfig
	Executor Executor
}

// Preflight checks requirements without modifying network state.
func (l *Lab) Preflight(ctx context.Context) error {
	if runtime.GOOS != "linux" {
		return errors.New("experiment: lab runs require Linux")
	}
	if err := l.Config.Validate(); err != nil {
		return err
	}
	executor := l.executor()
	for _, spec := range []CommandSpec{
		{Name: "sudo", Args: []string{"-n", "true"}},
		{Name: "ip", Args: []string{"-V"}},
		{Name: "tc", Args: []string{"-V"}},
		{Name: "modinfo", Args: []string{"sch_netem"}},
	} {
		if err := executor.Run(ctx, spec); err != nil {
			return fmt.Errorf("experiment: preflight %s: %w", spec.Name, err)
		}
	}
	if _, err := readCPUStat("/proc/stat"); err != nil {
		return fmt.Errorf("experiment: CPU sampling: %w", err)
	}
	return nil
}

// Run executes one attempt and updates its manifest. Invalid measured data is
// a normal result; infrastructure failure is returned as an error.
func (l *Lab) Run(ctx context.Context, run Run) (Result, error) {
	manifest := NewManifest(run)
	if err := WriteManifest(run.Dir, manifest); err != nil {
		return Result{}, err
	}
	report, err := l.runAttempt(ctx, run)
	manifest.FinishedAt = time.Now().UTC().Format(time.RFC3339Nano)
	var gateError string
	if len(report.Issues) > 0 {
		codes := make([]string, 0, len(report.Issues))
		for _, issue := range report.Issues {
			codes = append(codes, issue.Code)
		}
		gateError = fmt.Sprintf("%d validity gates failed: %s", len(codes), strings.Join(codes, ", "))
	}
	if err != nil {
		manifest.Status = StatusError
		manifest.Error = err.Error()
		if gateError != "" {
			manifest.Error += "; " + gateError
		}
		_ = WriteManifest(run.Dir, manifest)
		return Result{Status: StatusError, Error: manifest.Error}, err
	}
	if report.Valid {
		manifest.Status = StatusValid
	} else {
		manifest.Status = StatusInvalid
		manifest.Error = gateError
	}
	if err := WriteManifest(run.Dir, manifest); err != nil {
		return Result{}, err
	}
	return Result{Status: manifest.Status, Error: manifest.Error}, nil
}

func (l *Lab) runAttempt(ctx context.Context, run Run) (analysis.Report, error) {
	cfg := l.Config
	if err := cfg.Validate(); err != nil {
		return analysis.Report{}, err
	}
	for name, source := range map[string]string{
		"input-scenario.json": cfg.ScenarioPath,
		"input-profile.json":  cfg.ProfilePath,
		"input-warmup.json":   cfg.WarmupScenarioPath,
	} {
		if err := copyFile(source, filepath.Join(run.Dir, name)); err != nil {
			return analysis.Report{}, err
		}
	}
	if err := writeJSON(filepath.Join(run.Dir, "input-config.json"), cfg); err != nil {
		return analysis.Report{}, err
	}
	executor := l.executor()
	if err := prepareSSHFixtures(); err != nil {
		return analysis.Report{}, err
	}
	defer cleanupSSHFixtures()

	assets, err := PrepareSSHAssets(ctx, filepath.Join(run.Dir, "ssh"), cfg.TargetHost, sshPort,
		cfg.LabUser, func(ctx context.Context, _ string, args ...string) error {
			return executor.Run(ctx, CommandSpec{
				Name: cfg.SSHKeygenPath, Args: args, Dir: cfg.RepoRoot,
				StdoutPath: filepath.Join(run.Dir, "ssh-keygen.stdout.log"),
				StderrPath: filepath.Join(run.Dir, "ssh-keygen.stderr.log"),
			})
		})
	if err != nil {
		return analysis.Report{}, err
	}
	if err := executor.Run(ctx, CommandSpec{
		Name: "sudo", Args: []string{"-n", cfg.SSHDPath, "-t", "-f", assets.Config},
		StdoutPath: filepath.Join(run.Dir, "sshd-check.stdout.log"),
		StderrPath: filepath.Join(run.Dir, "sshd-check.stderr.log"),
	}); err != nil {
		return analysis.Report{}, fmt.Errorf("experiment: validate sshd config: %w", err)
	}

	setup := filepath.Join(cfg.RepoRoot, "experiments", "netns", "setup.sh")
	netem := filepath.Join(cfg.RepoRoot, "experiments", "scripts", "netem.sh")
	// Bottleneck counters (sent, dropped, overlimits, backlog) are cumulative
	// since the qdisc was applied and include warm-up, so they are read just
	// before and just after the measured workload; the difference is the
	// measured phase.
	readBottleneck := func(phase string) error {
		for _, shape := range []struct {
			namespace string
			iface     string
		}{
			{agentNamespace, "veth-agent"},
			{gatewayNamespace, "veth-gw"},
		} {
			spec, err := NamespaceRootCommand(shape.namespace, netem, "stats", shape.iface)
			if err != nil {
				return err
			}
			if err := executor.Run(ctx, loggedCommand(run.Dir, "qdisc-"+phase+"-"+shape.namespace, spec)); err != nil {
				return err
			}
		}
		return nil
	}
	if err := executor.Run(ctx, loggedCommand(run.Dir, "namespace-down-before",
		CommandSpec{Name: "sudo", Args: []string{"-n", setup, "down"}, Dir: cfg.RepoRoot})); err != nil {
		return analysis.Report{}, err
	}
	if err := executor.Run(ctx, loggedCommand(run.Dir, "namespace-up",
		CommandSpec{Name: "sudo", Args: []string{"-n", setup, "up"}, Dir: cfg.RepoRoot})); err != nil {
		return analysis.Report{}, err
	}
	namespacesUp := true
	defer func() {
		if namespacesUp {
			_ = executor.Run(context.Background(), loggedCommand(run.Dir, "namespace-down-deferred",
				CommandSpec{Name: "sudo", Args: []string{"-n", setup, "down"}, Dir: cfg.RepoRoot}))
		}
	}()

	for _, shape := range []struct {
		namespace string
		iface     string
	}{
		{agentNamespace, "veth-agent"},
		{gatewayNamespace, "veth-gw"},
	} {
		spec, err := NamespaceRootCommand(shape.namespace, netem, "apply", shape.iface, cfg.ProfilePath)
		if err != nil {
			return analysis.Report{}, err
		}
		if err := executor.Run(ctx, loggedCommand(run.Dir, "shape-"+shape.namespace, spec)); err != nil {
			return analysis.Report{}, err
		}
	}

	var processes []Process
	stopped := false
	defer func() {
		if !stopped {
			_ = stopProcesses(processes, cfg.StopTimeout)
		}
	}()
	start := func(name string, spec CommandSpec) (Process, error) {
		spec = loggedCommand(run.Dir, name, spec)
		process, err := executor.Start(spec)
		if err != nil {
			return nil, err
		}
		processes = append(processes, process)
		return process, nil
	}

	var targetProcesses []Process
	demoSpec, _ := NamespaceCommand(targetNamespace, cfg.LabUser,
		filepath.Join(cfg.BinDir, "demo-server"), "-listen", cfg.TargetHost+":9080")
	process, err := start("demo-server", demoSpec)
	if err != nil {
		return analysis.Report{}, err
	}
	targetProcesses = append(targetProcesses, process)
	slowSpec, _ := NamespaceCommand(targetNamespace, cfg.LabUser,
		filepath.Join(cfg.BinDir, "slow-sink"), "-listen", cfg.TargetHost+":9101",
		"-control", cfg.TargetHost+":9102", "-chunk", "16384", "-delay", "50ms")
	process, err = start("slow-sink", slowSpec)
	if err != nil {
		return analysis.Report{}, err
	}
	targetProcesses = append(targetProcesses, process)
	fastSpec, _ := NamespaceCommand(targetNamespace, cfg.LabUser,
		filepath.Join(cfg.BinDir, "slow-sink"), "-listen", cfg.TargetHost+":9103",
		"-chunk", "16384", "-delay", "0s")
	process, err = start("fast-sink", fastSpec)
	if err != nil {
		return analysis.Report{}, err
	}
	targetProcesses = append(targetProcesses, process)
	sshdSpec, _ := NamespaceRootCommand(targetNamespace, cfg.SSHDPath, "-D", "-e", "-f", assets.Config)
	process, err = start("sshd", sshdSpec)
	if err != nil {
		return analysis.Report{}, err
	}
	targetProcesses = append(targetProcesses, process)
	for _, target := range []string{cfg.TargetHost + ":9080", cfg.TargetHost + ":9101", cfg.TargetHost + ":9102", cfg.TargetHost + ":9103", cfg.TargetHost + ":2222"} {
		if err := l.waitTCP(ctx, run.Dir, targetNamespace, target); err != nil {
			return analysis.Report{}, err
		}
	}

	warmupProcesses, err := l.startTunnel(ctx, executor, run, tunnelFiles(run.Dir, "warmup-"), start)
	if err != nil {
		return analysis.Report{}, err
	}

	if err := l.runWorkload(ctx, executor, run, assets, cfg.WarmupScenarioPath,
		filepath.Join(run.Dir, "warmup-records.jsonl"), "warmup"); err != nil {
		return analysis.Report{}, fmt.Errorf("experiment: warm-up: %w", err)
	}
	if err := waitContext(ctx, cfg.SettleDuration); err != nil {
		return analysis.Report{}, err
	}
	if err := stopProcesses(warmupProcesses, cfg.StopTimeout); err != nil {
		return analysis.Report{}, fmt.Errorf("experiment: stop warm-up tunnel: %w", err)
	}

	measuredProcesses, err := l.startTunnel(ctx, executor, run, tunnelFiles(run.Dir, ""), start)
	if err != nil {
		return analysis.Report{}, err
	}

	// Read from outside the measured processes, so their binaries stay identical.
	rssNames := rssTargets(cfg.BinDir)
	if err := WriteRSSBaseline(filepath.Join(run.Dir, "rss-baseline.json"), rssNames); err != nil {
		return analysis.Report{}, err
	}

	if err := readBottleneck("before"); err != nil {
		return analysis.Report{}, err
	}
	sampleCtx, cancelSamplers := context.WithCancel(ctx)
	cpuDone := make(chan error, 1)
	rssDone := make(chan error, 1)
	go func() {
		cpuDone <- SampleCPU(sampleCtx, filepath.Join(run.Dir, "cpu.jsonl"), cfg.CPUInterval)
	}()
	go func() {
		rssDone <- SampleRSS(sampleCtx, filepath.Join(run.Dir, "rss.jsonl"), cfg.CPUInterval, rssNames)
	}()
	workloadErr := l.runWorkload(ctx, executor, run, assets, cfg.ScenarioPath,
		filepath.Join(run.Dir, "records.jsonl"), "workload")
	cancelSamplers()
	bottleneckErr := readBottleneck("after")
	cpuErr := <-cpuDone
	rssErr := <-rssDone
	if err := waitContext(ctx, cfg.SettleDuration); err != nil {
		return analysis.Report{}, err
	}

	stopErr := errors.Join(
		stopProcesses(measuredProcesses, cfg.StopTimeout),
		stopProcesses(targetProcesses, cfg.StopTimeout),
	)
	stopped = true
	if err := executor.Run(ctx, loggedCommand(run.Dir, "namespace-down",
		CommandSpec{Name: "sudo", Args: []string{"-n", setup, "down"}, Dir: cfg.RepoRoot})); err != nil {
		return analysis.Report{}, err
	}
	namespacesUp = false
	if cpuErr != nil {
		return analysis.Report{}, fmt.Errorf("experiment: CPU sampling: %w", cpuErr)
	}
	if bottleneckErr != nil {
		return analysis.Report{}, fmt.Errorf("experiment: bottleneck counters: %w", bottleneckErr)
	}
	if rssErr != nil {
		return analysis.Report{}, fmt.Errorf("experiment: RSS sampling: %w", rssErr)
	}
	if workloadErr != nil {
		if _, err := os.Stat(filepath.Join(run.Dir, "records.jsonl")); err != nil {
			return analysis.Report{}, fmt.Errorf("experiment: workload: %w", workloadErr)
		}
	}
	report, checkErr := l.checkRun(run)
	if stopErr != nil {
		return report, errors.Join(fmt.Errorf("experiment: stop processes: %w", stopErr), checkErr)
	}
	return report, checkErr
}

func (l *Lab) startTunnel(ctx context.Context, executor Executor, run Run, files tunnelFileSet,
	start func(string, CommandSpec) (Process, error)) ([]Process, error) {
	cfg := l.Config
	prefix := strings.TrimSuffix(filepath.Base(files.AgentEvents), "agent.jsonl")
	gatewayArgs := []string{
		"-listen", cfg.GatewayHost + ":8443",
		"-tls-dir", files.TLSDir,
		"-policy", run.Policy,
		"-events", files.GatewayEvents,
		"-status", "1s",
	}
	gatewayArgs = append(gatewayArgs, cfg.flowArgs()...)
	gatewaySpec, err := NamespaceCommand(gatewayNamespace, cfg.LabUser,
		filepath.Join(cfg.BinDir, "gateway"), gatewayArgs...)
	if err != nil {
		return nil, err
	}
	gatewaySpec.StdoutPath = files.GatewayStatus
	gatewaySpec.StderrPath = files.GatewayStderr
	gatewayProcess, err := start(prefix+"gateway", gatewaySpec)
	if err != nil {
		return nil, err
	}
	if err := l.waitTCP(ctx, run.Dir, agentNamespace, cfg.GatewayHost+":8443"); err != nil {
		return nil, err
	}
	cert := filepath.Join(files.TLSDir, "gateway-cert.pem")
	if err := waitForFile(ctx, cert, cfg.StartTimeout); err != nil {
		return nil, err
	}

	agentArgs := []string{
		"-listen", "127.0.0.1:1080",
		"-gateway", cfg.GatewayHost + ":8443",
		"-ca", cert,
		"-server-name", "localhost",
		"-policy", run.Policy,
		"-events", files.AgentEvents,
		"-status", "1s",
	}
	agentArgs = append(agentArgs, cfg.flowArgs()...)
	agentSpec, err := NamespaceCommand(agentNamespace, cfg.LabUser,
		filepath.Join(cfg.BinDir, "agent"), agentArgs...)
	if err != nil {
		return nil, err
	}
	agentSpec.StdoutPath = files.AgentStatus
	agentSpec.StderrPath = files.AgentStderr
	agentProcess, err := start(prefix+"agent", agentSpec)
	if err != nil {
		return nil, err
	}
	if err := l.waitTCP(ctx, run.Dir, agentNamespace, "127.0.0.1:1080"); err != nil {
		return nil, err
	}
	return []Process{gatewayProcess, agentProcess}, nil
}

func (l *Lab) runWorkload(ctx context.Context, executor Executor, run Run, assets SSHAssets,
	scenarioPath, recordsPath, logName string) error {
	cfg := l.Config
	scenario, err := workload.LoadScenario(scenarioPath)
	if err != nil {
		return err
	}
	timeout := time.Duration(scenario.Duration) + 30*time.Second
	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	args := []string{
		"-scenario", scenarioPath,
		"-proxy", "127.0.0.1:1080",
		"-target-host", cfg.TargetHost,
		"-policy", run.Policy,
		"-records", recordsPath,
		"-ssh", cfg.SSHPath,
		"-ssh-proxy-command", filepath.Join(cfg.BinDir, "socks5-connect"),
		"-ssh-identity", assets.ClientKey,
		"-ssh-known-hosts", assets.KnownHosts,
		"-ssh-user", cfg.LabUser,
	}
	spec, err := NamespaceCommand(agentNamespace, cfg.LabUser,
		filepath.Join(cfg.BinDir, "workload"), args...)
	if err != nil {
		return err
	}
	return executor.Run(runCtx, loggedCommand(run.Dir, logName, spec))
}

func (l *Lab) waitTCP(ctx context.Context, runDir, namespace, address string) error {
	cfg := l.Config
	spec, err := NamespaceCommand(namespace, cfg.LabUser,
		filepath.Join(cfg.BinDir, "tcpcheck"),
		"-address", address, "-timeout", cfg.StartTimeout.String())
	if err != nil {
		return err
	}
	return l.executor().Run(ctx, loggedCommand(runDir, "wait-"+namespace+"-"+sanitizeAddress(address), spec))
}

func (l *Lab) checkRun(run Run) (analysis.Report, error) {
	open := func(name string) (*os.File, error) { return os.Open(filepath.Join(run.Dir, name)) }
	recordFile, err := open("records.jsonl")
	if err != nil {
		return analysis.Report{}, err
	}
	records, err := analysis.LoadRecords(recordFile)
	_ = recordFile.Close()
	if err != nil {
		return analysis.Report{}, err
	}
	var eventReaders []io.Reader
	var eventFiles []*os.File
	for _, name := range []string{"agent.jsonl", "gateway.jsonl"} {
		file, err := open(name)
		if err != nil {
			return analysis.Report{}, err
		}
		eventFiles = append(eventFiles, file)
		eventReaders = append(eventReaders, file)
	}
	events, err := analysis.LoadEvents(eventReaders...)
	for _, file := range eventFiles {
		_ = file.Close()
	}
	if err != nil {
		return analysis.Report{}, err
	}
	cpuFile, err := open("cpu.jsonl")
	if err != nil {
		return analysis.Report{}, err
	}
	cpu, err := analysis.LoadCPU(cpuFile)
	_ = cpuFile.Close()
	if err != nil {
		return analysis.Report{}, err
	}
	scenario, err := workload.LoadScenario(l.Config.ScenarioPath)
	if err != nil {
		return analysis.Report{}, err
	}
	agentStatus, err := loadStatus(filepath.Join(run.Dir, "agent-status.jsonl"))
	if err != nil {
		return analysis.Report{}, err
	}
	gatewayStatus, err := loadStatus(filepath.Join(run.Dir, "gateway-status.jsonl"))
	if err != nil {
		return analysis.Report{}, err
	}
	tolerance := l.Config.GoodputTolerance
	if tolerance <= 0 {
		tolerance = 0.20
	}
	cpuThreshold := l.Config.CPUThreshold
	if cpuThreshold <= 0 {
		cpuThreshold = 80
	}
	maxHighCPU := l.Config.MaxHighCPUFraction
	if maxHighCPU <= 0 {
		maxHighCPU = 0.10
	}
	report := analysis.CheckPilot(analysis.Input{
		Scenario: scenario, Records: records, Events: events, CPU: cpu,
		AgentStatus: &agentStatus, GatewayStatus: &gatewayStatus,
	}, analysis.Criteria{
		RequireConnectionContention:  l.Config.RequireContention[run.Policy],
		MinOperationSuccessRatio:     1,
		GoodputTask:                  l.Config.GoodputTask,
		MinGoodputBitsPerSecond:      l.Config.MinGoodputMbps[run.Policy] * 1_000_000,
		ExpectedGoodputBitsPerSecond: l.Config.ExpectedGoodputMbps[run.Policy] * 1_000_000,
		GoodputToleranceFraction:     tolerance,
		RequireCPUSamples:            true,
		CPUThresholdPercent:          cpuThreshold,
		MaxHighCPUFraction:           maxHighCPU,
	})
	if err := writeJSON(filepath.Join(run.Dir, "runcheck.json"), report); err != nil {
		return report, err
	}
	metrics, err := analysis.AnalyzeRun(analysis.MetricInput{
		Scenario: scenario, Records: records, Events: events,
		MemoryBudget: l.Config.MemoryBudgetBytes,
		AgentStatus:  &agentStatus, GatewayStatus: &gatewayStatus,
	})
	if err != nil {
		return report, err
	}
	if err := writeJSON(filepath.Join(run.Dir, "analysis.json"), metrics); err != nil {
		return report, err
	}
	return report, nil
}

func (l *Lab) executor() Executor {
	if l.Executor != nil {
		return l.Executor
	}
	return OSExecutor{}
}

func loggedCommand(runDir, name string, spec CommandSpec) CommandSpec {
	if spec.StdoutPath == "" {
		spec.StdoutPath = filepath.Join(runDir, name+".stdout.log")
	}
	if spec.StderrPath == "" {
		spec.StderrPath = filepath.Join(runDir, name+".stderr.log")
	}
	return spec
}

func stopProcesses(processes []Process, timeout time.Duration) error {
	var errs []error
	for i := len(processes) - 1; i >= 0; i-- {
		if err := processes[i].Stop(timeout); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func waitForFile(ctx context.Context, path string, timeout time.Duration) error {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(path); err == nil {
			return nil
		} else if !os.IsNotExist(err) {
			return err
		}
		select {
		case <-waitCtx.Done():
			return fmt.Errorf("experiment: wait for %s: %w", path, waitCtx.Err())
		case <-ticker.C:
		}
	}
}

func waitContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func prepareSSHFixtures() error {
	if err := os.RemoveAll("/tmp/budgetflow-testdir"); err != nil {
		return err
	}
	if err := os.MkdirAll("/tmp/budgetflow-testdir/sub", 0o755); err != nil {
		return err
	}
	for i, path := range []string{
		"/tmp/budgetflow-testdir/a", "/tmp/budgetflow-testdir/b",
		"/tmp/budgetflow-testdir/sub/c", "/tmp/budgetflow-testdir/sub/d",
	} {
		if err := os.WriteFile(path, []byte(strconv.Itoa(i)+"\n"), 0o644); err != nil {
			return err
		}
	}
	return os.WriteFile("/tmp/budgetflow-small-file", []byte("budgetflow-small-file\n"), 0o644)
}

func cleanupSSHFixtures() {
	_ = os.RemoveAll("/tmp/budgetflow-testdir")
	_ = os.Remove("/tmp/budgetflow-small-file")
}

func sanitizeAddress(address string) string {
	result := make([]byte, 0, len(address))
	for i := 0; i < len(address); i++ {
		c := address[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			result = append(result, c)
		} else {
			result = append(result, '-')
		}
	}
	return string(result)
}

func loadStatus(path string) (analysis.StatusSnapshot, error) {
	file, err := os.Open(path)
	if err != nil {
		return analysis.StatusSnapshot{}, err
	}
	defer file.Close()
	return analysis.LoadStatus(file)
}

func writeJSON(path string, value any) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(value); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func copyFile(source, destination string) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := os.OpenFile(destination, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(output, input); err != nil {
		_ = output.Close()
		return err
	}
	return output.Close()
}
