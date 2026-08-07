package experiment

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// CommandSpec is one command without shell interpretation.
type CommandSpec struct {
	Name       string
	Args       []string
	Dir        string
	StdoutPath string
	StderrPath string
	Env        []string
}

// LabConfig is everything needed to execute one run on the Linux lab.
type LabConfig struct {
	RepoRoot           string
	BinDir             string
	OutputRoot         string
	ScenarioPath       string
	ProfilePath        string
	WarmupScenarioPath string
	LabUser            string
	SSHDPath           string
	SSHPath            string
	SSHKeygenPath      string

	Budget            string
	MemoryBudgetBytes uint64
	MinWindow         string
	MaxWindow         string
	FrameSize         string
	SocketBuffer      int

	IdleTimeout   time.Duration
	MinSlowDelay  time.Duration
	SlowRTTFactor float64
	GrowthGate    int

	CPUInterval    time.Duration
	StartTimeout   time.Duration
	StopTimeout    time.Duration
	SettleDuration time.Duration

	TargetHost  string
	GatewayHost string

	RequireContention   map[string]bool
	GoodputTask         string
	MinGoodputMbps      map[string]float64
	ExpectedGoodputMbps map[string]float64
	GoodputTolerance    float64
	CPUThreshold        float64
	MaxHighCPUFraction  float64
}

// SSHAssets are generated inside one ignored attempt directory.
type SSHAssets struct {
	ClientKey      string
	ClientPublic   string
	HostKey        string
	HostPublic     string
	AuthorizedKeys string
	KnownHosts     string
	Config         string
}

// Validate checks the paths and values that are independent of the lab state.
func (c LabConfig) Validate() error {
	if c.RepoRoot == "" || c.BinDir == "" || c.OutputRoot == "" ||
		c.ScenarioPath == "" || c.ProfilePath == "" || c.WarmupScenarioPath == "" ||
		!safeSSHUser(c.LabUser) || net.ParseIP(c.TargetHost) == nil || net.ParseIP(c.GatewayHost) == nil ||
		c.Budget == "" || c.MemoryBudgetBytes == 0 || c.MinWindow == "" || c.MaxWindow == "" || c.FrameSize == "" ||
		c.SocketBuffer <= 0 || c.CPUInterval <= 0 || c.StartTimeout <= 0 || c.StopTimeout <= 0 ||
		c.SettleDuration <= 0 || c.IdleTimeout <= 0 || c.MinSlowDelay <= 0 ||
		c.SlowRTTFactor <= 0 || c.GrowthGate < 1 {
		return errors.New("experiment: incomplete lab configuration")
	}
	for _, path := range []string{
		c.ScenarioPath,
		c.ProfilePath,
		c.WarmupScenarioPath,
		filepath.Join(c.RepoRoot, "experiments", "netns", "setup.sh"),
		filepath.Join(c.RepoRoot, "experiments", "scripts", "netem.sh"),
		filepath.Join(c.BinDir, "agent"),
		filepath.Join(c.BinDir, "gateway"),
		filepath.Join(c.BinDir, "workload"),
		filepath.Join(c.BinDir, "demo-server"),
		filepath.Join(c.BinDir, "slow-sink"),
		filepath.Join(c.BinDir, "socks5-connect"),
		filepath.Join(c.BinDir, "tcpcheck"),
		c.SSHDPath,
		c.SSHPath,
		c.SSHKeygenPath,
	} {
		if _, err := os.Stat(path); err != nil {
			return fmt.Errorf("experiment: required path %q: %w", path, err)
		}
	}
	return nil
}

func (c LabConfig) flowArgs() []string {
	return []string{
		"-budget", c.Budget,
		"-min-window", c.MinWindow,
		"-max-window", c.MaxWindow,
		"-frame", c.FrameSize,
		"-socket-buffer", strconv.Itoa(c.SocketBuffer),
		"-idle-timeout", c.IdleTimeout.String(),
		"-slow-delay", c.MinSlowDelay.String(),
		"-slow-rtt-factor", strconv.FormatFloat(c.SlowRTTFactor, 'g', -1, 64),
		"-growth-gate", strconv.Itoa(c.GrowthGate),
	}
}

// NamespaceCommand runs an ordinary process in ns after dropping back to user.
func NamespaceCommand(namespace, user, executable string, args ...string) (CommandSpec, error) {
	if !safeName(namespace) || !safeSSHUser(user) || executable == "" {
		return CommandSpec{}, errors.New("experiment: unsafe namespace command")
	}
	commandArgs := []string{"-n", "ip", "netns", "exec", namespace,
		"sudo", "-n", "-u", user, "--", executable}
	commandArgs = append(commandArgs, args...)
	return CommandSpec{Name: "sudo", Args: commandArgs}, nil
}

// NamespaceRootCommand runs the isolated target sshd without dropping root.
func NamespaceRootCommand(namespace, executable string, args ...string) (CommandSpec, error) {
	if !safeName(namespace) || executable == "" {
		return CommandSpec{}, errors.New("experiment: unsafe namespace root command")
	}
	commandArgs := []string{"-n", "ip", "netns", "exec", namespace, executable}
	commandArgs = append(commandArgs, args...)
	return CommandSpec{Name: "sudo", Args: commandArgs}, nil
}

// PrepareSSHAssets generates one client key, one host key and their pinned
// configuration in dir. runner normally invokes OpenSSH ssh-keygen.
func PrepareSSHAssets(ctx context.Context, dir, host string, port int, user string,
	runner func(context.Context, string, ...string) error) (SSHAssets, error) {
	if runner == nil || net.ParseIP(host) == nil || port <= 0 || port > 65535 || !safeSSHUser(user) {
		return SSHAssets{}, errors.New("experiment: invalid SSH asset parameters")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return SSHAssets{}, err
	}
	assets := SSHAssets{
		ClientKey:      filepath.Join(dir, "client_ed25519"),
		ClientPublic:   filepath.Join(dir, "client_ed25519.pub"),
		HostKey:        filepath.Join(dir, "host_ed25519"),
		HostPublic:     filepath.Join(dir, "host_ed25519.pub"),
		AuthorizedKeys: filepath.Join(dir, "authorized_keys"),
		KnownHosts:     filepath.Join(dir, "known_hosts"),
		Config:         filepath.Join(dir, "sshd_config"),
	}
	for _, path := range []string{assets.ClientKey, assets.HostKey} {
		if _, err := os.Stat(path); err == nil {
			return SSHAssets{}, fmt.Errorf("experiment: refusing to replace existing SSH key %q", path)
		} else if !os.IsNotExist(err) {
			return SSHAssets{}, err
		}
	}
	for _, path := range []string{assets.ClientKey, assets.HostKey} {
		if err := runner(ctx, "ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", path); err != nil {
			return SSHAssets{}, fmt.Errorf("experiment: generate %s: %w", filepath.Base(path), err)
		}
		if err := os.Chmod(path, 0o600); err != nil {
			return SSHAssets{}, err
		}
	}
	clientPublic, err := os.ReadFile(assets.ClientPublic)
	if err != nil {
		return SSHAssets{}, err
	}
	if err := os.WriteFile(assets.AuthorizedKeys, clientPublic, 0o600); err != nil {
		return SSHAssets{}, err
	}
	hostPublic, err := os.ReadFile(assets.HostPublic)
	if err != nil {
		return SSHAssets{}, err
	}
	knownHosts, err := KnownHostsFromPublicKey(string(hostPublic), host, port)
	if err != nil {
		return SSHAssets{}, err
	}
	if err := os.WriteFile(assets.KnownHosts, []byte(knownHosts), 0o600); err != nil {
		return SSHAssets{}, err
	}
	config, err := SSHDConfig(SSHDOptions{
		ListenAddress: host, Port: port, User: user, HostKey: assets.HostKey,
		AuthorizedKeys: assets.AuthorizedKeys, PidFile: filepath.Join(dir, "sshd.pid"),
	})
	if err != nil {
		return SSHAssets{}, err
	}
	if err := os.WriteFile(assets.Config, []byte(config), 0o600); err != nil {
		return SSHAssets{}, err
	}
	return assets, nil
}
