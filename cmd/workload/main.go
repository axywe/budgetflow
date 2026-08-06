// Command workload drives the application load of the experiments through the
// tunnel. One scenario file describes what traffic exists and when; running it
// once per policy with the same seed is what makes two runs comparable.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/clawud/budgetflow/internal/workload"
)

// errRunFailed reports a run that produced no usable measurement.
var errRunFailed = errors.New("workload: no operation completed")

type options struct {
	scenario   string
	proxy      string
	records    string
	policy     string
	targetHost string
	seed       int64
	timeout    time.Duration
	summary    bool

	sshExecutable   string
	sshProxyCommand string
	sshIdentity     string
	sshKnownHosts   string
	sshUser         string
}

func main() {
	var o options
	flag.StringVar(&o.scenario, "scenario", "", "scenario file to execute")
	flag.StringVar(&o.proxy, "proxy", "127.0.0.1:1080",
		"SOCKS5 address of the agent; empty dials the targets directly")
	flag.StringVar(&o.records, "records", "", "write the operation records to this file")
	flag.StringVar(&o.policy, "policy", "", "policy label stored with every record")
	flag.StringVar(&o.targetHost, "target-host", "",
		"repoint every task at this host, keeping the port from the scenario")
	flag.Int64Var(&o.seed, "seed", -1, "override the scenario seed; -1 keeps the one in the file")
	flag.DurationVar(&o.timeout, "dial-timeout", 30*time.Second, "bound on connect and SOCKS5 handshake")
	flag.BoolVar(&o.summary, "summary", true, "print a per task summary when the run ends")
	flag.StringVar(&o.sshExecutable, "ssh", "ssh", "OpenSSH client executable")
	flag.StringVar(&o.sshProxyCommand, "ssh-proxy-command", "socks5-connect",
		"SOCKS5 ProxyCommand executable used by OpenSSH")
	flag.StringVar(&o.sshIdentity, "ssh-identity", "", "private key for SSH tasks")
	flag.StringVar(&o.sshKnownHosts, "ssh-known-hosts", "", "pinned known_hosts file for SSH tasks")
	flag.StringVar(&o.sshUser, "ssh-user", "", "override the account name of every SSH task")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, logger, os.Stdout, o); err != nil {
		logger.Error("workload stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, out io.Writer, o options) error {
	if o.scenario == "" {
		return errors.New("workload: -scenario is required")
	}
	scenario, err := workload.LoadScenario(o.scenario)
	if err != nil {
		return err
	}
	if o.seed >= 0 {
		scenario.Seed = uint64(o.seed)
	}
	if err := scenario.SetTargetHost(o.targetHost); err != nil {
		return err
	}
	if err := scenario.SetSSHUser(o.sshUser); err != nil {
		return err
	}

	var recorder workload.Recorder
	if o.records != "" {
		file, err := workload.NewFileRecorder(o.records, workload.Record{
			Scenario: scenario.Name,
			Policy:   o.policy,
		})
		if err != nil {
			return err
		}
		defer file.Close()
		recorder = file
	}

	logger.Info("workload starting",
		"scenario", scenario.Name, "policy", o.policy, "seed", scenario.Seed,
		"proxy", o.proxy, "duration", time.Duration(scenario.Duration).String(),
		"tasks", len(scenario.Tasks))

	runner := &workload.Runner{
		Scenario: scenario,
		Dialer:   &workload.Dialer{Proxy: o.proxy, Timeout: o.timeout},
		Recorder: recorder,
		SSH: workload.SSHConfig{
			Executable:     o.sshExecutable,
			ProxyCommand:   o.sshProxyCommand,
			IdentityFile:   o.sshIdentity,
			KnownHostsFile: o.sshKnownHosts,
			ConnectTimeout: o.timeout,
		},
		Logger: logger,
	}
	records, runErr := runner.Run(ctx)

	// The records must be on disk before the exit status is decided.
	if recorder != nil {
		if err := recorder.Close(); err != nil {
			return err
		}
	}
	if o.summary {
		writeSummary(out, scenario, records)
	}
	if runErr != nil {
		return runErr
	}
	return failureError(records)
}

func writeSummary(out io.Writer, scenario *workload.Scenario, records []workload.Record) {
	fmt.Fprintf(out, "scenario=%s seed=%d operations=%d\n",
		scenario.Name, scenario.Seed, len(records))
	for _, s := range workload.Summarize(records) {
		fmt.Fprintln(out, s)
	}
}

// failureError rejects a run in which nothing succeeded. A partly failed run
// is still data; a completely failed one usually means the tunnel was not up.
func failureError(records []workload.Record) error {
	if len(records) == 0 {
		return fmt.Errorf("%w: no operation ran", errRunFailed)
	}
	for _, r := range records {
		if r.Error == "" {
			return nil
		}
	}
	return fmt.Errorf("%w: all %d operations failed", errRunFailed, len(records))
}
