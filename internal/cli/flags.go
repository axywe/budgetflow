// Package cli holds the flag definitions shared by the agent and the gateway,
// so that both ends of an experiment are configured from exactly the same
// parameter set.
package cli

import (
	"flag"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/telemetry"
	"github.com/clawud/budgetflow/internal/tunnel"
)

// ByteSize is a flag value accepting plain byte counts and the usual binary
// suffixes, for example 64KiB, 4MiB or 1048576.
type ByteSize uint64

// String implements flag.Value.
func (b *ByteSize) String() string {
	if b == nil {
		return "0"
	}
	return strconv.FormatUint(uint64(*b), 10)
}

// Set implements flag.Value.
func (b *ByteSize) Set(s string) error {
	s = strings.TrimSpace(s)
	if s == "" {
		return fmt.Errorf("empty size")
	}
	multiplier := uint64(1)
	switch {
	case strings.HasSuffix(s, "GiB"):
		multiplier, s = 1<<30, strings.TrimSuffix(s, "GiB")
	case strings.HasSuffix(s, "MiB"):
		multiplier, s = 1<<20, strings.TrimSuffix(s, "MiB")
	case strings.HasSuffix(s, "KiB"):
		multiplier, s = 1<<10, strings.TrimSuffix(s, "KiB")
	}
	v, err := strconv.ParseUint(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return fmt.Errorf("invalid size %q", s)
	}
	if v != 0 && v > (1<<63)/multiplier {
		return fmt.Errorf("size %q out of range", s)
	}
	*b = ByteSize(v * multiplier)
	return nil
}

// FlowFlags are the flow-control parameters of one endpoint.
type FlowFlags struct {
	Policy    string
	Budget    ByteSize
	MinWindow ByteSize
	MaxWindow ByteSize
	FrameSize ByteSize
	SendQueue ByteSize

	IdleTimeout   time.Duration
	MinSlowDelay  time.Duration
	SlowRTTFactor float64
	GrowthGate    int
	TickInterval  time.Duration
	PingInterval  time.Duration
	InitialRTT    time.Duration

	EventLog string
}

// RegisterFlow installs the flow-control flags on fs with the pre-registered
// defaults of the thesis.
func RegisterFlow(fs *flag.FlagSet) *FlowFlags {
	f := &FlowFlags{}
	d := flow.DefaultConfig()
	td := tunnel.DefaultConfig(tunnel.RoleClient)

	f.Budget = ByteSize(d.MemoryBudget)
	f.MinWindow = ByteSize(d.MinWindow)
	f.MaxWindow = ByteSize(d.MaxWindow)
	f.FrameSize = ByteSize(td.MaxDataFrame)
	f.SendQueue = ByteSize(td.SendQueueBytes)

	fs.StringVar(&f.Policy, "policy", "static-small",
		"flow-control policy: static-small, static-large, growth-only or adaptive")
	fs.Var(&f.Budget, "budget", "connection memory budget M")
	fs.Var(&f.MinWindow, "min-window", "initial per stream window W_min")
	fs.Var(&f.MaxWindow, "max-window", "maximum per stream window W_max")
	fs.Var(&f.FrameSize, "frame", "maximum DATA frame payload Q")
	fs.Var(&f.SendQueue, "send-queue", "per stream send queue bound")
	fs.DurationVar(&f.IdleTimeout, "idle-timeout", d.IdleTimeout, "idle timeout T_idle")
	fs.DurationVar(&f.MinSlowDelay, "slow-delay", d.MinSlowDelay, "minimum slow-consumer threshold")
	fs.Float64Var(&f.SlowRTTFactor, "slow-rtt-factor", d.SlowRTTFactor, "RTT multiplier of T_slow")
	fs.IntVar(&f.GrowthGate, "growth-gate", d.GrowthGate, "consecutive fast epochs required to double the window")
	fs.DurationVar(&f.TickInterval, "tick", td.TickInterval, "re-evaluation interval of the time based signals")
	fs.DurationVar(&f.PingInterval, "ping", td.PingInterval, "control loop RTT measurement interval")
	fs.DurationVar(&f.InitialRTT, "initial-rtt", td.InitialRTT, "RTT assumed before the first sample")
	fs.StringVar(&f.EventLog, "events", "", "write the JSON Lines event log to this file")
	return f
}

// TunnelConfig builds the tunnel configuration and, when requested, the event
// log recorder. The caller closes the returned recorder.
func (f *FlowFlags) TunnelConfig(role tunnel.Role) (tunnel.Config, telemetry.Recorder, error) {
	cfg := tunnel.DefaultConfig(role)
	cfg.Policy = f.Policy
	cfg.Flow = flow.Config{
		MemoryBudget:    uint64(f.Budget),
		MinWindow:       uint64(f.MinWindow),
		MaxWindow:       uint64(f.MaxWindow),
		IdleTimeout:     f.IdleTimeout,
		SlowRTTFactor:   f.SlowRTTFactor,
		MinSlowDelay:    f.MinSlowDelay,
		GrowthGate:      f.GrowthGate,
		UpdateThreshold: flow.DefaultConfig().UpdateThreshold,
		CreditQuantum:   uint64(f.FrameSize),
	}
	cfg.MaxDataFrame = int(f.FrameSize)
	cfg.SendQueueBytes = int(f.SendQueue)
	cfg.TickInterval = f.TickInterval
	cfg.PingInterval = f.PingInterval
	cfg.InitialRTT = f.InitialRTT

	if err := cfg.Flow.Validate(); err != nil {
		return cfg, nil, err
	}

	recorder := telemetry.Nop()
	if f.EventLog != "" {
		logger, err := telemetry.NewFileLogger(f.EventLog, telemetry.Event{
			Policy: f.Policy,
			Role:   role.String(),
		})
		if err != nil {
			return cfg, nil, err
		}
		recorder = logger
	}
	cfg.Events = recorder
	return cfg, recorder, nil
}
