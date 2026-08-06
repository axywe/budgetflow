package workload

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

// Scenario errors.
var (
	ErrInvalidScenario = errors.New("workload: invalid scenario")
	ErrUnknownKind     = errors.New("workload: unknown task kind")
)

// Kind is the type of load one task produces.
type Kind string

// The task kinds of the thesis workloads. Each one occupies exactly one tunnel
// stream for its lifetime, so a scenario also describes the stream mix.
const (
	// KindBulk downloads one large object and discards it.
	KindBulk Kind = "bulk"
	// KindUpload posts one large body, optionally rate limited.
	KindUpload Kind = "upload"
	// KindSink writes to the slow receiver over a raw connection. This is the
	// reproducible back pressure of the experiments.
	KindSink Kind = "sink"
	// KindRequests issues short objects, each on its own stream, and measures
	// the completion time of every one.
	KindRequests Kind = "requests"
	// KindInteractive keeps one stream open and measures the latency of each
	// request/response exchange on it.
	KindInteractive Kind = "interactive"
	// KindBursty writes bursts separated by pauses over a raw connection.
	KindBursty Kind = "bursty"
	// KindSlowDownload reads one HTTP response slowly on a held connection.
	KindSlowDownload Kind = "slow-download"
	// KindSSH runs commands over one persistent OpenSSH session.
	KindSSH Kind = "ssh"
	// KindSinkRate changes the rate of the slow receiver during the run. It is
	// an experiment control action rather than load, so it never goes through
	// the tunnel.
	KindSinkRate Kind = "sink-rate"
)

const maxReadChunk ByteSize = 1 << 20

// Duration is a time.Duration written with an explicit unit, for example
// "1500ms". A bare number is rejected: an ambiguous unit in a scenario file
// would silently change what was measured.
type Duration time.Duration

// UnmarshalJSON implements json.Unmarshaler.
func (d *Duration) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return fmt.Errorf("workload: duration must be a string with a unit, got %s", data)
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(text))
	if err != nil {
		return fmt.Errorf("workload: invalid duration %q: %w", text, err)
	}
	*d = Duration(parsed)
	return nil
}

// ByteSize is a byte count written either as a number or as a string with a
// binary suffix, for example 65536 or "64KiB".
type ByteSize uint64

// UnmarshalJSON implements json.Unmarshaler.
func (b *ByteSize) UnmarshalJSON(data []byte) error {
	if len(data) > 0 && data[0] != '"' {
		var n uint64
		if err := json.Unmarshal(data, &n); err != nil {
			return fmt.Errorf("workload: invalid size %s: %w", data, err)
		}
		*b = ByteSize(n)
		return nil
	}
	var text string
	if err := json.Unmarshal(data, &text); err != nil {
		return fmt.Errorf("workload: invalid size %s: %w", data, err)
	}
	size, err := parseByteSize(text)
	if err != nil {
		return err
	}
	*b = size
	return nil
}

func parseByteSize(text string) (ByteSize, error) {
	s := strings.TrimSpace(text)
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
		return 0, fmt.Errorf("workload: invalid size %q", text)
	}
	if v != 0 && v > (1<<63)/multiplier {
		return 0, fmt.Errorf("workload: size %q out of range", text)
	}
	return ByteSize(v * multiplier), nil
}

// Burst is one write of a bursty task followed by a pause.
type Burst struct {
	Bytes ByteSize `json:"bytes"`
	Pause Duration `json:"pause,omitempty"`
}

// ReadPhase changes a slow download's pause at an offset from the task start.
type ReadPhase struct {
	After Duration `json:"after"`
	Delay Duration `json:"delay"`
}

// SSHCommand is one command and a response fragment that proves completion.
type SSHCommand struct {
	Run    string `json:"run"`
	Expect string `json:"expect"`
}

// Task is one load generator started at a fixed offset from the beginning of
// the run.
type Task struct {
	Name   string   `json:"name"`
	Kind   Kind     `json:"kind"`
	Start  Duration `json:"start"`
	Target string   `json:"target"`

	// Path overrides the HTTP path derived from the kind and the size.
	Path string `json:"path,omitempty"`
	// Bytes is the transfer size, or the object size of a repeated operation.
	Bytes ByteSize `json:"bytes,omitempty"`
	// Count is the number of operations of a repeated task.
	Count int `json:"count,omitempty"`
	// Rate limits the send rate in bytes per second; zero does not limit.
	Rate ByteSize `json:"rate,omitempty"`

	// MinPause and MaxPause bound the randomised pause between operations.
	MinPause Duration `json:"min_pause,omitempty"`
	MaxPause Duration `json:"max_pause,omitempty"`

	// Delay is the receiver pause a sink-rate task installs. It is a pointer so
	// that an explicit "0s", which means full speed, is distinguishable from a
	// forgotten field.
	Delay *Duration `json:"delay,omitempty"`

	ReadChunk  ByteSize    `json:"read_chunk,omitempty"`
	ReadPhases []ReadPhase `json:"read_phases,omitempty"`

	User     string       `json:"user,omitempty"`
	Commands []SSHCommand `json:"commands,omitempty"`

	Bursts []Burst `json:"bursts,omitempty"`
}

// Scenario is one reproducible run: a fixed set of tasks on a fixed timeline
// with a fixed seed, executed identically for every policy under test.
type Scenario struct {
	Name     string   `json:"name"`
	Purpose  string   `json:"purpose,omitempty"`
	Seed     uint64   `json:"seed,omitempty"`
	Duration Duration `json:"duration"`
	Tasks    []Task   `json:"tasks"`
}

// ParseScenario decodes a scenario. Unknown fields are rejected so that a typo
// cannot silently change the load between two runs.
func ParseScenario(r io.Reader) (*Scenario, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var s Scenario
	if err := dec.Decode(&s); err != nil {
		return nil, fmt.Errorf("workload: decode scenario: %w", err)
	}
	if err := s.Validate(); err != nil {
		return nil, err
	}
	return &s, nil
}

// LoadScenario reads and validates a scenario file.
func LoadScenario(path string) (*Scenario, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ParseScenario(f)
}

// SetTargetHost repoints every task at host, keeping its port. The same
// scenario file then serves the loopback testbed and the namespace topology,
// where the servers live on another address.
func (s *Scenario) SetTargetHost(host string) error {
	if host == "" {
		return nil
	}
	for i := range s.Tasks {
		_, port, err := net.SplitHostPort(s.Tasks[i].Target)
		if err != nil {
			return fmt.Errorf("%w: task %q: %w", ErrInvalidScenario, s.Tasks[i].Name, err)
		}
		s.Tasks[i].Target = net.JoinHostPort(host, port)
	}
	return nil
}

// SetSSHUser replaces the account name of every SSH task.
func (s *Scenario) SetSSHUser(user string) error {
	if user == "" {
		return nil
	}
	if !validSSHUser(user) {
		return fmt.Errorf("%w: invalid SSH user %q", ErrInvalidScenario, user)
	}
	for i := range s.Tasks {
		if s.Tasks[i].Kind == KindSSH {
			s.Tasks[i].User = user
		}
	}
	return nil
}

// Validate reports whether the scenario can be executed as written.
func (s *Scenario) Validate() error {
	if s.Name == "" {
		return fmt.Errorf("%w: name is empty", ErrInvalidScenario)
	}
	if s.Duration <= 0 {
		return fmt.Errorf("%w %q: duration must be positive", ErrInvalidScenario, s.Name)
	}
	if len(s.Tasks) == 0 {
		return fmt.Errorf("%w %q: no tasks", ErrInvalidScenario, s.Name)
	}
	seen := make(map[string]bool, len(s.Tasks))
	for i := range s.Tasks {
		t := &s.Tasks[i]
		if t.Name == "" {
			return fmt.Errorf("%w %q: task %d has no name", ErrInvalidScenario, s.Name, i)
		}
		if seen[t.Name] {
			return fmt.Errorf("%w %q: duplicate task name %q", ErrInvalidScenario, s.Name, t.Name)
		}
		seen[t.Name] = true
		if err := t.validate(s.Duration); err != nil {
			return err
		}
	}
	return nil
}

func (t *Task) validate(runFor Duration) error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("%w: task %q: %s", ErrInvalidScenario, t.Name, fmt.Sprintf(format, args...))
	}
	if t.Start < 0 {
		return fail("start offset is negative")
	}
	if t.Start >= runFor {
		return fail("starts at %s, after the end of the run", time.Duration(t.Start))
	}
	if t.Target == "" {
		return fail("no target address")
	}
	if t.MinPause < 0 || t.MaxPause < 0 {
		return fail("pause bounds are negative")
	}
	if t.MaxPause > 0 && t.MinPause > t.MaxPause {
		return fail("min_pause %s exceeds max_pause %s",
			time.Duration(t.MinPause), time.Duration(t.MaxPause))
	}

	switch t.Kind {
	case KindBulk, KindUpload:
		if t.Bytes == 0 {
			return fail("%s needs a transfer size", t.Kind)
		}
	case KindSink:
		// A zero size means "write until the run ends".
	case KindRequests, KindInteractive:
		if t.Count <= 0 {
			return fail("%s needs a positive count", t.Kind)
		}
		if t.Bytes == 0 {
			return fail("%s needs an object size", t.Kind)
		}
	case KindBursty:
		if len(t.Bursts) == 0 {
			return fail("bursty needs at least one burst")
		}
		for i, b := range t.Bursts {
			if b.Bytes == 0 {
				return fail("burst %d is empty", i)
			}
			if b.Pause < 0 {
				return fail("burst %d has a negative pause", i)
			}
		}
	case KindSlowDownload:
		if t.Bytes == 0 {
			return fail("slow-download needs a transfer size")
		}
		if t.ReadChunk == 0 || t.ReadChunk > maxReadChunk {
			return fail("read_chunk must be between 1 byte and %d bytes", maxReadChunk)
		}
		if len(t.ReadPhases) == 0 {
			return fail("slow-download needs at least one read phase")
		}
		if t.ReadPhases[0].After != 0 {
			return fail("the first read phase must start at 0s")
		}
		for i, phase := range t.ReadPhases {
			if phase.Delay < 0 {
				return fail("read phase %d has a negative delay", i)
			}
			if phase.After < 0 || t.Start+phase.After >= runFor {
				return fail("read phase %d is outside the run", i)
			}
			if i > 0 && phase.After <= t.ReadPhases[i-1].After {
				return fail("read phase %d is not after phase %d", i, i-1)
			}
		}
	case KindSSH:
		if !validSSHUser(t.User) {
			return fail("ssh user %q is empty or contains unsupported characters", t.User)
		}
		if t.Count <= 0 {
			return fail("ssh needs a positive count")
		}
		if len(t.Commands) == 0 {
			return fail("ssh needs at least one command")
		}
		for i, command := range t.Commands {
			if strings.TrimSpace(command.Run) == "" {
				return fail("ssh command %d is empty", i)
			}
			if command.Expect == "" || strings.ContainsAny(command.Expect, "\r\n") {
				return fail("ssh command %d needs a single-line expected response", i)
			}
		}
	case KindSinkRate:
		if t.Delay == nil {
			return fail("sink-rate needs an explicit delay, for example \"0s\"")
		}
		if *t.Delay < 0 {
			return fail("sink-rate delay is negative")
		}
	default:
		return fmt.Errorf("%w %q in task %q", ErrUnknownKind, t.Kind, t.Name)
	}
	return nil
}

func validSSHUser(user string) bool {
	if user == "" {
		return false
	}
	for _, c := range user {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '_', c == '-', c == '.':
		default:
			return false
		}
	}
	return true
}
