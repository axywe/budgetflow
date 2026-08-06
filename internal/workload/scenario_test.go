package workload

import (
	"errors"
	"strings"
	"testing"
	"time"
)

const validScenario = `{
  "name": "main",
  "purpose": "the principal demonstration scenario",
  "seed": 7,
  "duration": "90s",
  "tasks": [
    {"name": "bulk", "kind": "bulk", "start": "0s", "target": "127.0.0.1:9080", "bytes": "64MiB"},
    {"name": "slow", "kind": "sink", "start": "5s", "target": "127.0.0.1:9101", "bytes": "32MiB"},
    {"name": "ssh", "kind": "interactive", "start": "10s", "target": "127.0.0.1:9080",
     "count": 40, "bytes": "4KiB", "min_pause": "500ms", "max_pause": "1500ms"}
  ]
}`

func TestParseScenario(t *testing.T) {
	s, err := ParseScenario(strings.NewReader(validScenario))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if s.Name != "main" {
		t.Errorf("name = %q, want %q", s.Name, "main")
	}
	if s.Seed != 7 {
		t.Errorf("seed = %d, want 7", s.Seed)
	}
	if time.Duration(s.Duration) != 90*time.Second {
		t.Errorf("duration = %s, want 90s", time.Duration(s.Duration))
	}
	if len(s.Tasks) != 3 {
		t.Fatalf("tasks = %d, want 3", len(s.Tasks))
	}
	if got := s.Tasks[0].Bytes; got != 64<<20 {
		t.Errorf("bulk bytes = %d, want %d", got, 64<<20)
	}
	if got := time.Duration(s.Tasks[2].Start); got != 10*time.Second {
		t.Errorf("interactive start = %s, want 10s", got)
	}
	if got := time.Duration(s.Tasks[2].MaxPause); got != 1500*time.Millisecond {
		t.Errorf("max pause = %s, want 1.5s", got)
	}
}

func TestParseScenarioRejectsUnknownField(t *testing.T) {
	const withTypo = `{"name":"x","duration":"1s","tasks":[
	  {"name":"a","kind":"bulk","start":"0s","target":"h:1","byte":"1MiB"}]}`

	_, err := ParseScenario(strings.NewReader(withTypo))
	if err == nil {
		t.Fatal("parse succeeded with an unknown field; a typo must not be silently ignored")
	}
	if !strings.Contains(err.Error(), "byte") {
		t.Errorf("error = %v, want it to name the unknown field", err)
	}
}

func TestByteSizeAcceptsSuffixesAndNumbers(t *testing.T) {
	tests := []struct {
		text string
		want ByteSize
	}{
		{`"1024"`, 1024},
		{`4096`, 4096},
		{`"64KiB"`, 64 << 10},
		{`"8 MiB"`, 8 << 20},
		{`"1GiB"`, 1 << 30},
		{`"0"`, 0},
	}
	for _, tc := range tests {
		var got ByteSize
		if err := got.UnmarshalJSON([]byte(tc.text)); err != nil {
			t.Errorf("unmarshal %s: %v", tc.text, err)
			continue
		}
		if got != tc.want {
			t.Errorf("unmarshal %s = %d, want %d", tc.text, got, tc.want)
		}
	}

	for _, text := range []string{`"-1"`, `"12PiB"`, `"abc"`, `""`, `true`} {
		var got ByteSize
		if err := got.UnmarshalJSON([]byte(text)); err == nil {
			t.Errorf("unmarshal %s succeeded with %d, want an error", text, got)
		}
	}
}

func TestDurationRejectsBareNumbers(t *testing.T) {
	var d Duration
	if err := d.UnmarshalJSON([]byte(`500`)); err == nil {
		t.Fatal("a bare number was accepted; the unit must be explicit")
	}
	if err := d.UnmarshalJSON([]byte(`"1500ms"`)); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if time.Duration(d) != 1500*time.Millisecond {
		t.Fatalf("duration = %s, want 1.5s", time.Duration(d))
	}
}

func TestScenarioValidate(t *testing.T) {
	base := func() *Scenario {
		return &Scenario{
			Name:     "s",
			Duration: Duration(10 * time.Second),
			Tasks: []Task{{
				Name:   "bulk",
				Kind:   KindBulk,
				Target: "127.0.0.1:9080",
				Bytes:  1 << 20,
			}},
		}
	}

	tests := []struct {
		name   string
		mutate func(*Scenario)
		want   error
	}{
		{name: "valid", mutate: func(*Scenario) {}},
		{
			name:   "no name",
			mutate: func(s *Scenario) { s.Name = "" },
			want:   ErrInvalidScenario,
		},
		{
			name:   "no tasks",
			mutate: func(s *Scenario) { s.Tasks = nil },
			want:   ErrInvalidScenario,
		},
		{
			name:   "no duration",
			mutate: func(s *Scenario) { s.Duration = 0 },
			want:   ErrInvalidScenario,
		},
		{
			name:   "duplicate task name",
			mutate: func(s *Scenario) { s.Tasks = append(s.Tasks, s.Tasks[0]) },
			want:   ErrInvalidScenario,
		},
		{
			name:   "unknown kind",
			mutate: func(s *Scenario) { s.Tasks[0].Kind = "flood" },
			want:   ErrUnknownKind,
		},
		{
			name:   "negative start",
			mutate: func(s *Scenario) { s.Tasks[0].Start = Duration(-time.Second) },
			want:   ErrInvalidScenario,
		},
		{
			name:   "start after the end of the run",
			mutate: func(s *Scenario) { s.Tasks[0].Start = Duration(11 * time.Second) },
			want:   ErrInvalidScenario,
		},
		{
			name:   "no target",
			mutate: func(s *Scenario) { s.Tasks[0].Target = "" },
			want:   ErrInvalidScenario,
		},
		{
			name:   "bulk without size",
			mutate: func(s *Scenario) { s.Tasks[0].Bytes = 0 },
			want:   ErrInvalidScenario,
		},
		{
			name: "interactive without count",
			mutate: func(s *Scenario) {
				s.Tasks[0] = Task{Name: "i", Kind: KindInteractive, Target: "h:1", Bytes: 4096}
			},
			want: ErrInvalidScenario,
		},
		{
			name: "pauses inverted",
			mutate: func(s *Scenario) {
				s.Tasks[0] = Task{
					Name: "i", Kind: KindInteractive, Target: "h:1", Bytes: 4096, Count: 3,
					MinPause: Duration(time.Second), MaxPause: Duration(time.Millisecond),
				}
			},
			want: ErrInvalidScenario,
		},
		{
			name: "bursty without bursts",
			mutate: func(s *Scenario) {
				s.Tasks[0] = Task{Name: "b", Kind: KindBursty, Target: "h:1"}
			},
			want: ErrInvalidScenario,
		},
		{
			name: "sink may run until the end of the scenario",
			mutate: func(s *Scenario) {
				s.Tasks[0] = Task{Name: "s", Kind: KindSink, Target: "h:1"}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := base()
			tc.mutate(s)
			err := s.Validate()
			switch {
			case tc.want == nil && err != nil:
				t.Fatalf("validate = %v, want nil", err)
			case tc.want != nil && !errors.Is(err, tc.want):
				t.Fatalf("validate = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestScenarioValidateNamesTheOffendingTask(t *testing.T) {
	s := &Scenario{
		Name:     "s",
		Duration: Duration(time.Second),
		Tasks:    []Task{{Name: "upload-slow", Kind: KindUpload, Target: "h:1"}},
	}
	err := s.Validate()
	if err == nil || !strings.Contains(err.Error(), "upload-slow") {
		t.Fatalf("validate = %v, want the task name in the message", err)
	}
}

func TestParseScenarioSinkRate(t *testing.T) {
	const body = `{"name":"rates","seed":1,"duration":"90s","tasks":[
	  {"name":"slow-down","kind":"sink-rate","start":"40s","target":"127.0.0.1:9102","delay":"200ms"},
	  {"name":"speed-up","kind":"sink-rate","start":"60s","target":"127.0.0.1:9102","delay":"0s"}]}`

	s, err := ParseScenario(strings.NewReader(body))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if s.Tasks[0].Delay == nil || time.Duration(*s.Tasks[0].Delay) != 200*time.Millisecond {
		t.Errorf("first delay = %v, want 200ms", s.Tasks[0].Delay)
	}
	// An explicit zero must survive; it is how the receiver is sped up again.
	if s.Tasks[1].Delay == nil || time.Duration(*s.Tasks[1].Delay) != 0 {
		t.Errorf("second delay = %v, want an explicit 0s", s.Tasks[1].Delay)
	}
}

func TestParseScenarioSlowDownload(t *testing.T) {
	const body = `{"name":"same-direction","seed":1,"duration":"90s","tasks":[
	  {"name":"slow","kind":"slow-download","start":"5s","target":"127.0.0.1:9080",
	   "bytes":"512MiB","read_chunk":"16KiB","read_phases":[
	     {"after":"0s","delay":"50ms"},
	     {"after":"35s","delay":"200ms"},
	     {"after":"55s","delay":"50ms"}
	   ]}]}`

	s, err := ParseScenario(strings.NewReader(body))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	task := s.Tasks[0]
	if task.Kind != KindSlowDownload {
		t.Errorf("kind = %q, want %q", task.Kind, KindSlowDownload)
	}
	if task.ReadChunk != 16<<10 {
		t.Errorf("read chunk = %d, want %d", task.ReadChunk, 16<<10)
	}
	if len(task.ReadPhases) != 3 {
		t.Fatalf("read phases = %d, want 3", len(task.ReadPhases))
	}
	if got := time.Duration(task.ReadPhases[1].Delay); got != 200*time.Millisecond {
		t.Errorf("second delay = %s, want 200ms", got)
	}
}

func TestScenarioValidateSlowDownload(t *testing.T) {
	valid := func() Task {
		return Task{
			Name: "slow", Kind: KindSlowDownload, Target: "h:1",
			Bytes: 1 << 20, ReadChunk: 16 << 10,
			ReadPhases: []ReadPhase{{}, {After: Duration(time.Second), Delay: Duration(50 * time.Millisecond)}},
		}
	}

	tests := []struct {
		name   string
		mutate func(*Task)
		want   error
	}{
		{name: "valid", mutate: func(*Task) {}},
		{name: "no size", mutate: func(task *Task) { task.Bytes = 0 }, want: ErrInvalidScenario},
		{name: "no chunk", mutate: func(task *Task) { task.ReadChunk = 0 }, want: ErrInvalidScenario},
		{name: "oversized chunk", mutate: func(task *Task) { task.ReadChunk = 2 << 20 }, want: ErrInvalidScenario},
		{name: "no phases", mutate: func(task *Task) { task.ReadPhases = nil }, want: ErrInvalidScenario},
		{name: "first phase late", mutate: func(task *Task) { task.ReadPhases[0].After = Duration(time.Second) }, want: ErrInvalidScenario},
		{name: "negative delay", mutate: func(task *Task) { task.ReadPhases[0].Delay = Duration(-time.Millisecond) }, want: ErrInvalidScenario},
		{name: "phases unordered", mutate: func(task *Task) { task.ReadPhases[1].After = 0 }, want: ErrInvalidScenario},
		{name: "phase after run", mutate: func(task *Task) { task.ReadPhases[1].After = Duration(10 * time.Second) }, want: ErrInvalidScenario},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			task := valid()
			tc.mutate(&task)
			s := &Scenario{Name: "s", Duration: Duration(10 * time.Second), Tasks: []Task{task}}
			err := s.Validate()
			switch {
			case tc.want == nil && err != nil:
				t.Fatalf("validate = %v, want nil", err)
			case tc.want != nil && !errors.Is(err, tc.want):
				t.Fatalf("validate = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestParseScenarioSSH(t *testing.T) {
	const body = `{"name":"ssh","seed":1,"duration":"30s","tasks":[
	  {"name":"ssh","kind":"ssh","start":"1s","target":"127.0.0.1:2222",
	   "user":"budgetflow","count":4,"min_pause":"500ms","max_pause":"1500ms",
	   "commands":[
	     {"run":"echo budgetflow","expect":"budgetflow"},
	     {"run":"uname -s","expect":"Linux"}
	   ]}]}`

	s, err := ParseScenario(strings.NewReader(body))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	task := s.Tasks[0]
	if task.Kind != KindSSH || task.User != "budgetflow" || task.Count != 4 {
		t.Fatalf("task = %+v", task)
	}
	if len(task.Commands) != 2 || task.Commands[1].Expect != "Linux" {
		t.Fatalf("commands = %+v", task.Commands)
	}
}

func TestScenarioValidateSSH(t *testing.T) {
	valid := func() Task {
		return Task{
			Name: "ssh", Kind: KindSSH, Target: "127.0.0.1:2222", User: "budgetflow", Count: 4,
			Commands: []SSHCommand{{Run: "echo budgetflow", Expect: "budgetflow"}},
		}
	}
	tests := []struct {
		name   string
		mutate func(*Task)
		want   error
	}{
		{name: "valid", mutate: func(*Task) {}},
		{name: "no user", mutate: func(task *Task) { task.User = "" }, want: ErrInvalidScenario},
		{name: "unsafe user", mutate: func(task *Task) { task.User = "user name" }, want: ErrInvalidScenario},
		{name: "no count", mutate: func(task *Task) { task.Count = 0 }, want: ErrInvalidScenario},
		{name: "no commands", mutate: func(task *Task) { task.Commands = nil }, want: ErrInvalidScenario},
		{name: "empty command", mutate: func(task *Task) { task.Commands[0].Run = "" }, want: ErrInvalidScenario},
		{name: "no expected response", mutate: func(task *Task) { task.Commands[0].Expect = "" }, want: ErrInvalidScenario},
		{name: "multiline expected response", mutate: func(task *Task) { task.Commands[0].Expect = "a\nb" }, want: ErrInvalidScenario},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			task := valid()
			tc.mutate(&task)
			s := &Scenario{Name: "s", Duration: Duration(10 * time.Second), Tasks: []Task{task}}
			err := s.Validate()
			switch {
			case tc.want == nil && err != nil:
				t.Fatalf("validate = %v, want nil", err)
			case tc.want != nil && !errors.Is(err, tc.want):
				t.Fatalf("validate = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestScenarioValidateSinkRate(t *testing.T) {
	delayOf := func(d time.Duration) *Duration { v := Duration(d); return &v }

	tests := []struct {
		name string
		task Task
		want error
	}{
		{
			name: "valid",
			task: Task{Name: "r", Kind: KindSinkRate, Target: "h:1", Delay: delayOf(200 * time.Millisecond)},
		},
		{
			name: "explicit zero is full speed",
			task: Task{Name: "r", Kind: KindSinkRate, Target: "h:1", Delay: delayOf(0)},
		},
		{
			name: "missing delay",
			task: Task{Name: "r", Kind: KindSinkRate, Target: "h:1"},
			want: ErrInvalidScenario,
		},
		{
			name: "negative delay",
			task: Task{Name: "r", Kind: KindSinkRate, Target: "h:1", Delay: delayOf(-time.Second)},
			want: ErrInvalidScenario,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := &Scenario{Name: "s", Duration: Duration(10 * time.Second), Tasks: []Task{tc.task}}
			err := s.Validate()
			switch {
			case tc.want == nil && err != nil:
				t.Fatalf("validate = %v, want nil", err)
			case tc.want != nil && !errors.Is(err, tc.want):
				t.Fatalf("validate = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestSetTargetHost(t *testing.T) {
	s, err := ParseScenario(strings.NewReader(validScenario))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := s.SetTargetHost("10.10.2.2"); err != nil {
		t.Fatalf("set target host: %v", err)
	}
	want := []string{"10.10.2.2:9080", "10.10.2.2:9101", "10.10.2.2:9080"}
	for i, task := range s.Tasks {
		if task.Target != want[i] {
			t.Errorf("task %q target = %q, want %q", task.Name, task.Target, want[i])
		}
	}
}

func TestSetTargetHostKeepsTheScenarioWhenEmpty(t *testing.T) {
	s, err := ParseScenario(strings.NewReader(validScenario))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if err := s.SetTargetHost(""); err != nil {
		t.Fatalf("set target host: %v", err)
	}
	if s.Tasks[0].Target != "127.0.0.1:9080" {
		t.Errorf("target = %q, want it unchanged", s.Tasks[0].Target)
	}
}

func TestSetTargetHostRejectsAMalformedTarget(t *testing.T) {
	s := &Scenario{Tasks: []Task{{Name: "a", Target: "no-port"}}}
	if err := s.SetTargetHost("10.0.0.1"); !errors.Is(err, ErrInvalidScenario) {
		t.Fatalf("set target host = %v, want ErrInvalidScenario", err)
	}
}

func TestSetSSHUserChangesOnlySSHTasks(t *testing.T) {
	s := &Scenario{Tasks: []Task{
		{Name: "ssh", Kind: KindSSH, User: "budgetflow"},
		{Name: "bulk", Kind: KindBulk},
	}}
	if err := s.SetSSHUser("lab-user"); err != nil {
		t.Fatalf("set SSH user: %v", err)
	}
	if s.Tasks[0].User != "lab-user" {
		t.Errorf("SSH user = %q, want lab-user", s.Tasks[0].User)
	}
	if s.Tasks[1].User != "" {
		t.Errorf("bulk user = %q, want unchanged", s.Tasks[1].User)
	}
}

func TestSetSSHUserRejectsUnsafeUser(t *testing.T) {
	s := &Scenario{}
	if err := s.SetSSHUser("bad user"); !errors.Is(err, ErrInvalidScenario) {
		t.Fatalf("set SSH user = %v, want ErrInvalidScenario", err)
	}
}
