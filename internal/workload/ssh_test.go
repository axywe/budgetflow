package workload

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestSSHArgsPinIdentityHostAndProxy(t *testing.T) {
	task := &Task{Target: "[2001:db8::1]:2222", User: "budgetflow"}
	cfg := SSHConfig{
		Executable:     "/usr/bin/ssh",
		ProxyCommand:   "/tmp/proxy helper",
		IdentityFile:   "/tmp/client key",
		KnownHostsFile: "/tmp/known hosts",
		ConnectTimeout: 7 * time.Second,
	}

	args, err := sshArgs(task, cfg, "127.0.0.1:1080")
	if err != nil {
		t.Fatalf("ssh args: %v", err)
	}
	joined := strings.Join(args, "\n")
	for _, want := range []string{
		"-F\n/dev/null",
		"BatchMode=yes",
		"StrictHostKeyChecking=yes",
		"UserKnownHostsFile=/tmp/known hosts",
		"GlobalKnownHostsFile=/dev/null",
		"IdentitiesOnly=yes",
		"PasswordAuthentication=no",
		"KbdInteractiveAuthentication=no",
		"PreferredAuthentications=publickey",
		"ConnectTimeout=7",
		"ProxyCommand='/tmp/proxy helper' -proxy '127.0.0.1:1080' %h %p",
		"-i\n/tmp/client key",
		"-p\n2222",
		"budgetflow@2001:db8::1",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("args missing %q:\n%s", want, joined)
		}
	}
}

func TestSSHArgsDirectConnectionOmitsProxyCommand(t *testing.T) {
	task := &Task{Target: "127.0.0.1:22", User: "budgetflow"}
	cfg := SSHConfig{IdentityFile: "key", KnownHostsFile: "hosts"}
	args, err := sshArgs(task, cfg, "")
	if err != nil {
		t.Fatalf("ssh args: %v", err)
	}
	if strings.Contains(strings.Join(args, "\n"), "ProxyCommand=") {
		t.Fatalf("direct args contain ProxyCommand: %v", args)
	}
}

func TestSSHArgsRequirePinnedCredentialsAndProxyHelper(t *testing.T) {
	task := &Task{Target: "127.0.0.1:22", User: "budgetflow"}
	tests := []struct {
		name  string
		cfg   SSHConfig
		proxy string
	}{
		{name: "identity", cfg: SSHConfig{KnownHostsFile: "hosts"}},
		{name: "known hosts", cfg: SSHConfig{IdentityFile: "key"}},
		{name: "proxy helper", cfg: SSHConfig{IdentityFile: "key", KnownHostsFile: "hosts"}, proxy: "127.0.0.1:1080"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := sshArgs(task, tc.cfg, tc.proxy); err == nil {
				t.Fatal("ssh args succeeded with incomplete credentials")
			}
		})
	}
}

func TestShellQuote(t *testing.T) {
	if got, want := shellQuote("a'b c"), `'a'"'"'b c'`; got != want {
		t.Fatalf("shellQuote = %q, want %q", got, want)
	}
}

func TestRunnerSSHUsesOnePersistentProcessAndRecordsCommands(t *testing.T) {
	r := &Runner{
		Scenario: &Scenario{
			Name:     "ssh",
			Seed:     9,
			Duration: Duration(5 * time.Second),
			Tasks: []Task{{
				Name: "ssh", Kind: KindSSH, Target: "127.0.0.1:2222", User: "budgetflow", Count: 3,
				Commands: []SSHCommand{
					{Run: "echo budgetflow", Expect: "budgetflow"},
					{Run: "uname -s", Expect: "Linux"},
				},
			}},
		},
		Dialer: &Dialer{Proxy: "127.0.0.1:1080"},
		SSH: SSHConfig{
			IdentityFile:   "key",
			KnownHostsFile: "hosts",
			ProxyCommand:   "socks5-connect",
			CommandContext: sshHelperCommand,
		},
		Logger: slog.New(slog.DiscardHandler),
	}

	records, err := r.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	got := recordsOf(records, "ssh")
	if len(got) != 3 {
		t.Fatalf("records = %d, want 3", len(got))
	}
	for i, record := range got {
		if record.Error != "" || record.Censored {
			t.Fatalf("record %d = %+v, want successful command", i, record)
		}
		if record.Sequence != i+1 || record.DurationUS <= 0 || record.Bytes == 0 {
			t.Errorf("record %d = %+v", i, record)
		}
	}
}

func TestRunnerSSHRejectsAnUnexpectedResponse(t *testing.T) {
	r := &Runner{
		Scenario: &Scenario{
			Name:     "ssh",
			Duration: Duration(5 * time.Second),
			Tasks: []Task{{
				Name: "ssh", Kind: KindSSH, Target: "127.0.0.1:2222", User: "budgetflow", Count: 1,
				Commands: []SSHCommand{{Run: "uname -s", Expect: "FreeBSD"}},
			}},
		},
		Dialer: &Dialer{},
		SSH: SSHConfig{
			IdentityFile:   "key",
			KnownHostsFile: "hosts",
			CommandContext: sshHelperCommand,
		},
		Logger: slog.New(slog.DiscardHandler),
	}

	records, err := r.Run(context.Background())
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(records) != 1 || !strings.Contains(records[0].Error, "expected response") {
		t.Fatalf("records = %+v, want expected-response failure", records)
	}
}

func TestBoundedBufferKeepsTheTail(t *testing.T) {
	var b boundedBuffer
	b.limit = 8
	_, _ = b.Write([]byte("0123456789"))
	if got := b.String(); got != "23456789" {
		t.Fatalf("buffer = %q, want tail", got)
	}
}

func sshHelperCommand(ctx context.Context, _ string, _ ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=TestSSHHelperProcess", "--")
	cmd.Env = append(os.Environ(), "BUDGETFLOW_SSH_HELPER=1")
	return cmd
}

func TestSSHHelperProcess(t *testing.T) {
	if os.Getenv("BUDGETFLOW_SSH_HELPER") != "1" {
		return
	}
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case strings.Contains(line, sshReadyMarker):
			fmt.Println(sshReadyMarker)
		case strings.Contains(line, sshBeginPrefix):
			begin := markerIn(line, sshBeginPrefix)
			end := markerIn(line, sshEndPrefix)
			fmt.Println(begin)
			if strings.Contains(line, "uname -s") {
				fmt.Println("Linux")
			} else {
				fmt.Println("budgetflow")
			}
			fmt.Println(end + ":0")
		}
	}
	if scanner.Err() != nil {
		os.Exit(3)
	}
	os.Exit(0)
}

func markerIn(line, prefix string) string {
	start := strings.Index(line, prefix)
	if start < 0 {
		return ""
	}
	rest := line[start+len(prefix):]
	end := strings.Index(rest, "__")
	if end < 0 {
		return ""
	}
	return line[start : start+len(prefix)+end+2]
}
