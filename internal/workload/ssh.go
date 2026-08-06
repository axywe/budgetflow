package workload

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	sshReadyMarker      = "__BUDGETFLOW_READY__"
	sshBeginPrefix      = "__BUDGETFLOW_BEGIN_"
	sshEndPrefix        = "__BUDGETFLOW_END_"
	maxSSHLineBytes     = 1 << 20
	maxSSHResponseBytes = 4 << 20
	maxSSHPreludeBytes  = 64 << 10
	maxSSHStderrBytes   = 64 << 10
)

// SSHConfig configures the external OpenSSH client used by SSH tasks.
type SSHConfig struct {
	Executable     string
	ProxyCommand   string
	IdentityFile   string
	KnownHostsFile string
	ConnectTimeout time.Duration

	CommandContext func(context.Context, string, ...string) *exec.Cmd
}

func (r *Runner) runSSH(ctx context.Context, state *runState, task *Task, taskIndex int) {
	cfg := r.SSH
	if cfg.Executable == "" {
		cfg.Executable = "ssh"
	}
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 10 * time.Second
	}
	if cfg.CommandContext == nil {
		cfg.CommandContext = exec.CommandContext
	}
	args, err := sshArgs(task, cfg, r.Dialer.Proxy)
	if err != nil {
		r.recordSSHSetupFailure(state, task, err)
		return
	}

	cmd := cfg.CommandContext(ctx, cfg.Executable, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		r.recordSSHSetupFailure(state, task, fmt.Errorf("workload: open ssh stdin: %w", err))
		return
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		r.recordSSHSetupFailure(state, task, fmt.Errorf("workload: open ssh stdout: %w", err))
		return
	}
	stderr := &boundedBuffer{limit: maxSSHStderrBytes}
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		r.recordSSHSetupFailure(state, task, fmt.Errorf("workload: start ssh: %w", err))
		return
	}
	waited := false
	defer func() {
		_ = stdin.Close()
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	}()

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 4096), maxSSHLineBytes)
	if _, err := fmt.Fprintf(stdin, "printf '\\n%s\\n'\n", sshReadyMarker); err != nil {
		r.recordSSHSetupFailure(state, task, fmt.Errorf("workload: initialise ssh shell: %w", err))
		return
	}
	if err := scanUntilMarker(scanner, sshReadyMarker, maxSSHPreludeBytes); err != nil {
		r.recordSSHSetupFailure(state, task,
			fmt.Errorf("workload: ssh shell did not become ready: %w; stderr: %s", err, stderr.String()))
		return
	}

	rng := newRNG(r.Scenario.Seed, uint64(taskIndex))
	for i := 0; i < task.Count; i++ {
		if i > 0 && !sleep(ctx, task.pause(rng)) {
			return
		}
		command := task.Commands[i%len(task.Commands)]
		sequence := i + 1
		begin, end := sshMarkers(r.Scenario.Seed, taskIndex, sequence)
		err := r.operation(ctx, state, task, sequence, func() (int64, error) {
			script := fmt.Sprintf(
				"printf '\\n%s\\n'; ( %s ); bf_status=$?; printf '\\n%s:%%s\\n' \"$bf_status\"\n",
				begin, command.Run, end)
			if _, err := io.WriteString(stdin, script); err != nil {
				return 0, fmt.Errorf("workload: send ssh command: %w", err)
			}
			response, status, err := scanSSHResponse(scanner, begin, end)
			if err != nil {
				return int64(len(response)), fmt.Errorf("workload: read ssh response: %w; stderr: %s", err, stderr.String())
			}
			if status != 0 {
				return int64(len(response)), fmt.Errorf("workload: ssh command exited with status %d", status)
			}
			if !strings.Contains(response, command.Expect) {
				return int64(len(response)), fmt.Errorf("workload: ssh command response does not contain expected response %q", command.Expect)
			}
			return int64(len(response)), nil
		})
		if err != nil {
			return
		}
	}

	_, _ = io.WriteString(stdin, "exit\n")
	_ = stdin.Close()
	waited = true
	if err := cmd.Wait(); err != nil && ctx.Err() == nil {
		r.Logger.Warn("ssh session did not close cleanly", "task", task.Name, "error", err,
			"stderr", stderr.String())
	}
}

func (r *Runner) recordSSHSetupFailure(state *runState, task *Task, err error) {
	now := time.Now()
	state.add(Record{
		TimeNS:   now.UnixNano(),
		Task:     task.Name,
		Kind:     string(task.Kind),
		Sequence: 1,
		OffsetUS: now.Sub(state.start).Microseconds(),
		Error:    err.Error(),
	})
	r.Logger.Warn("ssh session failed", "task", task.Name, "error", err)
}

func sshArgs(task *Task, cfg SSHConfig, proxy string) ([]string, error) {
	if cfg.IdentityFile == "" {
		return nil, errors.New("workload: SSH identity file is required")
	}
	if cfg.KnownHostsFile == "" {
		return nil, errors.New("workload: SSH known-hosts file is required")
	}
	if proxy != "" && cfg.ProxyCommand == "" {
		return nil, errors.New("workload: SSH proxy command is required when SOCKS5 is enabled")
	}
	host, port, err := net.SplitHostPort(task.Target)
	if err != nil {
		return nil, fmt.Errorf("workload: invalid SSH target %q: %w", task.Target, err)
	}
	timeout := cfg.ConnectTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	seconds := int(math.Ceil(timeout.Seconds()))
	if seconds < 1 {
		seconds = 1
	}

	args := []string{
		"-F", "/dev/null",
		"-T",
		"-o", "BatchMode=yes",
		"-o", "StrictHostKeyChecking=yes",
		"-o", "UserKnownHostsFile=" + cfg.KnownHostsFile,
		"-o", "GlobalKnownHostsFile=/dev/null",
		"-o", "IdentitiesOnly=yes",
		"-o", "PasswordAuthentication=no",
		"-o", "KbdInteractiveAuthentication=no",
		"-o", "PreferredAuthentications=publickey",
		"-o", "NumberOfPasswordPrompts=0",
		"-o", "UpdateHostKeys=no",
		"-o", "ControlMaster=no",
		"-o", "LogLevel=ERROR",
		"-o", "ConnectTimeout=" + strconv.Itoa(seconds),
	}
	if proxy != "" {
		proxyCommand := shellQuote(cfg.ProxyCommand) + " -proxy " + shellQuote(proxy) + " %h %p"
		args = append(args, "-o", "ProxyCommand="+proxyCommand)
	}
	args = append(args,
		"-i", cfg.IdentityFile,
		"-p", port,
		task.User+"@"+host,
	)
	return args, nil
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", `'"'"'`) + "'"
}

func sshMarkers(seed uint64, taskIndex, sequence int) (string, string) {
	token := fmt.Sprintf("%016x_%04d_%04d__", seed, taskIndex, sequence)
	return sshBeginPrefix + token, sshEndPrefix + token
}

func scanUntilMarker(scanner *bufio.Scanner, marker string, limit int) error {
	seen := 0
	for scanner.Scan() {
		seen += len(scanner.Bytes()) + 1
		if seen > limit {
			return fmt.Errorf("output before marker exceeds %d bytes", limit)
		}
		if scanner.Text() == marker {
			return nil
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

func scanSSHResponse(scanner *bufio.Scanner, begin, end string) (string, int, error) {
	if err := scanUntilMarker(scanner, begin, maxSSHPreludeBytes); err != nil {
		return "", 0, err
	}
	var response strings.Builder
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, end+":") {
			status, err := strconv.Atoi(strings.TrimPrefix(line, end+":"))
			if err != nil {
				return response.String(), 0, fmt.Errorf("invalid SSH exit marker %q", line)
			}
			return response.String(), status, nil
		}
		if response.Len()+len(line)+1 > maxSSHResponseBytes {
			return response.String(), 0, fmt.Errorf("SSH response exceeds %d bytes", maxSSHResponseBytes)
		}
		response.WriteString(line)
		response.WriteByte('\n')
	}
	if err := scanner.Err(); err != nil {
		return response.String(), 0, err
	}
	return response.String(), 0, io.ErrUnexpectedEOF
}

type boundedBuffer struct {
	mu    sync.Mutex
	data  []byte
	limit int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n := len(p)
	limit := b.limit
	if limit <= 0 {
		limit = maxSSHStderrBytes
	}
	if len(p) >= limit {
		b.data = append(b.data[:0], p[len(p)-limit:]...)
		return n, nil
	}
	b.data = append(b.data, p...)
	if extra := len(b.data) - limit; extra > 0 {
		copy(b.data, b.data[extra:])
		b.data = b.data[:limit]
	}
	return n, nil
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.data)
}
