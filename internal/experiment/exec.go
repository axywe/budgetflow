package experiment

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// Process is a long-running command owned by the harness.
type Process interface {
	Stop(time.Duration) error
}

// Executor runs one-shot commands and starts owned processes.
type Executor interface {
	Run(context.Context, CommandSpec) error
	Start(CommandSpec) (Process, error)
}

// OSExecutor executes commands without a shell.
type OSExecutor struct{}

// ErrProcessExited means a supervised service died before cleanup began.
var ErrProcessExited = errors.New("experiment: supervised process exited early")

// Run executes one command and waits for it.
func (OSExecutor) Run(ctx context.Context, spec CommandSpec) error {
	cmd := exec.Command(spec.Name, spec.Args...)
	cmd.Dir = spec.Dir
	if spec.Env != nil {
		cmd.Env = spec.Env
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, stderr, err := commandOutputs(spec)
	if err != nil {
		return err
	}
	defer stdout.Close()
	defer stderr.Close()
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("experiment: %s: %w", spec.Name, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("experiment: %s: %w", spec.Name, err)
		}
		return nil
	case <-ctx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			<-done
		}
		return ctx.Err()
	}
}

// Start starts a command in its own process group.
func (OSExecutor) Start(spec CommandSpec) (Process, error) {
	cmd := exec.Command(spec.Name, spec.Args...)
	cmd.Dir = spec.Dir
	if spec.Env != nil {
		cmd.Env = spec.Env
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdout, stderr, err := commandOutputs(spec)
	if err != nil {
		return nil, err
	}
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		_ = stdout.Close()
		_ = stderr.Close()
		return nil, fmt.Errorf("experiment: start %s: %w", spec.Name, err)
	}
	process := &osProcess{cmd: cmd, done: make(chan struct{})}
	go func() {
		err := cmd.Wait()
		_ = stdout.Close()
		_ = stderr.Close()
		process.mu.Lock()
		process.waitErr = err
		process.exitedBeforeStop = !process.stopRequested
		process.mu.Unlock()
		close(process.done)
	}()
	return process, nil
}

type osProcess struct {
	cmd  *exec.Cmd
	done chan struct{}

	mu               sync.Mutex
	waitErr          error
	stopRequested    bool
	exitedBeforeStop bool
}

func (p *osProcess) Stop(timeout time.Duration) error {
	p.mu.Lock()
	if p.stopRequested {
		p.mu.Unlock()
		<-p.done
		return nil
	}
	p.mu.Unlock()
	select {
	case <-p.done:
		p.mu.Lock()
		early, err := p.exitedBeforeStop, p.waitErr
		p.mu.Unlock()
		if !early {
			return nil
		}
		if err != nil {
			return fmt.Errorf("%w: %v", ErrProcessExited, err)
		}
		return ErrProcessExited
	default:
	}
	p.mu.Lock()
	p.stopRequested = true
	p.mu.Unlock()
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if err := syscall.Kill(-p.cmd.Process.Pid, syscall.SIGTERM); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-p.done:
		return nil
	case <-timer.C:
		if err := syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
			return err
		}
		<-p.done
		return fmt.Errorf("experiment: process %s did not stop within %s", p.cmd.Path, timeout)
	}
}

func (p *osProcess) result() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.waitErr
}

func commandOutputs(spec CommandSpec) (*os.File, *os.File, error) {
	stdout, err := openCommandOutput(spec.StdoutPath)
	if err != nil {
		return nil, nil, err
	}
	stderr, err := openCommandOutput(spec.StderrPath)
	if err != nil {
		_ = stdout.Close()
		return nil, nil, err
	}
	return stdout, stderr, nil
}

func openCommandOutput(path string) (*os.File, error) {
	if path == "" {
		return os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
}
