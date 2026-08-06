package experiment

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func TestOSExecutorCapturesCommandOutput(t *testing.T) {
	dir := t.TempDir()
	spec := helperSpec(dir, "exit")
	if err := (OSExecutor{}).Run(context.Background(), spec); err != nil {
		t.Fatalf("run: %v", err)
	}
	stdout, _ := os.ReadFile(spec.StdoutPath)
	stderr, _ := os.ReadFile(spec.StderrPath)
	if string(stdout) != "stdout\n" || string(stderr) != "stderr\n" {
		t.Fatalf("stdout=%q stderr=%q", stdout, stderr)
	}
}

func TestOSExecutorStopsAndReapsAProcessGroup(t *testing.T) {
	dir := t.TempDir()
	spec := helperSpec(dir, "wait")
	process, err := (OSExecutor{}).Start(spec)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	ready := filepath.Join(dir, "ready")
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("helper did not become ready")
		}
		time.Sleep(time.Millisecond)
	}
	if err := process.Stop(5 * time.Second); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "stopped")); err != nil {
		t.Fatalf("helper did not handle SIGTERM: %v", err)
	}
	if err := process.Stop(time.Second); err != nil {
		t.Fatalf("second stop: %v", err)
	}
}

func TestOSExecutorReportsAProcessThatExitedBeforeCleanup(t *testing.T) {
	dir := t.TempDir()
	process, err := (OSExecutor{}).Start(helperSpec(dir, "exit"))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	<-process.(*osProcess).done
	if err := process.Stop(time.Second); !errors.Is(err, ErrProcessExited) {
		t.Fatalf("stop = %v, want ErrProcessExited", err)
	}
}

func TestOSExecutorRunUsesGracefulGroupShutdownOnContextExpiry(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := (OSExecutor{}).Run(ctx, helperSpec(dir, "wait"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("run = %v, want context deadline", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "stopped")); err != nil {
		t.Fatalf("helper did not receive graceful termination: %v", err)
	}
}

func helperSpec(dir, mode string) CommandSpec {
	return CommandSpec{
		Name:       os.Args[0],
		Args:       []string{"-test.run=TestExecutorHelperProcess", "--", mode, dir},
		StdoutPath: filepath.Join(dir, "stdout.log"),
		StderrPath: filepath.Join(dir, "stderr.log"),
		Env:        append(os.Environ(), "BUDGETFLOW_EXEC_HELPER=1"),
	}
}

func TestExecutorHelperProcess(t *testing.T) {
	if os.Getenv("BUDGETFLOW_EXEC_HELPER") != "1" {
		return
	}
	args := os.Args
	separator := 0
	for i, arg := range args {
		if arg == "--" {
			separator = i
			break
		}
	}
	mode, dir := args[separator+1], args[separator+2]
	_, _ = os.Stdout.WriteString("stdout\n")
	_, _ = os.Stderr.WriteString("stderr\n")
	if mode == "exit" {
		os.Exit(0)
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	if err := os.WriteFile(filepath.Join(dir, "ready"), []byte("ready"), 0o600); err != nil {
		os.Exit(2)
	}
	<-term
	_ = os.WriteFile(filepath.Join(dir, "stopped"), []byte("stopped"), 0o600)
	os.Exit(0)
}
