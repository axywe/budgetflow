package experiment

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// ErrLabLocked means another harness owns the fixed namespace topology.
var ErrLabLocked = errors.New("experiment: lab is already running")

// LabLock exclusively owns the fixed namespaces and service ports.
type LabLock struct {
	file *os.File
}

// AcquireLabLock takes a nonblocking host-local file lock.
func AcquireLabLock(path string) (*LabLock, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, ErrLabLocked
		}
		return nil, fmt.Errorf("experiment: acquire lab lock: %w", err)
	}
	return &LabLock{file: file}, nil
}

// Close releases the lock.
func (l *LabLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	closeErr := l.file.Close()
	l.file = nil
	return errors.Join(err, closeErr)
}
