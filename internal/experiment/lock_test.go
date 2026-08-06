package experiment

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestAcquireLabLockExcludesConcurrentHarnesses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "lab.lock")
	first, err := AcquireLabLock(path)
	if err != nil {
		t.Fatalf("first lock: %v", err)
	}
	if _, err := AcquireLabLock(path); !errors.Is(err, ErrLabLocked) {
		t.Fatalf("second lock = %v, want ErrLabLocked", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	second, err := AcquireLabLock(path)
	if err != nil {
		t.Fatalf("lock after release: %v", err)
	}
	_ = second.Close()
}
