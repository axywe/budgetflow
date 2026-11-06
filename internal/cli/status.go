package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/clawud/budgetflow/internal/tunnel"
)

// StatusSource provides the checks and snapshot emitted by both endpoints.
type StatusSource interface {
	CheckInvariants() error
	Snapshot() tunnel.Snapshot
}

// PrintStatus emits checked snapshots until cancellation or a failed check/write.
func PrintStatus(ctx context.Context, source StatusSource, every time.Duration, output io.Writer) error {
	if every <= 0 {
		return errors.New("cli: status interval must be positive")
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	enc := json.NewEncoder(output)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := writeStatus(enc, source); err != nil {
				return err
			}
		}
	}
}

func writeStatus(enc *json.Encoder, source StatusSource) error {
	if err := source.CheckInvariants(); err != nil {
		writeErr := enc.Encode(map[string]string{"invariant_violation": err.Error()})
		return fmt.Errorf("cli: invariant check failed: %w", errors.Join(err, writeErr))
	}
	if err := enc.Encode(source.Snapshot()); err != nil {
		return fmt.Errorf("cli: write status: %w", err)
	}
	return nil
}
