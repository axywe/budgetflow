package flow

import "time"

// Static is the baseline policy: every stream keeps the same target window for
// its whole lifetime. It is instantiated twice in the evaluation, as
// static-small (W_min) and as static-large (W_max).
type Static struct {
	name   string
	window uint64
}

// NewStatic returns a policy with a constant target window.
func NewStatic(name string, window uint64) *Static {
	return &Static{name: name, window: window}
}

// Name implements Policy.
func (s *Static) Name() string { return s.name }

// OnBlocked implements Policy. A static window ignores the demand signal.
func (s *Static) OnBlocked(uint32, uint64) {}

// OnConsumed implements Policy.
func (s *Static) OnConsumed(uint32, uint64) {}

// OnBuffered implements Policy.
func (s *Static) OnBuffered(uint32, uint64, time.Duration) {}

// TargetWindow implements Policy.
func (s *Static) TargetWindow(uint32) uint64 { return s.window }
