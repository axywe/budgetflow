package flow

import "github.com/clawud/budgetflow/internal/telemetry"

// NewGrowthOnly returns the stronger baseline of the evaluation: classic
// bandwidth-delay-product oriented auto-tuning. The target window grows
// exactly like the adaptive policy, but it is never reduced and never reset
// after an idle period.
//
// The comparison against this baseline answers whether budget-aware backoff
// contributes anything beyond ordinary window auto-tuning.
func NewGrowthOnly(cfg Config, clock Clock, rtt RTTSource, events telemetry.Recorder) Policy {
	return newWindowPolicy("growth-only", cfg, clock, rtt, events,
		windowFeatures{Backoff: false, IdleReset: false})
}
