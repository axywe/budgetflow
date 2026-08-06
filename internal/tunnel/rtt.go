package tunnel

import (
	"sync"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/telemetry"
)

// rttEstimator measures the round-trip time of the tunnel control loop with
// PING and PONG frames. The control loop RTT, not the path RTT, is what
// determines how quickly a window update can reach the sender, so it is the
// reference for both the fast-epoch and the slow-consumer thresholds.
type rttEstimator struct {
	clock  flow.Clock
	events telemetry.Recorder

	mu      sync.Mutex
	srtt    time.Duration
	pending map[uint64]time.Time
	next    uint64
	samples uint64
}

const maxPendingPings = 64

func newRTTEstimator(clock flow.Clock, initial time.Duration, events telemetry.Recorder) *rttEstimator {
	if clock == nil {
		clock = flow.SystemClock{}
	}
	if events == nil {
		events = telemetry.Nop()
	}
	return &rttEstimator{
		clock:   clock,
		events:  events,
		srtt:    initial,
		pending: make(map[uint64]time.Time),
	}
}

// SRTT implements flow.RTTSource.
func (r *rttEstimator) SRTT() time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.srtt
}

// nextToken registers a new ping and returns its token.
func (r *rttEstimator) nextToken() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.pending) >= maxPendingPings {
		r.pending = make(map[uint64]time.Time)
	}
	r.next++
	r.pending[r.next] = r.clock.Now()
	return r.next
}

// onPong folds a sample into the smoothed estimate using the RFC 6298 rule.
func (r *rttEstimator) onPong(token uint64) {
	r.mu.Lock()
	sent, ok := r.pending[token]
	if !ok {
		r.mu.Unlock()
		return
	}
	delete(r.pending, token)
	sample := r.clock.Now().Sub(sent)
	if sample <= 0 {
		r.mu.Unlock()
		return
	}
	if r.samples == 0 {
		r.srtt = sample
	} else {
		r.srtt = (7*r.srtt + sample) / 8
	}
	r.samples++
	srtt := r.srtt
	r.mu.Unlock()

	r.events.Record(telemetry.Event{
		Event:  telemetry.EventRTTSample,
		SRTTUS: srtt.Microseconds(),
		AgeUS:  sample.Microseconds(),
	})
}
