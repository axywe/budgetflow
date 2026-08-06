package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

// maxControlDelay bounds a rate change, so that a mistyped scenario cannot
// stall the receiver for the rest of the run.
const maxControlDelay = 10 * time.Second

// rateControl is the live read rate of the sink. The main scenario slows the
// receiver down in the middle of a run and speeds it up again, so the rate has
// to be a runtime value rather than a start-up flag.
type rateControl struct {
	delayNS atomic.Int64
}

func newRateControl(initial time.Duration) *rateControl {
	c := &rateControl{}
	c.delayNS.Store(int64(initial))
	return c
}

func (c *rateControl) delay() time.Duration {
	return time.Duration(c.delayNS.Load())
}

// ServeHTTP reports the current delay on GET and sets it on any other method.
func (c *rateControl) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		raw := r.URL.Query().Get("delay")
		d, err := time.ParseDuration(raw)
		switch {
		case raw == "":
			http.Error(w, "workload: delay is required, for example ?delay=200ms", http.StatusBadRequest)
			return
		case err != nil:
			http.Error(w, fmt.Sprintf("workload: invalid delay %q", raw), http.StatusBadRequest)
			return
		case d < 0:
			http.Error(w, "workload: delay must not be negative", http.StatusBadRequest)
			return
		case d > maxControlDelay:
			http.Error(w, fmt.Sprintf("workload: delay %s exceeds the %s bound", d, maxControlDelay),
				http.StatusBadRequest)
			return
		}
		c.delayNS.Store(int64(d))
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(struct {
		Delay string `json:"delay"`
	}{Delay: c.delay().String()})
}
