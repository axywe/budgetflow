package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRateControlStartsAtTheConfiguredDelay(t *testing.T) {
	c := newRateControl(50 * time.Millisecond)
	if got := c.delay(); got != 50*time.Millisecond {
		t.Fatalf("delay = %s, want 50ms", got)
	}
}

func TestRateControlUpdatesTheDelay(t *testing.T) {
	c := newRateControl(50 * time.Millisecond)
	rec := httptest.NewRecorder()
	c.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/rate?delay=200ms", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body)
	}
	if got := c.delay(); got != 200*time.Millisecond {
		t.Fatalf("delay = %s, want 200ms", got)
	}

	var body struct {
		Delay string `json:"delay"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if body.Delay != "200ms" {
		t.Errorf("reported delay = %q, want %q", body.Delay, "200ms")
	}
}

func TestRateControlReportsTheCurrentDelay(t *testing.T) {
	c := newRateControl(75 * time.Millisecond)
	rec := httptest.NewRecorder()
	c.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/rate", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := c.delay(); got != 75*time.Millisecond {
		t.Fatalf("a read must not change the delay, got %s", got)
	}
}

func TestRateControlRejectsAnUnusableDelay(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{name: "not a duration", query: "?delay=soon"},
		{name: "no unit", query: "?delay=200"},
		{name: "negative", query: "?delay=-1ms"},
		{name: "beyond the bound", query: "?delay=1h"},
		{name: "missing", query: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := newRateControl(50 * time.Millisecond)
			rec := httptest.NewRecorder()
			c.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/rate"+tc.query, nil))

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", rec.Code)
			}
			if got := c.delay(); got != 50*time.Millisecond {
				t.Fatalf("delay = %s, want the rejected request to change nothing", got)
			}
		})
	}
}

func TestRateControlAcceptsZeroForFullSpeed(t *testing.T) {
	c := newRateControl(50 * time.Millisecond)
	rec := httptest.NewRecorder()
	c.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/rate?delay=0s", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rec.Code, rec.Body)
	}
	if got := c.delay(); got != 0 {
		t.Fatalf("delay = %s, want 0", got)
	}
}
