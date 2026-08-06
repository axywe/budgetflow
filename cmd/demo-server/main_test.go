package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestBulkEndpointServesTheRequestedSize(t *testing.T) {
	mux := newMux(1 << 20)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/bulk?size=100000", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := rec.Body.Len(); got != 100000 {
		t.Fatalf("served %d bytes, want 100000", got)
	}
	if got := rec.Header().Get("Content-Length"); got != "100000" {
		t.Fatalf("content length = %q", got)
	}

	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/bulk?size=2097152", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("an oversized request returned %d", rec.Code)
	}
}

func TestSmallEndpointServesShortObjects(t *testing.T) {
	mux := newMux(1 << 20)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/small", nil))
	if rec.Code != http.StatusOK || rec.Body.Len() != 4<<10 {
		t.Fatalf("status %d, %d bytes", rec.Code, rec.Body.Len())
	}

	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/small?size=abc", nil))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("an invalid size returned %d", rec.Code)
	}
}

func TestUploadEndpointCountsTheBody(t *testing.T) {
	mux := newMux(1 << 20)
	body := bytes.Repeat([]byte{7}, 4096)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if got := strings.TrimSpace(rec.Body.String()); got != strconv.Itoa(len(body)) {
		t.Fatalf("reported %q bytes, want %d", got, len(body))
	}
}

func TestParseSizeAppliesTheFallbackAndTheLimit(t *testing.T) {
	cases := []struct {
		raw      string
		fallback int64
		max      int64
		want     int64
		wantErr  bool
	}{
		{"", 4096, 1 << 20, 4096, false},
		{"0", 4096, 1 << 20, 0, false},
		{"65536", 4096, 1 << 20, 65536, false},
		{"1048577", 4096, 1 << 20, 0, true},
		{"-1", 4096, 1 << 20, 0, true},
		{"abc", 4096, 1 << 20, 0, true},
	}
	for _, tc := range cases {
		got, err := parseSize(tc.raw, tc.fallback, tc.max)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("parseSize(%q) = %d, want an error", tc.raw, got)
			}
			continue
		}
		if err != nil {
			t.Fatalf("parseSize(%q): %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("parseSize(%q) = %d, want %d", tc.raw, got, tc.want)
		}
	}
}

func TestSizeErrorsAreDescriptive(t *testing.T) {
	if errInvalidSize.Error() == "" || errSizeTooLarge.Error() == "" {
		t.Fatal("size errors must carry a message")
	}
}
