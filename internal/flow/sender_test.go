package flow_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/testutil"
)

func TestSenderIgnoresARepeatedOpen(t *testing.T) {
	s := flow.NewSender(nil)
	s.OpenStream(1, 4096)
	s.OpenStream(1, 999999)
	s.SetMaxData(1 << 20)
	if got := s.Available(1); got != 4096 {
		t.Fatalf("available = %d, want the first announced limit 4096", got)
	}
}

func TestSenderLimitsAreMonotonic(t *testing.T) {
	s := flow.NewSender(nil)
	s.OpenStream(1, 100)

	if s.SetStreamLimit(1, 100) {
		t.Fatal("a repeated stream limit must not widen the window")
	}
	if s.SetStreamLimit(1, 50) {
		t.Fatal("a lower stream limit must be ignored")
	}
	if !s.SetStreamLimit(1, 200) {
		t.Fatal("a higher stream limit must be applied")
	}
	if s.SetStreamLimit(9, 500) {
		t.Fatal("a limit for an unknown stream must be ignored")
	}

	if !s.SetMaxData(1000) {
		t.Fatal("the first connection limit must be applied")
	}
	if s.SetMaxData(1000) || s.SetMaxData(500) {
		t.Fatal("the connection limit must be monotonic")
	}
}

func TestAvailableIsTheMinimumOfBothCredits(t *testing.T) {
	s := flow.NewSender(nil)
	s.OpenStream(1, 8192)

	if got := s.Available(1); got != 0 {
		t.Fatalf("available = %d without connection credit", got)
	}
	s.SetMaxData(4096)
	if got := s.Available(1); got != 4096 {
		t.Fatalf("available = %d, want the connection credit 4096", got)
	}
	s.SetMaxData(16384)
	if got := s.Available(1); got != 8192 {
		t.Fatalf("available = %d, want the stream credit 8192", got)
	}
	if got := s.Available(99); got != 0 {
		t.Fatalf("available on an unknown stream = %d", got)
	}
	if got := s.ConnectionAvailable(); got != 16384 {
		t.Fatalf("connection credit = %d", got)
	}
}

func TestReserveAdvancesTheOffsetAndSharesTheConnectionCredit(t *testing.T) {
	s := flow.NewSender(nil)
	s.OpenStream(1, 10_000)
	s.OpenStream(3, 10_000)
	s.SetMaxData(6_000)

	offset, granted := s.Reserve(1, 4_000)
	if offset != 0 || granted != 4_000 {
		t.Fatalf("first reserve = (%d, %d)", offset, granted)
	}
	offset, granted = s.Reserve(1, 4_000)
	if offset != 4_000 || granted != 2_000 {
		t.Fatalf("second reserve = (%d, %d), want the remaining connection credit", offset, granted)
	}
	if _, granted := s.Reserve(3, 1); granted != 0 {
		t.Fatal("the connection credit was exhausted by the first stream")
	}
	if got := s.Offset(1); got != 6_000 {
		t.Fatalf("offset = %d, want 6000", got)
	}
	if got := s.Residual(1); got != 4_000 {
		t.Fatalf("residual = %d, want 4000", got)
	}
	if offset, granted := s.Reserve(99, 10); offset != 0 || granted != 0 {
		t.Fatalf("reserve on an unknown stream = (%d, %d)", offset, granted)
	}
	if got := s.Offset(99); got != 0 {
		t.Fatalf("offset of an unknown stream = %d", got)
	}
	if got := s.Residual(99); got != 0 {
		t.Fatalf("residual of an unknown stream = %d", got)
	}
	if err := s.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}

func TestBlockedIsReportedOncePerAnnouncedLimit(t *testing.T) {
	s := flow.NewSender(nil)
	s.OpenStream(1, 100)
	s.SetMaxData(1000)

	report, limit := s.MarkBlocked(1)
	if !report || limit != 100 {
		t.Fatalf("first report = (%v, %d)", report, limit)
	}
	if report, _ := s.MarkBlocked(1); report {
		t.Fatal("the same limit must not be reported twice")
	}

	s.SetStreamLimit(1, 200)
	if report, limit := s.MarkBlocked(1); !report || limit != 200 {
		t.Fatalf("report after a new limit = (%v, %d)", report, limit)
	}
	if report, _ := s.MarkBlocked(99); report {
		t.Fatal("an unknown stream must not be reported")
	}
}

func TestConnectionBlockedIsReportedOncePerLimit(t *testing.T) {
	s := flow.NewSender(nil)
	s.SetMaxData(1000)

	report, limit := s.MarkConnectionBlocked()
	if !report || limit != 1000 {
		t.Fatalf("first report = (%v, %d)", report, limit)
	}
	if report, _ := s.MarkConnectionBlocked(); report {
		t.Fatal("the same connection limit must not be reported twice")
	}
	s.SetMaxData(2000)
	if report, limit := s.MarkConnectionBlocked(); !report || limit != 2000 {
		t.Fatalf("report after a new limit = (%v, %d)", report, limit)
	}
}

func TestClosingAStreamReportsTheResidualCredit(t *testing.T) {
	s := flow.NewSender(nil)
	s.OpenStream(1, 5000)
	s.SetMaxData(5000)
	s.Reserve(1, 1000)

	if got := s.CloseStream(1); got != 4000 {
		t.Fatalf("residual credit = %d, want 4000", got)
	}
	if got := s.CloseStream(1); got != 0 {
		t.Fatalf("closing twice returned %d", got)
	}
}

func TestSenderRecordsBlockedTimeInTheMetrics(t *testing.T) {
	clock := testutil.NewFakeClock(time.Time{})
	metrics := flow.NewMetrics(clock)
	s := flow.NewSender(metrics)
	s.OpenStream(1, 0)

	s.MarkBlocked(1)
	clock.Advance(250 * time.Millisecond)
	s.SetStreamLimit(1, 4096)

	snap := metrics.Snapshot()
	if len(snap) != 1 || snap[0].BlockedTime != 250*time.Millisecond {
		t.Fatalf("metrics = %+v", snap)
	}

	// A successful reservation also ends a stall.
	s.SetMaxData(4096)
	s.MarkBlocked(1)
	clock.Advance(100 * time.Millisecond)
	s.Reserve(1, 1024)
	clock.Advance(time.Second)
	if got := metrics.Snapshot()[0].BlockedTime; got != 350*time.Millisecond {
		t.Fatalf("blocked time = %v, want 350ms", got)
	}
}

func TestSenderInvariantsDetectAnOverrun(t *testing.T) {
	err := &flow.InvariantError{Stream: 5, Detail: "S_i > L_i", Got: 10, Limit: 5}
	if !strings.Contains(err.Error(), "S_i > L_i") {
		t.Fatalf("error = %q", err.Error())
	}

	s := flow.NewSender(nil)
	s.OpenStream(1, 1024)
	s.SetMaxData(1024)
	s.Reserve(1, 1024)
	if err := s.CheckInvariants(); err != nil {
		t.Fatalf("a fully used window must be legal: %v", err)
	}
}

func TestSenderIsSafeForConcurrentUse(t *testing.T) {
	s := flow.NewSender(flow.NewMetrics(nil))
	const streams = 6
	for id := uint32(1); id <= streams; id++ {
		s.OpenStream(id, 0)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 500; i++ {
			s.SetMaxData(uint64(i) * 4096)
			for id := uint32(1); id <= streams; id++ {
				s.SetStreamLimit(id, uint64(i)*1024)
			}
		}
	}()

	for id := uint32(1); id <= streams; id++ {
		wg.Add(1)
		go func(id uint32) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				if _, granted := s.Reserve(id, 256); granted == 0 {
					s.MarkBlocked(id)
					s.MarkConnectionBlocked()
				}
				if err := s.CheckInvariants(); err != nil {
					t.Errorf("invariants: %v", err)
					return
				}
			}
		}(id)
	}
	wg.Wait()

	if err := s.CheckInvariants(); err != nil {
		t.Fatalf("final invariants: %v", err)
	}
}
