package flow_test

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/testutil"
)

// peer models a correct sender: it tracks the limits it was told about and
// never sends beyond them. The receiver must therefore never report a
// violation, and its invariants must hold after every single operation.
type peer struct {
	id        uint32
	sent      uint64
	consumed  uint64
	limit     uint64
	connLimit uint64
	connSent  *uint64
}

func (p *peer) available() uint64 {
	stream := p.limit - p.sent
	conn := p.connLimit - *p.connSent
	if conn < stream {
		return conn
	}
	return stream
}

func (p *peer) apply(grants []flow.Grant) {
	for _, g := range grants {
		if g.StreamID == 0 {
			if g.MaxOffset > p.connLimit {
				p.connLimit = g.MaxOffset
			}
			continue
		}
		if g.StreamID == p.id && g.MaxOffset > p.limit {
			p.limit = g.MaxOffset
		}
	}
}

func TestReceiverKeepsItsInvariantsUnderRandomTraffic(t *testing.T) {
	for _, policyName := range flow.PolicyNames() {
		t.Run(policyName, func(t *testing.T) {
			for seed := uint64(1); seed <= 8; seed++ {
				runRandomSession(t, policyName, seed)
			}
		})
	}
}

func runRandomSession(t *testing.T, policyName string, seed uint64) {
	t.Helper()

	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	policy, err := flow.NewPolicy(policyName, cfg, clock, flow.FixedRTT(testSRTT), nil)
	if err != nil {
		t.Fatalf("NewPolicy: %v", err)
	}
	r := flow.NewReceiver(cfg, policy, clock, nil)

	rng := rand.New(rand.NewPCG(seed, 0xA5A5A5A5))
	peers := map[uint32]*peer{}
	var connSent uint64
	connLimit := r.InitialMaxData()
	nextID := uint32(1)

	check := func(step int, op string) {
		t.Helper()
		if err := r.CheckInvariants(); err != nil {
			t.Fatalf("%s seed %d step %d after %s: %v", policyName, seed, step, op, err)
		}
		snap := r.Snapshot()
		if snap.Committed > cfg.MemoryBudget {
			t.Fatalf("%s seed %d step %d after %s: committed %d exceeds the budget %d",
				policyName, seed, step, op, snap.Committed, cfg.MemoryBudget)
		}
		if snap.Buffered > cfg.MemoryBudget {
			t.Fatalf("%s seed %d step %d after %s: buffered %d exceeds the budget %d",
				policyName, seed, step, op, snap.Buffered, cfg.MemoryBudget)
		}
		for _, s := range snap.Streams {
			if s.TargetWindow < cfg.MinWindow || s.TargetWindow > cfg.MaxWindow {
				t.Fatalf("%s seed %d step %d: stream %d window %d outside [%d, %d]",
					policyName, seed, step, s.StreamID, s.TargetWindow, cfg.MinWindow, cfg.MaxWindow)
			}
		}
	}

	pick := func() *peer {
		for _, p := range peers {
			return p
		}
		return nil
	}

	for step := 0; step < 400; step++ {
		clock.Advance(time.Duration(rng.IntN(40)) * time.Millisecond)

		switch rng.IntN(10) {
		case 0, 1: // open a stream
			if len(peers) >= 6 {
				continue
			}
			id := nextID
			nextID += 2
			limit, err := r.OpenStream(id)
			if err != nil {
				t.Fatalf("OpenStream(%d): %v", id, err)
			}
			peers[id] = &peer{id: id, limit: limit, connLimit: connLimit, connSent: &connSent}
			check(step, "open")

		case 2, 3, 4: // send data the peer is allowed to send
			p := pick()
			if p == nil {
				continue
			}
			available := p.available()
			if available == 0 {
				grants := r.OnPeerBlocked(p.id, p.limit)
				p.apply(grants)
				for _, g := range grants {
					if g.StreamID == 0 && g.MaxOffset > connLimit {
						connLimit = g.MaxOffset
					}
				}
				check(step, "blocked")
				continue
			}
			n := uint64(rng.IntN(int(available))) + 1
			if err := r.OnData(p.id, p.sent, n); err != nil {
				t.Fatalf("%s seed %d step %d: a legal transfer of %d bytes was refused: %v",
					policyName, seed, step, n, err)
			}
			p.sent += n
			connSent += n
			check(step, "data")

		case 5, 6, 7: // the local receiver releases some data
			p := pick()
			if p == nil {
				continue
			}
			buffered := p.sent - p.consumed
			if buffered == 0 {
				continue
			}
			n := uint64(rng.IntN(int(buffered))) + 1
			grants := r.OnConsumed(p.id, n)
			p.consumed += n
			p.apply(grants)
			for _, g := range grants {
				if g.StreamID == 0 && g.MaxOffset > connLimit {
					connLimit = g.MaxOffset
				}
			}
			for _, other := range peers {
				other.connLimit = connLimit
			}
			check(step, "consume")

		case 8: // time based re-evaluation
			grants := r.Tick()
			for _, g := range grants {
				if g.StreamID == 0 {
					if g.MaxOffset > connLimit {
						connLimit = g.MaxOffset
					}
					continue
				}
				if target, ok := peers[g.StreamID]; ok && g.MaxOffset > target.limit {
					target.limit = g.MaxOffset
				}
			}
			for _, other := range peers {
				other.connLimit = connLimit
			}
			check(step, "tick")

		case 9: // close a stream or stall a local write
			p := pick()
			if p == nil {
				continue
			}
			if rng.IntN(2) == 0 {
				r.OnLocalWriteBlocked(p.id, rng.IntN(2) == 0)
				check(step, "local write")
				continue
			}
			grants := r.CloseStream(p.id)
			delete(peers, p.id)
			for _, g := range grants {
				if g.StreamID == 0 && g.MaxOffset > connLimit {
					connLimit = g.MaxOffset
				}
			}
			for _, other := range peers {
				other.connLimit = connLimit
			}
			check(step, "close")
		}
	}
}

func TestReceiverAlwaysRefusesAnOverrun(t *testing.T) {
	cfg := testConfig()
	clock := testutil.NewFakeClock(time.Time{})
	rng := rand.New(rand.NewPCG(7, 11))

	for i := 0; i < 50; i++ {
		r := flow.NewReceiver(cfg, flow.NewStatic("static", cfg.MinWindow), clock, nil)
		limit, err := r.OpenStream(1)
		if err != nil {
			t.Fatalf("OpenStream: %v", err)
		}
		legal := uint64(rng.Int64N(int64(limit)))
		if legal > 0 {
			if err := r.OnData(1, 0, legal); err != nil {
				t.Fatalf("a legal transfer was refused: %v", err)
			}
		}
		overrun := limit - legal + uint64(rng.Int64N(1024)) + 1
		if err := r.OnData(1, legal, overrun); !errors.Is(err, flow.ErrFlowControl) {
			t.Fatalf("overrun of %d bytes past the limit %d returned %v",
				overrun, limit, err)
		}
		if err := r.CheckInvariants(); err != nil {
			t.Fatalf("invariants after a refused overrun: %v", err)
		}
	}
}

func TestConnectionLimitRefusesAnOverrunAcrossStreams(t *testing.T) {
	cfg := testConfig()
	cfg.MemoryBudget = 64 << 10
	cfg.MinWindow = 32 << 10
	cfg.MaxWindow = 64 << 10
	clock := testutil.NewFakeClock(time.Time{})
	r := flow.NewReceiver(cfg, flow.NewStatic("static-large", cfg.MaxWindow), clock, nil)

	// Three streams may each be authorised up to W_max, which together
	// oversubscribe the budget; the connection limit is what holds.
	var accepted uint64
	for id := uint32(1); id <= 3; id++ {
		limit, err := r.OpenStream(id)
		if err != nil {
			t.Fatalf("OpenStream(%d): %v", id, err)
		}
		if err := r.OnData(id, 0, limit); err != nil {
			if !errors.Is(err, flow.ErrFlowControl) {
				t.Fatalf("stream %d: %v", id, err)
			}
			continue
		}
		accepted += limit
	}
	if accepted > cfg.MemoryBudget {
		t.Fatalf("accepted %d bytes with a budget of %d", accepted, cfg.MemoryBudget)
	}
	if err := r.CheckInvariants(); err != nil {
		t.Fatalf("invariants: %v", err)
	}
}
