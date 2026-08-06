// Package tunnel multiplexes independent logical streams over a single
// reliable byte stream connection.
//
// One connection owns:
//   - one frame reader goroutine,
//   - one frame writer goroutine, which is the only writer of the underlying
//     connection so that frames are never interleaved,
//   - one periodic goroutine that drives the time based flow-control signals.
//
// Each logical stream adds one goroutine per direction in the application that
// uses it.
package tunnel

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/clawud/budgetflow/internal/flow"
	"github.com/clawud/budgetflow/internal/protocol"
	"github.com/clawud/budgetflow/internal/scheduler"
	"github.com/clawud/budgetflow/internal/telemetry"
)

// Connection errors.
var (
	ErrConnClosed        = errors.New("tunnel: connection closed")
	ErrStreamIDExhausted = errors.New("tunnel: stream identifiers exhausted")
	ErrProtocol          = errors.New("tunnel: protocol violation")
)

// Role decides the parity of locally allocated stream identifiers.
type Role int

const (
	// RoleClient is the local agent; it allocates odd stream identifiers.
	RoleClient Role = iota
	// RoleServer is the gateway; it allocates even stream identifiers.
	RoleServer
)

func (r Role) String() string {
	if r == RoleServer {
		return "gateway"
	}
	return "agent"
}

// Config parameterises a tunnel connection. Everything that must stay constant
// across the compared policies lives here.
type Config struct {
	Role Role
	// Policy selects the flow-control policy by name.
	Policy string
	// Flow holds the memory budget and the window parameters.
	Flow flow.Config

	Clock    flow.Clock
	Events   telemetry.Recorder
	Counters *telemetry.Counters

	// MaxDataFrame is the scheduler quantum Q.
	MaxDataFrame int
	// SendQueueBytes bounds the per stream send queue.
	SendQueueBytes int
	// ControlQueueSize bounds the control frame queue.
	ControlQueueSize int
	// AcceptBacklog bounds the queue of inbound streams.
	AcceptBacklog int

	// PingInterval controls how often the control loop RTT is measured.
	PingInterval time.Duration
	// TickInterval controls how often the time based flow-control signals are
	// re-evaluated.
	TickInterval time.Duration
	// InitialRTT is used before the first RTT sample arrives.
	InitialRTT time.Duration
}

// DefaultConfig returns the pre-registered configuration of the testbed.
func DefaultConfig(role Role) Config {
	return Config{
		Role:             role,
		Policy:           "static-small",
		Flow:             flow.DefaultConfig(),
		MaxDataFrame:     protocol.MaxDataPayload,
		SendQueueBytes:   256 << 10,
		ControlQueueSize: 4096,
		AcceptBacklog:    128,
		PingInterval:     500 * time.Millisecond,
		TickInterval:     20 * time.Millisecond,
		InitialRTT:       50 * time.Millisecond,
	}
}

func (c *Config) applyDefaults() {
	d := DefaultConfig(c.Role)
	if c.Policy == "" {
		c.Policy = d.Policy
	}
	if c.Flow.MemoryBudget == 0 {
		c.Flow = d.Flow
	}
	if c.Clock == nil {
		c.Clock = flow.SystemClock{}
	}
	if c.Events == nil {
		c.Events = telemetry.Nop()
	}
	if c.Counters == nil {
		c.Counters = &telemetry.Counters{}
	}
	if c.MaxDataFrame <= 0 || c.MaxDataFrame > protocol.MaxDataPayload {
		c.MaxDataFrame = d.MaxDataFrame
	}
	if c.SendQueueBytes <= 0 {
		c.SendQueueBytes = d.SendQueueBytes
	}
	if c.ControlQueueSize <= 0 {
		c.ControlQueueSize = d.ControlQueueSize
	}
	if c.AcceptBacklog <= 0 {
		c.AcceptBacklog = d.AcceptBacklog
	}
	if c.PingInterval <= 0 {
		c.PingInterval = d.PingInterval
	}
	if c.TickInterval <= 0 {
		c.TickInterval = d.TickInterval
	}
	if c.InitialRTT <= 0 {
		c.InitialRTT = d.InitialRTT
	}
}

// Conn is one multiplexed tunnel connection.
type Conn struct {
	cfg Config
	raw net.Conn
	enc *protocol.Encoder
	dec *protocol.Decoder

	policy flow.Policy
	recv   *flow.Receiver
	send   *flow.Sender
	rtt    *rttEstimator

	control *scheduler.ControlQueue
	sched   *scheduler.RoundRobin
	table   *streamTable

	wake   chan struct{}
	accept chan *Stream
	done   chan struct{}

	closeOnce sync.Once
	wg        sync.WaitGroup

	errMu  sync.Mutex
	err    error
	nextID atomic.Uint32
}

// NewConn builds a tunnel connection over an established byte stream.
func NewConn(raw net.Conn, cfg Config) (*Conn, error) {
	cfg.applyDefaults()
	if err := cfg.Flow.Validate(); err != nil {
		return nil, err
	}

	c := &Conn{
		cfg:     cfg,
		raw:     raw,
		enc:     protocol.NewEncoder(raw),
		dec:     protocol.NewDecoder(raw),
		control: scheduler.NewControlQueue(cfg.ControlQueueSize),
		sched:   scheduler.NewRoundRobin(),
		table:   newStreamTable(),
		wake:    make(chan struct{}, 1),
		accept:  make(chan *Stream, cfg.AcceptBacklog),
		done:    make(chan struct{}),
	}
	// Counting the window changes on the event path keeps the counters and the
	// event log consistent by construction.
	cfg.Events = cfg.Counters.Wrap(cfg.Events)
	c.cfg.Events = cfg.Events
	c.rtt = newRTTEstimator(cfg.Clock, cfg.InitialRTT, cfg.Events)

	policy, err := flow.NewPolicy(cfg.Policy, cfg.Flow, cfg.Clock, c.rtt, cfg.Events)
	if err != nil {
		return nil, err
	}
	c.policy = policy
	c.recv = flow.NewReceiver(cfg.Flow, policy, cfg.Clock, cfg.Events)
	c.send = flow.NewSender(c.recv.Metrics())

	if cfg.Role == RoleClient {
		c.nextID.Store(1)
	} else {
		c.nextID.Store(2)
	}
	return c, nil
}

// Start launches the connection goroutines and announces the initial
// connection level receive limit.
func (c *Conn) Start() {
	c.control.Push(protocol.MaxData(c.recv.InitialMaxData()))
	c.cfg.Events.Record(telemetry.Event{
		Event:  telemetry.EventConnectionOpen,
		Policy: c.policy.Name(),
		Role:   c.cfg.Role.String(),
		Limit:  c.recv.InitialMaxData(),
		Budget: c.cfg.Flow.MemoryBudget,
	})
	c.wg.Add(3)
	go c.readLoop()
	go c.writeLoop()
	go c.tickLoop()
}

// Policy returns the name of the active flow-control policy.
func (c *Conn) Policy() string { return c.policy.Name() }

// Open creates a logical stream for target and waits for the peer to confirm
// that the outbound connection is established.
func (c *Conn) Open(ctx context.Context, target string) (*Stream, error) {
	if len(target) > protocol.MaxControlPayload {
		return nil, ErrProtocol
	}
	id, err := c.allocID()
	if err != nil {
		return nil, err
	}
	s, err := c.registerStream(id, target)
	if err != nil {
		return nil, err
	}
	if !c.control.Push(protocol.Open(id, target)) {
		c.destroyStream(id, ErrConnClosed)
		return nil, ErrConnClosed
	}
	c.control.Push(protocol.MaxStreamData(id, s.initialLimit))
	c.wakeWriter()

	select {
	case err := <-s.openCh:
		if err != nil {
			c.destroyStream(id, err)
			return nil, err
		}
		c.sched.Add(s)
		return s, nil
	case <-ctx.Done():
		c.destroyStream(id, ctx.Err())
		return nil, ctx.Err()
	case <-c.done:
		return nil, c.Err()
	}
}

// Accept returns the next inbound stream. The caller establishes the outbound
// connection and answers with Stream.Accept or Stream.Reject.
func (c *Conn) Accept(ctx context.Context) (*Stream, error) {
	select {
	case s := <-c.accept:
		return s, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, c.Err()
	}
}

// registerStream creates the stream and its two flow-control states.
func (c *Conn) registerStream(id uint32, target string) (*Stream, error) {
	s := newStream(c, id, target)
	if !c.table.add(s) {
		return nil, ErrProtocol
	}
	limit, err := c.recv.OpenStream(id)
	if err != nil {
		c.table.remove(id)
		return nil, err
	}
	s.initialLimit = limit
	c.send.OpenStream(id, 0)
	c.cfg.Counters.StreamsOpened.Add(1)
	return s, nil
}

// destroyStream releases every trace of a stream and fails it with err.
func (c *Conn) destroyStream(id uint32, err error) {
	s := c.table.remove(id)
	if s == nil {
		return
	}
	c.sched.Remove(id)
	residual := c.send.CloseStream(id)
	c.pushGrants(c.recv.CloseStream(id))
	c.cfg.Counters.StreamsClosed.Add(1)
	c.cfg.Events.Record(telemetry.Event{
		Event:    telemetry.EventStreamClose,
		StreamID: id,
		// Residual credit U_i = L_i - S_i: authorisation the stream never used.
		Limit:  residual,
		Target: s.target,
	})
	if err != nil {
		s.abort(err)
	} else {
		s.remoteFin()
	}
	c.wakeWriter()
}

// maybeDestroy releases a stream once both directions are finished.
func (c *Conn) maybeDestroy(s *Stream) {
	s.sendMu.Lock()
	sendDone := s.finSent
	s.sendMu.Unlock()
	s.recvMu.Lock()
	recvDone := s.recvFin || s.readDone
	s.recvMu.Unlock()
	if sendDone && recvDone {
		c.destroyStream(s.id, nil)
	}
}

// releaseStream is the local Close path of a stream.
func (c *Conn) releaseStream(id uint32) {
	s := c.table.get(id)
	if s == nil {
		return
	}
	s.recvMu.Lock()
	s.readDone = true
	s.recvMu.Unlock()
	c.maybeDestroy(s)
}

func (c *Conn) allocID() (uint32, error) {
	v := c.nextID.Add(2)
	if v < 2 {
		return 0, ErrStreamIDExhausted
	}
	return v - 2, nil
}

// onConsumed reports bytes that the local socket accepted and announces the
// window updates that became due.
func (c *Conn) onConsumed(id uint32, n uint64, arrivedAt time.Time) {
	if n == 0 {
		return
	}
	var age time.Duration
	if !arrivedAt.IsZero() {
		age = c.cfg.Clock.Now().Sub(arrivedAt)
		if age < 0 {
			age = 0
		}
		c.recv.Metrics().ObserveQueueAge(id, age)
	}
	c.pushGrants(c.recv.OnConsumedWithAge(id, n, age))
}

// onLocalWrite marks the start and the end of a write to the local socket.
func (c *Conn) onLocalWrite(id uint32, blocked bool) {
	c.recv.OnLocalWriteBlocked(id, blocked)
	event := telemetry.EventLocalWriteBlockEnd
	if blocked {
		event = telemetry.EventLocalWriteBlockStart
	}
	c.cfg.Events.Record(telemetry.Event{Event: event, StreamID: id})
}

// reportBlocked emits STREAM_BLOCKED for a stream that has data but no credit.
func (c *Conn) reportBlocked(id uint32) {
	if report, limit := c.send.MarkBlocked(id); report {
		c.control.Push(protocol.StreamBlocked(id, limit))
		c.cfg.Counters.StreamBlocked.Add(1)
	}
	if c.send.ConnectionAvailable() == 0 {
		if report, limit := c.send.MarkConnectionBlocked(); report {
			c.control.Push(protocol.ConnectionBlocked(limit))
			c.cfg.Counters.ConnectionBlocked.Add(1)
		}
	}
}

// pushGrants turns receiver decisions into control frames.
func (c *Conn) pushGrants(grants []flow.Grant) {
	if len(grants) == 0 {
		return
	}
	for _, g := range grants {
		if g.StreamID == 0 {
			c.control.Push(protocol.MaxData(g.MaxOffset))
			c.cfg.Counters.MaxData.Add(1)
			continue
		}
		c.control.Push(protocol.MaxStreamData(g.StreamID, g.MaxOffset))
		c.cfg.Counters.MaxStreamData.Add(1)
	}
	c.wakeWriter()
}

func (c *Conn) wakeWriter() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// tickLoop drives the signals that no frame can carry: sustained buffer
// occupancy, a blocked local write and an idle stream.
func (c *Conn) tickLoop() {
	defer c.wg.Done()
	tick := time.NewTicker(c.cfg.TickInterval)
	defer tick.Stop()
	ping := time.NewTicker(c.cfg.PingInterval)
	defer ping.Stop()

	for {
		select {
		case <-c.done:
			return
		case <-tick.C:
			c.pushGrants(c.recv.Tick())
		case <-ping.C:
			c.control.Push(protocol.Ping(c.rtt.nextToken()))
			c.wakeWriter()
		}
	}
}

// Err returns the error that terminated the connection.
func (c *Conn) Err() error {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	if c.err == nil {
		return ErrConnClosed
	}
	return c.err
}

func (c *Conn) fail(err error) {
	c.errMu.Lock()
	if c.err == nil {
		c.err = err
	}
	c.errMu.Unlock()
	_ = c.Close()
}

// Close shuts down the connection and fails every live stream.
func (c *Conn) Close() error {
	c.closeOnce.Do(func() {
		close(c.done)
		c.control.Close()
		for _, s := range c.table.closeAll() {
			s.abort(ErrConnClosed)
		}
		c.cfg.Events.Record(telemetry.Event{
			Event:  telemetry.EventConnectionClose,
			Policy: c.policy.Name(),
			Role:   c.cfg.Role.String(),
		})
		_ = c.raw.Close()
	})
	return nil
}

// Wait blocks until every connection goroutine has finished.
func (c *Conn) Wait() error {
	c.wg.Wait()
	return c.Err()
}

// Snapshot reports the receive state, the per stream metrics and the control
// plane counters of this connection.
type Snapshot struct {
	Policy   string               `json:"policy"`
	Role     string               `json:"role"`
	Receive  flow.Snapshot        `json:"receive"`
	Streams  []flow.StreamMetrics `json:"streams"`
	Counters telemetry.Snapshot   `json:"counters"`
	SRTT     time.Duration        `json:"srtt"`
}

// Snapshot copies the observable state of the connection.
func (c *Conn) Snapshot() Snapshot {
	return Snapshot{
		Policy:   c.policy.Name(),
		Role:     c.cfg.Role.String(),
		Receive:  c.recv.Snapshot(),
		Streams:  c.recv.Metrics().Snapshot(),
		Counters: c.cfg.Counters.Snapshot(),
		SRTT:     c.rtt.SRTT(),
	}
}

// CheckInvariants verifies the flow-control invariants of both directions.
func (c *Conn) CheckInvariants() error {
	if err := c.recv.CheckInvariants(); err != nil {
		return err
	}
	return c.send.CheckInvariants()
}
