package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"

	"github.com/clawud/budgetflow/internal/tunnel"
)

func TestSocketBuffersRecordEffectiveValuesAndRejectAClosedSocket(t *testing.T) {
	l := listenLocal(t)
	defer l.Close()
	conn, err := net.DialTCP("tcp", nil, l.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	var output bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	if err := ConfigureSocketBuffers(conn, 32<<10, "agent", logger); err != nil {
		t.Fatalf("configure buffers: %v", err)
	}
	var record struct {
		Role      string `json:"role"`
		Requested int    `json:"requested"`
		Send      int    `json:"effective_sndbuf"`
		Receive   int    `json:"effective_rcvbuf"`
	}
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("decode buffer record: %v", err)
	}
	if record.Role != "agent" || record.Requested != 32<<10 || record.Send <= 0 || record.Receive <= 0 {
		t.Fatalf("incomplete buffer record: %+v", record)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := ConfigureSocketBuffers(conn, 32<<10, "agent", logger); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("closed socket error = %v, want net.ErrClosed", err)
	}
}

type statusFixture struct {
	err       error
	snapshots int
}

func (s *statusFixture) CheckInvariants() error { return s.err }
func (s *statusFixture) Snapshot() tunnel.Snapshot {
	s.snapshots++
	return tunnel.Snapshot{Role: "agent"}
}

func TestStatusPersistsInvariantFailureBeforeStopping(t *testing.T) {
	violation := errors.New("L_sigma-C_sigma exceeds M")
	source := &statusFixture{err: violation}
	var output bytes.Buffer
	err := writeStatus(json.NewEncoder(&output), source)
	if !errors.Is(err, violation) {
		t.Fatalf("status error = %v, want invariant failure", err)
	}
	var record map[string]string
	if err := json.Unmarshal(output.Bytes(), &record); err != nil {
		t.Fatalf("decode violation: %v", err)
	}
	if record["invariant_violation"] != violation.Error() || source.snapshots != 0 {
		t.Fatalf("failure record = %v, snapshots = %d", record, source.snapshots)
	}
	if err := writeStatus(json.NewEncoder(closedStatusWriter{}), source); !errors.Is(err, io.ErrClosedPipe) || !errors.Is(err, violation) {
		t.Fatalf("failed log write lost an error: %v", err)
	}
}

type closedStatusWriter struct{}

func (closedStatusWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
