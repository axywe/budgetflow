package cli

import (
	"crypto/tls"
	"errors"
	"flag"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/clawud/budgetflow/internal/testutil"
	"github.com/clawud/budgetflow/internal/tunnel"
)

// listenLocal binds a loopback listener, skipping the test when the
// environment forbids it.
func listenLocal(t *testing.T) net.Listener {
	t.Helper()
	l, err := testutil.ListenLocal()
	if errors.Is(err, testutil.ErrListenNotPermitted) {
		t.Skipf("skipping: %v", err)
	}
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return l
}

func TestByteSizeAcceptsBinarySuffixes(t *testing.T) {
	cases := map[string]uint64{
		"0":       0,
		"1024":    1024,
		"64KiB":   64 << 10,
		"4MiB":    4 << 20,
		"1GiB":    1 << 30,
		"  2MiB ": 2 << 20,
		"8 KiB":   8 << 10,
	}
	for in, want := range cases {
		var b ByteSize
		if err := b.Set(in); err != nil {
			t.Fatalf("Set(%q): %v", in, err)
		}
		if uint64(b) != want {
			t.Fatalf("Set(%q) = %d, want %d", in, uint64(b), want)
		}
	}
}

func TestByteSizeRejectsInvalidInput(t *testing.T) {
	for _, in := range []string{"", "   ", "abc", "-1", "12XB", "1.5MiB", "99999999999999999999GiB"} {
		var b ByteSize
		if err := b.Set(in); err == nil {
			t.Fatalf("Set(%q) was accepted as %d", in, uint64(b))
		}
	}
}

func TestByteSizeString(t *testing.T) {
	b := ByteSize(4 << 20)
	if got := b.String(); got != "4194304" {
		t.Fatalf("String = %q", got)
	}
	var nilSize *ByteSize
	if got := nilSize.String(); got != "0" {
		t.Fatalf("nil String = %q, want 0", got)
	}
}

func TestRegisterFlowParsesTheParameterSet(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := RegisterFlow(fs)

	args := []string{
		"-policy", "adaptive",
		"-budget", "8MiB",
		"-min-window", "32KiB",
		"-max-window", "512KiB",
		"-frame", "8KiB",
		"-growth-gate", "3",
		"-slow-delay", "250ms",
		"-slow-rtt-factor", "3",
		"-idle-timeout", "2s",
	}
	if err := fs.Parse(args); err != nil {
		t.Fatalf("parse: %v", err)
	}

	cfg, recorder, err := f.TunnelConfig(tunnel.RoleServer)
	if err != nil {
		t.Fatalf("TunnelConfig: %v", err)
	}
	defer recorder.Close()

	if cfg.Policy != "adaptive" || cfg.Flow.MemoryBudget != 8<<20 ||
		cfg.Flow.MinWindow != 32<<10 || cfg.Flow.MaxWindow != 512<<10 {
		t.Fatalf("flow config: %+v", cfg.Flow)
	}
	if cfg.MaxDataFrame != 8<<10 {
		t.Fatalf("frame size = %d", cfg.MaxDataFrame)
	}
	if cfg.Flow.GrowthGate != 3 || cfg.Flow.MinSlowDelay != 250*time.Millisecond ||
		cfg.Flow.SlowRTTFactor != 3 || cfg.Flow.IdleTimeout != 2*time.Second {
		t.Fatalf("adaptation parameters: %+v", cfg.Flow)
	}
	if cfg.Role != tunnel.RoleServer {
		t.Fatalf("role = %v", cfg.Role)
	}
}

func TestRegisterFlowUsesThePreRegisteredDefaults(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := RegisterFlow(fs)
	if err := fs.Parse(nil); err != nil {
		t.Fatalf("parse: %v", err)
	}

	cfg, recorder, err := f.TunnelConfig(tunnel.RoleClient)
	if err != nil {
		t.Fatalf("TunnelConfig: %v", err)
	}
	defer recorder.Close()

	if cfg.Flow.MemoryBudget != 2<<20 || cfg.Flow.MinWindow != 64<<10 || cfg.Flow.MaxWindow != 1<<20 {
		t.Fatalf("defaults: %+v", cfg.Flow)
	}
	if cfg.MaxDataFrame != 16<<10 {
		t.Fatalf("default frame size = %d, want 16 KiB", cfg.MaxDataFrame)
	}
	if cfg.Flow.MaxWindow >= cfg.Flow.MemoryBudget {
		t.Fatalf("one stream can own the whole budget: W_max=%d M=%d",
			cfg.Flow.MaxWindow, cfg.Flow.MemoryBudget)
	}
	if cfg.Flow.MaxWindow*3 <= cfg.Flow.MemoryBudget {
		t.Fatalf("three large streams cannot contend: 3*W_max=%d M=%d",
			cfg.Flow.MaxWindow*3, cfg.Flow.MemoryBudget)
	}
}

func TestTunnelConfigRejectsAnInvalidParameterSet(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := RegisterFlow(fs)
	if err := fs.Parse([]string{"-min-window", "2MiB", "-max-window", "1MiB"}); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if _, _, err := f.TunnelConfig(tunnel.RoleClient); err == nil {
		t.Fatal("a maximum window below the minimum must be rejected")
	}
}

func TestTunnelConfigCreatesTheEventLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := RegisterFlow(fs)
	if err := fs.Parse([]string{"-events", path, "-policy", "growth-only"}); err != nil {
		t.Fatalf("parse: %v", err)
	}

	cfg, recorder, err := f.TunnelConfig(tunnel.RoleServer)
	if err != nil {
		t.Fatalf("TunnelConfig: %v", err)
	}
	if cfg.Events == nil {
		t.Fatal("the recorder was not installed in the tunnel config")
	}
	if err := recorder.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("event log not created: %v", err)
	}
}

func TestTunnelConfigReportsAnUnwritableEventLog(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f := RegisterFlow(fs)
	if err := fs.Parse([]string{"-events", filepath.Join(t.TempDir(), "missing", "events.jsonl")}); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if _, _, err := f.TunnelConfig(tunnel.RoleClient); err == nil {
		t.Fatal("an unwritable event log path must be reported")
	}
}

func TestEnsureTestbedCertGeneratesAndReuses(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "tls")
	certFile, keyFile, err := EnsureTestbedCert(dir, []string{"localhost", "127.0.0.1", "::1"})
	if err != nil {
		t.Fatalf("EnsureTestbedCert: %v", err)
	}
	first, err := os.ReadFile(certFile)
	if err != nil {
		t.Fatalf("read certificate: %v", err)
	}
	if len(first) == 0 {
		t.Fatal("the generated certificate is empty")
	}
	info, err := os.Stat(keyFile)
	if err != nil {
		t.Fatalf("stat key: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("key permissions = %o, want 600", perm)
	}

	certFile2, _, err := EnsureTestbedCert(dir, []string{"localhost"})
	if err != nil {
		t.Fatalf("second EnsureTestbedCert: %v", err)
	}
	second, err := os.ReadFile(certFile2)
	if err != nil {
		t.Fatalf("read certificate again: %v", err)
	}
	if string(first) != string(second) {
		t.Fatal("an existing certificate must be reused")
	}
}

func TestEnsureTestbedCertReportsAnUnusableDirectory(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, _, err := EnsureTestbedCert(filepath.Join(blocker, "tls"), []string{"localhost"}); err == nil {
		t.Fatal("a directory that cannot be created must be reported")
	}
}

func TestGeneratedCertificateCompletesATLSHandshake(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "tls")
	certFile, keyFile, err := EnsureTestbedCert(dir, []string{"localhost", "127.0.0.1"})
	if err != nil {
		t.Fatalf("EnsureTestbedCert: %v", err)
	}
	serverCfg, err := ServerTLS(certFile, keyFile)
	if err != nil {
		t.Fatalf("ServerTLS: %v", err)
	}
	if serverCfg.MinVersion != tls.VersionTLS13 {
		t.Fatalf("min version = %x, want TLS 1.3", serverCfg.MinVersion)
	}

	l := tls.NewListener(listenLocal(t), serverCfg)
	defer l.Close()

	go func() {
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = io.Copy(conn, conn)
	}()

	clientCfg, err := ClientTLS(certFile, "localhost", false)
	if err != nil {
		t.Fatalf("ClientTLS: %v", err)
	}
	// The listener is bound to an address, the certificate names localhost.
	_, port, _ := net.SplitHostPort(l.Addr().String())
	conn, err := tls.Dial("tcp", net.JoinHostPort("127.0.0.1", port), clientCfg)
	if err != nil {
		t.Fatalf("handshake with the pinned certificate failed: %v", err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte("hello")); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "hello" {
		t.Fatalf("echo = %q", buf)
	}
}

func TestClientTLSWithoutPinningKeepsVerificationOn(t *testing.T) {
	cfg, err := ClientTLS("", "gateway.example", false)
	if err != nil {
		t.Fatalf("ClientTLS: %v", err)
	}
	if cfg.InsecureSkipVerify {
		t.Fatal("verification must stay enabled unless explicitly disabled")
	}
	if cfg.RootCAs != nil {
		t.Fatal("no pool must be installed without a CA file")
	}
	if cfg.ServerName != "gateway.example" {
		t.Fatalf("server name = %q", cfg.ServerName)
	}

	insecureCfg, err := ClientTLS("", "", true)
	if err != nil {
		t.Fatalf("ClientTLS: %v", err)
	}
	if !insecureCfg.InsecureSkipVerify {
		t.Fatal("the explicit testbed shortcut was not applied")
	}
}

func TestClientTLSRejectsABrokenCAFile(t *testing.T) {
	if _, err := ClientTLS(filepath.Join(t.TempDir(), "absent.pem"), "x", false); err == nil {
		t.Fatal("a missing CA file must be reported")
	}

	path := filepath.Join(t.TempDir(), "garbage.pem")
	if err := os.WriteFile(path, []byte("not a certificate"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, err := ClientTLS(path, "x", false); err == nil {
		t.Fatal("a CA file without certificates must be reported")
	}
}

func TestServerTLSReportsMissingMaterial(t *testing.T) {
	dir := t.TempDir()
	if _, err := ServerTLS(filepath.Join(dir, "a.pem"), filepath.Join(dir, "b.pem")); err == nil {
		t.Fatal("missing key material must be reported")
	}
}
