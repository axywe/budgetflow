package experiment

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// SSHDOptions are the run-local files and account used by the target sshd.
type SSHDOptions struct {
	ListenAddress  string
	Port           int
	User           string
	HostKey        string
	AuthorizedKeys string
	PidFile        string
}

// KnownHostsFromPublicKey pins an OpenSSH public host key to one endpoint.
func KnownHostsFromPublicKey(publicKey, host string, port int) (string, error) {
	fields := strings.Fields(publicKey)
	if len(fields) < 2 || fields[0] != "ssh-ed25519" || fields[1] == "" {
		return "", errors.New("experiment: malformed Ed25519 host public key")
	}
	if net.ParseIP(host) == nil || port <= 0 || port > 65535 {
		return "", errors.New("experiment: invalid SSH host or port")
	}
	return "[" + host + "]:" + strconv.Itoa(port) + " " + fields[0] + " " + fields[1] + "\n", nil
}

// SSHDConfig returns a locked-down configuration for the isolated target.
func SSHDConfig(opts SSHDOptions) (string, error) {
	if net.ParseIP(opts.ListenAddress) == nil || opts.Port <= 0 || opts.Port > 65535 ||
		!safeSSHUser(opts.User) || !safeSSHValue(opts.HostKey) ||
		!safeSSHValue(opts.AuthorizedKeys) || !safeSSHValue(opts.PidFile) {
		return "", errors.New("experiment: invalid sshd configuration")
	}
	return fmt.Sprintf(`ListenAddress %s
Port %d
Protocol 2
HostKey %s
AuthorizedKeysFile %s
PidFile %s
AllowUsers %s
PubkeyAuthentication yes
PasswordAuthentication no
KbdInteractiveAuthentication no
AuthenticationMethods publickey
PermitRootLogin no
PermitEmptyPasswords no
# Cloud images ship the lab account with a locked password, which sshd rejects
# outright unless PAM runs the account stack.
UsePAM yes
StrictModes no
AllowTcpForwarding no
AllowAgentForwarding no
GatewayPorts no
X11Forwarding no
PermitTunnel no
PermitTTY no
PrintMotd no
PrintLastLog no
UseDNS no
LogLevel VERBOSE
`, opts.ListenAddress, opts.Port, opts.HostKey, opts.AuthorizedKeys, opts.PidFile, opts.User), nil
}

// SSHDConfigTemplate renders the target sshd configuration with the
// run-specific paths replaced by placeholders. It is what the input
// fingerprint hashes: every setting the harness chooses is covered, while the
// per-attempt paths that would change the hash on every run are not.
func SSHDConfigTemplate() (string, error) {
	return SSHDConfig(SSHDOptions{
		ListenAddress: "0.0.0.0", Port: sshPort, User: "user",
		HostKey: "host-key", AuthorizedKeys: "authorized-keys", PidFile: "pid-file",
	})
}

func safeSSHValue(value string) bool {
	return value != "" && !strings.ContainsAny(value, "\r\n\x00")
}

func safeSSHUser(user string) bool {
	if user == "" {
		return false
	}
	for _, c := range user {
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '_', c == '-', c == '.':
		default:
			return false
		}
	}
	return true
}
