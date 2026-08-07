package experiment

import (
	"strings"
	"testing"
)

func TestKnownHostsFromPublicKey(t *testing.T) {
	pub := "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestKey comment\n"
	got, err := KnownHostsFromPublicKey(pub, "10.10.2.2", 2222)
	if err != nil {
		t.Fatalf("known hosts: %v", err)
	}
	want := "[10.10.2.2]:2222 ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestKey\n"
	if got != want {
		t.Fatalf("known hosts = %q, want %q", got, want)
	}
}

func TestKnownHostsRejectsMalformedPublicKey(t *testing.T) {
	for _, key := range []string{"", "ssh-ed25519", "not-a-key AAAA"} {
		if _, err := KnownHostsFromPublicKey(key, "10.10.2.2", 2222); err == nil {
			t.Errorf("key %q was accepted", key)
		}
	}
}

func TestSSHDConfigIsLockedDownAndPinnedToFiles(t *testing.T) {
	text, err := SSHDConfig(SSHDOptions{
		ListenAddress:  "10.10.2.2",
		Port:           2222,
		User:           "lab-user",
		HostKey:        "/out/ssh/host",
		AuthorizedKeys: "/out/ssh/authorized_keys",
		PidFile:        "/out/ssh/sshd.pid",
	})
	if err != nil {
		t.Fatalf("sshd config: %v", err)
	}
	for _, want := range []string{
		"ListenAddress 10.10.2.2",
		"Port 2222",
		"HostKey /out/ssh/host",
		"AuthorizedKeysFile /out/ssh/authorized_keys",
		"AllowUsers lab-user",
		"PasswordAuthentication no",
		"KbdInteractiveAuthentication no",
		"PubkeyAuthentication yes",
		"PermitRootLogin no",
		"AllowTcpForwarding no",
		"X11Forwarding no",
		"PermitTTY no",
		"StrictModes no",
		"UsePAM yes",
		"LogLevel VERBOSE",
	} {
		if !strings.Contains(text, want+"\n") {
			t.Errorf("config missing %q:\n%s", want, text)
		}
	}
}

func TestSSHDConfigRejectsUnsafeValues(t *testing.T) {
	base := SSHDOptions{
		ListenAddress: "10.10.2.2", Port: 2222, User: "lab-user",
		HostKey: "host", AuthorizedKeys: "authorized", PidFile: "pid",
	}
	tests := []func(*SSHDOptions){
		func(o *SSHDOptions) { o.User = "bad user" },
		func(o *SSHDOptions) { o.ListenAddress = "10.0.0.1\nPermitRootLogin yes" },
		func(o *SSHDOptions) { o.Port = 0 },
		func(o *SSHDOptions) { o.HostKey = "" },
	}
	for _, mutate := range tests {
		opts := base
		mutate(&opts)
		if _, err := SSHDConfig(opts); err == nil {
			t.Errorf("SSHDConfig(%+v) succeeded", opts)
		}
	}
}

func TestSSHDConfigTemplateCoversSettingsWithoutRunPaths(t *testing.T) {
	template, err := SSHDConfigTemplate()
	if err != nil {
		t.Fatalf("template: %v", err)
	}
	again, err := SSHDConfigTemplate()
	if err != nil || again != template {
		t.Fatalf("template is not stable: %v", err)
	}
	// Settings that change what is measured must reach the input fingerprint.
	for _, want := range []string{"UsePAM yes", "LogLevel VERBOSE", "AuthenticationMethods publickey"} {
		if !strings.Contains(template, want+"\n") {
			t.Errorf("template missing %q:\n%s", want, template)
		}
	}
	run, err := SSHDConfig(SSHDOptions{
		ListenAddress: "10.10.2.2", Port: 2222, User: "lab-user",
		HostKey:        "/out/rep-001/attempt-001/ssh/host",
		AuthorizedKeys: "/out/rep-001/attempt-001/ssh/authorized_keys",
		PidFile:        "/out/rep-001/attempt-001/ssh/sshd.pid",
	})
	if err != nil {
		t.Fatalf("run config: %v", err)
	}
	if strings.Contains(template, "attempt-001") {
		t.Errorf("template carries per-attempt paths:\n%s", template)
	}
	if strings.Count(template, "\n") != strings.Count(run, "\n") {
		t.Errorf("template and run config have different directive counts")
	}
}
