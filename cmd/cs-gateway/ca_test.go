package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func runCA(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var out bytes.Buffer
	stdout, stderr = &out, &out
	defer func() { stdout, stderr = os.Stdout, os.Stderr }()
	code := run(append([]string{"ca"}, args...))
	return code, out.String()
}

func mustRun(t *testing.T, args ...string) {
	t.Helper()
	if code, out := runCA(t, args...); code != 0 {
		t.Fatalf("ca %v: exit %d\n%s", args, code, out)
	}
}

func mode(t *testing.T, path string) os.FileMode {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return st.Mode().Perm()
}

func TestCACeremony(t *testing.T) {
	t.Setenv(envRootPassphrase, "root secret passphrase")
	t.Setenv(envOnlinePassphrase, "online secret passphrase")
	tmp := t.TempDir()
	offline := filepath.Join(tmp, "offline")
	online := filepath.Join(tmp, "online")

	mustRun(t, "init-root", "--out", offline, "--cn", "Test Root CA")
	if m := mode(t, filepath.Join(offline, "root.key.age")); m != 0o600 {
		t.Errorf("root.key.age mode %o", m)
	}
	if code, out := runCA(t, "init-root", "--out", offline, "--cn", "Again"); code == 0 || !strings.Contains(out, "refusing to overwrite") {
		t.Errorf("init-root overwrote: %d %s", code, out)
	}

	for _, kind := range []string{"node", "docker"} {
		mustRun(t, "new-intermediate", "--kind", kind, "--out", online)
		if m := mode(t, filepath.Join(online, kind+"-ca.key.age")); m != 0o600 {
			t.Errorf("%s key mode %o", kind, m)
		}
		if code, _ := runCA(t, "new-intermediate", "--kind", kind, "--out", online); code == 0 {
			t.Errorf("new-intermediate %s overwrote", kind)
		}
		out := filepath.Join(online, kind+"-ca.pem")
		mustRun(t, "sign-intermediate", "--root-dir", offline, "--csr", filepath.Join(online, kind+"-ca.csr"),
			"--kind", kind, "--out", out)
		if code, _ := runCA(t, "sign-intermediate", "--root-dir", offline, "--csr", filepath.Join(online, kind+"-ca.csr"),
			"--kind", kind, "--out", out); code == 0 {
			t.Errorf("sign-intermediate %s overwrote", kind)
		}
	}

	// verify wants root.pem alongside the intermediates.
	root, err := os.ReadFile(filepath.Join(offline, "root.pem"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(online, "root.pem"), root, 0o644); err != nil {
		t.Fatal(err)
	}
	mustRun(t, "verify", "--dir", online)

	// Wrong online passphrase fails verify.
	t.Setenv(envOnlinePassphrase, "wrong")
	if code, _ := runCA(t, "verify", "--dir", online); code == 0 {
		t.Error("verify passed with wrong passphrase")
	}
	t.Setenv(envOnlinePassphrase, "online secret passphrase")

	// Wrong root passphrase fails signing.
	t.Setenv(envRootPassphrase, "wrong")
	if code, _ := runCA(t, "sign-intermediate", "--root-dir", offline, "--csr", filepath.Join(online, "node-ca.csr"),
		"--kind", "node", "--out", filepath.Join(tmp, "x.pem")); code == 0 {
		t.Error("sign-intermediate passed with wrong root passphrase")
	}
	t.Setenv(envRootPassphrase, "root secret passphrase")

	// Swapped intermediates (node cert under docker name) fail verify.
	node, _ := os.ReadFile(filepath.Join(online, "node-ca.pem"))
	docker, _ := os.ReadFile(filepath.Join(online, "docker-ca.pem"))
	os.WriteFile(filepath.Join(online, "node-ca.pem"), docker, 0o644)
	os.WriteFile(filepath.Join(online, "docker-ca.pem"), node, 0o644)
	if code, _ := runCA(t, "verify", "--dir", online); code == 0 {
		t.Error("verify passed with swapped intermediates")
	}

	// An intermediate under a foreign root fails verify.
	os.WriteFile(filepath.Join(online, "node-ca.pem"), node, 0o644)
	os.WriteFile(filepath.Join(online, "docker-ca.pem"), docker, 0o644)
	other := filepath.Join(tmp, "other")
	mustRun(t, "init-root", "--out", other, "--cn", "Other Root")
	otherRoot, _ := os.ReadFile(filepath.Join(other, "root.pem"))
	os.WriteFile(filepath.Join(online, "root.pem"), otherRoot, 0o644)
	if code, _ := runCA(t, "verify", "--dir", online); code == 0 {
		t.Error("verify passed against a foreign root")
	}
}

func TestCAUsage(t *testing.T) {
	if code, _ := runCA(t); code != 2 {
		t.Errorf("bare ca exit %d", code)
	}
	if code, _ := runCA(t, "bogus"); code != 2 {
		t.Errorf("unknown subcommand exit %d", code)
	}
	if code, _ := runCA(t, "new-intermediate", "--kind", "web", "--out", t.TempDir()); code != 1 {
		t.Errorf("bad kind exit %d", code)
	}
}
