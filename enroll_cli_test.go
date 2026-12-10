package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cs-agent/fleet/identity"
	"cs-agent/fleet/identity/fleettest"
)

type enrollFixture struct {
	dir, root, addr string
	srv             *fleettest.Server
}

func newEnrollFixture(t *testing.T) *enrollFixture {
	t.Helper()
	ca := fleettest.Shared(t)
	base := t.TempDir()
	gw, err := ca.GatewayCert("gw.test")
	if err != nil {
		t.Fatal(err)
	}
	f := &enrollFixture{
		dir:  filepath.Join(base, "fleet"),
		root: ca.WriteRoot(t, base),
		srv:  &fleettest.Server{CA: ca, Token: "tok", NodeID: 42},
	}
	f.addr = fleettest.Start(t, ca, f.srv, gw)
	old := enrollLoadDefaults
	enrollLoadDefaults = func() enrollDefaults {
		return enrollDefaults{address: f.addr, serverName: "gw.test", dir: f.dir, root: f.root}
	}
	t.Cleanup(func() { enrollLoadDefaults = old })
	t.Setenv("CS_ENROLL_TOKEN", "")
	return f
}

func runEnrollT(args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	code := runEnroll(args, &out, &errb)
	return code, out.String(), errb.String()
}

func TestEnrollFromEnvToken(t *testing.T) {
	f := newEnrollFixture(t)
	t.Setenv("CS_ENROLL_TOKEN", "tok")
	code, out, errs := runEnrollT()
	if code != enrollExitOK || !strings.Contains(out, "node 42") {
		t.Fatalf("code %d out %q err %q", code, out, errs)
	}
	id, err := identity.NewStore(f.dir, f.root).Load()
	if err != nil || id.NodeID != 42 {
		t.Fatalf("load after enroll: %v", err)
	}

	// A second enroll is refused while the identity is valid...
	if code, _, errs := runEnrollT(); code != enrollExitRefused || !strings.Contains(errs, "already enrolled") {
		t.Fatalf("re-enroll: code %d err %q", code, errs)
	}
	// ...unless forced.
	if code, _, errs := runEnrollT("--force"); code != enrollExitOK {
		t.Fatalf("forced re-enroll: code %d err %q", code, errs)
	}
}

func TestEnrollFlagsOverrideConfig(t *testing.T) {
	f := newEnrollFixture(t)
	other := filepath.Join(t.TempDir(), "id")
	code, _, errs := runEnrollT("--token", "tok", "--gateway", f.addr, "--server-name", "gw.test", "--dir", other)
	if code != enrollExitOK {
		t.Fatalf("code %d err %q", code, errs)
	}
	if _, err := os.Stat(filepath.Join(other, "cert.pem")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.dir); !os.IsNotExist(err) {
		t.Fatal("config dir used despite --dir")
	}
}

func TestEnrollUsageErrors(t *testing.T) {
	newEnrollFixture(t)
	if code, _, _ := runEnrollT(); code != enrollExitUsage {
		t.Fatalf("no token: code %d", code)
	}
	if code, _, _ := runEnrollT("--token", "tok", "extra"); code != enrollExitUsage {
		t.Fatalf("extra arg: code %d", code)
	}
	if code, _, _ := runEnrollT("--bogus"); code != enrollExitUsage {
		t.Fatalf("bad flag: code %d", code)
	}
	if code, _, _ := runEnrollT("--token", "tok", "--gateway", ""); code != enrollExitOK {
		// Empty flag falls back to config; that's fine.
		t.Fatalf("empty gateway flag: code %d", code)
	}
}

func TestEnrollRefusals(t *testing.T) {
	f := newEnrollFixture(t)

	if code, _, errs := runEnrollT("--token", "wrong"); code != enrollExitRefused || !strings.Contains(errs, "refused") {
		t.Fatalf("bad token: code %d err %q", code, errs)
	}
	assertNoIdentity(t, f.dir)

	// The gateway hands back a different root: refuse, write nothing.
	other, err := fleettest.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	f.srv.RootPEM = other.RootPEM
	if code, _, errs := runEnrollT("--token", "tok"); code != enrollExitRefused || !strings.Contains(errs, "different fleet root") {
		t.Fatalf("root mismatch: code %d err %q", code, errs)
	}
	assertNoIdentity(t, f.dir)
	f.srv.RootPEM = nil

	// No root on disk: refuse before dialing.
	if code, _, errs := runEnrollT("--token", "tok", "--root", filepath.Join(t.TempDir(), "none.pem")); code != enrollExitRefused || !strings.Contains(errs, "Install the fleet root") {
		t.Fatalf("missing root: code %d err %q", code, errs)
	}
	assertNoIdentity(t, f.dir)
}

func assertNoIdentity(t *testing.T, dir string) {
	t.Helper()
	for _, n := range []string{"key.pem", "cert.pem"} {
		if _, err := os.Stat(filepath.Join(dir, n)); !os.IsNotExist(err) {
			t.Fatalf("%s exists after a refused enroll", n)
		}
	}
}
