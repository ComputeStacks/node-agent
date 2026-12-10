package identity_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cs-agent/fleet/identity"
	"cs-agent/fleet/identity/fleettest"
	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"
)

func newStore(t *testing.T) (*identity.Store, *fleettest.CA) {
	t.Helper()
	ca := fleettest.Shared(t)
	base := t.TempDir()
	return identity.NewStore(filepath.Join(base, "fleet"), ca.WriteRoot(t, base)), ca
}

func issue(t *testing.T, ca *fleettest.CA, id int64, ttl time.Duration) ([]byte, []byte) {
	t.Helper()
	k, c, err := ca.NodeIdentity(id, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return k, c
}

func TestSaveLoadRoundTrip(t *testing.T) {
	st, ca := newStore(t)
	if _, err := st.Load(); !errors.Is(err, identity.ErrNotEnrolled) {
		t.Fatalf("Load before enroll: %v, want ErrNotEnrolled", err)
	}
	k, c := issue(t, ca, 7, time.Hour)
	if err := st.Save(k, c); err != nil {
		t.Fatal(err)
	}
	id, err := st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if id.NodeID != 7 || !id.NotAfter.Equal(id.Leaf.NotAfter) || len(id.Cert.Certificate) != 2 {
		t.Fatalf("identity = node %d, %d certs", id.NodeID, len(id.Cert.Certificate))
	}
	// Perms.
	want := map[string]os.FileMode{"key.pem": 0o600, "cert.pem": 0o644}
	for name, mode := range want {
		fi, err := os.Stat(filepath.Join(st.Dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != mode {
			t.Errorf("%s mode %o, want %o", name, fi.Mode().Perm(), mode)
		}
	}
	fi, _ := os.Stat(st.Dir)
	if fi.Mode().Perm() != 0o700 {
		t.Errorf("dir mode %o, want 0700", fi.Mode().Perm())
	}
	// Only removing cert.pem also reads as not enrolled.
	os.Remove(filepath.Join(st.Dir, "cert.pem"))
	if _, err := st.Load(); !errors.Is(err, identity.ErrNotEnrolled) {
		t.Fatalf("Load without cert: %v", err)
	}
}

func TestSaveRejectsOtherCA(t *testing.T) {
	st, _ := newStore(t)
	other, err := fleettest.NewCA()
	if err != nil {
		t.Fatal(err)
	}
	k, c := issue(t, other, 7, time.Hour)
	if err := st.Save(k, c); err == nil || !strings.Contains(err.Error(), "chain") {
		t.Fatalf("Save foreign chain: %v", err)
	}
	assertNoFiles(t, st.Dir)
}

func TestSaveRejectsKeyMismatch(t *testing.T) {
	st, ca := newStore(t)
	k1, _ := issue(t, ca, 7, time.Hour)
	_, c2 := issue(t, ca, 7, time.Hour)
	if err := st.Save(k1, c2); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("Save mismatched: %v", err)
	}
	assertNoFiles(t, st.Dir)
}

func TestSaveRejectsNonNodeLeaf(t *testing.T) {
	st, ca := newStore(t)
	gw, err := ca.GatewayCert("gw.test")
	if err != nil {
		t.Fatal(err)
	}
	keyPEM, chainPEM := pemPair(t, gw)
	if err := st.Save(keyPEM, chainPEM); err == nil {
		t.Fatal("Save accepted a gateway certificate as node identity")
	}
}

func TestSaveFailureKeepsPrevious(t *testing.T) {
	st, ca := newStore(t)
	k, c := issue(t, ca, 7, time.Hour)
	if err := st.Save(k, c); err != nil {
		t.Fatal(err)
	}
	k2, _ := issue(t, ca, 8, time.Hour)
	if err := st.Save(k2, c); err == nil {
		t.Fatal("Save mismatched pair succeeded")
	}
	gotK, _ := os.ReadFile(filepath.Join(st.Dir, "key.pem"))
	gotC, _ := os.ReadFile(filepath.Join(st.Dir, "cert.pem"))
	if !bytes.Equal(gotK, k) || !bytes.Equal(gotC, c) {
		t.Fatal("failed Save changed the files")
	}
	if os.Geteuid() != 0 {
		// An unwritable directory fails before any rename.
		os.Chmod(st.Dir, 0o500)
		defer os.Chmod(st.Dir, 0o700)
		k3, c3 := issue(t, ca, 7, time.Hour)
		if err := st.Save(k3, c3); err == nil {
			t.Fatal("Save into read-only dir succeeded")
		}
		gotK, _ = os.ReadFile(filepath.Join(st.Dir, "key.pem"))
		if !bytes.Equal(gotK, k) {
			t.Fatal("failed Save changed key.pem")
		}
	}
	ents, _ := os.ReadDir(st.Dir)
	for _, e := range ents {
		if strings.Contains(e.Name(), ".tmp-") {
			t.Fatalf("temp file left behind: %s", e.Name())
		}
	}
}

func TestLoadRequiresRoot(t *testing.T) {
	st, ca := newStore(t)
	k, c := issue(t, ca, 7, time.Hour)
	if err := st.Save(k, c); err != nil {
		t.Fatal(err)
	}
	os.Remove(st.RootPath)
	if _, err := st.Load(); err == nil {
		t.Fatal("Load without root succeeded")
	}
}

func TestNeedsRenewal(t *testing.T) {
	nb := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	na := nb.Add(30 * time.Hour)
	id := &identity.Identity{Leaf: &x509.Certificate{NotBefore: nb, NotAfter: na}, NotAfter: na}
	third := 10 * time.Hour
	if identity.NeedsRenewal(id, na.Add(-third)) {
		t.Error("exactly 1/3 left: should not need renewal")
	}
	if !identity.NeedsRenewal(id, na.Add(-third+time.Second)) {
		t.Error("just under 1/3 left: should need renewal")
	}
	if identity.NeedsRenewal(id, nb) {
		t.Error("fresh cert needs renewal")
	}
	if !identity.NeedsRenewal(nil, nb) {
		t.Error("nil identity should need renewal")
	}
}

func TestReloaderPicksUpNewCert(t *testing.T) {
	st, ca := newStore(t)
	k, c := issue(t, ca, 7, time.Hour)
	if err := st.Save(k, c); err != nil {
		t.Fatal(err)
	}
	rl := identity.NewReloader(st)
	tc, err := rl.GetClientCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}
	first := tc.Leaf.SerialNumber
	k2, c2 := issue(t, ca, 7, time.Hour)
	if err := st.Save(k2, c2); err != nil {
		t.Fatal(err)
	}
	// Within the check interval the old cert stays in service.
	tc, _ = rl.GetClientCertificate(nil)
	if tc.Leaf.SerialNumber.Cmp(first) != 0 {
		t.Fatal("reloader re-read before the check interval")
	}
	if err := rl.Reload(); err != nil {
		t.Fatal(err)
	}
	tc, _ = rl.GetClientCertificate(nil)
	if tc.Leaf.SerialNumber.Cmp(first) == 0 {
		t.Fatal("Reload did not pick up the new cert")
	}
	// A broken pair keeps the previous identity in service.
	second := tc.Leaf.SerialNumber
	os.WriteFile(filepath.Join(st.Dir, "cert.pem"), []byte("junk"), 0o644)
	if err := rl.Reload(); err == nil {
		t.Fatal("Reload of junk succeeded")
	}
	tc, err = rl.GetClientCertificate(nil)
	if err != nil || tc.Leaf.SerialNumber.Cmp(second) != 0 {
		t.Fatalf("broken files replaced the identity: %v", err)
	}
}

func TestReloaderIntervalCheck(t *testing.T) {
	st, ca := newStore(t)
	k, c := issue(t, ca, 7, time.Hour)
	if err := st.Save(k, c); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	rl := identity.NewReloaderForTest(st, func() time.Time { return now })
	tc, _ := rl.GetClientCertificate(nil)
	first := tc.Leaf.SerialNumber
	k2, c2 := issue(t, ca, 7, time.Hour)
	if err := st.Save(k2, c2); err != nil {
		t.Fatal(err)
	}
	// Make sure the mtime differs even on coarse-timestamp filesystems.
	future := time.Now().Add(time.Minute)
	os.Chtimes(filepath.Join(st.Dir, "cert.pem"), future, future)
	now = now.Add(61 * time.Second)
	tc, _ = rl.GetClientCertificate(nil)
	if tc.Leaf.SerialNumber.Cmp(first) == 0 {
		t.Fatal("reloader did not pick up the changed files after the interval")
	}
}

func TestDialEnrollRenew(t *testing.T) {
	st, ca := newStore(t)
	gw, err := ca.GatewayCert("gw.test")
	if err != nil {
		t.Fatal(err)
	}
	srv := &fleettest.Server{CA: ca, Token: "tok", NodeID: 42}
	addr := fleettest.Start(t, ca, srv, gw)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Enroll without a client certificate, verifying the gateway by IP.
	conn, err := identity.Dial(ctx, addr, "", st, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	keyPEM, csr, err := identity.NewKeyAndCSR()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := fleetv1.NewFleetClient(conn).Enroll(ctx, &fleetv1.EnrollRequest{Token: "tok", CsrDer: csr})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Save(keyPEM, resp.CertChainPem); err != nil {
		t.Fatal(err)
	}
	before, err := st.Load()
	if err != nil || before.NodeID != 42 {
		t.Fatalf("after enroll: %v, %+v", err, before)
	}

	// Renew over mTLS, with an explicit server name.
	rl := identity.NewReloader(st)
	mconn, err := identity.Dial(ctx, addr, "gw.test", st, rl, true)
	if err != nil {
		t.Fatal(err)
	}
	defer mconn.Close()
	if err := identity.RenewIdentity(ctx, fleetv1.NewFleetClient(mconn), st, rl); err != nil {
		t.Fatal(err)
	}
	after, err := st.Load()
	if err != nil {
		t.Fatal(err)
	}
	if after.NodeID != 42 || after.Leaf.SerialNumber.Cmp(before.Leaf.SerialNumber) == 0 || srv.Renews != 1 {
		t.Fatalf("renew did not replace identity: node %d renews %d", after.NodeID, srv.Renews)
	}
	tc, _ := rl.GetClientCertificate(nil)
	if tc.Leaf.SerialNumber.Cmp(after.Leaf.SerialNumber) != 0 {
		t.Fatal("reloader not updated after renew")
	}

	// Renew without a client certificate is refused by the server.
	if err := identity.RenewIdentity(ctx, fleetv1.NewFleetClient(conn), st, rl); err == nil {
		t.Fatal("renew without client cert succeeded")
	}
}

func TestDialRejectsNonGatewayServer(t *testing.T) {
	st, ca := newStore(t)
	// A serverAuth cert from the same CA that passes chain and name (IP)
	// verification but lacks the gateway URI SAN.
	plain, err := ca.PlainServerCert()
	if err != nil {
		t.Fatal(err)
	}
	addr := fleettest.Start(t, ca, &fleettest.Server{CA: ca, Token: "tok", NodeID: 1}, plain)
	if err := enroll(t, st, addr, ""); err == nil || !strings.Contains(err.Error(), "not the fleet gateway") {
		t.Fatalf("Enroll against non-gateway server: %v", err)
	}

	// A node identity leaf used as the server cert.
	k, c := issue(t, ca, 9, time.Hour)
	nodeCert, err := fleettest.TLSCert(k, c)
	if err != nil {
		t.Fatal(err)
	}
	addr = fleettest.Start(t, ca, &fleettest.Server{CA: ca, Token: "tok", NodeID: 1}, nodeCert)
	if err := enroll(t, st, addr, ""); err == nil {
		t.Fatal("Enroll succeeded against a node identity server cert")
	}

	// A real gateway cert under the wrong server name.
	gw, _ := ca.GatewayCert("gw.test")
	addr = fleettest.Start(t, ca, &fleettest.Server{CA: ca, Token: "tok", NodeID: 1}, gw)
	if err := enroll(t, st, addr, "other.test"); err == nil {
		t.Fatal("Enroll succeeded with the wrong server name")
	}
	if err := enroll(t, st, addr, "gw.test"); err != nil {
		t.Fatalf("Enroll with the right server name: %v", err)
	}
}

func TestVerifyConnectionRequiresGatewaySAN(t *testing.T) {
	st, ca := newStore(t)
	cfg, err := identity.TLSConfig("127.0.0.1:1", "", st, nil)
	if err != nil {
		t.Fatal(err)
	}
	k, c := issue(t, ca, 9, time.Hour)
	nodeCert, _ := fleettest.TLSCert(k, c)
	leaf, _ := x509.ParseCertificate(nodeCert.Certificate[0])
	if err := cfg.VerifyConnection(stateWith(leaf)); err == nil {
		t.Fatal("node identity accepted as gateway")
	}
	gw, _ := ca.GatewayCert("gw.test")
	if err := cfg.VerifyConnection(stateWith(gw.Leaf)); err != nil {
		t.Fatalf("gateway cert rejected: %v", err)
	}
}

func enroll(t *testing.T, st *identity.Store, addr, serverName string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := identity.Dial(ctx, addr, serverName, st, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, csr, _ := identity.NewKeyAndCSR()
	_, err = fleetv1.NewFleetClient(conn).Enroll(ctx, &fleetv1.EnrollRequest{Token: "tok", CsrDer: csr})
	return err
}

func stateWith(leaf *x509.Certificate) tls.ConnectionState {
	return tls.ConnectionState{PeerCertificates: []*x509.Certificate{leaf}}
}

func pemPair(t *testing.T, c tls.Certificate) (keyPEM, chainPEM []byte) {
	t.Helper()
	keyPEM, err := pki.MarshalKeyPEM(c.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	for _, der := range c.Certificate {
		chainPEM = append(chainPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})...)
	}
	return keyPEM, chainPEM
}

func assertNoFiles(t *testing.T, dir string) {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if len(ents) != 0 {
		t.Fatalf("files left in %s after failed Save: %d", dir, len(ents))
	}
}
