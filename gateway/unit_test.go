package gateway

import (
	"bytes"
	"context"
	"crypto/x509"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func envMap(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoadConfig(t *testing.T) {
	c, err := LoadConfig(envMap(map[string]string{
		"DATABASE_URL":        "postgres://x",
		"FLEET_SERVER_NAMES":  "fleet.example.test, 192.0.2.10 ,,2001:db8::1",
		"FLEET_CA_PASSPHRASE": "secret",
		"FLEET_LOG_LEVEL":     "debug",
		"FLEET_DOCKER_PACE":   "90s",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":7443" || c.CADir != DefaultCADir || c.Socket != DefaultSocket || c.DockerClientDir != "" {
		t.Errorf("defaults: %+v", c)
	}
	if len(c.ServerDNSNames) != 1 || c.ServerDNSNames[0] != "fleet.example.test" || len(c.ServerIPs) != 2 {
		t.Errorf("names: %v %v", c.ServerDNSNames, c.ServerIPs)
	}
	if c.DockerPace != 90*time.Second || c.LogLevel != slog.LevelDebug {
		t.Errorf("pace/level: %v %v", c.DockerPace, c.LogLevel)
	}
	var buf bytes.Buffer
	slog.New(slog.NewTextHandler(&buf, nil)).Info("cfg", "config", c)
	if strings.Contains(buf.String(), "secret") || strings.Contains(buf.String(), "postgres://") {
		t.Errorf("config log leaks secrets: %s", buf.String())
	}
}

func TestLoadConfigErrors(t *testing.T) {
	_, err := LoadConfig(envMap(map[string]string{
		"FLEET_CA_PASSPHRASE": "",
		"FLEET_DOCKER_PACE":   "soon",
		"FLEET_LOG_LEVEL":     "loud",
		"FLEET_LISTEN":        "nope",
	}))
	if err == nil {
		t.Fatal("want error")
	}
	for _, want := range []string{"DATABASE_URL", "FLEET_CA_PASSPHRASE", "FLEET_SERVER_NAMES", "FLEET_DOCKER_PACE", "FLEET_LOG_LEVEL", "FLEET_LISTEN"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
	_, err = LoadConfig(envMap(map[string]string{
		"DATABASE_URL": "postgres://x", "FLEET_SERVER_NAMES": "a", "FLEET_CA_PASSPHRASE": "hunter2", "FLEET_DOCKER_PACE": "x",
	}))
	if err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("err = %v", err)
	}
}

func TestRegistry(t *testing.T) {
	r := NewRegistry()
	canceled := map[string]int{}
	cancel := func(name string) func() { return func() { canceled[name]++ } }

	a := r.Register(1, SessionConnect, SessionCert{Serial: "a"}, cancel("a"))
	if !r.Connected(1, SessionConnect) || r.Connected(1, SessionCalls) {
		t.Fatal("connected state")
	}
	b := r.Register(1, SessionConnect, SessionCert{Serial: "b"}, cancel("b"))
	if canceled["a"] != 1 || canceled["b"] != 0 {
		t.Fatalf("replace: %v", canceled)
	}
	r.Unregister(1, SessionConnect, a) // stale: must not remove b
	if !r.Connected(1, SessionConnect) {
		t.Fatal("stale unregister removed current session")
	}
	r.Register(1, SessionCalls, SessionCert{Serial: "c"}, cancel("c"))
	r.Register(2, SessionCalls, SessionCert{Serial: "d"}, cancel("d"))
	r.CloseNode(1)
	if canceled["b"] != 1 || canceled["c"] != 1 || canceled["d"] != 0 {
		t.Fatalf("close: %v", canceled)
	}
	if r.Connected(1, SessionConnect) || r.Connected(1, SessionCalls) || !r.Connected(2, SessionCalls) {
		t.Fatal("state after close")
	}
	r.Unregister(1, SessionConnect, b)
	r.Unregister(2, SessionCalls, "other")
	if !r.Connected(2, SessionCalls) {
		t.Fatal("wrong session id removed")
	}
}

func TestFailLimiter(t *testing.T) {
	now := time.Unix(1000, 0)
	l := newFailLimiter(3, time.Minute)
	l.now = func() time.Time { return now }
	for i := 0; i < 3; i++ {
		if !l.Allow("a") {
			t.Fatalf("attempt %d refused", i)
		}
		l.Fail("a")
	}
	if l.Allow("a") {
		t.Fatal("allowed after burst")
	}
	if !l.Allow("b") {
		t.Fatal("other key refused")
	}
	now = now.Add(time.Minute)
	if !l.Allow("a") {
		t.Fatal("not refilled")
	}
	l.Fail("a")
	if l.Allow("a") {
		t.Fatal("allowed with no tokens")
	}
}

func TestLoadCAs(t *testing.T) {
	cas := testCAs(t)
	if cas.Node.Cert.Subject.CommonName != "Node Identity CA" || cas.Docker.Cert.Subject.CommonName != "Docker API CA" {
		t.Fatal("wrong CAs")
	}
	if _, err := LoadCAs(testCADir(t), "wrong"); err == nil {
		t.Fatal("wrong passphrase accepted")
	}
	if _, err := LoadCAs(t.TempDir(), testPassphrase); err == nil {
		t.Fatal("empty dir accepted")
	}
}

func TestDockerClientCert(t *testing.T) {
	cas := testCAs(t)
	dir := filepath.Join(t.TempDir(), "fleet")
	rec := &nopRecorder{}
	d := NewDockerClientCert(cas.Docker, dir, rec, discardLog())
	ctx := context.Background()
	if err := d.Ensure(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(filepath.Join(dir, "key.pem"))
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("key.pem: %v %v", st, err)
	}
	st, err = os.Stat(filepath.Join(dir, "cert.pem"))
	if err != nil || st.Mode().Perm() != 0o644 {
		t.Fatalf("cert.pem: %v %v", st, err)
	}
	b, _ := os.ReadFile(filepath.Join(dir, "cert.pem"))
	leaf, err := pki.ParseCertPEM(b)
	if err != nil {
		t.Fatal(err)
	}
	if leaf.Subject.CommonName != "portal" || !bytes.Contains(b, cas.Docker.CertPEM()) {
		t.Fatal("cert.pem should be the portal leaf plus the Docker API CA")
	}
	roots := x509.NewCertPool()
	roots.AddCert(cas.Docker.Root)
	inter := x509.NewCertPool()
	inter.AddCert(cas.Docker.Cert)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: inter, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		t.Fatal(err)
	}
	// Fresh: no reissue.
	if err := d.Ensure(ctx); err != nil || len(rec.kinds) != 1 || rec.kinds[0] != KindDockerClient {
		t.Fatalf("reissued while fresh: %v %v", err, rec.kinds)
	}
	// Under a third left: reissue.
	d.now = func() time.Time { return leaf.NotAfter.Add(-9 * 24 * time.Hour) }
	if err := d.Ensure(ctx); err != nil || len(rec.kinds) != 2 {
		t.Fatalf("not renewed: %v %v", err, rec.kinds)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 2 {
		t.Fatalf("temp files left behind: %v", entries)
	}
}

func TestGatewayCert(t *testing.T) {
	cas := testCAs(t)
	g := NewGatewayCert(cas.Node, []string{testServerName}, nil, &nopRecorder{}, discardLog())
	if _, err := g.GetCertificate(nil); err == nil {
		t.Fatal("certificate before Rotate")
	}
	if err := g.Rotate(context.Background()); err != nil {
		t.Fatal(err)
	}
	c, err := g.GetCertificate(nil)
	if err != nil || !pki.IsGatewayCert(c.Leaf) || len(c.Certificate) != 2 {
		t.Fatalf("cert: %v", err)
	}
	first := c.Leaf.SerialNumber
	_ = g.Rotate(context.Background())
	c, _ = g.GetCertificate(nil)
	if c.Leaf.SerialNumber.Cmp(first) == 0 {
		t.Fatal("rotate did not replace the certificate")
	}
}

// A certificate from the Docker API CA chains to the same root but must not
// authenticate: the client CA pool holds only the Node Identity CA.
func TestDockerCAClientCertRejected(t *testing.T) {
	cas := testCAs(t)
	_, addr := startServer(t, cas, nil, &nopRecorder{}, time.Minute)
	key := newKey(t)
	iss, err := cas.Docker.SignDockerClient(&key.PublicKey, "portal", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	c := dial(t, cas, addr, tlsCert(t, cas.Docker.ChainPEM(iss), key))
	_, err = c.Renew(ctxT(t), &fleetv1.RenewRequest{CsrDer: csrFor(t, key)})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("Docker API CA cert: got %v, want handshake failure", err)
	}
	// A node identity forged with the Docker API CA key fails the same way.
	forged, err := cas.Docker.SignNodeIdentity(&key.PublicKey, 1, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	c = dial(t, cas, addr, tlsCert(t, cas.Docker.ChainPEM(forged), key))
	_, err = c.Renew(ctxT(t), &fleetv1.RenewRequest{CsrDer: csrFor(t, key)})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("forged node identity: got %v, want handshake failure", err)
	}
}

func TestRenewWithoutClientCert(t *testing.T) {
	cas := testCAs(t)
	_, addr := startServer(t, cas, nil, &nopRecorder{}, time.Minute)
	c := dial(t, cas, addr, nil)
	key := newKey(t)
	_, err := c.Renew(ctxT(t), &fleetv1.RenewRequest{CsrDer: csrFor(t, key)})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("got %v, want Unauthenticated", err)
	}
}
