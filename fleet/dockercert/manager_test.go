package dockercert

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// --- certificates -----------------------------------------------------------

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newTestCA(t *testing.T, cn string) *testCA {
	t.Helper()
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(5 * 365 * 24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := x509.ParseCertificate(der)
	return &testCA{cert: c, key: k}
}

func (ca *testCA) leaf(t *testing.T, pub crypto.PublicKey, dns []string, ips []net.IP, notAfter time.Time, eku x509.ExtKeyUsage) *x509.Certificate {
	t.Helper()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: "node"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
		ExtKeyUsage:  []x509.ExtKeyUsage{eku},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		DNSNames:     dns,
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, pub, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	c, _ := x509.ParseCertificate(der)
	return c
}

var (
	nodeDNS = []string{"node1.example", "localhost"}
	nodeIPs = []net.IP{net.ParseIP("10.0.0.5"), net.ParseIP("127.0.0.1")}
)

// writeDir writes server.key/server.crt/ca.crt issued by ca, expiring at
// notAfter, and returns the file contents.
func writeDir(t *testing.T, dir string, ca *testCA, notAfter time.Time) map[string][]byte {
	t.Helper()
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	keyPEM, err := pki.MarshalKeyPEM(k)
	if err != nil {
		t.Fatal(err)
	}
	leaf := ca.leaf(t, &k.PublicKey, nodeDNS, nodeIPs, notAfter, x509.ExtKeyUsageServerAuth)
	files := map[string][]byte{keyFile: keyPEM, certFile: certPEM(leaf), caFile: certPEM(ca.cert)}
	for n, b := range files {
		if err := os.WriteFile(filepath.Join(dir, n), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return files
}

// --- fakes ------------------------------------------------------------------

type fakeLink struct {
	mu     sync.Mutex
	on     bool
	states []*fleetv1.DockerCertState
}

func (f *fakeLink) DockerCertsByAgent() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.on }
func (f *fakeLink) SendDockerCertState(s *fleetv1.DockerCertState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states = append(f.states, s)
}
func (f *fakeLink) last(t *testing.T) *fleetv1.DockerCertState {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.states) == 0 {
		t.Fatal("no DockerCertState sent")
	}
	return f.states[len(f.states)-1]
}

type fakeDocker struct {
	mu          sync.Mutex
	liveRestore bool
	down        bool
	running     map[string]Container
	served      *x509.Certificate // what the TLS listener presents
	probeErr    error             // TLS listener unreachable
	probes      int               // Served calls
}

func (d *fakeDocker) LiveRestoreEnabled(context.Context) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.liveRestore, nil
}
func (d *fakeDocker) Ping(context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.down {
		return errors.New("connection refused")
	}
	return nil
}
func (d *fakeDocker) Running(context.Context) (map[string]Container, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := map[string]Container{}
	for k, v := range d.running {
		out[k] = v
	}
	return out, nil
}

// fakeFleet is a FleetClient whose Renew signs DOCKER_SERVER CSRs with ca.
type fakeFleet struct {
	fleetv1.FleetClient
	t      *testing.T
	ca     *testCA
	mu     sync.Mutex
	calls  int
	err    error  // returned instead of a certificate
	retry  string // retry-after-seconds trailer
	dns    []string
	ips    []net.IP
	ttl    time.Duration
	closed int
}

func (f *fakeFleet) Renew(_ context.Context, req *fleetv1.RenewRequest, opts ...grpc.CallOption) (*fleetv1.RenewResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if req.GetKind() != fleetv1.RenewRequest_DOCKER_SERVER {
		f.t.Errorf("kind %v", req.GetKind())
	}
	if f.err != nil {
		for _, o := range opts {
			if tr, ok := o.(grpc.TrailerCallOption); ok && f.retry != "" {
				*tr.TrailerAddr = metadata.Pairs(retryAfterKey, f.retry)
			}
		}
		return nil, f.err
	}
	pub, err := pki.ParseCSR(req.GetCsrDer())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	leaf := f.ca.leaf(f.t, pub, f.dns, f.ips, time.Now().Add(f.ttl), x509.ExtKeyUsageServerAuth)
	return &fleetv1.RenewResponse{CertChainPem: append(certPEM(leaf), certPEM(f.ca.cert)...), CaPem: certPEM(f.ca.cert)}, nil
}

func (f *fakeFleet) n() int { f.mu.Lock(); defer f.mu.Unlock(); return f.calls }

// --- environment ------------------------------------------------------------

type env struct {
	t        *testing.T
	dir      string
	old      map[string][]byte
	vault    *testCA
	fleetCA  *testCA
	link     *fakeLink
	docker   *fakeDocker
	fleet    *fakeFleet
	quiet    bool
	restarts int
	// serveStale makes a restart keep serving the previous certificate.
	serveStale bool
	// onRestart mutates the fake dockerd per restart (1-based count).
	onRestart func(n int, d *fakeDocker)
	now       time.Time
	m         *Manager
}

var (
	sharedVault, sharedFleet *testCA
	caOnce                   sync.Once
)

func newEnv(t *testing.T, issuer string, left time.Duration) *env {
	t.Helper()
	caOnce.Do(func() {
		sharedVault = newTestCA(t, "Vault Docker CA")
		sharedFleet = newTestCA(t, DockerCACommonName)
	})
	e := &env{
		t: t, dir: t.TempDir(), vault: sharedVault, fleetCA: sharedFleet,
		link:   &fakeLink{on: true},
		docker: &fakeDocker{liveRestore: true, running: map[string]Container{"aaaaaaaaaaaaaaaa": {Pid: 100, StartedAt: "t1", Managed: true}, "bbbb": {Pid: 200, StartedAt: "t2", Managed: true}, "sys": {Pid: 300, StartedAt: "t3"}}},
		quiet:  true,
		now:    time.Now(),
	}
	e.fleet = &fakeFleet{t: t, ca: e.fleetCA, dns: append([]string{"extra.example"}, nodeDNS...), ips: nodeIPs, ttl: 90 * 24 * time.Hour}
	ca := e.vault
	if issuer == IssuerFleet {
		ca = e.fleetCA
	}
	e.old = writeDir(t, e.dir, ca, time.Now().Add(left))
	e.docker.served, _ = readCurrent(e.dir)
	e.m = New(Deps{
		Fleet: e.link,
		Dial: func(context.Context) (fleetv1.FleetClient, func() error, error) {
			return e.fleet, func() error { e.fleet.closed++; return nil }, nil
		},
		Docker: e.docker,
		Quiet: func(context.Context) (bool, string, error) {
			if e.quiet {
				return true, "", nil
			}
			return false, "1 running task", nil
		},
		Restart: func(context.Context) error {
			e.restarts++
			e.docker.mu.Lock()
			defer e.docker.mu.Unlock()
			if e.onRestart != nil {
				e.onRestart(e.restarts, e.docker)
			}
			if c, err := readCurrent(e.dir); err == nil && !e.serveStale && !e.docker.down {
				e.docker.served = c
			}
			return nil
		},
		Served: func(context.Context) (*x509.Certificate, error) {
			e.docker.mu.Lock()
			defer e.docker.mu.Unlock()
			e.docker.probes++
			if e.docker.probeErr != nil {
				return nil, e.docker.probeErr
			}
			return e.docker.served, nil
		},
		Dir:    e.dir,
		Now:    func() time.Time { return e.now },
		Jitter: func(time.Duration) time.Duration { return 0 },
		Timing: Timing{DockerWait: 200 * time.Millisecond, PingEvery: 10 * time.Millisecond, VerifySpacing: 5 * time.Millisecond, VerifyAttempts: 2},
	})
	return e
}

func (e *env) read(name string) []byte {
	b, err := os.ReadFile(filepath.Join(e.dir, name))
	if err != nil {
		e.t.Fatal(err)
	}
	return b
}

func (e *env) assertUnchanged() {
	e.t.Helper()
	for n, b := range e.old {
		if !bytes.Equal(e.read(n), b) {
			e.t.Errorf("%s changed", n)
		}
	}
}

func (e *env) assertNothingDone() {
	e.t.Helper()
	if e.fleet.n() != 0 {
		e.t.Errorf("Renew called %d times", e.fleet.n())
	}
	if e.restarts != 0 {
		e.t.Errorf("dockerd restarted %d times", e.restarts)
	}
	e.assertUnchanged()
}

// --- tests ------------------------------------------------------------------

func TestSwitchOffDoesNothingButReports(t *testing.T) {
	e := newEnv(t, IssuerVault, 3*24*time.Hour)
	e.link.on = false
	e.m.step(context.Background())
	e.m.step(context.Background())
	e.assertNothingDone()
	if len(e.link.states) != 2 {
		t.Fatalf("states sent = %d, want 2 (re-sent every check)", len(e.link.states))
	}
	s := e.link.last(t)
	if s.Issuer != IssuerVault || s.Verified || s.RestartedAtUnix != 0 || s.NotAfterUnix == 0 {
		t.Fatalf("state = %v", s)
	}
}

func TestNoRenewalWhenFleetCertFresh(t *testing.T) {
	e := newEnv(t, IssuerFleet, 60*24*time.Hour)
	e.m.step(context.Background())
	e.assertNothingDone()
	if e.link.last(t).Issuer != IssuerFleet {
		t.Fatal("issuer")
	}
}

func TestLiveRestoreOffRefusesEvenAtHardDeadline(t *testing.T) {
	e := newEnv(t, IssuerFleet, 2*24*time.Hour)
	e.quiet = false
	e.docker.liveRestore = false
	e.m.step(context.Background())
	e.assertNothingDone()
	if s := e.link.last(t); s.Verified {
		t.Fatalf("state = %v, want verified=false", s)
	}
	// Turned on: proceeds (hard deadline, so busy doesn't matter).
	e.docker.liveRestore = true
	e.m.step(context.Background())
	if e.restarts != 1 {
		t.Fatalf("restarts = %d, want 1", e.restarts)
	}
	if s := e.link.last(t); !s.Verified || s.Issuer != IssuerFleet {
		t.Fatalf("state = %v", s)
	}
}

func TestWaitsWhileBusyProceedsAtHardDeadline(t *testing.T) {
	e := newEnv(t, IssuerFleet, 20*24*time.Hour)
	e.quiet = false
	e.m.step(context.Background())
	e.assertNothingDone()

	e.now = e.now.Add(14 * 24 * time.Hour) // 6 days left
	e.m.step(context.Background())
	if e.restarts != 1 || e.fleet.n() != 1 {
		t.Fatalf("restarts=%d renews=%d, want 1/1", e.restarts, e.fleet.n())
	}
}

func TestMigrationFromVault(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.m.step(context.Background())
	if e.restarts != 1 || e.fleet.n() != 1 || e.fleet.closed != 1 {
		t.Fatalf("restarts=%d renews=%d closed=%d", e.restarts, e.fleet.n(), e.fleet.closed)
	}
	s := e.link.last(t)
	if s.Issuer != IssuerFleet || !s.Verified || s.RestartedAtUnix != e.now.Unix() {
		t.Fatalf("state = %v", s)
	}
	// Files: new key/cert/ca with perms; *.prev hold the old ones.
	for _, f := range installed {
		fi, err := os.Stat(filepath.Join(e.dir, f.name))
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != f.perm {
			t.Errorf("%s mode %v, want %v", f.name, fi.Mode().Perm(), f.perm)
		}
		if !bytes.Equal(e.read(f.name+prevSuffix), e.old[f.name]) {
			t.Errorf("%s.prev is not the old file", f.name)
		}
	}
	chain, _ := parseCerts(e.read(certFile))
	ca, _ := parseCerts(e.read(caFile))
	if len(chain) != 2 || len(ca) != 1 || ca[0].Subject.CommonName != DockerCACommonName || !bytes.Equal(chain[1].Raw, ca[0].Raw) {
		t.Fatalf("chain=%d ca=%d", len(chain), len(ca))
	}
	if _, err := readCurrent(e.dir); err != nil {
		t.Fatalf("installed key/cert mismatch: %v", err)
	}
	if m, _ := filepath.Glob(filepath.Join(e.dir, ".*.tmp-*")); len(m) != 0 {
		t.Fatalf("temp files left: %v", m)
	}
	// Nothing more to do; a restarted agent reports the same outcome.
	e.m.step(context.Background())
	if e.restarts != 1 {
		t.Fatal("restarted again")
	}
	m2 := New(e.m.d)
	m2.step(context.Background())
	if got := e.link.last(t); !got.Verified || got.RestartedAtUnix != s.RestartedAtUnix {
		t.Fatalf("after agent restart state = %v", got)
	}
}

func TestVerifyFailsWhenStartedAtChanges(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.onRestart = func(_ int, d *fakeDocker) {
		d.running["bbbb"] = Container{Pid: 200, StartedAt: "t2-restarted", Managed: true}
	}
	e.m.step(context.Background())
	if e.restarts != 1 {
		t.Fatalf("restarts = %d", e.restarts)
	}
	s := e.link.last(t)
	if s.Verified || s.Issuer != IssuerFleet || s.RestartedAtUnix == 0 {
		t.Fatalf("state = %v", s)
	}
	if bytes.Equal(e.read(certFile), e.old[certFile]) {
		t.Fatal("certs rolled back; they must stay")
	}
	if e.m.halted {
		t.Fatal("halted on a verify mismatch")
	}
}

func TestVerifyFailsWhenContainerGone(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.onRestart = func(_ int, d *fakeDocker) { delete(d.running, "aaaaaaaaaaaaaaaa") }
	e.m.step(context.Background())
	if e.link.last(t).Verified {
		t.Fatal("verified with a container gone")
	}
}

func TestVerifyIgnoresHostServiceContainers(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.onRestart = func(_ int, d *fakeDocker) {
		delete(d.running, "sys")
		d.running["sys2"] = Container{Pid: 301, StartedAt: "t4"}
	}
	e.m.step(context.Background())
	if !e.link.last(t).Verified {
		t.Fatal("unverified over a host-service container recreated by its unit")
	}
}

func TestRollbackWhenDockerDoesNotReturn(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.onRestart = func(n int, d *fakeDocker) { d.down = n == 1 }
	e.m.step(context.Background())
	if e.restarts != 2 {
		t.Fatalf("restarts = %d, want 2 (restart + rollback restart)", e.restarts)
	}
	e.assertUnchanged()
	if !e.m.halted {
		t.Fatal("not halted")
	}
	s := e.link.last(t)
	if s.Verified || s.Issuer != IssuerVault || s.RestartedAtUnix == 0 {
		t.Fatalf("state = %v", s)
	}
	// Run returns at once when halted.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	e.m.Run(ctx)
	if ctx.Err() != nil || e.restarts != 2 {
		t.Fatal("Run kept going after a halt")
	}
}

func TestRestartCommandFailsButDockerAnswers(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.m.d.Restart = func(context.Context) error { e.restarts++; return errors.New("job failed") }
	e.m.step(context.Background())
	if e.restarts != 1 || !e.m.halted || e.link.last(t).Verified {
		t.Fatalf("restarts=%d halted=%v state=%v", e.restarts, e.m.halted, e.link.last(t))
	}
}

func TestResourceExhaustedBackoff(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.fleet.err = status.Error(codes.ResourceExhausted, "paced")
	e.fleet.retry = "600"
	e.m.step(context.Background())
	if e.fleet.n() != 1 || e.restarts != 0 {
		t.Fatalf("renews=%d restarts=%d", e.fleet.n(), e.restarts)
	}
	e.now = e.now.Add(599 * time.Second)
	e.m.step(context.Background())
	if e.fleet.n() != 1 {
		t.Fatal("renewed before retry-after")
	}
	e.fleet.err = nil
	e.now = e.now.Add(2 * time.Second)
	e.m.step(context.Background())
	if e.fleet.n() != 2 || e.restarts != 1 {
		t.Fatalf("renews=%d restarts=%d", e.fleet.n(), e.restarts)
	}
	e.assertUnchangedPrev()
}

func (e *env) assertUnchangedPrev() {
	e.t.Helper()
	for n, b := range e.old {
		if !bytes.Equal(e.read(n+prevSuffix), b) {
			e.t.Errorf("%s.prev differs from the original", n)
		}
	}
}

func TestFailedPreconditionStops(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.fleet.err = status.Error(codes.FailedPrecondition, "off")
	e.m.step(context.Background())
	e.m.step(context.Background())
	if e.fleet.n() != 1 || e.restarts != 0 {
		t.Fatalf("renews=%d restarts=%d", e.fleet.n(), e.restarts)
	}
	e.assertUnchanged()
}

func TestRejectedResponseInstallsNothing(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.fleet.dns = []string{"localhost"} // lacks node1.example
	e.m.step(context.Background())
	if e.fleet.n() != 1 {
		t.Fatal("no Renew")
	}
	e.assertNothingDoneExceptRenew()
	if !e.m.backoffUntil.After(e.now) {
		t.Fatal("no backoff after a rejected response")
	}
}

func (e *env) assertNothingDoneExceptRenew() {
	e.t.Helper()
	if e.restarts != 0 {
		e.t.Errorf("restarted %d times", e.restarts)
	}
	e.assertUnchanged()
}

func TestNoRestartWithinMinGap(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	if err := writeRecord(e.dir, record{Fingerprint: "other", RestartedAt: e.now.Add(-time.Hour).Unix()}); err != nil {
		t.Fatal(err)
	}
	e.m.step(context.Background())
	e.assertNothingDone()
}

func TestValidate(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	cur, err := readCurrent(e.dir)
	if err != nil {
		t.Fatal(err)
	}
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	other, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	now := time.Now()
	ok := func(c *x509.Certificate) []byte { return append(certPEM(c), certPEM(e.fleetCA.cert)...) }
	caPEM := certPEM(e.fleetCA.cert)
	far := now.Add(90 * 24 * time.Hour)
	extra := append([]string{"more.example"}, nodeDNS...)
	cases := []struct {
		name    string
		chain   []byte
		ca      []byte
		wantErr bool
	}{
		{"good with extra SANs", ok(e.fleetCA.leaf(t, &k.PublicKey, extra, append(nodeIPs, net.ParseIP("192.0.2.1")), far, x509.ExtKeyUsageServerAuth)), caPEM, false},
		{"wrong key", ok(e.fleetCA.leaf(t, &other.PublicKey, nodeDNS, nodeIPs, far, x509.ExtKeyUsageServerAuth)), caPEM, true},
		{"missing IP", ok(e.fleetCA.leaf(t, &k.PublicKey, nodeDNS, nodeIPs[1:], far, x509.ExtKeyUsageServerAuth)), caPEM, true},
		{"clientAuth only", ok(e.fleetCA.leaf(t, &k.PublicKey, nodeDNS, nodeIPs, far, x509.ExtKeyUsageClientAuth)), caPEM, true},
		{"too short", ok(e.fleetCA.leaf(t, &k.PublicKey, nodeDNS, nodeIPs, now.Add(10*24*time.Hour), x509.ExtKeyUsageServerAuth)), caPEM, true},
		{"leaf only", certPEM(e.fleetCA.leaf(t, &k.PublicKey, nodeDNS, nodeIPs, far, x509.ExtKeyUsageServerAuth)), caPEM, true},
		{"vault issued", append(certPEM(e.vault.leaf(t, &k.PublicKey, nodeDNS, nodeIPs, far, x509.ExtKeyUsageServerAuth)), certPEM(e.vault.cert)...), certPEM(e.vault.cert), true},
		{"ca bundle", ok(e.fleetCA.leaf(t, &k.PublicKey, nodeDNS, nodeIPs, far, x509.ExtKeyUsageServerAuth)), append(caPEM, certPEM(e.vault.cert)...), true},
	}
	for _, c := range cases {
		_, err := validate(c.chain, c.ca, &k.PublicKey, cur, now, 30*24*time.Hour)
		if (err != nil) != c.wantErr {
			t.Errorf("%s: err = %v, wantErr %v", c.name, err, c.wantErr)
		}
	}
}

func TestReadCurrentRejectsMismatchedKey(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	kp, _ := pki.MarshalKeyPEM(k)
	if err := os.WriteFile(filepath.Join(e.dir, keyFile), kp, 0o600); err != nil {
		t.Fatal(err)
	}
	e.m.step(context.Background())
	if e.fleet.n() != 0 || e.restarts != 0 || len(e.link.states) != 0 {
		t.Fatal("acted on a mismatched key/cert pair")
	}
}

func TestDiff(t *testing.T) {
	b := map[string]Container{"a": {1, "x", true}, "b": {2, "y", true}, "s": {5, "q", false}}
	if d, o := diff(b, map[string]Container{"a": {1, "x", true}, "b": {2, "y", true}, "s": {5, "q", false}}); len(d)+len(o) != 0 {
		t.Fatal(d, o)
	}
	if d, o := diff(b, map[string]Container{"a": {3, "x", true}, "c": {4, "z", true}, "s2": {6, "r", false}}); len(d) != 3 || len(o) != 2 {
		t.Fatal(d, o)
	}
}

func TestServedOldCertAfterRestart(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.serveStale = true
	e.m.step(context.Background())
	if e.restarts != 1 || !e.m.halted {
		t.Fatalf("restarts=%d halted=%v", e.restarts, e.m.halted)
	}
	s := e.link.last(t)
	if s.Issuer != IssuerVault || s.Verified || s.RestartedAtUnix == 0 {
		t.Fatalf("state = %v, want the served vault cert, unverified", s)
	}
	e.assertUnchanged() // previous files restored to match what is served
}

func TestServedUnreachableAfterRestart(t *testing.T) {
	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.onRestart = func(_ int, d *fakeDocker) { d.probeErr = errors.New("connection refused") }
	e.m.step(context.Background())
	if e.restarts != 1 || !e.m.halted {
		t.Fatalf("restarts=%d halted=%v", e.restarts, e.m.halted)
	}
	if s := e.link.last(t); s.Issuer != IssuerVault || s.Verified {
		t.Fatalf("state = %v, must not claim fleet", s)
	}
	if bytes.Equal(e.read(certFile), e.old[certFile]) {
		t.Fatal("files rolled back without knowing what dockerd serves")
	}
}

func TestStartReportFollowsServedCert(t *testing.T) {
	// Fleet on disk, listener unreachable: nothing claimed.
	e := newEnv(t, IssuerFleet, 60*24*time.Hour)
	e.docker.probeErr = errors.New("refused")
	e.m.step(context.Background())
	if len(e.link.states) != 0 {
		t.Fatalf("reported %v without seeing the served cert", e.link.states)
	}
	// Reachable again: reported.
	e.docker.probeErr = nil
	e.m.step(context.Background())
	if s := e.link.last(t); s.Issuer != IssuerFleet {
		t.Fatalf("state = %v", s)
	}

	// Fleet on disk but dockerd still serves a vault cert: report vault.
	e2 := newEnv(t, IssuerFleet, 60*24*time.Hour)
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	e2.docker.served = e2.vault.leaf(t, &k.PublicKey, nodeDNS, nodeIPs, time.Now().Add(time.Hour), x509.ExtKeyUsageServerAuth)
	e2.m.step(context.Background())
	if s := e2.link.last(t); s.Issuer != IssuerVault || s.Verified {
		t.Fatalf("state = %v", s)
	}

	// Vault on disk, unreachable: vault reported (the controller's default).
	e3 := newEnv(t, IssuerVault, 365*24*time.Hour)
	e3.link.on = false
	e3.docker.probeErr = errors.New("refused")
	e3.m.step(context.Background())
	if s := e3.link.last(t); s.Issuer != IssuerVault || s.Verified {
		t.Fatalf("state = %v", s)
	}
}

func (d *fakeDocker) probeCount() int { d.mu.Lock(); defer d.mu.Unlock(); return d.probes }

func (d *fakeDocker) serve(c *x509.Certificate) { d.mu.Lock(); defer d.mu.Unlock(); d.served = c }

// An operator rollback: the switch goes off, Vault files are written, and
// dockerd is restarted later. The fleet cert is reported until dockerd serves
// the Vault one, then vault within one Reprobe; nothing is written or restarted.
func TestWatchFollowsRollbackToVault(t *testing.T) {
	e := newEnv(t, IssuerFleet, 60*24*time.Hour)
	e.link.on = false
	ctx := context.Background()
	e.m.step(ctx)
	e.m.watch(ctx) // records the stat; same cert as probed: no probe
	if s := e.link.last(t); s.Issuer != IssuerFleet {
		t.Fatalf("state = %v", s)
	}
	if n := e.docker.probeCount(); n != 1 {
		t.Fatalf("probes = %d, want 1", n)
	}

	e.old = writeDir(t, e.dir, e.vault, time.Now().Add(365*24*time.Hour))
	vault, _ := readCurrent(e.dir)
	e.now = e.now.Add(30 * time.Second)
	e.m.watch(ctx) // disk change: probed once, dockerd still serves fleet
	if s := e.link.last(t); s.Issuer != IssuerFleet || s.Verified {
		t.Fatalf("state = %v, want fleet (still served), unverified", s)
	}
	if n := e.docker.probeCount(); n != 2 {
		t.Fatalf("probes = %d, want 2", n)
	}
	e.now = e.now.Add(30 * time.Second)
	e.m.watch(ctx) // inside Reprobe: no probe
	if n := e.docker.probeCount(); n != 2 {
		t.Fatalf("probes = %d, want 2 inside the re-probe interval", n)
	}
	e.now = e.now.Add(30 * time.Second)
	e.m.watch(ctx) // re-probe: still fleet
	if n := e.docker.probeCount(); n != 3 {
		t.Fatalf("probes = %d, want 3", n)
	}
	if s := e.link.last(t); s.Issuer != IssuerFleet {
		t.Fatalf("state = %v", s)
	}

	// dockerd restarted by the operator, briefly unreachable, then Vault.
	e.docker.mu.Lock()
	e.docker.probeErr = errors.New("connection refused")
	e.docker.mu.Unlock()
	e.now = e.now.Add(time.Minute)
	e.m.watch(ctx)
	if s := e.link.last(t); s.Issuer != IssuerFleet {
		t.Fatalf("state = %v, want fleet kept while unreachable", s)
	}
	e.docker.mu.Lock()
	e.docker.probeErr = nil
	e.docker.served = vault
	e.docker.mu.Unlock()
	e.now = e.now.Add(time.Minute)
	e.m.watch(ctx)
	if s := e.link.last(t); s.Issuer != IssuerVault || s.NotAfterUnix != vault.NotAfter.Unix() {
		t.Fatalf("state = %v, want the served vault cert", s)
	}

	// Disk == served: no more probes.
	n := e.docker.probeCount()
	for i := 0; i < 5; i++ {
		e.now = e.now.Add(time.Minute)
		e.m.watch(ctx)
	}
	if got := e.docker.probeCount(); got != n {
		t.Fatalf("probes %d -> %d with disk == served", n, got)
	}
	e.assertNothingDone()
}

func TestWatchNoProbesInSteadyState(t *testing.T) {
	e := newEnv(t, IssuerFleet, 60*24*time.Hour)
	ctx := context.Background()
	e.m.step(ctx)
	for i := 0; i < 10; i++ {
		e.now = e.now.Add(time.Minute)
		e.m.watch(ctx)
	}
	if n := e.docker.probeCount(); n != 1 {
		t.Fatalf("probes = %d, want 1 (the start)", n)
	}
	// Rewriting the same certificate is no change either.
	if err := os.WriteFile(filepath.Join(e.dir, certFile), e.old[certFile], 0o644); err != nil {
		t.Fatal(err)
	}
	e.m.watch(ctx)
	if n := e.docker.probeCount(); n != 1 {
		t.Fatalf("probes = %d after rewriting the same cert", n)
	}
	if e.restarts != 0 || e.fleet.n() != 0 {
		t.Fatalf("restarts=%d renews=%d", e.restarts, e.fleet.n())
	}
}

func TestStateResentEveryCheck(t *testing.T) {
	e := newEnv(t, IssuerFleet, 60*24*time.Hour)
	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		e.m.step(ctx)
		if len(e.link.states) != i || e.link.last(t).Issuer != IssuerFleet {
			t.Fatalf("after %d checks: %v", i, e.link.states)
		}
	}
	e.m.watch(ctx) // watch alone sends nothing unchanged
	if len(e.link.states) != 3 {
		t.Fatalf("watch re-sent an unchanged state: %d", len(e.link.states))
	}
}

// Run wires watch between checks.
func TestRunWatchesBetweenChecks(t *testing.T) {
	e := newEnv(t, IssuerFleet, 60*24*time.Hour)
	e.link.on = false
	e.m.d.Now = time.Now
	e.m.t.Check, e.m.t.CheckJitter = time.Hour, time.Millisecond
	e.m.t.Watch, e.m.t.Reprobe = 5*time.Millisecond, 20*time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.m.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	waitFor := func(what string, ok func() bool) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			if ok() {
				return
			}
		}
		t.Fatal(what)
	}
	lastIssuer := func() string {
		e.link.mu.Lock()
		defer e.link.mu.Unlock()
		if len(e.link.states) == 0 {
			return ""
		}
		return e.link.states[len(e.link.states)-1].Issuer
	}
	waitFor("start report", func() bool { return lastIssuer() == IssuerFleet })
	writeDir(t, e.dir, e.vault, time.Now().Add(365*24*time.Hour))
	vault, _ := readCurrent(e.dir)
	waitFor("disk change probed", func() bool { return e.docker.probeCount() >= 2 })
	if lastIssuer() != IssuerFleet {
		t.Fatal("reported vault while dockerd serves fleet")
	}
	e.docker.serve(vault)
	waitFor("vault reported", func() bool { return lastIssuer() == IssuerVault })
}
