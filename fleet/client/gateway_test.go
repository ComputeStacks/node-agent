package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cs-agent/fleet/identity"
	"cs-agent/fleet/identity/fleettest"
	"cs-agent/httpapi"
	fleetv1 "cs-agent/proto/fleet/v1"
	"cs-agent/store"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// fakeGateway extends the fleettest Enroll/Renew fake with Connect and Calls
// sessions the test drives.
type fakeGateway struct {
	*fleettest.Server
	connects chan *connectSess
	calls    chan *callsSess

	mu       sync.Mutex
	refused  map[string]bool // client certificate serials refused as revoked
	refusals int
}

// refuse makes the gateway refuse RPCs authenticated by serial, as the real
// gateway does for a revoked certificate.
func (g *fakeGateway) refuse(serial string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.refused[serial] = true
}

func (g *fakeGateway) refusalCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.refusals
}

// auth checks the caller's certificate and returns its serial.
func (g *fakeGateway) auth(ctx context.Context) (string, error) {
	if _, err := fleettest.PeerNodeID(ctx); err != nil {
		return "", status.Error(codes.Unauthenticated, err.Error())
	}
	serial := peerSerial(ctx)
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.refused[serial] {
		g.refusals++
		return "", status.Error(codes.PermissionDenied, "certificate revoked")
	}
	return serial, nil
}

func peerSerial(ctx context.Context) string {
	p, _ := peer.FromContext(ctx)
	ti := p.AuthInfo.(credentials.TLSInfo)
	return ti.State.PeerCertificates[0].SerialNumber.String()
}

type connectSess struct {
	serial string
	st     fleetv1.Fleet_ConnectServer
	in     chan *fleetv1.NodeMsg
	drop   chan struct{}
}

type callsSess struct {
	serial string
	st     fleetv1.Fleet_CallsServer
	in     chan *fleetv1.CallResponse
	drop   chan struct{}
}

func newFakeGateway(ca *fleettest.CA) *fakeGateway {
	return &fakeGateway{
		Server:   &fleettest.Server{CA: ca, NodeID: 7},
		connects: make(chan *connectSess, 16),
		calls:    make(chan *callsSess, 16),
		refused:  map[string]bool{},
	}
}

func (g *fakeGateway) Connect(st fleetv1.Fleet_ConnectServer) error {
	serial, err := g.auth(st.Context())
	if err != nil {
		return err
	}
	s := &connectSess{serial: serial, st: st, in: make(chan *fleetv1.NodeMsg, 4096), drop: make(chan struct{})}
	g.connects <- s
	errc := make(chan error, 1)
	go func() {
		for {
			m, err := st.Recv()
			if err != nil {
				errc <- err
				return
			}
			s.in <- m
		}
	}()
	select {
	case <-s.drop:
		return status.Error(codes.Unavailable, "dropped")
	case err := <-errc:
		return err
	}
}

func (g *fakeGateway) Calls(st fleetv1.Fleet_CallsServer) error {
	serial, err := g.auth(st.Context())
	if err != nil {
		return err
	}
	s := &callsSess{serial: serial, st: st, in: make(chan *fleetv1.CallResponse, 64), drop: make(chan struct{})}
	g.calls <- s
	errc := make(chan error, 1)
	go func() {
		for {
			m, err := st.Recv()
			if err != nil {
				errc <- err
				return
			}
			s.in <- m
		}
	}()
	select {
	case <-s.drop:
		return status.Error(codes.Unavailable, "dropped")
	case err := <-errc:
		return err
	}
}

const waitFor = 5 * time.Second

func (s *connectSess) send(t *testing.T, m *fleetv1.GatewayMsg) {
	t.Helper()
	if err := s.st.Send(m); err != nil {
		t.Fatalf("gateway send: %v", err)
	}
}

func (s *connectSess) helloAck(t *testing.T, resume int64, consume, certs bool) {
	s.send(t, &fleetv1.GatewayMsg{Msg: &fleetv1.GatewayMsg_HelloAck{HelloAck: &fleetv1.HelloAck{
		ResumeAfter: resume, Consume: consume, DockerCertsByAgent: certs,
	}}})
}

func (s *connectSess) ack(t *testing.T, ingested, projected int64) {
	s.send(t, &fleetv1.GatewayMsg{Msg: &fleetv1.GatewayMsg_Ack{Ack: &fleetv1.Ack{IngestedSeq: ingested, ProjectedSeq: projected}}})
}

// next returns the next message that is not a heartbeat.
func (s *connectSess) next(t *testing.T) *fleetv1.NodeMsg {
	t.Helper()
	deadline := time.After(waitFor)
	for {
		select {
		case m := <-s.in:
			if m.GetHeartbeat() != nil {
				continue
			}
			return m
		case <-deadline:
			t.Fatal("timed out waiting for a node message")
		}
	}
}

// batch waits for the next ChangeBatch.
func (s *connectSess) batch(t *testing.T) *fleetv1.ChangeBatch {
	t.Helper()
	m := s.next(t)
	if m.GetChangeBatch() == nil {
		t.Fatalf("want ChangeBatch, got %v", m)
	}
	return m.GetChangeBatch()
}

// quiet asserts no ChangeBatch arrives for d.
func (s *connectSess) quiet(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.After(d)
	for {
		select {
		case m := <-s.in:
			if m.GetChangeBatch() != nil {
				t.Fatalf("unexpected ChangeBatch (high_water %d)", m.GetChangeBatch().GetHighWater())
			}
		case <-deadline:
			return
		}
	}
}

type env struct {
	t      *testing.T
	ca     *fleettest.CA
	gw     *fakeGateway
	addr   string
	idDir  string
	idst   *identity.Store
	st     *store.Store
	http   *httpapi.Server
	client *Client
	deps   Deps
}

const adminToken = "fleet-test-admin-token"

func hashToken(tok string) string {
	sum := sha256.Sum256([]byte(tok))
	return hex.EncodeToString(sum[:])
}

func testTiming() Timing {
	return Timing{
		EnrollCheck:  50 * time.Millisecond,
		BackoffMin:   10 * time.Millisecond,
		BackoffMax:   50 * time.Millisecond,
		HealthyAfter: time.Minute,
		Poll:         20 * time.Millisecond,
		Heartbeat:    time.Hour,
		RenewCheck:   time.Hour,
		CallTimeout:  5 * time.Second,
	}
}

// newEnv starts a fake gateway and builds (but does not run) a client with an
// enrolled identity (unless enroll is false) and a real store.
func newEnv(t *testing.T, enroll bool, ttl time.Duration) *env {
	t.Helper()
	ca := fleettest.Shared(t)
	gw := newFakeGateway(ca)
	cert, err := ca.GatewayCert("gateway.test")
	if err != nil {
		t.Fatal(err)
	}
	addr := fleettest.Start(t, ca, gw, cert)

	idDir := t.TempDir()
	root := ca.WriteRoot(t, idDir)
	idst := identity.NewStore(idDir, root)
	e := &env{t: t, ca: ca, gw: gw, addr: addr, idDir: idDir, idst: idst}
	if enroll {
		e.enroll(ttl)
	}

	st, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	e.st = st
	e.http = httpapi.New(httpapi.Config{AdminTokenHash: hashToken(adminToken), MaxBodyBytes: 1 << 20}, st, nil)
	e.deps = Deps{
		Store:        st,
		Identity:     idst,
		Admin:        e.http.AdminHandler(),
		AgentVersion: "test-1.2.3",
		Address:      addr,
		ServerName:   "gateway.test",
		DockerSocket: filepath.Join(idDir, "no-docker.sock"),
		Timing:       testTiming(),
	}
	return e
}

func (e *env) enroll(ttl time.Duration) {
	e.t.Helper()
	key, chain, err := e.ca.NodeIdentity(7, ttl)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := e.idst.Save(key, chain); err != nil {
		e.t.Fatal(err)
	}
}

// run starts the client with e.deps; it stops when the test ends.
func (e *env) run() {
	e.t.Helper()
	e.client = New(e.deps)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = e.client.Run(ctx) }()
	e.t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			e.t.Error("client did not stop")
		}
	})
}

func (e *env) connect() *connectSess {
	e.t.Helper()
	select {
	case s := <-e.gw.connects:
		return s
	case <-time.After(waitFor):
		e.t.Fatal("timed out waiting for Connect")
	}
	return nil
}

func (e *env) callsStream() *callsSess {
	e.t.Helper()
	select {
	case s := <-e.gw.calls:
		return s
	case <-time.After(waitFor):
		e.t.Fatal("timed out waiting for Calls")
	}
	return nil
}

// eventually polls cond until true or times out.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// fakeDocker serves /_ping on a unix socket with the given status.
func fakeDocker(t *testing.T, code int) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "fd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "d.sock")
	l, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/_ping" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte("OK"))
	})}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })
	return sock
}
