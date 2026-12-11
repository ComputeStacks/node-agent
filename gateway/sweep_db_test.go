package gateway

import (
	"context"
	"os"
	"testing"
	"time"

	"cs-agent/fleet/pki"
)

func issueIdentityTTL(t *testing.T, s *Store, cas *CAs, node int64, ttl time.Duration) *pki.Issued {
	t.Helper()
	k := newKey(t)
	iss, err := cas.Node.SignNodeIdentity(&k.PublicKey, node, ttl)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RecordCertificate(context.Background(), KindNodeIdentity, &node, iss); err != nil {
		t.Fatal(err)
	}
	return iss
}

func certOf(iss *pki.Issued) SessionCert {
	return SessionCert{Serial: SerialHex(iss.Serial), NotAfter: iss.NotAfter}
}

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: session not closed", what)
	}
}

// A revocation whose notification never arrives (committed while the
// listener was disconnected) closes the session after the next LISTEN.
func TestSweepAfterListenerReconnect(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1", true, false)
	iss := issueIdentity(t, s, cas, node)

	reg := NewRegistry()
	l := NewListener(s.pool.Config().ConnString(), s, reg, discardLog())
	l.sweepEvery = 0 // only the reconnect sweep
	ready := make(chan struct{}, 4)
	l.OnReconnect(func() { ready <- struct{}{} })
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	go l.Run(lctx)
	<-ready

	conn, calls := make(chan struct{}), make(chan struct{})
	reg.Register(node, SessionConnect, certOf(iss), func() { close(conn) })
	reg.Register(node, SessionCalls, certOf(iss), func() { close(calls) })
	// Revoke without NOTIFY: the notification is lost.
	exec(t, s, `UPDATE fleet_certificates SET revoked_at = now(), revoked_reason = 'test' WHERE serial = $1`, SerialHex(iss.Serial))
	select {
	case <-conn:
		t.Fatal("closed before any sweep")
	case <-time.After(300 * time.Millisecond):
	}
	exec(t, s, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE pid <> pg_backend_pid() AND query LIKE 'LISTEN%'`)
	waitClosed(t, conn, "connect")
	waitClosed(t, calls, "calls")
}

// The periodic sweep closes a revoked session with no notification at all:
// here the listener never connects.
func TestSweepPeriodicWithoutNotify(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1", true, false)
	other := insertNode(t, s, "n2", true, false)
	iss := issueIdentity(t, s, cas, node)
	keep := issueIdentity(t, s, cas, other)

	reg := NewRegistry()
	l := NewListener("postgres://postgres@127.0.0.1:1/none?sslmode=disable&connect_timeout=1", s, reg, discardLog())
	l.sweepEvery = 50 * time.Millisecond
	reconnected := make(chan struct{}, 1)
	l.OnReconnect(func() { reconnected <- struct{}{} })
	closed := make(chan struct{})
	reg.Register(node, SessionConnect, certOf(iss), func() { close(closed) })
	reg.Register(other, SessionConnect, certOf(keep), func() { t.Error("unrevoked session closed") })
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	go l.Run(lctx)

	if _, err := s.RevokeNodeIdentities(ctx, node, "test"); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, closed, "periodic")
	select {
	case <-reconnected:
		t.Fatal("listener connected; the test needs it down")
	default:
	}
	if !reg.Connected(other, SessionConnect) {
		t.Fatal("unrevoked session gone")
	}
}

// A sweep closes sessions whose certificate expired or was never recorded,
// and keeps valid ones.
func TestSweepExpiredAndUnrecorded(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1", true, false)
	short := issueIdentityTTL(t, s, cas, node, time.Minute)
	long := issueIdentityTTL(t, s, cas, node, time.Hour)

	revoked, err := s.SerialsRevoked(ctx, []string{SerialHex(short.Serial), SerialHex(long.Serial), "abc123"})
	if err != nil {
		t.Fatal(err)
	}
	if len(revoked) != 2 || revoked[SerialHex(short.Serial)] || revoked[SerialHex(long.Serial)] {
		t.Fatalf("SerialsRevoked: %v", revoked)
	}
	if r, err := s.SerialsRevoked(ctx, nil); err != nil || len(r) != 0 {
		t.Fatalf("SerialsRevoked(nil): %v %v", r, err)
	}

	reg := NewRegistry()
	expired, unrecorded := make(chan struct{}), make(chan struct{})
	reg.Register(1, SessionConnect, certOf(short), func() { close(expired) })
	reg.Register(2, SessionConnect, certOf(long), func() { t.Error("valid session closed") })
	reg.Register(3, SessionConnect, SessionCert{Serial: "abc123", NotAfter: long.NotAfter}, func() { close(unrecorded) })
	w := newSweeper(s, reg, discardLog())
	w.now = func() time.Time { return time.Now().Add(10 * time.Minute) }
	got := map[int64]string{}
	for _, st := range w.sweep(ctx, "test") {
		got[st.NodeID] = st.reason
	}
	if len(got) != 2 || got[1] != staleExpired || got[3] != staleUnrecorded {
		t.Fatalf("closed %v", got)
	}
	waitClosed(t, expired, "expired")
	waitClosed(t, unrecorded, "unrecorded")
	if !reg.Connected(2, SessionConnect) {
		t.Fatal("valid session gone")
	}
}

// A database error during a sweep closes nothing.
func TestSweepDBErrorClosesNothingDB(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	node := insertNode(t, s, "n1", true, false)
	iss := issueIdentity(t, s, cas, node)
	exec(t, s, `UPDATE fleet_certificates SET revoked_at = now() WHERE serial = $1`, SerialHex(iss.Serial))

	down, err := OpenStore(context.Background(), os.Getenv("FLEET_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	down.Close()
	reg := NewRegistry()
	reg.Register(node, SessionConnect, certOf(iss), func() { t.Error("session closed on db error") })
	reg.Register(99, SessionConnect, SessionCert{Serial: "abc123"}, func() { t.Error("session closed on db error") })
	if got := newSweeper(down, reg, discardLog()).sweep(ctxT(t), "test"); len(got) != 0 {
		t.Fatalf("closed %v", got)
	}
	if len(reg.Sessions()) != 2 {
		t.Fatal("sessions removed on db error")
	}
}

// After re-enrollment, a late fleet_revoke for the old serial and a sweep
// leave the session opened with the new identity alone.
func TestRevokeOldSerialKeepsReenrolledSession(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "fleet")
	old := openConnect(t, c, "inst-a", 0)
	old.hello()
	snap := e.srv.Registry.Sessions()
	if len(snap) != 1 || snap[0].NodeID != node || snap[0].Cert.Serial == "" || snap[0].Cert.NotAfter.IsZero() {
		t.Fatalf("registered session: %+v", snap)
	}
	oldSerial := snap[0].Cert.Serial

	insertToken(t, e.s, node, "tok-2", time.Hour)
	resp, key, err := enroll(t, dial(t, e.cas, e.addr, nil), "tok-2")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-old.ec:
	case <-time.After(10 * time.Second):
		t.Fatal("re-enroll did not close the old session")
	}
	cur := openConnect(t, dial(t, e.cas, e.addr, tlsCert(t, resp.CertChainPem, key)), "inst-a", 0)
	cur.hello()
	newSerial := func() string {
		for _, ls := range e.srv.Registry.Sessions() {
			if ls.NodeID == node && ls.Kind == SessionConnect {
				return ls.Cert.Serial
			}
		}
		return ""
	}
	waitUntil(t, "new session registered", func() bool { s := newSerial(); return s != "" && s != oldSerial })

	// Deliver fleet_revoke for the old serial, followed by a marker: once the
	// marker arrives, the revoke handler has run.
	marker := make(chan struct{}, 16)
	e.l.Subscribe("fleet_test", func(string) { marker <- struct{}{} })
	deadline := time.After(10 * time.Second)
	for delivered := false; !delivered; {
		exec(t, e.s, `SELECT pg_notify('fleet_revoke', $1), pg_notify('fleet_test', 'm')`, oldSerial)
		select {
		case <-marker:
			delivered = true
		case <-time.After(100 * time.Millisecond):
		case <-deadline:
			t.Fatal("notifications never delivered")
		}
	}
	if got := e.l.sweeper.sweep(ctxT(t), "test"); len(got) != 0 {
		t.Fatalf("sweep closed %v", got)
	}
	select {
	case err := <-cur.ec:
		t.Fatalf("new session ended: %v", err)
	default:
	}
	if !e.srv.Registry.Connected(node, SessionConnect) {
		t.Fatal("new session closed")
	}
}
