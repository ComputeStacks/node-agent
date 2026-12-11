package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"cs-agent/fleet/pki"
)

func TestConsumeEnrollmentToken(t *testing.T) {
	s := dbStore(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1", true, false)
	insertToken(t, s, node, "good", time.Hour)
	insertToken(t, s, node, "old", -time.Minute)

	got, err := s.ConsumeEnrollmentToken(ctx, digest("good"))
	if err != nil || got != node {
		t.Fatalf("unused: %v %v", got, err)
	}
	if _, err := s.ConsumeEnrollmentToken(ctx, digest("good")); !errors.Is(err, ErrTokenUsed) {
		t.Fatalf("used: %v", err)
	}
	if _, err := s.ConsumeEnrollmentToken(ctx, digest("old")); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("expired: %v", err)
	}
	if _, err := s.ConsumeEnrollmentToken(ctx, digest("nope")); !errors.Is(err, ErrTokenUnknown) {
		t.Fatalf("unknown: %v", err)
	}
}

func TestConsumeEnrollmentTokenRace(t *testing.T) {
	s := dbStore(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1", true, false)
	insertToken(t, s, node, "race", time.Hour)

	const n = 12
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = s.ConsumeEnrollmentToken(ctx, digest("race"))
		}()
	}
	wg.Wait()
	ok := 0
	for _, err := range errs {
		switch {
		case err == nil:
			ok++
		case !errors.Is(err, ErrTokenUsed):
			t.Errorf("unexpected error: %v", err)
		}
	}
	if ok != 1 {
		t.Fatalf("%d consumers succeeded, want 1", ok)
	}
}

func TestEnrollNodeRollsBackOnIssueFailure(t *testing.T) {
	s := dbStore(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1", true, false)
	insertToken(t, s, node, "tok", time.Hour)
	_, _, _, err := s.EnrollNode(ctx, digest("tok"), func(int64) (*pki.Issued, error) { return nil, errors.New("boom") })
	if err == nil {
		t.Fatal("want error")
	}
	if got, err := s.ConsumeEnrollmentToken(ctx, digest("tok")); err != nil || got != node {
		t.Fatalf("token burned by failed enrollment: %v", err)
	}
}

func issueIdentity(t *testing.T, s *Store, cas *CAs, node int64) *pki.Issued {
	t.Helper()
	k := newKey(t)
	iss, err := cas.Node.SignNodeIdentity(&k.PublicKey, node, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RecordCertificate(context.Background(), KindNodeIdentity, &node, iss); err != nil {
		t.Fatal(err)
	}
	return iss
}

func TestRevokeNotifiesAndClosesSessions(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1", true, false)
	other := insertNode(t, s, "n2", true, false)
	a := issueIdentity(t, s, cas, node)
	b := issueIdentity(t, s, cas, node)
	c := issueIdentity(t, s, cas, other)

	reg := NewRegistry()
	l := NewListener(s.pool.Config().ConnString(), s, reg, discardLog())
	ready := make(chan struct{}, 4)
	l.OnReconnect(func() { ready <- struct{}{} })
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	go l.Run(lctx)
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("listener never connected")
	}

	// fleet_revoke closes by serial: both of node's sessions, not other's.
	closed, closedCalls := make(chan struct{}), make(chan struct{})
	reg.Register(node, SessionConnect, SessionCert{Serial: SerialHex(a.Serial)}, func() { close(closed) })
	reg.Register(node, SessionCalls, SessionCert{Serial: SerialHex(b.Serial)}, func() { close(closedCalls) })
	reg.Register(other, SessionConnect, SessionCert{Serial: SerialHex(c.Serial)}, func() { t.Error("other node closed") })

	serials, err := s.RevokeNodeIdentities(ctx, node, "test")
	if err != nil || len(serials) != 2 {
		t.Fatalf("revoke: %v %v", serials, err)
	}
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("session not closed by fleet_revoke")
	}
	select {
	case <-closedCalls:
	case <-ctx.Done():
		t.Fatal("calls session not closed by fleet_revoke")
	}
	for iss, want := range map[*pki.Issued]bool{a: true, b: true, c: false} {
		got, err := s.SerialRevoked(ctx, SerialHex(iss.Serial))
		if err != nil || got != want {
			t.Errorf("SerialRevoked(%s) = %v %v, want %v", SerialHex(iss.Serial), got, err, want)
		}
	}
	if got, _ := s.SerialRevoked(ctx, "abc123"); !got {
		t.Error("unknown serial must count as revoked")
	}
	if again, _ := s.RevokeNodeIdentities(ctx, node, "test"); len(again) != 0 {
		t.Errorf("revoked twice: %v", again)
	}
	if id, err := s.NodeForSerial(ctx, SerialHex(c.Serial)); err != nil || id != other {
		t.Errorf("NodeForSerial: %v %v", id, err)
	}
	if _, err := s.NodeForSerial(ctx, "abc123"); !errors.Is(err, ErrNotFound) {
		t.Errorf("NodeForSerial unknown: %v", err)
	}

	// A channel subscribed after Run starts is LISTENed too.
	got := make(chan string, 16)
	l.Subscribe("fleet_test", func(p string) { got <- p })
	deadline := time.After(10 * time.Second)
	for {
		exec(t, s, `SELECT pg_notify('fleet_test', 'hi')`)
		select {
		case p := <-got:
			if p != "hi" {
				t.Fatalf("payload %q", p)
			}
			return
		case <-time.After(100 * time.Millisecond):
		case <-deadline:
			t.Fatal("late subscription never received a notification")
		}
	}
}

func TestListenerReconnects(t *testing.T) {
	s := dbStore(t)
	ctx := ctxT(t)
	l := NewListener(s.pool.Config().ConnString(), s, NewRegistry(), discardLog())
	ready := make(chan struct{}, 4)
	l.OnReconnect(func() { ready <- struct{}{} })
	got := make(chan string, 16)
	l.Subscribe("fleet_test", func(p string) { got <- p })
	lctx, stop := context.WithCancel(ctx)
	defer stop()
	go l.Run(lctx)
	<-ready
	exec(t, s, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE pid <> pg_backend_pid() AND query LIKE 'LISTEN%'`)
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("no reconnect")
	}
	exec(t, s, `SELECT pg_notify('fleet_test', 'after')`)
	select {
	case p := <-got:
		if p != "after" {
			t.Fatalf("payload %q", p)
		}
	case <-ctx.Done():
		t.Fatal("no notification after reconnect")
	}
}

func TestNodePolicy(t *testing.T) {
	s := dbStore(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1.example.test", true, true)
	exec(t, s, `UPDATE nodes SET control_transport='fleet', changelog_cursor=42, agent_instance_id='inst' WHERE id=$1`, node)
	p, err := s.NodePolicy(ctx, node)
	if err != nil {
		t.Fatal(err)
	}
	want := Policy{NodeID: node, Hostname: "n1.example.test", PrimaryIP: "10.0.0.5", PublicIP: "203.0.113.5",
		Active: true, ControlTransport: "fleet", DockerCertsByAgent: true, ChangelogCursor: 42, AgentInstanceID: "inst"}
	if p != want {
		t.Fatalf("got %+v\nwant %+v", p, want)
	}
	if _, err := s.NodePolicy(ctx, node+100); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing node: %v", err)
	}
}

func TestDockerPaceAndLock(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	ctx := ctxT(t)
	node := insertNode(t, s, "n1", true, true)
	sign := func() (*pki.Issued, error) {
		k := newKey(t)
		return cas.Docker.SignDockerServer(&k.PublicKey, []string{"n1"}, nil, time.Hour)
	}

	if last, err := s.LastDockerServerIssuance(ctx); err != nil || !last.IsZero() {
		t.Fatalf("empty: %v %v", last, err)
	}
	// Concurrent requests: the advisory lock lets exactly one through.
	const n = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	issued, paced := 0, 0
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			iss, wait, err := s.IssueDockerServer(ctx, node, 10*time.Minute, sign)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				t.Error(err)
			case iss != nil:
				issued++
			case wait > 9*time.Minute && wait <= 10*time.Minute:
				paced++
			default:
				t.Errorf("wait %v", wait)
			}
		}()
	}
	wg.Wait()
	if issued != 1 || paced != n-1 {
		t.Fatalf("issued %d paced %d", issued, paced)
	}
	last, err := s.LastDockerServerIssuance(ctx)
	if err != nil || time.Since(last) > time.Minute || time.Since(last) < -time.Minute {
		t.Fatalf("last issuance: %v %v", last, err)
	}
	// Pace elapsed: issue again.
	exec(t, s, `UPDATE fleet_certificates SET created_at = created_at - interval '11 minutes'`)
	if iss, _, err := s.IssueDockerServer(ctx, node, 10*time.Minute, sign); err != nil || iss == nil {
		t.Fatalf("after pace: %v %v", iss, err)
	}
}

func TestHeartbeatStatus(t *testing.T) {
	s := dbStore(t)
	ctx := ctxT(t)
	start := time.Now().UTC().Truncate(time.Second)
	for _, v := range []string{"v1", "v2"} {
		if err := s.HeartbeatStatus(ctx, v, start); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	var v string
	if err := s.pool.QueryRow(ctx, `SELECT count(*), max(version) FROM fleet_gateway_status`).Scan(&n, &v); err != nil || n != 1 || v != "v2" {
		t.Fatalf("status: %d %q %v", n, v, err)
	}
	hctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { RunHeartbeat(hctx, s, "v3", start, 50*time.Millisecond, discardLog()); close(done) }()
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-done
	if err := s.pool.QueryRow(ctx, `SELECT version FROM fleet_gateway_status`).Scan(&v); err != nil || v != "v3" {
		t.Fatalf("RunHeartbeat: %q %v", v, err)
	}
}
