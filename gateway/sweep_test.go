package gateway

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

type fakeChecker struct {
	revoked map[string]bool
	err     error
	calls   atomic.Int32
	during  func() // runs inside the query, after the registry snapshot
	got     []string
}

func (f *fakeChecker) SerialsRevoked(_ context.Context, serials []string) (map[string]bool, error) {
	f.calls.Add(1)
	f.got = serials
	if f.during != nil {
		f.during()
	}
	return f.revoked, f.err
}

func TestStaleSessions(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	ls := func(id, serial string, notAfter time.Time) LiveSession {
		return LiveSession{NodeID: 1, Kind: SessionConnect, ID: id, Cert: SessionCert{Serial: serial, NotAfter: notAfter}}
	}
	sessions := []LiveSession{
		ls("ok", "a1", now.Add(time.Hour)),
		ls("revoked", "b2", now.Add(time.Hour)),
		ls("unrecorded", "c3", now.Add(time.Hour)),
		ls("expired", "d4", now.Add(-time.Second)),
		ls("at-not-after", "e5", now), // still valid at NotAfter, as in x509
		ls("no-not-after", "f6", time.Time{}),
		ls("revoked-and-expired", "b2", now.Add(-time.Hour)),
	}
	revoked := map[string]bool{"a1": false, "b2": true, "d4": false, "e5": false, "f6": false}
	got := map[string]string{}
	for _, s := range staleSessions(sessions, revoked, now) {
		got[s.ID] = s.reason
	}
	want := map[string]string{
		"revoked":             staleRevoked,
		"unrecorded":          staleUnrecorded,
		"expired":             staleExpired,
		"revoked-and-expired": staleRevoked,
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for id, r := range want {
		if got[id] != r {
			t.Errorf("%s: reason %q, want %q", id, got[id], r)
		}
	}
	if s := staleSessions(nil, nil, now); len(s) != 0 {
		t.Errorf("no sessions: %v", s)
	}
}

func TestSessionSerials(t *testing.T) {
	got := sessionSerials([]LiveSession{
		{Cert: SessionCert{Serial: "a"}}, {Cert: SessionCert{Serial: "b"}}, {Cert: SessionCert{Serial: "a"}},
	})
	slices.Sort(got)
	if !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("got %v", got)
	}
}

func TestRegistryCloseBySerial(t *testing.T) {
	r := NewRegistry()
	canceled := map[string]int{}
	cancel := func(name string) func() { return func() { canceled[name]++ } }
	r.Register(1, SessionConnect, SessionCert{Serial: "old"}, cancel("conn-old"))
	r.Register(1, SessionCalls, SessionCert{Serial: "new"}, cancel("calls-new"))
	r.Register(2, SessionConnect, SessionCert{Serial: "x"}, cancel("other"))

	if got := r.CloseSerial("old"); len(got) != 1 || got[0].NodeID != 1 || got[0].Kind != SessionConnect {
		t.Fatalf("CloseSerial: %v", got)
	}
	if canceled["conn-old"] != 1 || canceled["calls-new"] != 0 || r.Connected(1, SessionConnect) || !r.Connected(1, SessionCalls) {
		t.Fatalf("after CloseSerial: %v", canceled)
	}
	if got := r.CloseSerial("old"); len(got) != 0 {
		t.Fatalf("second CloseSerial: %v", got)
	}

	r.Register(1, SessionConnect, SessionCert{Serial: "older"}, cancel("conn-older"))
	r.CloseNodeExcept(1, "new")
	if canceled["conn-older"] != 1 || canceled["calls-new"] != 0 || !r.Connected(1, SessionCalls) || canceled["other"] != 0 {
		t.Fatalf("CloseNodeExcept: %v", canceled)
	}

	// CloseSession matches the session ID: a replaced session is left alone.
	snap := r.Sessions()
	if len(snap) != 2 {
		t.Fatalf("Sessions: %v", snap)
	}
	var calls LiveSession
	for _, s := range snap {
		if s.NodeID == 1 {
			calls = s
		}
	}
	r.Register(1, SessionCalls, SessionCert{Serial: "newer"}, cancel("calls-newer"))
	if r.CloseSession(calls) {
		t.Fatal("closed a replaced session")
	}
	if canceled["calls-newer"] != 0 || !r.Connected(1, SessionCalls) {
		t.Fatalf("replacement closed: %v", canceled)
	}
}

func TestSweepClosesStaleSessions(t *testing.T) {
	r := NewRegistry()
	var closed atomic.Int32
	r.Register(1, SessionConnect, SessionCert{Serial: "good"}, func() { t.Error("good session closed") })
	r.Register(2, SessionConnect, SessionCert{Serial: "bad"}, func() { closed.Add(1) })
	r.Register(2, SessionCalls, SessionCert{Serial: "bad"}, func() { closed.Add(1) })
	f := &fakeChecker{revoked: map[string]bool{"good": false, "bad": true}}
	w := newSweeper(f, r, discardLog())
	got := w.sweep(context.Background(), "test")
	if len(got) != 2 || closed.Load() != 2 || f.calls.Load() != 1 {
		t.Fatalf("closed %v (%d cancels, %d queries)", got, closed.Load(), f.calls.Load())
	}
	slices.Sort(f.got)
	if !slices.Equal(f.got, []string{"bad", "good"}) {
		t.Fatalf("queried %v", f.got)
	}
	if !r.Connected(1, SessionConnect) || r.Connected(2, SessionConnect) || r.Connected(2, SessionCalls) {
		t.Fatal("registry state after sweep")
	}

	// Nothing live: no query.
	empty := &fakeChecker{}
	newSweeper(empty, NewRegistry(), discardLog()).sweep(context.Background(), "test")
	if empty.calls.Load() != 0 {
		t.Fatal("queried with no live sessions")
	}
}

func TestSweepDBErrorClosesNothing(t *testing.T) {
	r := NewRegistry()
	for n := int64(1); n <= 3; n++ {
		r.Register(n, SessionConnect, SessionCert{Serial: "s", NotAfter: time.Now().Add(-time.Hour)}, func() { t.Error("session closed on db error") })
	}
	f := &fakeChecker{err: errors.New("connection refused")}
	if got := newSweeper(f, r, discardLog()).sweep(context.Background(), "test"); len(got) != 0 {
		t.Fatalf("closed %v", got)
	}
	if len(r.Sessions()) != 3 {
		t.Fatal("sessions removed on db error")
	}
}

func TestSweepLeavesSessionReplacedDuringQuery(t *testing.T) {
	r := NewRegistry()
	var oldClosed, newClosed atomic.Int32
	r.Register(1, SessionConnect, SessionCert{Serial: "old"}, func() { oldClosed.Add(1) })
	f := &fakeChecker{revoked: map[string]bool{}} // "old" unrecorded
	f.during = func() {
		// The node reconnects with a new identity while the query runs.
		r.Register(1, SessionConnect, SessionCert{Serial: "new"}, func() { newClosed.Add(1) })
	}
	if got := newSweeper(f, r, discardLog()).sweep(context.Background(), "test"); len(got) != 0 {
		t.Fatalf("closed %v", got)
	}
	if oldClosed.Load() != 1 || newClosed.Load() != 0 || !r.Connected(1, SessionConnect) {
		t.Fatalf("old closed %d, new closed %d", oldClosed.Load(), newClosed.Load())
	}
}

func TestSweeperRunsPeriodically(t *testing.T) {
	r := NewRegistry()
	closed := make(chan struct{})
	r.Register(1, SessionConnect, SessionCert{Serial: "s"}, func() { close(closed) })
	w := newSweeper(&fakeChecker{revoked: map[string]bool{"s": true}}, r, discardLog())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go w.run(ctx, 10*time.Millisecond)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("periodic sweep did not close the session")
	}
}
