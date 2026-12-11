package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cs-agent/fleet/identity"
	fleetv1 "cs-agent/proto/fleet/v1"
)

var bg = context.Background()

func (e *env) addActions(n int) {
	e.t.Helper()
	for i := 0; i < n; i++ {
		if _, err := e.st.CreateActionRequest(bg, fmt.Sprintf("a-%d-%d", time.Now().UnixNano(), i), "proj-1", "restart", json.RawMessage(`{"n":`+strconv.Itoa(i)+`}`)); err != nil {
			e.t.Fatal(err)
		}
	}
}

func (e *env) addHold() int64 {
	e.t.Helper()
	_, seq, err := e.st.PutLocalHold(bg, "test hold", "tester")
	if err != nil {
		e.t.Fatal(err)
	}
	return seq
}

// httpPage is what GET /v1/admin/changelog returns to a maintenance-aware
// controller for since.
func (e *env) httpPage(since int64) (entries []json.RawMessage, highWater int64, instanceID string) {
	e.t.Helper()
	req := httptest.NewRequest("GET", fmt.Sprintf("/v1/admin/changelog?since=%d&limit=1000", since), nil)
	req.Header.Set("Authorization", "Bearer "+adminToken)
	req.Header.Set("X-CS-Changelog-Types", "node_maintenance")
	rec := httptest.NewRecorder()
	e.http.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		e.t.Fatalf("changelog list: %d %s", rec.Code, rec.Body.String())
	}
	var page struct {
		Entries    []json.RawMessage `json:"entries"`
		HighWater  int64             `json:"high_water"`
		InstanceID string            `json:"instance_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &page); err != nil {
		e.t.Fatal(err)
	}
	return page.Entries, page.HighWater, page.InstanceID
}

func (e *env) acked() int64 {
	a, err := e.st.GetChangelogAcked(bg)
	if err != nil {
		e.t.Fatal(err)
	}
	return a
}

func (e *env) advertised() int64 {
	hw, _, err := e.st.GetAdvertised(bg)
	if err != nil {
		e.t.Fatal(err)
	}
	return hw
}

func TestConnect_HelloResumeAndBatchesMatchHTTP(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	e.addActions(3)
	holdSeq := e.addHold()
	e.addActions(1)
	// Read the setup through the store: the HTTP page would itself record an
	// advertised serve.
	all, top, err := e.st.ChangelogPage(bg, 0, "", 1000, true)
	if err != nil || len(all) != 5 {
		t.Fatalf("setup: %d entries, %v", len(all), err)
	}
	iid, _ := e.st.InstanceID(bg)
	first := all[0]

	e.run()
	s := e.connect()
	hello := s.next(t).GetHello()
	if hello == nil {
		t.Fatal("first message is not Hello")
	}
	if hello.GetInstanceId() != iid || hello.GetAgentVersion() != "test-1.2.3" || hello.GetHighWater() != top {
		t.Fatalf("hello = %+v, want instance %s high_water %d", hello, iid, top)
	}
	s.helloAck(t, first.Seq, true, false)

	b := s.batch(t)
	// Advertised serve recorded like the HTTP path; acked untouched until a projected ack.
	eventually(t, "advertised high water", func() bool { return e.advertised() == top })
	if e.acked() != 0 {
		t.Fatalf("acked moved before any ack: %d", e.acked())
	}
	want, wantHW, _ := e.httpPage(first.Seq)
	if b.GetHighWater() != wantHW || len(b.GetEntries()) != len(want) {
		t.Fatalf("batch hw %d n %d, want hw %d n %d", b.GetHighWater(), len(b.GetEntries()), wantHW, len(want))
	}
	sawMaint := false
	for i, en := range b.GetEntries() {
		if !bytes.Equal(en.GetJson(), want[i]) {
			t.Fatalf("entry %d json\n got %s\nwant %s", i, en.GetJson(), want[i])
		}
		var obj struct {
			Seq        int64  `json:"seq"`
			EntityType string `json:"entity_type"`
		}
		_ = json.Unmarshal(want[i], &obj)
		if en.GetSeq() != obj.Seq || en.GetEntityType() != obj.EntityType {
			t.Fatalf("entry %d header mismatch", i)
		}
		if obj.EntityType == "node_maintenance" {
			sawMaint = true
		}
	}
	if !sawMaint {
		t.Fatal("batch lacks the node_maintenance entry")
	}

	// Ingested only: acked stays.
	s.ack(t, wantHW, 0)
	time.Sleep(100 * time.Millisecond)
	if e.acked() != 0 {
		t.Fatalf("acked set from ingested_seq: %d", e.acked())
	}
	// Projected through the hold: acked = projected, and --wait's check passes.
	s.ack(t, wantHW, holdSeq)
	eventually(t, "acked = projected", func() bool { return e.acked() == holdSeq })
	if !(e.acked() >= holdSeq && e.advertised() >= holdSeq) {
		t.Fatal("maintenance --wait bookkeeping does not cover the hold")
	}
	// A projected seq never sent is refused.
	s.ack(t, wantHW, wantHW+100)
	time.Sleep(100 * time.Millisecond)
	if e.acked() != holdSeq {
		t.Fatalf("acked moved past what was sent: %d", e.acked())
	}

	// New rows are picked up by the poll.
	e.addActions(2)
	b2 := s.batch(t)
	if len(b2.GetEntries()) != 2 || b2.GetEntries()[0].GetSeq() <= wantHW {
		t.Fatalf("second batch: %+v", b2)
	}
}

func TestConnect_AtMostTwoBatchesUnacked(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	e.addActions(2*batchLimit + 1)
	e.run()
	s := e.connect()
	s.next(t) // Hello
	s.helloAck(t, 0, true, false)
	b1 := s.batch(t)
	b2 := s.batch(t)
	if len(b1.GetEntries()) != batchLimit || len(b2.GetEntries()) != batchLimit {
		t.Fatalf("batch sizes %d %d", len(b1.GetEntries()), len(b2.GetEntries()))
	}
	s.quiet(t, 200*time.Millisecond)
	s.ack(t, b1.GetHighWater(), 0)
	b3 := s.batch(t)
	if len(b3.GetEntries()) != 1 || b3.GetEntries()[0].GetSeq() <= b2.GetHighWater() {
		t.Fatalf("third batch: %+v", b3)
	}
}

func TestConnect_ConsumeFalseAndMidStreamFlip(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	e.addActions(3)
	_, top, _ := e.st.ChangelogPage(bg, 0, "", 1000, true)
	e.run()
	s := e.connect()
	s.next(t)
	s.helloAck(t, 0, false, true)
	eventually(t, "docker_certs_by_agent", func() bool { return e.client.DockerCertsByAgent() })
	s.quiet(t, 200*time.Millisecond)
	s.ack(t, top, top)
	time.Sleep(100 * time.Millisecond)
	if e.acked() != 0 || e.advertised() != 0 {
		t.Fatalf("consume=false touched acked/advertised: %d %d", e.acked(), e.advertised())
	}

	// Policy flips to consuming mid-stream.
	s.helloAck(t, 0, true, false)
	b := s.batch(t)
	if b.GetHighWater() != top || len(b.GetEntries()) != 3 {
		t.Fatalf("batch after flip: %+v", b)
	}
	eventually(t, "certs flag cleared", func() bool { return !e.client.DockerCertsByAgent() })
	s.ack(t, top, top)
	eventually(t, "acked", func() bool { return e.acked() == top })

	// And back: nothing more is sent.
	s.helloAck(t, top, false, false)
	e.addActions(1)
	s.quiet(t, 200*time.Millisecond)
}

func TestConnect_ReconnectAfterDrop(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	e.addActions(1)
	e.run()
	s1 := e.connect()
	s1.next(t)
	s1.helloAck(t, 0, true, false)
	b := s1.batch(t)
	close(s1.drop)

	s2 := e.connect()
	if s2.next(t).GetHello() == nil {
		t.Fatal("reconnect did not start with Hello")
	}
	// The gateway decides where to resume; an un-ingested batch is resent.
	s2.helloAck(t, 0, true, false)
	b2 := s2.batch(t)
	if b2.GetHighWater() != b.GetHighWater() {
		t.Fatalf("resent hw %d, want %d", b2.GetHighWater(), b.GetHighWater())
	}

	// Calls reconnects too.
	c1 := e.callsStream()
	close(c1.drop)
	e.callsStream()
}

func TestBackoff(t *testing.T) {
	for attempt := 0; attempt < 20; attempt++ {
		for i := 0; i < 50; i++ {
			d := backoff(attempt, time.Second, time.Minute)
			ceil := time.Second << min(attempt, 6)
			if ceil > time.Minute {
				ceil = time.Minute
			}
			if d < 0 || d > ceil {
				t.Fatalf("attempt %d: %v outside [0,%v]", attempt, d, ceil)
			}
		}
	}
}

func TestHeartbeat_DockerOK(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		ok   bool
	}{{"up", http.StatusOK, true}, {"error", http.StatusInternalServerError, false}, {"absent", 0, false}} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true, time.Hour)
			if tc.code != 0 {
				e.deps.DockerSocket = fakeDocker(t, tc.code)
			}
			e.deps.Timing.Heartbeat = 50 * time.Millisecond
			e.run()
			s := e.connect()
			s.next(t)
			s.helloAck(t, 0, false, false)
			for i := 0; i < 2; i++ { // the first right away, then on the interval
				var hb *fleetv1.Heartbeat
				select {
				case m := <-s.in:
					hb = m.GetHeartbeat()
				case <-time.After(waitFor):
					t.Fatal("no heartbeat")
				}
				if hb == nil {
					t.Fatal("unexpected message")
				}
				if hb.GetDockerOk() != tc.ok || (hb.GetDockerError() == "") != tc.ok || hb.GetDockerCheckedUnix() == 0 {
					t.Fatalf("heartbeat %+v, want ok=%v", hb, tc.ok)
				}
			}
		})
	}
}

func TestConnect_DockerCertStateQueued(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	e.run()
	e.client.SendDockerCertState(&fleetv1.DockerCertState{Issuer: "fleet", NotAfterUnix: 42, Verified: true})
	s := e.connect()
	s.next(t)
	s.helloAck(t, 0, false, false)
	m := s.next(t).GetDockerCertState()
	if m == nil || m.GetIssuer() != "fleet" || m.GetNotAfterUnix() != 42 || !m.GetVerified() {
		t.Fatalf("cert state %+v", m)
	}
	e.client.SendDockerCertState(&fleetv1.DockerCertState{Issuer: "vault"})
	if m := s.next(t).GetDockerCertState(); m == nil || m.GetIssuer() != "vault" {
		t.Fatalf("second cert state %+v", m)
	}
}

func TestRun_WaitsForEnrollment(t *testing.T) {
	e := newEnv(t, false, 0)
	e.run()
	select {
	case <-e.gw.connects:
		t.Fatal("connected without an identity")
	case <-time.After(150 * time.Millisecond):
	}
	e.enroll(time.Hour)
	if e.connect().next(t).GetHello() == nil {
		t.Fatal("no Hello after enrollment")
	}
}

func TestRun_InertWithoutAddress(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	e.deps.Address = ""
	done := make(chan error, 1)
	go func() { done <- Run(bg, e.deps) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not return with no address")
	}
}

func TestRenewal_WhenNeeded(t *testing.T) {
	e := newEnv(t, true, time.Minute) // 1m left of 6m (5m backdate): needs renewal
	before, err := e.idst.Load()
	if err != nil {
		t.Fatal(err)
	}
	if !identity.NeedsRenewal(before, time.Now()) {
		t.Fatal("setup: identity should need renewal")
	}
	e.run()
	eventually(t, "renewal", func() bool {
		id, err := e.idst.Load()
		return err == nil && id.NotAfter.After(before.NotAfter.Add(30*time.Minute))
	})
}

func TestRenewal_NotWhenFresh(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	before, _ := e.idst.Load()
	e.run()
	e.connect()
	time.Sleep(100 * time.Millisecond)
	after, _ := e.idst.Load()
	if !after.NotAfter.Equal(before.NotAfter) {
		t.Fatal("fresh identity was renewed")
	}
}

func (e *env) serial() string {
	e.t.Helper()
	id, err := e.idst.Load()
	if err != nil {
		e.t.Fatal(err)
	}
	return id.Leaf.SerialNumber.String()
}

// A re-enrollment while the client runs: the gateway refuses the old
// certificate on the existing connection, so the client must redial with the
// new identity instead of retrying on the old transport.
func TestRedial_AfterReenroll(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	oldSerial := e.serial()
	e.run()
	s1, c1 := e.connect(), e.callsStream()
	if s1.serial != oldSerial || c1.serial != oldSerial {
		t.Fatalf("first sessions used %s/%s, want %s", s1.serial, c1.serial, oldSerial)
	}

	// Revoked: the gateway closes the sessions and refuses the certificate.
	e.gw.refuse(oldSerial)
	close(s1.drop)
	close(c1.drop)
	eventually(t, "refusals of the old certificate", func() bool { return e.gw.refusalCount() >= 4 })

	e.enroll(time.Hour)
	newSerial := e.serial()
	if s2 := e.connect(); s2.serial != newSerial {
		t.Fatalf("connect after re-enroll used %s, want %s", s2.serial, newSerial)
	}
	if c2 := e.callsStream(); c2.serial != newSerial {
		t.Fatalf("calls after re-enroll used %s, want %s", c2.serial, newSerial)
	}
}

// Renewal swaps connections gracefully: streams open on the old connection
// stay up, and the next stream uses the renewed certificate.
func TestRedial_RenewalKeepsLiveStreams(t *testing.T) {
	e := newEnv(t, true, time.Minute) // needs renewal
	oldSerial := e.serial()
	e.run()
	s1 := e.connect()
	eventually(t, "renewal", func() bool {
		id, err := e.idst.Load()
		return err == nil && id.Leaf.SerialNumber.String() != oldSerial
	})
	newSerial := e.serial()
	select {
	case s := <-e.gw.connects:
		t.Fatalf("unexpected Connect (serial %s) while the first stream was up", s.serial)
	case <-time.After(200 * time.Millisecond):
	}
	if err := s1.st.Send(&fleetv1.GatewayMsg{Msg: &fleetv1.GatewayMsg_HelloAck{HelloAck: &fleetv1.HelloAck{}}}); err != nil {
		t.Fatalf("first stream dropped by renewal: %v", err)
	}
	close(s1.drop)
	if s2 := e.connect(); s2.serial != newSerial {
		t.Fatalf("connect after renewal used %s, want %s", s2.serial, newSerial)
	}
}

// --- Calls ---

func (s *callsSess) call(t *testing.T, req *fleetv1.CallRequest) {
	t.Helper()
	if err := s.st.Send(req); err != nil {
		t.Fatalf("calls send: %v", err)
	}
}

func (s *callsSess) resp(t *testing.T) *fleetv1.CallResponse {
	t.Helper()
	select {
	case r := <-s.in:
		return r
	case <-time.After(waitFor):
		t.Fatal("timed out waiting for a call response")
	}
	return nil
}

func (s *callsSess) do(t *testing.T, req *fleetv1.CallRequest) *fleetv1.CallResponse {
	t.Helper()
	s.call(t, req)
	r := s.resp(t)
	if r.GetCorrId() != req.GetCorrId() {
		t.Fatalf("corr_id %q, want %q", r.GetCorrId(), req.GetCorrId())
	}
	return r
}

func TestCalls_AllowList(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	if err := e.st.UpsertTenant(bg, "proj-1", hashToken("tenant-tok"), "active"); err != nil {
		t.Fatal(err)
	}
	if err := e.st.CreateProjectDB(bg, "proj-1"); err != nil {
		t.Fatal(err)
	}
	e.run()
	s := e.callsStream()

	r := s.do(t, &fleetv1.CallRequest{CorrId: "m1", Method: "PUT", Path: "/v1/admin/projects/proj-1/managed/metadata",
		Headers: map[string]string{"Content-Type": "application/json"}, Body: []byte(`{"x":1}`)})
	if r.GetStatus() != http.StatusOK {
		t.Fatalf("managed PUT: %d %s", r.GetStatus(), r.GetBody())
	}
	kv, found, err := e.st.ManagedGet(bg, "proj-1", "metadata")
	if err != nil || !found || kv.ContentType != "application/json" || string(kv.Value) != `{"x":1}` {
		t.Fatalf("managed stored %+v found=%v err=%v", kv, found, err)
	}

	r = s.do(t, &fleetv1.CallRequest{CorrId: "g1", Method: "GET", Path: "/v1/admin/maintenance"})
	if r.GetStatus() != http.StatusOK || r.GetHeaders()["Content-Type"] != "application/json" {
		t.Fatalf("maintenance GET: %d %v", r.GetStatus(), r.GetHeaders())
	}

	// The controller's cross-tenant db read (Agent::Client#get_db) must stay reachable.
	if err := e.st.CustomerPut(bg, "proj-1", "users", "text/plain", []byte("u")); err != nil {
		t.Fatalf("seed customer kv: %v", err)
	}
	r = s.do(t, &fleetv1.CallRequest{CorrId: "db1", Method: "GET", Path: "/v1/admin/projects/proj-1/db/users"})
	if r.GetStatus() != http.StatusOK || string(r.GetBody()) != "u" {
		t.Fatalf("admin db GET: %d %s", r.GetStatus(), r.GetBody())
	}

	for i, c := range []struct{ method, path string }{
		{"GET", "/v1/admin/changelog"},
		{"PUT", "/v1/admin/projects/proj-1/db/users"},
		{"DELETE", "/v1/admin/projects/proj-1/db/users"},
		{"POST", "/v1/admin/changelog/ack"},
		{"GET", "/v1/managed/metadata"},
		{"GET", "/v1/db/x"},
		{"POST", "/v1/actions"},
		{"HEAD", "/v1/admin/maintenance"},
		{"POST", "/v1/admin/maintenance"},
		{"GET", "/v1/admin/tasks"},
		{"GET", "/v1/admin/../admin/changelog"},
		{"GET", "/v1/admin//maintenance"},
		{"GET", "http://x/v1/admin/maintenance"},
		{"GET", "/v1/admin/maintenance?x=1"},
	} {
		r := s.do(t, &fleetv1.CallRequest{CorrId: fmt.Sprint("d", i), Method: c.method, Path: c.path})
		if r.GetStatus() != http.StatusForbidden {
			t.Errorf("%s %s: %d, want 403", c.method, c.path, r.GetStatus())
		}
	}
}

func TestCalls_ConcurrencyAndDeadline(t *testing.T) {
	e := newEnv(t, true, time.Hour)
	var cur, peak atomic.Int32
	release := make(chan struct{})
	var deadlineSeen atomic.Bool
	e.deps.Admin = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("wait") == "deadline" {
			<-r.Context().Done()
			deadlineSeen.Store(r.Context().Err() == context.DeadlineExceeded)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		n := cur.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		<-release
		cur.Add(-1)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(r.URL.RawQuery))
	})
	e.run()
	s := e.callsStream()

	const n = 12
	for i := 0; i < n; i++ {
		s.call(t, &fleetv1.CallRequest{CorrId: fmt.Sprint(i), Method: "GET", Path: "/v1/admin/store-backup", RawQuery: fmt.Sprintf("i=%d", i)})
	}
	eventually(t, "8 in flight", func() bool { return cur.Load() == callWorkers })
	time.Sleep(100 * time.Millisecond)
	if peak.Load() != callWorkers {
		t.Fatalf("peak concurrency %d, want %d", peak.Load(), callWorkers)
	}
	close(release)
	got := map[string]bool{}
	var mu sync.Mutex
	for i := 0; i < n; i++ {
		r := s.resp(t)
		mu.Lock()
		got[r.GetCorrId()] = true
		mu.Unlock()
		if r.GetStatus() != http.StatusOK || string(r.GetBody()) != "i="+r.GetCorrId() || r.GetHeaders()["Content-Type"] != "text/plain" {
			t.Fatalf("response %+v", r)
		}
	}
	if len(got) != n {
		t.Fatalf("got %d distinct responses", len(got))
	}

	// Deadline propagates into the handler's context.
	start := time.Now()
	r := s.do(t, &fleetv1.CallRequest{CorrId: "dl", Method: "GET", Path: "/v1/admin/store-backup", RawQuery: "wait=deadline",
		DeadlineUnixMs: time.Now().Add(150 * time.Millisecond).UnixMilli()})
	if r.GetStatus() != http.StatusServiceUnavailable || !deadlineSeen.Load() || time.Since(start) > 3*time.Second {
		t.Fatalf("deadline call: %d seen=%v after %v", r.GetStatus(), deadlineSeen.Load(), time.Since(start))
	}
	// An already-expired deadline is answered without running the handler.
	r = s.do(t, &fleetv1.CallRequest{CorrId: "late", Method: "GET", Path: "/v1/admin/store-backup",
		DeadlineUnixMs: time.Now().Add(-time.Second).UnixMilli()})
	if r.GetStatus() != http.StatusGatewayTimeout {
		t.Fatalf("expired deadline: %d", r.GetStatus())
	}
}
