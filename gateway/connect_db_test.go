package gateway

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type connectEnv struct {
	t     *testing.T
	s     *Store
	cas   *CAs
	srv   *Server
	addr  string
	l     *Listener
	ready chan struct{} // receives after each (re)LISTEN
}

// newConnectEnv starts a gateway with a running NOTIFY listener.
func newConnectEnv(t *testing.T) *connectEnv {
	t.Helper()
	s := dbStore(t)
	cas := testCAs(t)
	srv, addr := startServer(t, cas, s, s, time.Minute)
	e := &connectEnv{t: t, s: s, cas: cas, srv: srv, addr: addr, ready: make(chan struct{}, 8)}
	l := NewListener(os.Getenv("FLEET_TEST_DATABASE_URL"), s, srv.Registry, discardLog())
	e.l = l
	srv.AttachListener(l)
	l.OnReconnect(func() { e.ready <- struct{}{} })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go l.Run(ctx)
	select {
	case <-e.ready:
	case <-time.After(10 * time.Second):
		t.Fatal("listener did not start")
	}
	return e
}

// node enrolls a node and returns a client authenticated as it.
func (e *connectEnv) node(host, transport string) (fleetv1.FleetClient, int64) {
	e.t.Helper()
	c, id := enrolled(e.t, e.s, e.cas, e.addr, host, true, false)
	exec(e.t, e.s, `UPDATE nodes SET control_transport = $2 WHERE id = $1`, id, transport)
	return c, id
}

type connStream struct {
	t  *testing.T
	st fleetv1.Fleet_ConnectClient
	ch chan *fleetv1.GatewayMsg
	ec chan error
}

func openConnect(t *testing.T, c fleetv1.FleetClient, instance string, hw int64) *connStream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	st, err := c.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_Hello{Hello: &fleetv1.Hello{InstanceId: instance, AgentVersion: "t", HighWater: hw}}}); err != nil {
		t.Fatal(err)
	}
	cs := &connStream{t: t, st: st, ch: make(chan *fleetv1.GatewayMsg, 64), ec: make(chan error, 1)}
	go func() {
		for {
			m, err := st.Recv()
			if err != nil {
				cs.ec <- err
				return
			}
			cs.ch <- m
		}
	}()
	return cs
}

func (c *connStream) next() *fleetv1.GatewayMsg {
	c.t.Helper()
	select {
	case m := <-c.ch:
		return m
	case err := <-c.ec:
		c.t.Fatalf("stream ended: %v", err)
	case <-time.After(10 * time.Second):
		c.t.Fatal("timed out waiting for a gateway message")
	}
	return nil
}

func (c *connStream) hello() (*fleetv1.HelloAck, *fleetv1.Ack) {
	c.t.Helper()
	ha := c.next().GetHelloAck()
	if ha == nil {
		c.t.Fatal("expected HelloAck")
	}
	ack := c.next().GetAck()
	if ack == nil {
		c.t.Fatal("expected Ack after HelloAck")
	}
	return ha, ack
}

func (c *connStream) ack() *fleetv1.Ack {
	c.t.Helper()
	m := c.next()
	if m.GetAck() == nil {
		c.t.Fatalf("expected Ack, got %v", m)
	}
	return m.GetAck()
}

func (c *connStream) quiet(d time.Duration) {
	c.t.Helper()
	select {
	case m := <-c.ch:
		c.t.Fatalf("unexpected message %v", m)
	case <-time.After(d):
	}
}

func (c *connStream) send(m *fleetv1.NodeMsg) {
	c.t.Helper()
	if err := c.st.Send(m); err != nil {
		c.t.Fatal(err)
	}
}

func (c *connStream) batch(hw int64, seqs ...int64) {
	c.t.Helper()
	b := &fleetv1.ChangeBatch{HighWater: hw}
	for _, s := range seqs {
		b.Entries = append(b.Entries, &fleetv1.Entry{Seq: s, EntityType: "task", Json: []byte(`{"seq":` + strconv.FormatInt(s, 10) + `}`)})
	}
	c.send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_ChangeBatch{ChangeBatch: b}})
}

func (c *connStream) heartbeat() {
	c.t.Helper()
	c.send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_Heartbeat{Heartbeat: &fleetv1.Heartbeat{DockerOk: false, DockerError: "ping: 500", DockerCheckedUnix: 1700000000}}})
}

func inboxRow(t *testing.T, s *Store, node int64, inst string, seq int64) {
	t.Helper()
	exec(t, s, `INSERT INTO agent_changelog_inbox (node_id, instance_id, seq, entity_type, entry) VALUES ($1, $2, $3, 'task', '{}')`, node, inst, seq)
}

func count(t *testing.T, s *Store, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := s.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func notify(t *testing.T, s *Store, ch, payload string) {
	t.Helper()
	exec(t, s, `SELECT pg_notify($1, $2)`, ch, payload)
}

func TestConnectResumeAfter(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "fleet")
	for seq := int64(1); seq <= 5; seq++ {
		inboxRow(t, e.s, node, "inst-a", seq)
	}
	exec(t, e.s, `UPDATE nodes SET changelog_cursor = 7, agent_instance_id = 'inst-a' WHERE id = $1`, node)

	ha, ack := openConnect(t, c, "inst-a", 9).hello()
	if !ha.Consume || ha.ResumeAfter != 7 || ack.IngestedSeq != 7 || ack.ProjectedSeq != 7 {
		t.Fatalf("cursor ahead of inbox: %v %v", ha, ack)
	}
	var connected bool
	var hw, ing int64
	if err := e.s.pool.QueryRow(context.Background(), `SELECT connected, high_water, ingested_seq FROM fleet_node_streams WHERE node_id = $1`, node).Scan(&connected, &hw, &ing); err != nil {
		t.Fatal(err)
	}
	// high_water covers only rows in the inbox, never Hello.high_water (the
	// agent's local maximum): the projector advances its cursor to it.
	if !connected || hw != 5 || ing != 5 {
		t.Fatalf("streams row: connected=%v high_water=%d ingested=%d", connected, hw, ing)
	}

	exec(t, e.s, `UPDATE nodes SET changelog_cursor = 3 WHERE id = $1`, node)
	ha, ack = openConnect(t, c, "inst-a", 9).hello()
	if ha.ResumeAfter != 5 || ack.IngestedSeq != 5 || ack.ProjectedSeq != 3 {
		t.Fatalf("inbox ahead of cursor: %v %v", ha, ack)
	}

	// A new agent instance starts over.
	ha, ack = openConnect(t, c, "inst-b", 2).hello()
	if ha.ResumeAfter != 0 || ack.IngestedSeq != 0 || ack.ProjectedSeq != 0 {
		t.Fatalf("instance change: %v %v", ha, ack)
	}
}

func TestConnectRequiresHello(t *testing.T) {
	e := newConnectEnv(t)
	c, _ := e.node("n1", "fleet")
	st, err := c.Connect(ctxT(t))
	if err != nil {
		t.Fatal(err)
	}
	st.Send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_Heartbeat{Heartbeat: &fleetv1.Heartbeat{}}})
	_, err = st.Recv()
	wantCode(t, "no hello", err, codes.InvalidArgument)
}

func TestConnectNotConsumingIgnoresBatches(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "http_admin")
	cs := openConnect(t, c, "inst-a", 3)
	if ha, _ := cs.hello(); ha.Consume {
		t.Fatal("consume for http_admin node")
	}
	cs.batch(3, 1, 2, 3)
	cs.heartbeat()
	cs.ack() // the heartbeat's Ack; the batch got none
	if n := count(t, e.s, `SELECT count(*) FROM agent_changelog_inbox WHERE node_id = $1`, node); n != 0 {
		t.Fatalf("inbox has %d rows", n)
	}
}

func TestConnectIngestIdempotent(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "fleet")

	lc, err := pgx.Connect(context.Background(), os.Getenv("FLEET_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer lc.Close(context.Background())
	if _, err := lc.Exec(context.Background(), "LISTEN fleet_inbox"); err != nil {
		t.Fatal(err)
	}

	cs := openConnect(t, c, "inst-a", 3)
	cs.hello()
	cs.batch(3, 1, 2, 3)
	if a := cs.ack(); a.IngestedSeq != 3 {
		t.Fatalf("ack %v", a)
	}
	nctx, ncancel := context.WithTimeout(context.Background(), 5*time.Second)
	n, err := lc.WaitForNotification(nctx)
	ncancel()
	if err != nil || n.Payload != strconv.FormatInt(node, 10) {
		t.Fatalf("fleet_inbox notification: %v %v", n, err)
	}
	cs.batch(4, 2, 3, 4) // overlaps
	if a := cs.ack(); a.IngestedSeq != 4 {
		t.Fatalf("ack %v", a)
	}
	cs.batch(4, 1, 2, 3, 4) // full duplicate
	if a := cs.ack(); a.IngestedSeq != 4 {
		t.Fatalf("ack %v", a)
	}
	if n := count(t, e.s, `SELECT count(*) FROM agent_changelog_inbox WHERE node_id = $1 AND instance_id = 'inst-a'`, node); n != 4 {
		t.Fatalf("inbox has %d rows", n)
	}
	var entry string
	if err := e.s.pool.QueryRow(context.Background(), `SELECT entry->>'seq' FROM agent_changelog_inbox WHERE node_id = $1 AND seq = 4`, node).Scan(&entry); err != nil || entry != "4" {
		t.Fatalf("entry %q %v", entry, err)
	}
	if n := count(t, e.s, `SELECT ingested_seq FROM fleet_node_streams WHERE node_id = $1`, node); n != 4 {
		t.Fatalf("ingested_seq %d", n)
	}

	// Invalid JSON ends the stream.
	bad := &fleetv1.ChangeBatch{HighWater: 5, Entries: []*fleetv1.Entry{{Seq: 5, EntityType: "task", Json: []byte("{nope")}}}
	cs.send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_ChangeBatch{ChangeBatch: bad}})
	select {
	case err := <-cs.ec:
		wantCode(t, "invalid json", err, codes.InvalidArgument)
	case <-time.After(10 * time.Second):
		t.Fatal("stream not ended")
	}
}

func TestConnectHeartbeatResendsProjected(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "fleet")
	exec(t, e.s, `UPDATE nodes SET agent_instance_id = 'inst-a' WHERE id = $1`, node)
	cs := openConnect(t, c, "inst-a", 10)
	cs.hello()
	cs.batch(10, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
	cs.ack()
	// The controller projected up to 6 but its NOTIFY was lost.
	exec(t, e.s, `UPDATE nodes SET changelog_cursor = 6 WHERE id = $1`, node)
	cs.heartbeat()
	if a := cs.ack(); a.ProjectedSeq != 6 || a.IngestedSeq != 10 {
		t.Fatalf("heartbeat ack %v", a)
	}
	var ok bool
	var derr string
	var checked time.Time
	if err := e.s.pool.QueryRow(context.Background(), `SELECT docker_ok, docker_error, docker_checked_at FROM fleet_node_streams WHERE node_id = $1`, node).Scan(&ok, &derr, &checked); err != nil {
		t.Fatal(err)
	}
	if ok || derr != "ping: 500" || checked.Unix() != 1700000000 {
		t.Fatalf("docker status %v %q %v", ok, derr, checked)
	}

	cs.send(&fleetv1.NodeMsg{Msg: &fleetv1.NodeMsg_DockerCertState{DockerCertState: &fleetv1.DockerCertState{
		NotAfterUnix: 1800000000, Issuer: "fleet", RestartedAtUnix: 1700000100, Verified: true}}})
	cs.heartbeat()
	cs.ack()
	var issuer string
	var notAfter, restarted time.Time
	var verified bool
	if err := e.s.pool.QueryRow(context.Background(), `SELECT docker_cert_issuer, docker_cert_not_after, docker_restarted_at, docker_verified
		FROM fleet_node_streams WHERE node_id = $1 AND docker_verified_at IS NOT NULL`, node).Scan(&issuer, &notAfter, &restarted, &verified); err != nil {
		t.Fatal(err)
	}
	if issuer != "fleet" || notAfter.Unix() != 1800000000 || restarted.Unix() != 1700000100 || !verified {
		t.Fatalf("docker cert state %s %v %v %v", issuer, notAfter, restarted, verified)
	}
}

func TestConnectProjectedNotify(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "fleet")
	cs := openConnect(t, c, "inst-a", 5)
	cs.hello()
	notify(t, e.s, projectedChannel, strconv.FormatInt(node, 10)+":inst-b:4") // other instance
	notify(t, e.s, projectedChannel, strconv.FormatInt(node, 10)+":inst-a:5")
	if a := cs.ack(); a.ProjectedSeq != 5 {
		t.Fatalf("ack %v", a)
	}
	cs.quiet(200 * time.Millisecond)
}

func TestConnectPolicyNotifyFlipsConsume(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "http_admin")
	inboxRow(t, e.s, node, "inst-a", 1)
	inboxRow(t, e.s, node, "inst-a", 2)
	cs := openConnect(t, c, "inst-a", 5)
	if ha, _ := cs.hello(); ha.Consume {
		t.Fatal("consuming")
	}
	exec(t, e.s, `UPDATE nodes SET control_transport = 'fleet', docker_certs_by_agent = true WHERE id = $1`, node)
	notify(t, e.s, policyChannel, strconv.FormatInt(node, 10))
	ha, ack := cs.hello()
	if !ha.Consume || !ha.DockerCertsByAgent || ha.ResumeAfter != 2 || ack.IngestedSeq != 2 {
		t.Fatalf("after flip: %v %v", ha, ack)
	}
	cs.batch(3, 3)
	if a := cs.ack(); a.IngestedSeq != 3 {
		t.Fatalf("ack %v", a)
	}
	exec(t, e.s, `UPDATE nodes SET control_transport = 'http_admin' WHERE id = $1`, node)
	notify(t, e.s, policyChannel, strconv.FormatInt(node, 10))
	if ha, _ := cs.hello(); ha.Consume {
		t.Fatal("still consuming after rollback")
	}
}

func TestConnectStaleSessionKeepsNewer(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "fleet")
	old := openConnect(t, c, "inst-a", 0)
	old.hello()
	var oldSession string
	if err := e.s.pool.QueryRow(context.Background(), `SELECT session_id::text FROM fleet_node_streams WHERE node_id = $1`, node).Scan(&oldSession); err != nil {
		t.Fatal(err)
	}
	cur := openConnect(t, c, "inst-a", 0)
	cur.hello()
	select {
	case err := <-old.ec:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("old stream ended with %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("old stream not replaced")
	}
	// Let the old handler's cleanup run, then check the newer one survived it.
	time.Sleep(200 * time.Millisecond)
	var connected bool
	var session string
	if err := e.s.pool.QueryRow(context.Background(), `SELECT connected, session_id::text FROM fleet_node_streams WHERE node_id = $1`, node).Scan(&connected, &session); err != nil {
		t.Fatal(err)
	}
	if !connected || session == oldSession {
		t.Fatalf("connected=%v session=%s old=%s", connected, session, oldSession)
	}
	if !e.srv.Registry.Connected(node, SessionConnect) {
		t.Fatal("registry lost the newer session")
	}

	cur.st.CloseSend()
	waitUntil(t, "disconnected", func() bool {
		return count(t, e.s, `SELECT count(*) FROM fleet_node_streams WHERE node_id = $1 AND NOT connected AND disconnected_at IS NOT NULL`, node) == 1
	})
}

func TestCloseSessionsMarksDisconnected(t *testing.T) {
	e := newConnectEnv(t)
	c, node := e.node("n1", "fleet")
	cs := openConnect(t, c, "inst-a", 0)
	cs.hello()
	e.srv.CloseSessions(context.Background())
	if n := count(t, e.s, `SELECT count(*) FROM fleet_node_streams WHERE node_id = $1 AND NOT connected`, node); n != 1 {
		t.Fatal("not marked disconnected")
	}
	select {
	case <-cs.ec:
	case <-time.After(10 * time.Second):
		t.Fatal("stream not closed")
	}
}
