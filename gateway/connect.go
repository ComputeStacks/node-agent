package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Notification channels.
const (
	inboxChannel     = "fleet_inbox"     // gateway → controller: '<node_id>'
	projectedChannel = "fleet_projected" // controller → gateway: '<node>:<instance>:<seq>'
	policyChannel    = "fleet_policy"    // controller → gateway: '<node_id>'
)

// TransportFleet is the nodes.control_transport value that makes the
// controller consume the changelog over the stream.
const TransportFleet = "fleet"

// helloTimeout bounds the wait for the first message of a Connect stream.
const helloTimeout = 30 * time.Second

// dbTimeout bounds each database call made for a stream.
const dbTimeout = 10 * time.Second

// connSession is one live Connect stream.
type connSession struct {
	nodeID    int64
	sessionID string
	instance  string
	stream    fleetv1.Fleet_ConnectServer
	ctx       context.Context
	cancel    context.CancelFunc

	// refreshMu serializes policy refreshes.
	refreshMu sync.Mutex

	// sendMu serializes writes to the stream; closed is set (under it) when
	// the handler returns, after which nothing may be sent.
	sendMu sync.Mutex
	closed bool

	mu        sync.Mutex
	consume   bool
	certs     bool
	ingested  int64 // highest seq ingested (or resumed from) on this stream
	projected int64 // highest projected seq known for this instance
}

func (cs *connSession) state() (consume bool, ingested, projected int64) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.consume, cs.ingested, cs.projected
}

// raiseProjected records a projected seq for the session's instance.
func (cs *connSession) raiseProjected(seq int64) {
	cs.mu.Lock()
	if seq > cs.projected {
		cs.projected = seq
	}
	cs.mu.Unlock()
}

// sendLocked sends m; the caller holds sendMu. A failed send ends the session.
func (cs *connSession) sendLocked(m *fleetv1.GatewayMsg) error {
	if cs.closed {
		return errors.New("stream closed")
	}
	if err := cs.stream.Send(m); err != nil {
		cs.cancel()
		return err
	}
	return nil
}

func (cs *connSession) ackMsg() *fleetv1.GatewayMsg {
	_, ingested, projected := cs.state()
	return &fleetv1.GatewayMsg{Msg: &fleetv1.GatewayMsg_Ack{Ack: &fleetv1.Ack{IngestedSeq: ingested, ProjectedSeq: projected}}}
}

// sendAck sends the current ingested and projected watermarks.
func (cs *connSession) sendAck() error {
	cs.sendMu.Lock()
	defer cs.sendMu.Unlock()
	return cs.sendLocked(cs.ackMsg())
}

// sendHello sends a HelloAck and, right after it, the current watermarks.
func (cs *connSession) sendHello(resume int64) error {
	cs.mu.Lock()
	ha := &fleetv1.HelloAck{ResumeAfter: resume, Consume: cs.consume, DockerCertsByAgent: cs.certs}
	cs.mu.Unlock()
	cs.sendMu.Lock()
	defer cs.sendMu.Unlock()
	if err := cs.sendLocked(&fleetv1.GatewayMsg{Msg: &fleetv1.GatewayMsg_HelloAck{HelloAck: ha}}); err != nil {
		return err
	}
	return cs.sendLocked(cs.ackMsg())
}

// Connect serves a node's changelog/heartbeat stream.
func (s *Server) Connect(stream fleetv1.Fleet_ConnectServer) error {
	nodeID, _, ok := NodeFromContext(stream.Context())
	if !ok {
		return status.Error(codes.Unauthenticated, "no node identity")
	}
	log := s.Log.With("node", nodeID, "stream", "connect")

	hello, err := recvHello(stream)
	if err != nil {
		return err
	}
	if hello.GetInstanceId() == "" {
		return status.Error(codes.InvalidArgument, "hello: instance_id required")
	}

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	cs := &connSession{
		nodeID:   nodeID,
		instance: hello.GetInstanceId(),
		stream:   stream,
		ctx:      ctx,
		cancel:   cancel,
	}
	cs.sessionID = s.Registry.Register(nodeID, SessionConnect, sessionCertFromContext(stream.Context()), cancel)
	defer s.Registry.Unregister(nodeID, SessionConnect, cs.sessionID)
	log = log.With("session", cs.sessionID, "instance", cs.instance)

	if err := s.openStream(ctx, cs, hello); err != nil {
		log.Error("connect: record stream failed", "err", err)
		return status.Error(codes.Unavailable, "database unavailable")
	}
	s.live.putConn(cs)
	defer func() {
		s.live.dropConn(cs)
		cs.sendMu.Lock()
		cs.closed = true
		cs.sendMu.Unlock()
		s.closeStream(cs, log)
	}()
	log.Info("connect stream open", "agent_version", hello.GetAgentVersion(), "high_water", hello.GetHighWater())

	if err := s.refresh(ctx, cs, true); err != nil {
		log.Error("connect: policy read failed", "err", err)
		return status.Error(codes.Unavailable, "database unavailable")
	}

	msgs := make(chan *fleetv1.NodeMsg)
	recvErr := make(chan error, 1)
	go func() {
		for {
			m, err := stream.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			select {
			case msgs <- m:
			case <-ctx.Done():
				return
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			log.Info("connect stream closed", "reason", "replaced or shut down")
			return status.Error(codes.Unavailable, "stream closed by gateway")
		case err := <-recvErr:
			log.Info("connect stream ended", "err", err)
			return nil
		case m := <-msgs:
			if err := s.handleNodeMsg(ctx, cs, m, log); err != nil {
				return err
			}
		}
	}
}

func recvHello(stream fleetv1.Fleet_ConnectServer) (*fleetv1.Hello, error) {
	type res struct {
		m   *fleetv1.NodeMsg
		err error
	}
	ch := make(chan res, 1)
	go func() {
		m, err := stream.Recv()
		ch <- res{m, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return nil, r.err
		}
		if r.m.GetHello() == nil {
			return nil, status.Error(codes.InvalidArgument, "first message must be Hello")
		}
		return r.m.GetHello(), nil
	case <-time.After(helloTimeout):
		return nil, status.Error(codes.DeadlineExceeded, "no Hello received")
	case <-stream.Context().Done():
		return nil, stream.Context().Err()
	}
}

func (s *Server) handleNodeMsg(ctx context.Context, cs *connSession, m *fleetv1.NodeMsg, log *slog.Logger) error {
	switch {
	case m.GetChangeBatch() != nil:
		return s.ingest(ctx, cs, m.GetChangeBatch(), log)
	case m.GetHeartbeat() != nil:
		if err := s.heartbeat(ctx, cs, m.GetHeartbeat()); err != nil {
			log.Warn("heartbeat: record failed", "err", err)
		}
		if err := s.refresh(ctx, cs, false); err != nil {
			log.Warn("heartbeat: policy refresh failed", "err", err)
		}
		return nil
	case m.GetDockerCertState() != nil:
		if err := s.dockerCertState(ctx, cs, m.GetDockerCertState(), log); err != nil {
			log.Warn("docker cert state: record failed", "err", err)
		}
		return nil
	case m.GetHello() != nil:
		return status.Error(codes.InvalidArgument, "Hello sent twice")
	default:
		log.Debug("connect: ignoring unknown message")
		return nil
	}
}

// openStream records the stream as connected under this session. high_water
// starts at the inbox maximum, not Hello.high_water: the projector advances
// the node's cursor to high_water, so it may only cover rows already ingested.
func (s *Server) openStream(ctx context.Context, cs *connSession, hello *fleetv1.Hello) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	ingested, err := s.inboxMax(ctx, cs.nodeID, cs.instance)
	if err != nil {
		return err
	}
	_, err = s.Store.Pool().Exec(ctx, `
		INSERT INTO fleet_node_streams (node_id, connected, session_id, instance_id, agent_version,
		       connected_at, disconnected_at, last_seen_at, ingested_seq, high_water, updated_at)
		VALUES ($1, true, $2::uuid, $3, $4, `+sqlNow+`, NULL, `+sqlNow+`, $5, $6, `+sqlNow+`)
		ON CONFLICT (node_id) DO UPDATE SET
		       connected = true, session_id = EXCLUDED.session_id, instance_id = EXCLUDED.instance_id,
		       agent_version = EXCLUDED.agent_version, connected_at = EXCLUDED.connected_at,
		       disconnected_at = NULL, last_seen_at = EXCLUDED.last_seen_at,
		       ingested_seq = EXCLUDED.ingested_seq, high_water = EXCLUDED.high_water,
		       updated_at = EXCLUDED.updated_at`,
		cs.nodeID, cs.sessionID, cs.instance, hello.GetAgentVersion(), ingested, ingested)
	return err
}

// closeStream marks the stream disconnected unless a newer session took over.
func (s *Server) closeStream(cs *connSession, log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), dbTimeout)
	defer cancel()
	_, err := s.Store.Pool().Exec(ctx, `
		UPDATE fleet_node_streams
		   SET connected = false, disconnected_at = `+sqlNow+`, updated_at = `+sqlNow+`
		 WHERE node_id = $1 AND session_id = $2::uuid`, cs.nodeID, cs.sessionID)
	if err != nil {
		log.Warn("connect: mark disconnected failed", "err", err)
	}
}

func (s *Server) inboxMax(ctx context.Context, nodeID int64, instance string) (int64, error) {
	var seq int64
	err := s.Store.Pool().QueryRow(ctx, `
		SELECT COALESCE(max(seq), 0) FROM agent_changelog_inbox WHERE node_id = $1 AND instance_id = $2`,
		nodeID, instance).Scan(&seq)
	return seq, err
}

// refresh re-reads the node's policy. With force, or when the consume or
// docker-certs flags changed, it sends a HelloAck (with a recomputed
// resume_after) followed by an Ack; otherwise it re-sends the Ack, which
// carries the current projected cursor.
func (s *Server) refresh(ctx context.Context, cs *connSession, force bool) error {
	cs.refreshMu.Lock()
	defer cs.refreshMu.Unlock()
	dctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	p, err := s.Store.NodePolicy(dctx, cs.nodeID)
	if err != nil {
		return err
	}
	consume := p.ControlTransport == TransportFleet
	sameInstance := p.AgentInstanceID == cs.instance
	if sameInstance {
		cs.raiseProjected(p.ChangelogCursor)
	}
	cs.mu.Lock()
	changed := cs.consume != consume || cs.certs != p.DockerCertsByAgent
	cs.mu.Unlock()
	if !force && !changed {
		return cs.sendAck()
	}
	resume, err := s.inboxMax(dctx, cs.nodeID, cs.instance)
	if err != nil {
		return err
	}
	if sameInstance {
		resume = max(resume, p.ChangelogCursor)
	}
	cs.mu.Lock()
	cs.consume = consume
	cs.certs = p.DockerCertsByAgent
	cs.ingested = resume
	cs.mu.Unlock()
	s.Log.Info("connect: hello ack", "node", cs.nodeID, "session", cs.sessionID,
		"consume", consume, "resume_after", resume, "docker_certs_by_agent", p.DockerCertsByAgent)
	return cs.sendHello(resume)
}

// ingest stores a ChangeBatch in the inbox and acks it.
func (s *Server) ingest(ctx context.Context, cs *connSession, b *fleetv1.ChangeBatch, log *slog.Logger) error {
	consume, _, _ := cs.state()
	if !consume {
		log.Debug("connect: change batch ignored (not consuming)", "entries", len(b.GetEntries()))
		return nil
	}
	hw := b.GetHighWater()
	seqs := make([]int64, 0, len(b.GetEntries()))
	types := make([]string, 0, len(b.GetEntries()))
	entries := make([]string, 0, len(b.GetEntries()))
	for _, e := range b.GetEntries() {
		if e.GetSeq() <= 0 || !json.Valid(e.GetJson()) {
			log.Warn("connect: invalid change batch entry", "seq", e.GetSeq())
			return status.Error(codes.InvalidArgument, fmt.Sprintf("entry %d: invalid seq or JSON", e.GetSeq()))
		}
		seqs = append(seqs, e.GetSeq())
		types = append(types, e.GetEntityType())
		entries = append(entries, string(e.GetJson()))
		hw = max(hw, e.GetSeq())
	}

	dctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	tx, err := s.Store.Pool().Begin(dctx)
	if err != nil {
		log.Error("connect: ingest failed", "err", err)
		return status.Error(codes.Unavailable, "database unavailable")
	}
	defer tx.Rollback(context.Background())
	if len(seqs) > 0 {
		if _, err := tx.Exec(dctx, `
			INSERT INTO agent_changelog_inbox (node_id, instance_id, seq, entity_type, entry)
			SELECT $1, $2, u.seq, u.entity_type, u.entry::jsonb
			  FROM unnest($3::bigint[], $4::text[], $5::text[]) AS u(seq, entity_type, entry)
			ON CONFLICT (node_id, instance_id, seq) DO NOTHING`,
			cs.nodeID, cs.instance, seqs, types, entries); err != nil {
			log.Error("connect: ingest failed", "err", err)
			return status.Error(codes.Unavailable, "database unavailable")
		}
	}
	if _, err := tx.Exec(dctx, `
		UPDATE fleet_node_streams
		   SET ingested_seq = GREATEST(ingested_seq, $3), high_water = GREATEST(high_water, $3),
		       last_seen_at = `+sqlNow+`, updated_at = `+sqlNow+`
		 WHERE node_id = $1 AND session_id = $2::uuid`, cs.nodeID, cs.sessionID, hw); err != nil {
		log.Error("connect: ingest failed", "err", err)
		return status.Error(codes.Unavailable, "database unavailable")
	}
	if len(seqs) > 0 {
		if _, err := tx.Exec(dctx, `SELECT pg_notify($1, $2)`, inboxChannel, strconv.FormatInt(cs.nodeID, 10)); err != nil {
			log.Error("connect: ingest failed", "err", err)
			return status.Error(codes.Unavailable, "database unavailable")
		}
	}
	if err := tx.Commit(dctx); err != nil {
		log.Error("connect: ingest failed", "err", err)
		return status.Error(codes.Unavailable, "database unavailable")
	}
	cs.mu.Lock()
	cs.ingested = max(cs.ingested, hw)
	cs.mu.Unlock()
	if err := cs.sendAck(); err != nil {
		return err
	}
	return nil
}

func (s *Server) heartbeat(ctx context.Context, cs *connSession, h *fleetv1.Heartbeat) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var dockerErr *string
	if h.GetDockerError() != "" {
		e := h.GetDockerError()
		dockerErr = &e
	}
	_, err := s.Store.Pool().Exec(ctx, `
		UPDATE fleet_node_streams
		   SET last_seen_at = `+sqlNow+`, docker_ok = $3, docker_error = $4,
		       docker_checked_at = CASE WHEN $5::bigint > 0 THEN to_timestamp($5::bigint) AT TIME ZONE 'UTC' ELSE `+sqlNow+` END,
		       updated_at = `+sqlNow+`
		 WHERE node_id = $1 AND session_id = $2::uuid`,
		cs.nodeID, cs.sessionID, h.GetDockerOk(), dockerErr, h.GetDockerCheckedUnix())
	return err
}

func (s *Server) dockerCertState(ctx context.Context, cs *connSession, d *fleetv1.DockerCertState, log *slog.Logger) error {
	ctx, cancel := context.WithTimeout(ctx, dbTimeout)
	defer cancel()
	var issuer *string
	switch d.GetIssuer() {
	case "vault", "fleet":
		v := d.GetIssuer()
		issuer = &v
	case "":
	default:
		log.Warn("docker cert state: unknown issuer recorded as null", "issuer", d.GetIssuer())
	}
	_, err := s.Store.Pool().Exec(ctx, `
		UPDATE fleet_node_streams
		   SET docker_cert_issuer = $3,
		       docker_cert_not_after = CASE WHEN $4::bigint > 0 THEN to_timestamp($4::bigint) AT TIME ZONE 'UTC' END,
		       docker_restarted_at = CASE WHEN $5::bigint > 0 THEN to_timestamp($5::bigint) AT TIME ZONE 'UTC' END,
		       docker_verified = $6, docker_verified_at = `+sqlNow+`,
		       last_seen_at = `+sqlNow+`, updated_at = `+sqlNow+`
		 WHERE node_id = $1 AND session_id = $2::uuid`,
		cs.nodeID, cs.sessionID, issuer, d.GetNotAfterUnix(), d.GetRestartedAtUnix(), d.GetVerified())
	return err
}

// AttachListener subscribes the Connect streams to the controller's
// projected-cursor and policy notifications, and re-syncs every live stream
// after each (re)LISTEN, when notifications may have been lost.
func (s *Server) AttachListener(l *Listener) {
	l.Subscribe(projectedChannel, s.onProjected)
	l.Subscribe(policyChannel, s.onPolicy)
	l.OnReconnect(func() {
		for _, cs := range s.live.allConns() {
			go func() {
				if err := s.refresh(cs.ctx, cs, false); err != nil && cs.ctx.Err() == nil {
					s.Log.Warn("connect: resync after listen failed", "node", cs.nodeID, "err", err)
				}
			}()
		}
	})
}

// onProjected handles '<node>:<instance>:<seq>'.
func (s *Server) onProjected(payload string) {
	nodeStr, rest, ok := strings.Cut(payload, ":")
	i := strings.LastIndexByte(rest, ':')
	if !ok || i < 0 {
		s.Log.Warn("fleet_projected: bad payload", "payload", payload)
		return
	}
	nodeID, err1 := strconv.ParseInt(nodeStr, 10, 64)
	seq, err2 := strconv.ParseInt(rest[i+1:], 10, 64)
	instance := rest[:i]
	if err1 != nil || err2 != nil {
		s.Log.Warn("fleet_projected: bad payload", "payload", payload)
		return
	}
	cs := s.live.conn(nodeID)
	if cs == nil || cs.instance != instance {
		return
	}
	cs.raiseProjected(seq)
	go func() {
		if err := cs.sendAck(); err != nil && cs.ctx.Err() == nil {
			s.Log.Warn("connect: projected ack failed", "node", nodeID, "err", err)
		}
	}()
}

// onPolicy handles '<node>': re-read the policy and send a new HelloAck.
func (s *Server) onPolicy(payload string) {
	nodeID, err := strconv.ParseInt(strings.TrimSpace(payload), 10, 64)
	if err != nil {
		s.Log.Warn("fleet_policy: bad payload", "payload", payload)
		return
	}
	cs := s.live.conn(nodeID)
	if cs == nil {
		return
	}
	go func() {
		if err := s.refresh(cs.ctx, cs, true); err != nil && cs.ctx.Err() == nil {
			s.Log.Warn("connect: policy refresh failed", "node", nodeID, "err", err)
		}
	}()
}
