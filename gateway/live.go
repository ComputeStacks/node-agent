package gateway

import (
	"context"
	"sync"
	"time"
)

// sqlNow is the current time as a UTC timestamp without time zone, the
// form the controller's timestamp columns hold.
const sqlNow = "(now() AT TIME ZONE 'UTC')"

// liveSessions holds the Connect and Calls sessions this gateway serves, so
// notifications and the socket API can reach a node's stream. The zero
// value is ready to use. The Registry decides which session is current;
// these maps only point at it.
type liveSessions struct {
	mu    sync.Mutex
	conns map[int64]*connSession
	calls map[int64]*callSession
}

func (l *liveSessions) putConn(cs *connSession) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conns == nil {
		l.conns = map[int64]*connSession{}
	}
	l.conns[cs.nodeID] = cs
}

func (l *liveSessions) dropConn(cs *connSession) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conns[cs.nodeID] == cs {
		delete(l.conns, cs.nodeID)
	}
}

func (l *liveSessions) conn(nodeID int64) *connSession {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.conns[nodeID]
}

func (l *liveSessions) allConns() []*connSession {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]*connSession, 0, len(l.conns))
	for _, cs := range l.conns {
		out = append(out, cs)
	}
	return out
}

func (l *liveSessions) putCalls(cs *callSession) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.calls == nil {
		l.calls = map[int64]*callSession{}
	}
	l.calls[cs.nodeID] = cs
}

func (l *liveSessions) dropCalls(cs *callSession) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.calls[cs.nodeID] == cs {
		delete(l.calls, cs.nodeID)
	}
}

func (l *liveSessions) callsFor(nodeID int64) *callSession {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.calls[nodeID]
}

// CloseSessions ends every Connect and Calls stream this gateway serves and
// marks its Connect sessions disconnected (best effort). Call it on
// shutdown before stopping the gRPC server, so graceful stop does not wait
// on long-lived streams.
func (s *Server) CloseSessions(ctx context.Context) {
	s.live.mu.Lock()
	var ids []string
	var cancels []func()
	for _, cs := range s.live.conns {
		ids = append(ids, cs.sessionID)
		cancels = append(cancels, cs.cancel)
	}
	for _, cs := range s.live.calls {
		cancels = append(cancels, cs.cancel)
	}
	s.live.mu.Unlock()
	for _, c := range cancels {
		c()
	}
	if len(ids) == 0 || s.Store == nil {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, err := s.Store.Pool().Exec(ctx, `
		UPDATE fleet_node_streams
		   SET connected = false, disconnected_at = `+sqlNow+`, updated_at = `+sqlNow+`
		 WHERE session_id = ANY($1::uuid[]) AND connected`, ids)
	if err != nil {
		s.Log.Warn("mark sessions disconnected on shutdown failed", "err", err)
	}
}
