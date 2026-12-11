package gateway

import (
	"sync"
	"time"

	"github.com/google/uuid"
)

// Session kinds.
const (
	SessionConnect = "connect"
	SessionCalls   = "calls"
)

type sessionKey struct {
	nodeID int64
	kind   string
}

// SessionCert is the client certificate a session authenticated with.
type SessionCert struct {
	Serial   string    // lowercase hex, the fleet_certificates.serial form
	NotAfter time.Time // zero when unknown: the session never expires by clock
}

type session struct {
	id     string
	cert   SessionCert
	cancel func()
}

// LiveSession describes a registered session.
type LiveSession struct {
	NodeID int64
	Kind   string
	ID     string
	Cert   SessionCert
}

// Registry tracks the live stream of each kind per node. One stream per
// node and kind: a newer registration cancels the older one.
type Registry struct {
	mu       sync.Mutex
	sessions map[sessionKey]session
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{sessions: map[sessionKey]session{}}
}

// Register records a stream authenticated with cert and returns its session
// ID. cancel ends the stream; it is called when a newer stream replaces it
// or the session is closed.
func (r *Registry) Register(nodeID int64, kind string, cert SessionCert, cancel func()) string {
	id := uuid.NewString()
	k := sessionKey{nodeID, kind}
	r.mu.Lock()
	old, had := r.sessions[k]
	r.sessions[k] = session{id: id, cert: cert, cancel: cancel}
	r.mu.Unlock()
	if had && old.cancel != nil {
		old.cancel()
	}
	return id
}

// Unregister removes the session if it is still the current one.
func (r *Registry) Unregister(nodeID int64, kind, sessionID string) {
	k := sessionKey{nodeID, kind}
	r.mu.Lock()
	if s, ok := r.sessions[k]; ok && s.id == sessionID {
		delete(r.sessions, k)
	}
	r.mu.Unlock()
}

// closeWhere cancels and removes every session match selects, and returns
// them. Cancels run after the lock is released.
func (r *Registry) closeWhere(match func(sessionKey, session) bool) []LiveSession {
	var closed []LiveSession
	var cancels []func()
	r.mu.Lock()
	for k, s := range r.sessions {
		if match(k, s) {
			closed = append(closed, LiveSession{NodeID: k.nodeID, Kind: k.kind, ID: s.id, Cert: s.cert})
			cancels = append(cancels, s.cancel)
			delete(r.sessions, k)
		}
	}
	r.mu.Unlock()
	for _, c := range cancels {
		if c != nil {
			c()
		}
	}
	return closed
}

// CloseNode cancels and removes every session of the node.
func (r *Registry) CloseNode(nodeID int64) []LiveSession {
	return r.closeWhere(func(k sessionKey, _ session) bool { return k.nodeID == nodeID })
}

// CloseNodeExcept cancels and removes every session of the node not
// authenticated with keepSerial.
func (r *Registry) CloseNodeExcept(nodeID int64, keepSerial string) []LiveSession {
	return r.closeWhere(func(k sessionKey, s session) bool {
		return k.nodeID == nodeID && s.cert.Serial != keepSerial
	})
}

// CloseSerial cancels and removes every session authenticated with serial.
func (r *Registry) CloseSerial(serial string) []LiveSession {
	return r.closeWhere(func(_ sessionKey, s session) bool { return s.cert.Serial == serial })
}

// CloseSession cancels and removes the session if it is still the current
// one for its node and kind, and reports whether it did.
func (r *Registry) CloseSession(ls LiveSession) bool {
	return len(r.closeWhere(func(k sessionKey, s session) bool {
		return k.nodeID == ls.NodeID && k.kind == ls.Kind && s.id == ls.ID
	})) > 0
}

// Sessions returns a snapshot of the registered sessions.
func (r *Registry) Sessions() []LiveSession {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]LiveSession, 0, len(r.sessions))
	for k, s := range r.sessions {
		out = append(out, LiveSession{NodeID: k.nodeID, Kind: k.kind, ID: s.id, Cert: s.cert})
	}
	return out
}

// Connected reports whether the node has a live session of kind.
func (r *Registry) Connected(nodeID int64, kind string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.sessions[sessionKey{nodeID, kind}]
	return ok
}
