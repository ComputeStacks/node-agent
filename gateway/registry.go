package gateway

import (
	"sync"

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

type session struct {
	id     string
	cancel func()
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

// Register records a stream and returns its session ID. cancel ends the
// stream; it is called when a newer stream replaces it or the node is closed.
func (r *Registry) Register(nodeID int64, kind string, cancel func()) string {
	id := uuid.NewString()
	k := sessionKey{nodeID, kind}
	r.mu.Lock()
	old, had := r.sessions[k]
	r.sessions[k] = session{id: id, cancel: cancel}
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

// CloseNode cancels and removes every session of the node.
func (r *Registry) CloseNode(nodeID int64) {
	var cancels []func()
	r.mu.Lock()
	for k, s := range r.sessions {
		if k.nodeID == nodeID {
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
}

// Connected reports whether the node has a live session of kind.
func (r *Registry) Connected(nodeID int64, kind string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.sessions[sessionKey{nodeID, kind}]
	return ok
}
