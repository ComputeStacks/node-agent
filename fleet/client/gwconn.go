package client

import (
	"crypto/sha256"
	"sync"

	"cs-agent/fleet/identity"
	fleetv1 "cs-agent/proto/fleet/v1"

	"github.com/hashicorp/go-hclog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// gatewayConn is the gateway connection shared by the renew, Connect and Calls
// goroutines. A gRPC connection keeps its HTTP/2 transport, and with it the
// client certificate of its TLS handshake, for as long as the transport
// lives; a new identity on disk would otherwise never reach the gateway. So
// each stream or renewal acquires the connection, and a new one is dialed
// when
//
//   - the identity on disk is no longer the one the connection was dialed
//     with (re-enrollment or renewal), or
//   - the gateway refused an RPC on it as Unauthenticated or PermissionDenied
//     (for example a revoked certificate).
//
// The swap is graceful: the superseded connection is closed once its last
// user releases it, so in-flight streams and calls are not dropped by a
// renewal. Redials only happen when a user acquires, which the stream and
// renewal loops already pace with their backoff.
type gatewayConn struct {
	rl   *identity.Reloader
	dial func() (*grpc.ClientConn, error)
	log  hclog.Logger

	mu     sync.Mutex
	cur    *connRef
	redial bool // the gateway refused cur's identity
}

type connRef struct {
	conn  *grpc.ClientConn
	fc    fleetv1.FleetClient
	ident [sha256.Size]byte // leaf certificate the connection was dialed with
	refs  int
	stale bool // superseded; closed when refs reaches 0
}

func newGatewayConn(rl *identity.Reloader, conn *grpc.ClientConn, dial func() (*grpc.ClientConn, error), log hclog.Logger) *gatewayConn {
	g := &gatewayConn{rl: rl, dial: dial, log: log}
	var ident [sha256.Size]byte
	if id, err := rl.Current(); err == nil {
		ident = leafSum(id)
	}
	g.cur = &connRef{conn: conn, fc: fleetv1.NewFleetClient(conn), ident: ident}
	return g
}

func leafSum(id *identity.Identity) [sha256.Size]byte {
	if len(id.Cert.Certificate) == 0 {
		return [sha256.Size]byte{}
	}
	return sha256.Sum256(id.Cert.Certificate[0])
}

// acquire returns the connection to use, replacing it first if the identity
// changed or the gateway refused it. Pair with release.
func (g *gatewayConn) acquire() *connRef {
	id, err := g.rl.Refresh()
	g.mu.Lock()
	defer g.mu.Unlock()
	changed := err == nil && leafSum(id) != g.cur.ident
	if changed || g.redial {
		if conn, derr := g.dial(); derr != nil {
			g.log.Warn("fleet gateway redial failed; keeping the current connection", "error", derr)
		} else {
			reason := "gateway refused the identity"
			if changed {
				reason = "identity changed"
			}
			g.log.Info("fleet gateway connection replaced", "reason", reason)
			old := g.cur
			old.stale = true
			if old.refs == 0 {
				_ = old.conn.Close()
			}
			var ident [sha256.Size]byte
			if err == nil {
				ident = leafSum(id)
			}
			g.cur = &connRef{conn: conn, fc: fleetv1.NewFleetClient(conn), ident: ident}
			g.redial = false
		}
	}
	g.cur.refs++
	return g.cur
}

// release ends a use of r. err is how the use ended: an authentication
// refusal marks r for replacement and re-reads the identity files at once.
func (g *gatewayConn) release(r *connRef, err error) {
	auth := isAuthError(err)
	if auth {
		_ = g.rl.Reload() // the files may have changed within the check interval
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	r.refs--
	if auth && r == g.cur {
		g.redial = true
	}
	if r.stale && r.refs == 0 {
		_ = r.conn.Close()
	}
}

// close closes the current connection. Every user must have released it.
func (g *gatewayConn) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	_ = g.cur.conn.Close()
}

func isAuthError(err error) bool {
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied:
		return true
	}
	return false
}
