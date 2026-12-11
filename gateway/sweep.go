package gateway

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

const (
	// sweepInterval is how often every live session's certificate is
	// re-checked, independent of fleet_revoke notifications.
	sweepInterval = time.Minute
	sweepTimeout  = 10 * time.Second
)

// Reasons a sweep closes a session.
const (
	staleUnrecorded = "certificate not recorded"
	staleRevoked    = "certificate revoked"
	staleExpired    = "certificate expired"
)

// serialChecker reads certificate revocation state; *Store implements it.
type serialChecker interface {
	SerialsRevoked(ctx context.Context, serials []string) (map[string]bool, error)
}

// sweeper re-checks the certificate of every live session and closes the
// sessions the handshake would now refuse. fleet_revoke notifications are
// the fast path; this catches the ones lost while the listener was
// disconnected, and certificates that expired mid-session.
type sweeper struct {
	store serialChecker
	reg   *Registry
	log   *slog.Logger
	now   func() time.Time

	mu sync.Mutex // one sweep at a time
}

func newSweeper(store serialChecker, reg *Registry, log *slog.Logger) *sweeper {
	return &sweeper{store: store, reg: reg, log: log, now: time.Now}
}

// run sweeps every interval until ctx ends.
func (w *sweeper) run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.sweep(ctx, "periodic")
		}
	}
}

// sweep checks every live session in one query and closes those whose
// certificate is revoked, not recorded, or expired. It returns the sessions
// it closed. The registry is only snapshotted, never locked across the
// query; a session replaced after the snapshot is left alone, since
// CloseSession matches the session ID.
//
// If the query fails, the sweep logs and closes nothing: a database blip
// must not drop the whole fleet. The next sweep retries.
func (w *sweeper) sweep(ctx context.Context, trigger string) []staleSession {
	w.mu.Lock()
	defer w.mu.Unlock()
	live := w.reg.Sessions()
	if len(live) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, sweepTimeout)
	defer cancel()
	revoked, err := w.store.SerialsRevoked(ctx, sessionSerials(live))
	if err != nil {
		w.log.Error("session sweep: revocation check failed; no sessions closed",
			"trigger", trigger, "sessions", len(live), "err", err)
		return nil
	}
	var closed []staleSession
	for _, st := range staleSessions(live, revoked, w.now()) {
		if !w.reg.CloseSession(st.LiveSession) {
			continue // already gone or replaced
		}
		level := slog.LevelWarn
		if st.reason == staleExpired {
			// Expected once per certificate lifetime: after a renewal the
			// agent keeps its open streams on the old certificate until it
			// expires, then reconnects with the new one.
			level = slog.LevelInfo
		}
		w.log.Log(ctx, level, "session sweep: closed session", "trigger", trigger, "node", st.NodeID,
			"stream", st.Kind, "session", st.ID, "serial", st.Cert.Serial, "reason", st.reason)
		closed = append(closed, st)
	}
	return closed
}

type staleSession struct {
	LiveSession
	reason string
}

// sessionSerials returns the distinct serials of sessions.
func sessionSerials(sessions []LiveSession) []string {
	seen := make(map[string]bool, len(sessions))
	out := make([]string, 0, len(sessions))
	for _, s := range sessions {
		if !seen[s.Cert.Serial] {
			seen[s.Cert.Serial] = true
			out = append(out, s.Cert.Serial)
		}
	}
	return out
}

// staleSessions returns the sessions to close given the revocation state of
// their serials (a serial absent from revoked was never recorded, which the
// handshake treats as revoked) and the current time. Expiry uses the
// session certificate's own NotAfter, the bound the TLS handshake enforces;
// a zero NotAfter is not checked.
func staleSessions(sessions []LiveSession, revoked map[string]bool, now time.Time) []staleSession {
	var out []staleSession
	for _, s := range sessions {
		rev, recorded := revoked[s.Cert.Serial]
		var reason string
		switch {
		case !recorded:
			reason = staleUnrecorded
		case rev:
			reason = staleRevoked
		case !s.Cert.NotAfter.IsZero() && now.After(s.Cert.NotAfter):
			reason = staleExpired
		default:
			continue
		}
		out = append(out, staleSession{LiveSession: s, reason: reason})
	}
	return out
}
