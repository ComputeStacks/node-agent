package gateway

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	listenBackoffMin = time.Second
	listenBackoffMax = 30 * time.Second
	revokeChannel    = "fleet_revoke"
)

// Listener receives Postgres NOTIFY messages on a dedicated connection and
// reconnects with backoff when the connection drops. Notifications sent
// while it is disconnected are lost; OnReconnect hooks let subscribers
// re-read state after every (re)LISTEN.
type Listener struct {
	connString string
	log        *slog.Logger

	mu          sync.Mutex
	subs        map[string][]func(payload string)
	onReconnect []func()
	kick        context.CancelFunc // interrupts the wait so new channels get LISTENed
	listening   map[string]bool

	sweeper    *sweeper
	sweepEvery time.Duration // periodic session re-check; <= 0 disables it
}

// NewListener returns a Listener for connString. It subscribes to
// fleet_revoke and closes the sessions authenticated with the revoked
// certificate. Notifications can be lost, so it also re-checks every live
// session's certificate after each (re)LISTEN and every sweepInterval while
// it runs (see sweep.go).
func NewListener(connString string, store *Store, reg *Registry, log *slog.Logger) *Listener {
	l := &Listener{
		connString: connString,
		log:        log,
		subs:       map[string][]func(string){},
		sweeper:    newSweeper(store, reg, log),
		sweepEvery: sweepInterval,
	}
	l.Subscribe(revokeChannel, func(serial string) {
		serial = strings.ToLower(serial)
		closed := reg.CloseSerial(serial)
		for _, ls := range closed {
			log.Info("revoke notification: closed session", "node", ls.NodeID, "stream", ls.Kind,
				"session", ls.ID, "serial", serial)
		}
		if len(closed) == 0 {
			log.Debug("revoke notification: no session holds the serial", "serial", serial)
		}
	})
	l.OnReconnect(func() { go l.sweeper.sweep(context.Background(), "listen") })
	return l
}

// Subscribe calls fn with the payload of every notification on channel.
// fn runs on the listener goroutine and must not block.
func (l *Listener) Subscribe(channel string, fn func(payload string)) {
	l.mu.Lock()
	l.subs[channel] = append(l.subs[channel], fn)
	kick := l.kick
	l.mu.Unlock()
	if kick != nil {
		kick()
	}
}

// OnReconnect calls fn after every successful LISTEN, including the first.
func (l *Listener) OnReconnect(fn func()) {
	l.mu.Lock()
	l.onReconnect = append(l.onReconnect, fn)
	l.mu.Unlock()
}

// Run listens until ctx ends.
func (l *Listener) Run(ctx context.Context) {
	if l.sweeper != nil && l.sweepEvery > 0 {
		go l.sweeper.run(ctx, l.sweepEvery)
	}
	backoff := listenBackoffMin
	for ctx.Err() == nil {
		err := l.session(ctx, func() { backoff = listenBackoffMin })
		if ctx.Err() != nil {
			return
		}
		l.log.Warn("notify listener disconnected", "err", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, listenBackoffMax)
	}
}

// session runs one connection until it fails.
func (l *Listener) session(ctx context.Context, connected func()) error {
	conn, err := pgx.Connect(ctx, connURL(l.connString))
	if err != nil {
		return err
	}
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		conn.Close(c)
	}()
	l.mu.Lock()
	l.listening = map[string]bool{}
	l.mu.Unlock()
	if err := l.listenNew(ctx, conn); err != nil {
		return err
	}
	connected()
	l.mu.Lock()
	hooks := append([]func(){}, l.onReconnect...)
	l.mu.Unlock()
	for _, fn := range hooks {
		fn()
	}
	for {
		wctx, kick := context.WithCancel(ctx)
		l.mu.Lock()
		l.kick = kick
		l.mu.Unlock()
		// A Subscribe between listenNew and here would have no kick to
		// call; catch it before waiting.
		if err := l.listenNew(ctx, conn); err != nil {
			kick()
			return err
		}
		n, err := conn.WaitForNotification(wctx)
		l.mu.Lock()
		l.kick = nil
		l.mu.Unlock()
		kick()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if wctx.Err() != nil && !conn.IsClosed() {
				continue // kicked: LISTEN the new channels
			}
			if wctx.Err() != nil {
				return errors.New("connection closed while subscribing")
			}
			return err
		}
		l.mu.Lock()
		fns := append([]func(string){}, l.subs[n.Channel]...)
		l.mu.Unlock()
		for _, fn := range fns {
			fn(n.Payload)
		}
	}
}

// listenNew issues LISTEN for channels not yet listened on this connection.
func (l *Listener) listenNew(ctx context.Context, conn *pgx.Conn) error {
	l.mu.Lock()
	var todo []string
	for ch := range l.subs {
		if !l.listening[ch] {
			todo = append(todo, ch)
		}
	}
	l.mu.Unlock()
	for _, ch := range todo {
		if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{ch}.Sanitize()); err != nil {
			return err
		}
		l.mu.Lock()
		l.listening[ch] = true
		l.mu.Unlock()
	}
	return nil
}
