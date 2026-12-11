// Package client is the agent side of the fleet gateway channel: the Connect
// stream (changelog batches up, acks and policy down, heartbeats) and the Calls
// stream (controller requests served by the in-process admin handler), plus
// node identity renewal. It is inert while no gateway address is configured
// and waits, without a restart, for the node to be enrolled.
package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"cs-agent/fleet/identity"
	fleetv1 "cs-agent/proto/fleet/v1"
	"cs-agent/store"

	"github.com/hashicorp/go-hclog"
	"google.golang.org/grpc"
)

// Store is the slice of the control store the client reads and writes.
type Store interface {
	ChangelogPage(ctx context.Context, since int64, entityType string, limit int, showMaintenance bool) ([]store.ChangelogEntry, int64, error)
	InstanceID(ctx context.Context) (string, error)
	RecordAdvertisedServe(ctx context.Context, highWater, now int64) error
	SetChangelogAcked(ctx context.Context, seq int64) error
	GetChangelogAcked(ctx context.Context) (int64, error)
}

// DefaultDockerSocket is the local dockerd API socket used by the heartbeat.
const DefaultDockerSocket = "/var/run/docker.sock"

// Deps are the client's collaborators and settings.
type Deps struct {
	Store    Store
	Identity *identity.Store
	// Reloader serves the client certificate; one is created when nil.
	Reloader *identity.Reloader
	// Admin serves Calls requests that pass the allow-list
	// (httpapi.Server.AdminHandler).
	Admin        http.Handler
	AgentVersion string

	// Address is the gateway host:port; empty disables the client.
	Address string
	// ServerName is the TLS name to verify; empty = host of Address.
	ServerName string
	// DockerSocket is the dockerd socket the heartbeat pings
	// (DefaultDockerSocket when empty).
	DockerSocket string

	Logger hclog.Logger
	// Timing overrides the default intervals (zero fields keep the defaults).
	Timing Timing
}

// Timing holds the client's intervals. Tests shorten them.
type Timing struct {
	EnrollCheck     time.Duration // re-check for an identity while not enrolled (60s)
	BackoffMin      time.Duration // stream reconnect backoff base (1s)
	BackoffMax      time.Duration // stream reconnect backoff cap (60s)
	HealthyAfter    time.Duration // a stream up this long resets the backoff (60s)
	Poll            time.Duration // changelog poll while caught up (1s)
	Heartbeat       time.Duration // heartbeat interval (15s)
	DockerTimeout   time.Duration // dockerd /_ping timeout (3s)
	AdvertiseEvery  time.Duration // refresh the advertised serve while idle (30s)
	RenewCheck      time.Duration // identity renewal check (1h)
	RenewBackoffMin time.Duration // renewal retry backoff base (30s)
	RenewBackoffMax time.Duration // renewal retry backoff cap (30m)
	CallTimeout     time.Duration // call deadline when the request carries none (60s)
}

func (t Timing) withDefaults() Timing {
	def := func(v *time.Duration, d time.Duration) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&t.EnrollCheck, 60*time.Second)
	def(&t.BackoffMin, time.Second)
	def(&t.BackoffMax, 60*time.Second)
	def(&t.HealthyAfter, 60*time.Second)
	def(&t.Poll, time.Second)
	def(&t.Heartbeat, 15*time.Second)
	def(&t.DockerTimeout, 3*time.Second)
	def(&t.AdvertiseEvery, 30*time.Second)
	def(&t.RenewCheck, time.Hour)
	def(&t.RenewBackoffMin, 30*time.Second)
	def(&t.RenewBackoffMax, 30*time.Minute)
	def(&t.CallTimeout, 60*time.Second)
	return t
}

// Protocol limits.
const (
	batchLimit     = 500 // entries per ChangeBatch
	maxUnacked     = 2   // ChangeBatches sent but not yet ingested
	callWorkers    = 8   // concurrent Calls requests
	helloScanPages = 50  // pages scanned for Hello.high_water
)

// Client runs the fleet streams. Build with New, run with Run.
type Client struct {
	d   Deps
	t   Timing
	log hclog.Logger
	rl  *identity.Reloader

	mu            sync.Mutex
	certsByAgent  bool
	pendingCert   *fleetv1.DockerCertState
	certNotify    chan struct{}
	allow         *allowList
	dockerChecker *dockerChecker
}

// New returns a client for d. It does nothing until Run.
func New(d Deps) *Client {
	if d.Logger == nil {
		d.Logger = hclog.NewNullLogger()
	}
	if d.DockerSocket == "" {
		d.DockerSocket = DefaultDockerSocket
	}
	rl := d.Reloader
	if rl == nil && d.Identity != nil {
		rl = identity.NewReloader(d.Identity)
	}
	t := d.Timing.withDefaults()
	return &Client{
		d:             d,
		t:             t,
		log:           d.Logger.Named("fleet"),
		rl:            rl,
		certNotify:    make(chan struct{}, 1),
		allow:         newAllowList(),
		dockerChecker: newDockerChecker(d.DockerSocket, t.DockerTimeout),
	}
}

// Run is New(d).Run(ctx).
func Run(ctx context.Context, d Deps) error { return New(d).Run(ctx) }

// DockerCertsByAgent reports whether the gateway's latest policy lets this
// agent manage the dockerd server certificates.
func (c *Client) DockerCertsByAgent() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.certsByAgent
}

// SendDockerCertState queues s for the Connect stream: it is sent on the
// current stream, or the next one if none is up. Only the latest queued state
// is kept.
func (c *Client) SendDockerCertState(s *fleetv1.DockerCertState) {
	c.mu.Lock()
	c.pendingCert = s
	c.mu.Unlock()
	select {
	case c.certNotify <- struct{}{}:
	default:
	}
}

func (c *Client) takePendingCert() *fleetv1.DockerCertState {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.pendingCert
	c.pendingCert = nil
	return s
}

// requeueCert puts s back unless a newer state was queued meanwhile.
func (c *Client) requeueCert(s *fleetv1.DockerCertState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pendingCert == nil {
		c.pendingCert = s
	}
}

// Run blocks until ctx is done. It returns nil immediately when no gateway
// address is configured.
func (c *Client) Run(ctx context.Context) error {
	if c.d.Address == "" {
		return nil
	}
	if c.d.Store == nil || c.d.Identity == nil || c.d.Admin == nil {
		return errors.New("fleet client: Store, Identity and Admin are required")
	}
	conn := c.waitEnrolled(ctx)
	if conn == nil {
		return nil // ctx done
	}
	gc := newGatewayConn(c.rl, conn, func() (*grpc.ClientConn, error) {
		return identity.Dial(ctx, c.d.Address, c.d.ServerName, c.d.Identity, c.rl, true)
	}, c.log)
	defer gc.close()

	var wg sync.WaitGroup
	wg.Add(3)
	go func() { defer wg.Done(); c.renewLoop(ctx, gc) }()
	go func() { defer wg.Done(); c.streamLoop(ctx, "connect", gc, c.connectOnce) }()
	go func() { defer wg.Done(); c.streamLoop(ctx, "calls", gc, c.callsOnce) }()
	wg.Wait()
	return nil
}

// waitEnrolled loads the identity and dials the gateway, retrying every
// EnrollCheck until both succeed. It returns nil when ctx ends first.
func (c *Client) waitEnrolled(ctx context.Context) *grpc.ClientConn {
	logged := false
	for {
		conn, err := c.tryDial(ctx)
		if err == nil {
			c.log.Info("fleet identity loaded", "gateway", c.d.Address)
			return conn
		}
		switch {
		case errors.Is(err, identity.ErrNotEnrolled):
			if !logged {
				c.log.Info("node is not enrolled in the fleet; waiting", "check_every", c.t.EnrollCheck.String())
				logged = true
			}
		default:
			c.log.Warn("fleet identity unusable; waiting", "error", err)
		}
		if !sleepCtx(ctx, c.t.EnrollCheck) {
			return nil
		}
	}
}

func (c *Client) tryDial(ctx context.Context) (*grpc.ClientConn, error) {
	if _, err := c.d.Identity.Load(); err != nil {
		return nil, err
	}
	if err := c.rl.Reload(); err != nil {
		return nil, err
	}
	return identity.Dial(ctx, c.d.Address, c.d.ServerName, c.d.Identity, c.rl, true)
}

// streamLoop runs once until ctx ends, reconnecting with exponential backoff
// and full jitter. once returns when its stream ends, with the time the
// stream became healthy (zero if it never did); a stream healthy for
// HealthyAfter resets the backoff. Each attempt acquires the gateway
// connection, which is replaced when the identity changed or the gateway
// refused it.
func (c *Client) streamLoop(ctx context.Context, name string, gc *gatewayConn, once func(context.Context, fleetv1.FleetClient) (time.Time, error)) {
	attempt := 0
	for ctx.Err() == nil {
		ref := gc.acquire()
		healthySince, err := once(ctx, ref.fc)
		gc.release(ref, err)
		if ctx.Err() != nil {
			return
		}
		if !healthySince.IsZero() && time.Since(healthySince) >= c.t.HealthyAfter {
			attempt = 0
		}
		d := backoff(attempt, c.t.BackoffMin, c.t.BackoffMax)
		attempt++
		c.log.Warn("fleet stream ended; reconnecting", "stream", name, "error", err, "retry_in", d.String())
		if !sleepCtx(ctx, d) {
			return
		}
	}
}

// renewLoop renews the node identity at start and every RenewCheck once it
// needs renewal, retrying failures with backoff. A failed renewal leaves the
// current certificate in service until it expires.
func (c *Client) renewLoop(ctx context.Context, gc *gatewayConn) {
	attempt := 0
	for {
		wait := c.t.RenewCheck
		id, err := c.rl.Current()
		if err == nil && identity.NeedsRenewal(id, time.Now()) {
			ref := gc.acquire()
			err := identity.RenewIdentity(ctx, ref.fc, c.d.Identity, c.rl)
			gc.release(ref, err)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				wait = backoff(attempt, c.t.RenewBackoffMin, c.t.RenewBackoffMax)
				attempt++
				c.log.Warn("fleet identity renewal failed; the current certificate stays in use", "error", err, "not_after", id.NotAfter, "retry_in", wait.String())
			} else {
				attempt = 0
				if nid, err := c.rl.Current(); err == nil {
					c.log.Info("fleet identity renewed", "not_after", nid.NotAfter)
				}
			}
		} else if err != nil {
			c.log.Warn("fleet identity unavailable for renewal check", "error", err)
		}
		if !sleepCtx(ctx, wait) {
			return
		}
	}
}

// backoff is full-jitter exponential backoff: uniform in [0, min(max, base*2^attempt)].
func backoff(attempt int, base, max time.Duration) time.Duration {
	ceil := base
	for i := 0; i < attempt && ceil < max; i++ {
		ceil *= 2
	}
	if ceil > max {
		ceil = max
	}
	return time.Duration(rand.Int64N(int64(ceil) + 1))
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
