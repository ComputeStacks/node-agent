// Package dockercert renews the dockerd TLS server certificate
// (/etc/docker/certs) through the fleet gateway and restarts dockerd to load
// it, when the gateway's policy hands this node's docker certificates to the
// agent. dockerd reads its TLS files only at start, so a renewal is a full
// dockerd restart; the manager restarts only when live-restore is on (so
// containers keep running), in a quiet window, and verifies afterwards that
// every running container survived with the same PID and start time.
package dockercert

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"cs-agent/fleet/identity"
	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"

	"github.com/hashicorp/go-hclog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// DefaultDir is dockerd's TLS directory.
const DefaultDir = "/etc/docker/certs"

// retryAfterKey is the gateway's trailer on a ResourceExhausted Renew.
const retryAfterKey = "retry-after-seconds"

// FleetLink is the part of the fleet client the manager uses.
type FleetLink interface {
	DockerCertsByAgent() bool
	SendDockerCertState(*fleetv1.DockerCertState)
}

// Dialer opens a gateway connection for one Renew; close releases it.
type Dialer func(ctx context.Context) (c fleetv1.FleetClient, close func() error, err error)

// Timing holds the manager's intervals; zero fields take the defaults.
type Timing struct {
	Check          time.Duration // between checks (15m)
	CheckJitter    time.Duration // ± around Check (2m)
	QuietJitter    time.Duration // max random wait inside a quiet window before restarting (10m)
	RenewBefore    time.Duration // renew at this much left (30d)
	HardDeadline   time.Duration // at this much left the quiet window is skipped (7d)
	MinRestartGap  time.Duration // never two restarts closer than this (24h)
	DockerWait     time.Duration // restart command timeout, and then dockerd answer timeout (120s)
	PingEvery      time.Duration // poll while waiting for dockerd (1s)
	VerifyAttempts int           // container comparisons before reporting a mismatch (3)
	VerifySpacing  time.Duration // between comparisons (5s)
	BackoffMin     time.Duration // retry after a failed renewal (15m), doubling
	BackoffMax     time.Duration // cap (6h)
	RetryAfter     time.Duration // ResourceExhausted without a usable trailer (1h)
	Watch          time.Duration // between cheap checks of server.crt on disk (30s)
	Reprobe        time.Duration // between served-certificate probes while it differs from disk (1m)
}

func (t Timing) withDefaults() Timing {
	def := func(p *time.Duration, d time.Duration) {
		if *p <= 0 {
			*p = d
		}
	}
	def(&t.Check, 15*time.Minute)
	def(&t.CheckJitter, 2*time.Minute)
	def(&t.QuietJitter, 10*time.Minute)
	def(&t.RenewBefore, 30*24*time.Hour)
	def(&t.HardDeadline, 7*24*time.Hour)
	def(&t.MinRestartGap, 24*time.Hour)
	def(&t.DockerWait, 120*time.Second)
	def(&t.PingEvery, time.Second)
	def(&t.VerifySpacing, 5*time.Second)
	def(&t.BackoffMin, 15*time.Minute)
	def(&t.BackoffMax, 6*time.Hour)
	def(&t.RetryAfter, time.Hour)
	def(&t.Watch, 30*time.Second)
	def(&t.Reprobe, time.Minute)
	if t.VerifyAttempts <= 0 {
		t.VerifyAttempts = 3
	}
	return t
}

// Deps are the manager's collaborators.
type Deps struct {
	Fleet   FleetLink
	Dial    Dialer
	Docker  Docker
	Quiet   func(ctx context.Context) (quiet bool, why string, err error)
	Restart func(ctx context.Context) error
	// Served returns the leaf dockerd presents on its TLS listener.
	Served func(ctx context.Context) (*x509.Certificate, error)
	Dir    string // default DefaultDir
	Logger hclog.Logger
	Timing Timing
	Now    func() time.Time
	// Jitter returns a random duration in [0, max); default math/rand.
	Jitter func(max time.Duration) time.Duration
}

// Manager renews the dockerd server certificate. Build with New, run with Run.
type Manager struct {
	d   Deps
	t   Timing
	log hclog.Logger

	last         *fleetv1.DockerCertState // last state sent
	liveRestOff  bool                     // last live-restore check refused
	backoffUntil time.Time
	failures     int
	halted       bool
	badDirLogged bool
	servedFor    string            // fingerprint of the on-disk leaf served was probed for
	served       *x509.Certificate // what dockerd presents; nil = not known
	probeLogged  string            // on-disk fingerprint a probe failure was logged for
	probedAt     time.Time         // last served-certificate probe
	diskStat     os.FileInfo       // server.crt as last examined by watch
}

// New returns a manager for d.
func New(d Deps) *Manager {
	if d.Logger == nil {
		d.Logger = hclog.NewNullLogger()
	}
	if d.Dir == "" {
		d.Dir = DefaultDir
	}
	if d.Now == nil {
		d.Now = time.Now
	}
	if d.Jitter == nil {
		d.Jitter = func(max time.Duration) time.Duration {
			if max <= 0 {
				return 0
			}
			return rand.N(max)
		}
	}
	return &Manager{d: d, t: d.Timing.withDefaults(), log: d.Logger.Named("dockercert")}
}

// Run checks at start and every Check ± CheckJitter until ctx ends or the
// manager halts after a failed restart. Between checks it watches every Watch
// for a changed certificate on disk or in dockerd (see watch).
func (m *Manager) Run(ctx context.Context) {
	for {
		m.step(ctx)
		if m.halted {
			m.log.Error("docker certificate manager stopped after a failed dockerd restart; it stays off until the agent restarts")
			return
		}
		next := time.Now().Add(m.t.Check - m.t.CheckJitter + m.d.Jitter(2*m.t.CheckJitter+1))
		for {
			left := time.Until(next)
			if !sleep(ctx, min(left, m.t.Watch)) {
				return
			}
			if left <= m.t.Watch {
				break
			}
			m.watch(ctx)
		}
	}
}

// watch notices, between checks, certificates someone else installed (an
// operator's rollback to Vault, with dockerd restarted now or later) and
// reports what dockerd serves soon after it changes. It only observes and
// reports: it never writes files or restarts dockerd, whatever the switch.
//
// A changed server.crt (stat) is read and, if it is a different certificate
// than the one last probed for, probed once. While the certificate dockerd
// serves differs from the one on disk, dockerd is probed again every Reprobe
// until it serves the disk certificate; when the two match nothing is probed.
func (m *Manager) watch(ctx context.Context) {
	if fi, err := os.Stat(filepath.Join(m.d.Dir, certFile)); err == nil && !sameStat(m.diskStat, fi) {
		// Unreadable or half-written (a mismatched key) is left for the
		// next tick or step: the stat is recorded only once it reads.
		if disk, err := readCurrent(m.d.Dir); err == nil {
			m.diskStat = fi
			if fingerprint(disk) != m.servedFor {
				m.log.Info("dockerd TLS certificate changed on disk", "issuer", issuerOf(disk), "not_after", disk.NotAfter.UTC().Format(time.RFC3339))
				m.reportCurrent(ctx, disk)
				return
			}
		}
	}
	if m.served == nil || fingerprint(m.served) == m.servedFor || m.d.Now().Sub(m.probedAt) < m.t.Reprobe {
		return
	}
	served, err := m.probe(ctx)
	if err != nil {
		// Likely dockerd restarting; keep the last seen certificate.
		m.log.Debug("cannot read the certificate dockerd serves", "error", err)
		return
	}
	if fingerprint(served) == fingerprint(m.served) {
		return
	}
	disk, err := readCurrent(m.d.Dir)
	if err != nil || fingerprint(disk) != m.servedFor {
		return // disk moved meanwhile: the next tick probes for it
	}
	m.served = served
	m.log.Info("dockerd now serves a different TLS certificate", "served_issuer", issuerOf(served),
		"served_not_after", served.NotAfter.UTC().Format(time.RFC3339), "matches_disk", fingerprint(served) == m.servedFor)
	m.reportCurrent(ctx, disk)
}

func sameStat(a, b os.FileInfo) bool {
	return a != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// stateFor is the state to report for leaf: the stored restart outcome when
// it is for this certificate, and never verified while live-restore is off.
func (m *Manager) stateFor(leaf *x509.Certificate) *fleetv1.DockerCertState {
	s := &fleetv1.DockerCertState{NotAfterUnix: leaf.NotAfter.Unix(), Issuer: issuerOf(leaf)}
	if r, ok := readRecord(m.d.Dir); ok && r.Fingerprint == fingerprint(leaf) {
		s.RestartedAtUnix, s.Verified = r.RestartedAt, r.Verified
	}
	if m.liveRestOff {
		s.Verified = false
	}
	return s
}

// probe asks dockerd for the certificate it presents.
func (m *Manager) probe(ctx context.Context) (*x509.Certificate, error) {
	if m.d.Served == nil {
		return nil, errors.New("no served-certificate probe configured")
	}
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	m.probedAt = m.d.Now()
	return m.d.Served(pctx)
}

// reportCurrent reports what dockerd serves, probing once per on-disk leaf
// (each probe is a refused handshake in dockerd's log). The controller picks
// its client certificate from the reported issuer, so "fleet" is reported
// only when dockerd is seen presenting a fleet certificate. While the served
// certificate is unknown, a fleet leaf on disk is not reported at all.
func (m *Manager) reportCurrent(ctx context.Context, disk *x509.Certificate) {
	fp := fingerprint(disk)
	if m.servedFor != fp || m.served == nil {
		m.servedFor, m.served = fp, nil
		served, err := m.probe(ctx)
		if err != nil {
			if m.probeLogged != fp {
				m.log.Warn("cannot read the certificate dockerd serves", "error", err)
				m.probeLogged = fp
			}
		} else {
			m.served = served
			if fingerprint(served) != fp {
				m.log.Error("dockerd serves a different certificate than the one in its TLS directory (it loads them only at start)",
					"served_issuer", issuerOf(served), "served_not_after", served.NotAfter.UTC().Format(time.RFC3339),
					"disk_issuer", issuerOf(disk), "disk_not_after", disk.NotAfter.UTC().Format(time.RFC3339))
			}
		}
	}
	switch {
	case m.served != nil:
		s := m.stateFor(m.served)
		if fingerprint(m.served) != fp {
			s.Verified = false
		}
		m.report(s)
	case issuerOf(disk) != IssuerFleet:
		s := m.stateFor(disk)
		s.Verified = false
		m.report(s)
	}
}

func (m *Manager) report(s *fleetv1.DockerCertState) {
	if m.last != nil && proto.Equal(m.last, s) {
		return
	}
	m.last = s
	m.d.Fleet.SendDockerCertState(s)
}

// step is one check. It reports the current state, then renews and restarts
// dockerd only when every precondition holds.
func (m *Manager) step(ctx context.Context) {
	cur, err := readCurrent(m.d.Dir)
	if err != nil {
		if !m.badDirLogged {
			m.log.Error("dockerd TLS files unusable; not managing them", "dir", m.d.Dir, "error", err)
			m.badDirLogged = true
		}
		return
	}
	m.badDirLogged = false
	// Re-send even an unchanged state every check: the gateway may have
	// failed to store the last one.
	m.last = nil
	m.reportCurrent(ctx, cur)

	if !m.d.Fleet.DockerCertsByAgent() {
		return
	}
	now := m.d.Now()
	left := cur.NotAfter.Sub(now)
	migrate := issuerOf(cur) != IssuerFleet
	if !migrate && left > m.t.RenewBefore {
		return
	}
	if now.Before(m.backoffUntil) {
		return
	}
	if r, ok := readRecord(m.d.Dir); ok && r.RestartedAt > 0 {
		if since := now.Sub(time.Unix(r.RestartedAt, 0)); since < m.t.MinRestartGap {
			m.log.Info("docker certificate renewal due, but dockerd was restarted recently; waiting", "since", since.Round(time.Second))
			return
		}
	}
	hard := left <= m.t.HardDeadline
	log := m.log.With("issuer", issuerOf(cur), "not_after", cur.NotAfter.UTC().Format(time.RFC3339), "hard_deadline", hard)

	if !m.preconditions(ctx, cur, log, hard) {
		return
	}
	if j := m.d.Jitter(m.t.QuietJitter); j > 0 {
		log.Info("docker certificate renewal: quiet window found; restarting after jitter", "jitter", j.Round(time.Second))
		if !sleep(ctx, j) {
			return
		}
		if !m.d.Fleet.DockerCertsByAgent() || !m.preconditions(ctx, cur, log, hard) {
			return
		}
	}
	m.renew(ctx, cur, log, hard)
}

// preconditions checks live-restore (always) and the quiet window (unless
// hard). It reports a live-restore refusal.
func (m *Manager) preconditions(ctx context.Context, cur *x509.Certificate, log hclog.Logger, hard bool) bool {
	if !m.liveRestoreOK(ctx, cur, log) {
		return false
	}
	if hard {
		return true
	}
	quiet, why, err := m.d.Quiet(ctx)
	switch {
	case err != nil:
		log.Warn("docker certificate renewal: cannot tell whether the node is quiet; waiting", "error", err)
		return false
	case !quiet:
		log.Info("docker certificate renewal waiting for a quiet window", "reason", why)
		return false
	}
	return true
}

func (m *Manager) liveRestoreOK(ctx context.Context, cur *x509.Certificate, log hclog.Logger) bool {
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	on, err := m.d.Docker.LiveRestoreEnabled(qctx)
	cancel()
	if err != nil {
		log.Warn("docker certificate renewal: docker info failed; not restarting", "error", err)
		return false
	}
	if !on {
		log.Error("docker certificate renewal REFUSED: dockerd live-restore is not enabled, so a restart would stop every container; enable live-restore in daemon.json")
		m.liveRestOff = true
		m.reportCurrent(ctx, cur)
		return false
	}
	if m.liveRestOff {
		m.liveRestOff = false
		m.reportCurrent(ctx, cur)
	}
	return true
}

func (m *Manager) fail(log hclog.Logger, msg string, err error) {
	m.failures++
	d := m.t.BackoffMin << min(m.failures-1, 20)
	if d <= 0 || d > m.t.BackoffMax {
		d = m.t.BackoffMax
	}
	m.backoffUntil = m.d.Now().Add(d)
	log.Error(msg, "error", err, "retry_in", d)
}

// renew gets a certificate from the gateway, installs it and restarts dockerd.
func (m *Manager) renew(ctx context.Context, cur *x509.Certificate, log hclog.Logger, hard bool) {
	keyPEM, csrDER, err := identity.NewKeyAndCSR()
	if err != nil {
		m.fail(log, "docker certificate renewal: key generation failed", err)
		return
	}
	key, err := pki.ParseKeyPEM(keyPEM)
	if err != nil {
		m.fail(log, "docker certificate renewal: key parse failed", err)
		return
	}
	resp, err := m.callRenew(ctx, csrDER)
	if err != nil {
		switch status.Code(err) {
		case codes.FailedPrecondition:
			// The switch is off at the gateway even if the last HelloAck
			// said otherwise; don't ask again before RetryAfter.
			m.backoffUntil = m.d.Now().Add(m.t.RetryAfter)
			log.Info("gateway does not issue docker certificates to this node; not renewing", "error", err)
		case codes.ResourceExhausted:
			wait := m.t.RetryAfter
			if ra, ok := retryAfter(err); ok {
				wait = ra
			}
			m.backoffUntil = m.d.Now().Add(wait)
			log.Info("docker certificate issuance is paced by the gateway; retrying later", "retry_in", wait)
		default:
			if ctx.Err() == nil {
				m.fail(log, "docker certificate renewal: Renew failed", err)
			}
		}
		return
	}
	v, err := validate(resp.GetCertChainPem(), resp.GetCaPem(), key.Public(), cur, m.d.Now(), m.t.RenewBefore)
	if err != nil {
		m.fail(log, "docker certificate renewal: gateway response rejected; nothing installed", err)
		return
	}
	m.restart(ctx, keyPEM, v, log, hard)
}

// renewErr carries the retry-after trailer with the RPC error.
type renewErr struct {
	error
	retryAfter time.Duration
}

func (e *renewErr) Unwrap() error { return e.error }

// GRPCStatus keeps status.Code working on the wrapped error.
func (e *renewErr) GRPCStatus() *status.Status { s, _ := status.FromError(e.error); return s }

func retryAfter(err error) (time.Duration, bool) {
	var re *renewErr
	if errors.As(err, &re) && re.retryAfter > 0 {
		return re.retryAfter, true
	}
	return 0, false
}

func (m *Manager) callRenew(ctx context.Context, csrDER []byte) (*fleetv1.RenewResponse, error) {
	c, closeFn, err := m.d.Dial(ctx)
	if err != nil {
		return nil, err
	}
	defer closeFn()
	rctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var trailer metadata.MD
	resp, err := c.Renew(rctx, &fleetv1.RenewRequest{Kind: fleetv1.RenewRequest_DOCKER_SERVER, CsrDer: csrDER}, grpc.Trailer(&trailer))
	if err != nil {
		re := &renewErr{error: err}
		if v := trailer.Get(retryAfterKey); len(v) > 0 {
			if n, perr := strconv.ParseInt(v[0], 10, 64); perr == nil && n > 0 {
				re.retryAfter = time.Duration(n) * time.Second
			}
		}
		return nil, re
	}
	return resp, nil
}

// restart installs v, restarts dockerd and verifies the containers. Past the
// install it runs to completion even when ctx ends.
func (m *Manager) restart(ctx context.Context, keyPEM []byte, v *validated, log hclog.Logger, hard bool) {
	// Last checks right before touching anything: the switch, live-restore,
	// and (unless at the hard deadline) the quiet window, since Renew took time.
	cur, err := readCurrent(m.d.Dir)
	if err != nil {
		m.fail(log, "docker certificate renewal: current files changed or unusable; nothing installed", err)
		return
	}
	if !m.d.Fleet.DockerCertsByAgent() || !m.preconditions(ctx, cur, log, hard) {
		return
	}
	sctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	before, err := m.d.Docker.Running(sctx)
	cancel()
	if err != nil {
		m.fail(log, "docker certificate renewal: cannot list containers before the restart; nothing installed", err)
		return
	}

	ctx = context.WithoutCancel(ctx)
	if err := install(m.d.Dir, keyPEM, v); err != nil {
		if rerr := restorePrev(m.d.Dir); rerr != nil {
			m.halted = true
			log.Error("docker certificate install failed AND restoring the previous files failed; dockerd was not restarted, but the files on disk need attention before its next start", "error", err, "restore_error", rerr)
			return
		}
		m.fail(log, "docker certificate install failed; previous files restored, dockerd not restarted", err)
		return
	}

	log.Warn("restarting dockerd to load the renewed TLS certificate (live-restore on)", "containers", len(before), "new_not_after", v.leaf.NotAfter.UTC().Format(time.RFC3339))
	restartedAt := m.d.Now()
	rerr := m.runRestart(ctx)
	if perr := m.waitDocker(ctx); perr != nil {
		m.rollback(ctx, log, restartedAt, rerr, perr)
		return
	}

	// The controller switches its client certificate on issuer "fleet":
	// report it only when dockerd is seen serving the new leaf.
	served, serr := m.probeServed(ctx)
	switch {
	case serr != nil:
		// Unknown what dockerd loaded: keep reporting the previous
		// certificate, so the controller does not switch. Files stay.
		m.halted = true
		m.finish(log, cur, nil, restartedAt, false)
		log.Error("dockerd restarted but the certificate it serves could not be read; reporting the previous certificate, not verified, not retrying until the agent restarts", "error", serr, "restart_error", rerr)
		return
	case fingerprint(served) != fingerprint(v.leaf):
		// dockerd did not load the new files: put the previous ones back so
		// disk matches what is served. No second restart.
		m.halted = true
		if err := restorePrev(m.d.Dir); err != nil {
			log.Error("restoring the previous dockerd certificates FAILED", "error", err)
		}
		m.finish(log, served, served, restartedAt, false)
		log.Error("dockerd restarted but does NOT serve the renewed certificate; previous files restored, not verified, not retrying until the agent restarts",
			"served_issuer", issuerOf(served), "served_not_after", served.NotAfter.UTC().Format(time.RFC3339), "restart_error", rerr)
		return
	case rerr != nil:
		// Serves the new certificate, but the restart reported failure.
		// Never restart again on a guess.
		m.halted = true
		m.finish(log, v.leaf, served, restartedAt, false)
		log.Error("dockerd restart command failed, though dockerd serves the renewed certificate; not verified, not retrying until the agent restarts", "error", rerr)
		return
	}

	verified, diffs, others := m.verify(ctx, before)
	m.failures = 0
	m.finish(log, v.leaf, served, restartedAt, verified)
	if len(others) > 0 {
		log.Info("containers not deployed by the controller changed across the restart (host services restarted by their own units)", "differences", others)
	}
	if verified {
		log.Info("dockerd restarted with the renewed certificate; all controller-deployed containers unchanged", "containers", len(before))
		return
	}
	log.Error("dockerd restarted with the renewed certificate, but running containers CHANGED across the restart", "differences", diffs)
}

func (m *Manager) runRestart(ctx context.Context) error {
	rctx, cancel := context.WithTimeout(ctx, m.t.DockerWait)
	defer cancel()
	return m.d.Restart(rctx)
}

// waitDocker polls Ping until dockerd answers or DockerWait passes.
func (m *Manager) waitDocker(ctx context.Context) error {
	deadline := time.Now().Add(m.t.DockerWait)
	var err error
	for {
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err = m.d.Docker.Ping(pctx)
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().Add(m.t.PingEvery).After(deadline) {
			return fmt.Errorf("dockerd did not answer within %s: %w", m.t.DockerWait, err)
		}
		time.Sleep(m.t.PingEvery)
	}
}

// rollback restores the previous files after dockerd failed to come back,
// restarts it once more and stops the manager.
func (m *Manager) rollback(ctx context.Context, log hclog.Logger, restartedAt time.Time, rerr, perr error) {
	m.halted = true
	log.Error("DOCKERD DID NOT COME BACK after the certificate restart; restoring the previous certificates and restarting it again", "restart_error", rerr, "error", perr)
	if err := restorePrev(m.d.Dir); err != nil {
		log.Error("restoring the previous dockerd certificates FAILED; dockerd needs manual attention", "error", err)
	}
	err2 := m.runRestart(ctx)
	perr2 := m.waitDocker(ctx)
	if perr2 != nil {
		log.Error("DOCKERD IS STILL DOWN after restoring the previous certificates; manual attention needed", "restart_error", err2, "error", perr2)
	} else {
		log.Warn("dockerd answers again with the previous certificates", "restart_error", err2)
	}
	if served, err := m.probe(ctx); err == nil {
		m.finish(log, served, served, restartedAt, false)
	} else if prev, err := readCurrent(m.d.Dir); err == nil {
		m.finish(log, prev, nil, restartedAt, false)
	}
}

// probeServed reads the served certificate, retrying while dockerd's TLS
// listener comes up.
func (m *Manager) probeServed(ctx context.Context) (*x509.Certificate, error) {
	var err error
	for i := 0; i < m.t.VerifyAttempts; i++ {
		if i > 0 {
			time.Sleep(m.t.VerifySpacing)
		}
		var c *x509.Certificate
		if c, err = m.probe(ctx); err == nil {
			return c, nil
		}
	}
	return nil, err
}

// finish records and reports the outcome of a restart for leaf; served is
// what dockerd was seen presenting (nil if unknown).
func (m *Manager) finish(log hclog.Logger, leaf, served *x509.Certificate, restartedAt time.Time, verified bool) {
	if disk, err := readCurrent(m.d.Dir); err == nil && served != nil {
		m.servedFor, m.served = fingerprint(disk), served
	} else {
		m.servedFor, m.served = "", nil
	}
	if err := writeRecord(m.d.Dir, record{Fingerprint: fingerprint(leaf), RestartedAt: restartedAt.Unix(), Verified: verified}); err != nil {
		log.Warn("could not record the dockerd restart outcome", "error", err)
	}
	m.report(&fleetv1.DockerCertState{
		NotAfterUnix:    leaf.NotAfter.Unix(),
		Issuer:          issuerOf(leaf),
		RestartedAtUnix: restartedAt.Unix(),
		Verified:        verified,
	})
}

// verify compares the running containers with before, a few times so a slow
// listing settles; any PID or start-time change is permanent and reported.
// Only controller-deployed containers decide the result; changes to the
// others are returned separately for the log.
func (m *Manager) verify(ctx context.Context, before map[string]Container) (bool, []string, []string) {
	var diffs, others []string
	for i := 0; i < m.t.VerifyAttempts; i++ {
		if i > 0 {
			time.Sleep(m.t.VerifySpacing)
		}
		sctx, cancel := context.WithTimeout(ctx, 60*time.Second)
		after, err := m.d.Docker.Running(sctx)
		cancel()
		if err != nil {
			diffs = []string{"cannot list containers after the restart: " + err.Error()}
			continue
		}
		if diffs, others = diff(before, after); len(diffs) == 0 {
			return true, nil, others
		}
	}
	return false, diffs, others
}

// diff lists the changes between before and after: managed for containers
// carrying ManagedLabel, others for the rest.
func diff(before, after map[string]Container) (managed, others []string) {
	add := func(c Container, msg string) {
		if c.Managed {
			managed = append(managed, msg)
		} else {
			others = append(others, msg)
		}
	}
	for id, b := range before {
		a, ok := after[id]
		switch {
		case !ok:
			add(b, fmt.Sprintf("%s: no longer running", short(id)))
		case a != b:
			add(b, fmt.Sprintf("%s: pid %d->%d, started %s->%s", short(id), b.Pid, a.Pid, b.StartedAt, a.StartedAt))
		}
	}
	for id, a := range after {
		if _, ok := before[id]; !ok {
			add(a, fmt.Sprintf("%s: started during the restart", short(id)))
		}
	}
	sort.Strings(managed)
	sort.Strings(others)
	return managed, others
}

func short(id string) string {
	if len(id) > 12 {
		return id[:12]
	}
	return id
}
