// Package diskusage measures the writable layer of each container on nodes
// that use Docker's containerd image store and exposes the result as
// Prometheus metrics.
package diskusage

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
)

// ErrNotFound is returned by a Measurer when the snapshot no longer exists.
var ErrNotFound = errors.New("diskusage: snapshot not found")

const measureTimeout = 60 * time.Second

// Container is the identity of one container.
type Container struct{ ID, Name, ServiceID, DeploymentID string }

// Lister lists all containers, running or not.
type Lister interface {
	Containers(ctx context.Context) ([]Container, error)
}

// Detector reports whether the node uses a containerd snapshotter and its name.
type Detector interface {
	Snapshotter(ctx context.Context) (name string, supported bool, err error)
}

// Measurer returns the usage of one snapshot. A missing snapshot must
// satisfy errors.Is(err, ErrNotFound).
type Measurer interface {
	Usage(ctx context.Context, snapshotter, key string) (bytes, inodes int64, err error)
}

// Sample is one cached measurement.
type Sample struct {
	Container
	Bytes, Inodes int64
	MeasuredAt    time.Time
}

// Health describes the scanner itself.
type Health struct {
	Supported      bool
	LastCompleted  time.Time
	Errors         uint64
	MeasureSeconds float64
}

// Scanner measures containers one at a time, paced over one interval.
type Scanner struct {
	detector Detector
	lister   Lister
	measurer Measurer
	interval time.Duration
	logger   hclog.Logger

	now   func() time.Time
	sleep func(ctx context.Context, d time.Duration) error

	mu        sync.Mutex
	cache     map[string]Sample
	health    Health
	stateSeen bool // a supported/unsupported state has been logged
	first     chan struct{}
	firstOnce sync.Once
}

// NewScanner builds a Scanner. Intervals below one second are raised to one second.
func NewScanner(d Detector, l Lister, m Measurer, interval time.Duration, logger hclog.Logger) *Scanner {
	if interval < time.Second {
		interval = time.Second
	}
	return &Scanner{
		detector: d, lister: l, measurer: m, interval: interval, logger: logger,
		now:   time.Now,
		sleep: realSleep,
		cache: map[string]Sample{},
		first: make(chan struct{}),
	}
}

func realSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// FirstPassDone is closed after the first completed pass or the first
// detection of an unsupported node.
func (s *Scanner) FirstPassDone() <-chan struct{} { return s.first }

// CountError adds one to the error counter.
func (s *Scanner) CountError() {
	s.mu.Lock()
	s.health.Errors++
	s.mu.Unlock()
}

// Snapshot returns a copy of the cache and the health counters.
func (s *Scanner) Snapshot() ([]Sample, Health) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Sample, 0, len(s.cache))
	for _, v := range s.cache {
		out = append(out, v)
	}
	return out, s.health
}

// Run scans until ctx is canceled.
func (s *Scanner) Run(ctx context.Context) {
	for ctx.Err() == nil {
		s.pass(ctx)
	}
}

func (s *Scanner) pass(ctx context.Context) {
	snapshotter, supported, err := s.detector.Snapshotter(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		s.CountError()
		s.logger.Warn("container disk usage: detecting image store failed", "error", err)
		_ = s.sleep(ctx, s.interval)
		return
	}
	if !supported {
		s.setSupported(false)
		s.signalFirst()
		_ = s.sleep(ctx, s.interval)
		return
	}
	s.setSupported(true)

	containers, err := s.lister.Containers(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		s.CountError()
		s.logger.Warn("container disk usage: listing containers failed", "error", err)
		_ = s.sleep(ctx, s.interval)
		return
	}
	s.prune(containers)

	gap := s.interval / time.Duration(max(len(containers), 1))
	var failures int
	var firstErr error
	for _, c := range containers {
		if ctx.Err() != nil {
			return
		}
		if err := s.measure(ctx, snapshotter, c); err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			if firstErr == nil {
				firstErr = err
			}
		}
		if s.sleep(ctx, gap) != nil {
			return
		}
	}
	if failures > 0 {
		s.logger.Warn("container disk usage: some measurements failed", "count", failures, "first_error", firstErr)
	}
	s.mu.Lock()
	s.health.LastCompleted = s.now()
	s.mu.Unlock()
	s.signalFirst()
	if len(containers) == 0 {
		_ = s.sleep(ctx, s.interval)
	}
}

func (s *Scanner) measure(ctx context.Context, snapshotter string, c Container) error {
	mctx, cancel := context.WithTimeout(ctx, measureTimeout)
	defer cancel()
	start := s.now()
	b, i, err := s.measurer.Usage(mctx, snapshotter, c.ID)
	end := s.now()

	s.mu.Lock()
	defer s.mu.Unlock()
	s.health.MeasureSeconds += end.Sub(start).Seconds()
	switch {
	case err == nil:
		s.cache[c.ID] = Sample{Container: c, Bytes: b, Inodes: i, MeasuredAt: end}
		return nil
	case errors.Is(err, ErrNotFound):
		delete(s.cache, c.ID)
		return nil
	default:
		s.health.Errors++
		return err
	}
}

func (s *Scanner) prune(containers []Container) {
	live := make(map[string]struct{}, len(containers))
	for _, c := range containers {
		live[c.ID] = struct{}{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.cache {
		if _, ok := live[id]; !ok {
			delete(s.cache, id)
		}
	}
}

func (s *Scanner) setSupported(v bool) {
	s.mu.Lock()
	changed := !s.stateSeen || s.health.Supported != v
	s.health.Supported = v
	s.stateSeen = true
	if !v {
		s.cache = map[string]Sample{}
	}
	s.mu.Unlock()
	if changed {
		if v {
			s.logger.Info("container disk usage: containerd image store detected, scanning")
		} else {
			s.logger.Info("container disk usage: containerd image store not in use, scan disabled")
		}
	}
}

func (s *Scanner) signalFirst() { s.firstOnce.Do(func() { close(s.first) }) }
