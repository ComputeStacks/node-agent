package diskusage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
)

type fakeDetector struct {
	mu        sync.Mutex
	name      string
	supported bool
	err       error
}

func (f *fakeDetector) Snapshotter(context.Context) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.name, f.supported, f.err
}

type fakeLister struct {
	mu   sync.Mutex
	list []Container
	err  error
}

func (f *fakeLister) Containers(context.Context) ([]Container, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Container(nil), f.list...), f.err
}

type usage struct {
	b, i int64
	err  error
}

type fakeMeasurer struct {
	mu    sync.Mutex
	byKey map[string]usage
	calls []string
	snap  string
}

func (f *fakeMeasurer) Usage(_ context.Context, snapshotter, key string) (int64, int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, key)
	f.snap = snapshotter
	u := f.byKey[key]
	return u.b, u.i, u.err
}

func (f *fakeMeasurer) set(key string, u usage) {
	f.mu.Lock()
	f.byKey[key] = u
	f.mu.Unlock()
}

// newTestScanner builds a scanner whose sleep advances a fake clock and calls
// hook (if set) with the sleep count; hook returning true cancels the context.
func newTestScanner(d Detector, l Lister, m Measurer, interval time.Duration, cancel context.CancelFunc, onSleep func(n int, d time.Duration) bool) (*Scanner, *[]time.Duration) {
	s := NewScanner(d, l, m, interval, hclog.NewNullLogger())
	var clock = time.Unix(1_000_000, 0)
	var sleeps []time.Duration
	s.now = func() time.Time { return clock }
	s.sleep = func(ctx context.Context, dur time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		sleeps = append(sleeps, dur)
		clock = clock.Add(dur)
		if onSleep != nil && onSleep(len(sleeps), dur) {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	return s, &sleeps
}

func ctrs(ids ...string) []Container {
	var out []Container
	for _, id := range ids {
		out = append(out, Container{ID: id, Name: "n-" + id, ServiceID: "s", DeploymentID: "d"})
	}
	return out
}

func byID(samples []Sample) map[string]Sample {
	m := map[string]Sample{}
	for _, s := range samples {
		m[s.ID] = s
	}
	return m
}

func TestScannerPacing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &fakeMeasurer{byKey: map[string]usage{"a": {1, 1, nil}, "b": {2, 2, nil}, "c": {3, 3, nil}}}
	s, sleeps := newTestScanner(&fakeDetector{name: "overlayfs", supported: true}, &fakeLister{list: ctrs("a", "b", "c")}, m,
		15*time.Minute, cancel, func(n int, _ time.Duration) bool { return n == 3 })
	s.Run(ctx)
	for _, d := range *sleeps {
		if d != 5*time.Minute {
			t.Fatalf("gap = %v, want 5m", d)
		}
	}
	if m.snap != "overlayfs" {
		t.Fatalf("snapshotter = %q", m.snap)
	}
	samples, h := s.Snapshot()
	if len(samples) != 3 || !h.Supported {
		t.Fatalf("samples=%d supported=%v", len(samples), h.Supported)
	}
}

func TestScannerFirstPassAndLastCompleted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &fakeMeasurer{byKey: map[string]usage{"a": {5, 6, nil}}}
	s, _ := newTestScanner(&fakeDetector{name: "x", supported: true}, &fakeLister{list: ctrs("a")}, m,
		time.Minute, cancel, func(n int, _ time.Duration) bool { return n == 2 })
	select {
	case <-s.FirstPassDone():
		t.Fatal("closed early")
	default:
	}
	s.Run(ctx)
	select {
	case <-s.FirstPassDone():
	default:
		t.Fatal("not closed after a pass")
	}
	_, h := s.Snapshot()
	if h.LastCompleted.IsZero() {
		t.Fatal("LastCompleted unset")
	}
}

func TestScannerNotFoundDeletesEntry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &fakeMeasurer{byKey: map[string]usage{"a": {1, 1, nil}}}
	s, _ := newTestScanner(&fakeDetector{name: "x", supported: true}, &fakeLister{list: ctrs("a")}, m,
		time.Minute, cancel, func(n int, _ time.Duration) bool {
			if n == 1 {
				m.set("a", usage{err: ErrNotFound})
			}
			return n == 2
		})
	s.Run(ctx)
	samples, h := s.Snapshot()
	if len(samples) != 0 {
		t.Fatalf("entry kept: %v", samples)
	}
	if h.Errors != 0 {
		t.Fatalf("errors = %d, want 0", h.Errors)
	}
}

func TestScannerErrorKeepsPreviousValue(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := &fakeMeasurer{byKey: map[string]usage{"a": {10, 1, nil}}}
	s, _ := newTestScanner(&fakeDetector{name: "x", supported: true}, &fakeLister{list: ctrs("a")}, m,
		time.Minute, cancel, func(n int, _ time.Duration) bool {
			if n == 1 {
				m.set("a", usage{err: errors.New("boom")})
			}
			return n == 2
		})
	s.Run(ctx)
	samples, h := s.Snapshot()
	if len(samples) != 1 || samples[0].Bytes != 10 {
		t.Fatalf("samples = %v", samples)
	}
	if h.Errors != 1 {
		t.Fatalf("errors = %d, want 1", h.Errors)
	}
}

func TestScannerPruneAndRecreate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := &fakeLister{list: ctrs("old")}
	m := &fakeMeasurer{byKey: map[string]usage{"old": {1, 1, nil}, "new": {2, 2, nil}}}
	s, _ := newTestScanner(&fakeDetector{name: "x", supported: true}, l, m, time.Minute, cancel,
		func(n int, _ time.Duration) bool {
			if n == 1 {
				// Redeploy: same name, new ID.
				l.mu.Lock()
				l.list = []Container{{ID: "new", Name: "n-old", ServiceID: "s", DeploymentID: "d"}}
				l.mu.Unlock()
			}
			if n == 2 {
				// Pass 2 has listed and pruned, and measured "new".
				return true
			}
			return false
		})
	s.Run(ctx)
	got := byID(func() []Sample { x, _ := s.Snapshot(); return x }())
	if _, ok := got["old"]; ok {
		t.Fatal("old entry not pruned")
	}
	if got["new"].Bytes != 2 {
		t.Fatalf("new entry = %v", got["new"])
	}
}

func TestScannerUnsupportedClearsCache(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := &fakeDetector{name: "x", supported: true}
	m := &fakeMeasurer{byKey: map[string]usage{"a": {1, 1, nil}}}
	s, sleeps := newTestScanner(d, &fakeLister{list: ctrs("a")}, m, time.Minute, cancel,
		func(n int, _ time.Duration) bool {
			if n == 1 {
				d.mu.Lock()
				d.supported = false
				d.mu.Unlock()
			}
			return n == 2
		})
	s.Run(ctx)
	samples, h := s.Snapshot()
	if len(samples) != 0 || h.Supported {
		t.Fatalf("samples=%d supported=%v", len(samples), h.Supported)
	}
	if (*sleeps)[1] != time.Minute {
		t.Fatalf("unsupported sleep = %v, want one interval", (*sleeps)[1])
	}
}

func TestScannerUnsupportedSignalsFirst(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s, _ := newTestScanner(&fakeDetector{supported: false}, &fakeLister{}, &fakeMeasurer{}, time.Minute, cancel,
		func(n int, _ time.Duration) bool { return true })
	s.Run(ctx)
	select {
	case <-s.FirstPassDone():
	default:
		t.Fatal("first-pass channel not closed for unsupported node")
	}
}

func TestScannerDetectorErrorKeepsCache(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := &fakeDetector{name: "x", supported: true}
	m := &fakeMeasurer{byKey: map[string]usage{"a": {1, 1, nil}}}
	s, _ := newTestScanner(d, &fakeLister{list: ctrs("a")}, m, time.Minute, cancel,
		func(n int, _ time.Duration) bool {
			if n == 1 {
				d.mu.Lock()
				d.err = errors.New("docker down")
				d.mu.Unlock()
			}
			return n == 2
		})
	s.Run(ctx)
	samples, h := s.Snapshot()
	if len(samples) != 1 || h.Errors != 1 {
		t.Fatalf("samples=%d errors=%d", len(samples), h.Errors)
	}
}

func TestScannerCancelReturnsPromptly(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	// Real sleep with a huge interval: Run must return on cancel.
	m := &fakeMeasurer{byKey: map[string]usage{"a": {1, 1, nil}}}
	s := NewScanner(&fakeDetector{name: "x", supported: true}, &fakeLister{list: ctrs("a")}, m, 24*time.Hour, hclog.NewNullLogger())
	done := make(chan struct{})
	go func() { s.Run(ctx); close(done) }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}
