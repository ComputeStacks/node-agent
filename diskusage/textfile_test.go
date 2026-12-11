package diskusage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func testGatherer() prometheus.Gatherer {
	reg := prometheus.NewRegistry()
	reg.MustRegister(NewCollector(fakeSource{
		samples: []Sample{{Container: Container{ID: "1", Name: "web"}, Bytes: 5, Inodes: 1}},
		health:  Health{Supported: true},
	}))
	return reg
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met")
}

func TestWriteTextfile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cs_agent_container_writable.prom")
	if err := WriteTextfile(path, testGatherer()); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o644 {
		t.Fatalf("mode = %v", fi.Mode().Perm())
	}
	f, _ := os.Open(path)
	defer f.Close()
	p := expfmt.NewTextParser(model.UTF8Validation)
	fams, err := p.TextToMetricFamilies(f)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := fams["cs_container_writable_bytes"]; !ok {
		t.Fatalf("metric missing: %v", fams)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("temp file left behind: %v", entries)
	}
}

func TestWriteTextfileTempNameDoesNotEndInProm(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cs_agent_container_writable.prom")
	seen := make(chan string, 64)
	stop := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		for {
			select {
			case <-stop:
				return
			default:
			}
			es, _ := os.ReadDir(dir)
			for _, e := range es {
				if e.Name() != "cs_agent_container_writable.prom" {
					select {
					case seen <- e.Name():
					default:
					}
				}
			}
		}
	}()
	for range 200 {
		if err := WriteTextfile(path, testGatherer()); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	<-exited
	close(seen)
	for n := range seen {
		if strings.HasSuffix(n, ".prom") {
			t.Fatalf("temp file %q ends in .prom", n)
		}
	}
}

func TestRunWriterRemovesStaleTempsAndWaitsForReady(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "cs_agent_container_writable.prom")
	stale := path + "123456"
	other := filepath.Join(dir, "cs_agent_container_writable.promx")
	unrelated := filepath.Join(dir, "other.prom123")
	for _, p := range []string{stale, other, unrelated} {
		os.WriteFile(p, []byte("x"), 0o600)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	done := make(chan struct{})
	go func() {
		RunWriter(ctx, path, testGatherer(), ready, time.Hour, func() {}, hclog.NewNullLogger())
		close(done)
	}()

	waitFor(t, func() bool { _, err := os.Stat(stale); return os.IsNotExist(err) })
	time.Sleep(50 * time.Millisecond)
	if _, err := os.Stat(path); err == nil {
		t.Fatal("written before ready")
	}
	for _, p := range []string{other, unrelated} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("%s removed", p)
		}
	}

	close(ready)
	waitFor(t, func() bool { _, err := os.Stat(path); return err == nil })
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("RunWriter did not stop")
	}
}

func TestRunWriterFailureCallsOnErrorAndRetries(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "missing")
	path := filepath.Join(sub, "cs_agent_container_writable.prom")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	close(ready)
	var errs atomic.Int32
	go RunWriter(ctx, path, testGatherer(), ready, 10*time.Millisecond, func() { errs.Add(1) }, hclog.NewNullLogger())

	waitFor(t, func() bool { return errs.Load() >= 2 })
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { _, err := os.Stat(path); return err == nil })
}
