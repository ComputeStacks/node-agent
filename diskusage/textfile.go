package diskusage

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/prometheus/client_golang/prometheus"
)

// WriteTextfile atomically writes the gathered metrics to path (mode 0644).
// The temporary file lives in the same directory and does not end in ".prom".
func WriteTextfile(path string, g prometheus.Gatherer) error {
	return prometheus.WriteToTextfile(path, g)
}

// removeStaleTemps deletes "<base><digits>" temp files left by a killed process.
func removeStaleTemps(path string) {
	dir, base := filepath.Split(path)
	entries, err := os.ReadDir(filepath.Clean(dir))
	if err != nil {
		return
	}
	for _, e := range entries {
		rest, ok := strings.CutPrefix(e.Name(), base)
		if !ok || rest == "" || strings.Trim(rest, "0123456789") != "" {
			continue
		}
		_ = os.Remove(filepath.Join(dir, e.Name()))
	}
}

// RunWriter writes the metrics file once ready is closed, then every
// interval, until ctx is canceled. onError is called for each failed write;
// failures are logged only on the first one and on recovery.
func RunWriter(ctx context.Context, path string, g prometheus.Gatherer, ready <-chan struct{}, every time.Duration, onError func(), logger hclog.Logger) {
	removeStaleTemps(path)
	select {
	case <-ctx.Done():
		return
	case <-ready:
	}

	failing := false
	write := func() {
		err := WriteTextfile(path, g)
		switch {
		case err != nil:
			if onError != nil {
				onError()
			}
			if !failing {
				logger.Warn("container disk usage: writing metrics file failed", "path", path, "error", err)
			}
			failing = true
		case failing:
			logger.Info("container disk usage: writing metrics file recovered", "path", path)
			failing = false
		}
	}

	write()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			write()
		}
	}
}
