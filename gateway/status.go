package gateway

import (
	"context"
	"log/slog"
	"time"
)

// HeartbeatEvery is how often the gateway writes fleet_gateway_status.
const HeartbeatEvery = 5 * time.Second

// RunHeartbeat upserts fleet_gateway_status every interval until ctx ends.
// It logs a failure once and again when the write recovers.
func RunHeartbeat(ctx context.Context, store *Store, version string, startedAt time.Time, every time.Duration, log *slog.Logger) {
	failing := false
	beat := func() {
		c, cancel := context.WithTimeout(ctx, every)
		defer cancel()
		err := store.HeartbeatStatus(c, version, startedAt)
		switch {
		case err != nil && !failing && ctx.Err() == nil:
			log.Error("gateway status heartbeat failed", "err", err)
			failing = true
		case err == nil && failing:
			log.Info("gateway status heartbeat recovered")
			failing = false
		}
	}
	beat()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			beat()
		}
	}
}
