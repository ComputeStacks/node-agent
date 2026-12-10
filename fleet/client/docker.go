package client

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"
)

// dockerChecker pings the local dockerd over its unix socket for the
// heartbeat's presence signal.
type dockerChecker struct {
	client  *http.Client
	timeout time.Duration
}

func newDockerChecker(socket string, timeout time.Duration) *dockerChecker {
	tr := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", socket)
		},
		DisableKeepAlives: true,
	}
	return &dockerChecker{client: &http.Client{Transport: tr}, timeout: timeout}
}

// ping returns nil when GET /_ping answers 200 within the timeout.
func (d *dockerChecker) ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker/_ping", nil)
	if err != nil {
		return err
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<10))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("dockerd /_ping returned %d", resp.StatusCode)
	}
	return nil
}

func (d *dockerChecker) heartbeat(ctx context.Context) *fleetv1.Heartbeat {
	err := d.ping(ctx)
	hb := &fleetv1.Heartbeat{DockerOk: err == nil, DockerCheckedUnix: time.Now().Unix()}
	if err != nil {
		hb.DockerError = err.Error()
	}
	return hb
}
