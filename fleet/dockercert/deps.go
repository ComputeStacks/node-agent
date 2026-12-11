package dockercert

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"

	"cs-agent/fleet/identity"
	"cs-agent/maintenance"
	fleetv1 "cs-agent/proto/fleet/v1"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/client"
)

// ManagedLabel marks a container the controller deployed. Only those must
// survive a dockerd restart unchanged; host services run as systemd units
// (cadvisor, fluentd, …) are recreated by their units and only logged.
const ManagedLabel = "com.computestacks.deployment_id"

// Container is what must survive a dockerd restart unchanged.
type Container struct {
	Pid       int
	StartedAt string
	Managed   bool
}

// Docker is the local dockerd as the manager sees it.
type Docker interface {
	// LiveRestoreEnabled reports docker info's LiveRestoreEnabled.
	LiveRestoreEnabled(ctx context.Context) (bool, error)
	// Ping returns nil when dockerd answers.
	Ping(ctx context.Context) error
	// Running returns the running containers by ID.
	Running(ctx context.Context) (map[string]Container, error)
}

// DockerAPI talks to dockerd through the Docker Engine API. Host empty means
// the client default (the local unix socket).
type DockerAPI struct {
	Host    string
	Version string
}

func (d DockerAPI) client() (*client.Client, error) {
	opts := []client.Opt{}
	if d.Version != "" {
		opts = append(opts, client.WithVersion(d.Version))
	}
	if d.Host != "" {
		opts = append(opts, client.WithHost(d.Host))
	}
	return client.NewClientWithOpts(opts...)
}

func (d DockerAPI) LiveRestoreEnabled(ctx context.Context) (bool, error) {
	cli, err := d.client()
	if err != nil {
		return false, err
	}
	defer cli.Close()
	info, err := cli.Info(ctx)
	if err != nil {
		return false, err
	}
	return info.LiveRestoreEnabled, nil
}

func (d DockerAPI) Ping(ctx context.Context) error {
	cli, err := d.client()
	if err != nil {
		return err
	}
	defer cli.Close()
	_, err = cli.Ping(ctx)
	return err
}

func (d DockerAPI) Running(ctx context.Context) (map[string]Container, error) {
	cli, err := d.client()
	if err != nil {
		return nil, err
	}
	defer cli.Close()
	list, err := cli.ContainerList(ctx, container.ListOptions{})
	if err != nil {
		return nil, err
	}
	out := make(map[string]Container, len(list))
	for _, c := range list {
		in, err := cli.ContainerInspect(ctx, c.ID)
		if client.IsErrNotFound(err) {
			continue // removed between list and inspect
		}
		if err != nil {
			return nil, err
		}
		if in.State == nil || !in.State.Running {
			continue
		}
		_, managed := c.Labels[ManagedLabel]
		out[c.ID] = Container{Pid: in.State.Pid, StartedAt: in.State.StartedAt, Managed: managed}
	}
	return out, nil
}

// CommandRestarter runs argv (e.g. systemctl restart docker) to restart
// dockerd.
func CommandRestarter(argv []string) func(context.Context) error {
	return func(ctx context.Context) error {
		if len(argv) == 0 {
			return errors.New("no docker restart command configured")
		}
		out, err := exec.CommandContext(ctx, argv[0], argv[1:]...).CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s: %w: %s", strings.Join(argv, " "), err, strings.TrimSpace(string(out)))
		}
		return nil
	}
}

// MaintenanceQuiet is the quiet-window check: no maintenance hold, nothing in
// flight (running tasks, node maintenance jobs, backup containers) and no
// pending tasks. An unknown quiesce state (docker unlistable) is not quiet.
func MaintenanceQuiet(st maintenance.StatusStore, cl maintenance.ContainerLister) func(context.Context) (bool, string, error) {
	return func(ctx context.Context) (bool, string, error) {
		s, err := maintenance.BuildStatus(ctx, st, cl)
		if err != nil {
			return false, "", err
		}
		switch {
		case s.Paused:
			return false, "a maintenance hold is set", nil
		case s.Quiesce != maintenance.QuiesceQuiesced:
			return false, fmt.Sprintf("work in flight (quiesce %s, %d running)", s.Quiesce, len(s.Running)), nil
		case s.Pending > 0:
			return false, fmt.Sprintf("%d pending tasks", s.Pending), nil
		}
		return true, "", nil
	}
}

// FleetDialer returns a Dialer that opens a fresh mTLS connection to the
// gateway with the node identity in st.
func FleetDialer(address, serverName string, st *identity.Store) Dialer {
	return func(ctx context.Context) (fleetv1.FleetClient, func() error, error) {
		rl := identity.NewReloader(st)
		if err := rl.Reload(); err != nil {
			return nil, nil, err
		}
		conn, err := identity.Dial(ctx, address, serverName, st, rl, true)
		if err != nil {
			return nil, nil, err
		}
		return fleetv1.NewFleetClient(conn), conn.Close, nil
	}
}
