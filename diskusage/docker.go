package diskusage

import (
	"context"
	"strings"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/client"
)

const dockerTimeout = 30 * time.Second

// Docker lists containers and detects the containerd image store.
type Docker struct{ cli *client.Client }

// NewDocker builds a Docker-backed Lister and Detector.
func NewDocker(version string) (*Docker, error) {
	cli, err := client.NewClientWithOpts(client.WithVersion(version))
	if err != nil {
		return nil, err
	}
	return &Docker{cli: cli}, nil
}

// Close releases the Docker client.
func (d *Docker) Close() error { return d.cli.Close() }

// Containers lists all containers, including stopped ones.
func (d *Docker) Containers(ctx context.Context) ([]Container, error) {
	ctx, cancel := context.WithTimeout(ctx, dockerTimeout)
	defer cancel()
	list, err := d.cli.ContainerList(ctx, container.ListOptions{All: true})
	if err != nil {
		return nil, err
	}
	out := make([]Container, 0, len(list))
	for _, c := range list {
		name := ""
		if len(c.Names) > 0 {
			name = strings.TrimPrefix(c.Names[0], "/")
		}
		out = append(out, Container{
			ID:           c.ID,
			Name:         name,
			ServiceID:    c.Labels["com.computestacks.service_id"],
			DeploymentID: c.Labels["com.computestacks.deployment_id"],
		})
	}
	return out, nil
}

// Snapshotter returns the snapshotter name and whether Docker uses the containerd image store.
func (d *Docker) Snapshotter(ctx context.Context) (string, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, dockerTimeout)
	defer cancel()
	info, err := d.cli.Info(ctx)
	if err != nil {
		return "", false, err
	}
	name, ok := snapshotterFromInfo(info.Driver, info.DriverStatus)
	return name, ok, nil
}

// snapshotterFromInfo reports whether the daemon info describes the
// containerd image store.
func snapshotterFromInfo(driver string, status [][2]string) (string, bool) {
	if driver == "" {
		return "", false
	}
	for _, kv := range status {
		if kv[0] == "driver-type" && kv[1] == "io.containerd.snapshotter.v1" {
			return driver, true
		}
	}
	return "", false
}
