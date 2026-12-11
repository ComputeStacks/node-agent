package diskusage

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakeSnapshots struct {
	snapshotsapi.UnimplementedSnapshotsServer
	ns, snapshotter, key string
}

func (f *fakeSnapshots) Usage(ctx context.Context, r *snapshotsapi.UsageRequest) (*snapshotsapi.UsageResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if v := md.Get("containerd-namespace"); len(v) > 0 {
		f.ns = v[0]
	}
	f.snapshotter, f.key = r.Snapshotter, r.Key
	if r.Key == "missing" {
		return nil, status.Error(codes.NotFound, "snapshot does not exist")
	}
	if r.Key == "broken" {
		return nil, status.Error(codes.Internal, "boom")
	}
	return &snapshotsapi.UsageResponse{Size: 4096, Inodes: 12}, nil
}

func TestContainerdUsage(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "c.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeSnapshots{}
	srv := grpc.NewServer()
	snapshotsapi.RegisterSnapshotsServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	c, err := NewContainerd(sock, "moby")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	b, i, err := c.Usage(context.Background(), "overlayfs", "abc")
	if err != nil || b != 4096 || i != 12 {
		t.Fatalf("got (%d,%d,%v)", b, i, err)
	}
	if fake.ns != "moby" || fake.snapshotter != "overlayfs" || fake.key != "abc" {
		t.Fatalf("server saw ns=%q snapshotter=%q key=%q", fake.ns, fake.snapshotter, fake.key)
	}

	if _, _, err := c.Usage(context.Background(), "overlayfs", "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing: err = %v, want ErrNotFound", err)
	}
	if _, _, err := c.Usage(context.Background(), "overlayfs", "broken"); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("broken: err = %v", err)
	}
}
