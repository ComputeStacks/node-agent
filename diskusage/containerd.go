package diskusage

import (
	"context"
	"fmt"

	snapshotsapi "github.com/containerd/containerd/api/services/snapshots/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Containerd measures snapshots through the containerd snapshots service.
type Containerd struct {
	conn      *grpc.ClientConn
	client    snapshotsapi.SnapshotsClient
	namespace string
}

// NewContainerd opens a connection to the containerd socket. The connection
// is established lazily on the first call.
func NewContainerd(socket, namespace string) (*Containerd, error) {
	conn, err := grpc.NewClient("unix://"+socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &Containerd{conn: conn, client: snapshotsapi.NewSnapshotsClient(conn), namespace: namespace}, nil
}

// Close closes the connection.
func (c *Containerd) Close() error { return c.conn.Close() }

// Usage returns the size and inode count of a snapshot.
func (c *Containerd) Usage(ctx context.Context, snapshotter, key string) (int64, int64, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, "containerd-namespace", c.namespace)
	resp, err := c.client.Usage(ctx, &snapshotsapi.UsageRequest{Snapshotter: snapshotter, Key: key})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return 0, 0, fmt.Errorf("%w: %v", ErrNotFound, err)
		}
		return 0, 0, err
	}
	return resp.Size, resp.Inodes, nil
}
