package dockercert

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cs-agent/fleet/identity"
	"cs-agent/fleet/identity/fleettest"
	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeDockerd serves the Engine API endpoints DockerAPI uses on a unix socket.
func fakeDockerd(t *testing.T, liveRestore bool) string {
	t.Helper()
	sock := filepath.Join(t.TempDir(), "docker.sock")
	lis, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		if i := strings.Index(p[1:], "/"); strings.HasPrefix(p, "/v1.") && i > 0 {
			p = p[i+1:]
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/_ping":
			w.Write([]byte("OK"))
		case p == "/info":
			json.NewEncoder(w).Encode(map[string]any{"LiveRestoreEnabled": liveRestore})
		case p == "/containers/json":
			json.NewEncoder(w).Encode([]map[string]any{{"Id": "c1", "State": "running"}, {"Id": "gone", "State": "running"}, {"Id": "c2", "State": "running"}})
		case p == "/containers/c1/json":
			json.NewEncoder(w).Encode(map[string]any{"Id": "c1", "State": map[string]any{"Running": true, "Pid": 4242, "StartedAt": "2026-12-01T00:00:00.1Z"}})
		case p == "/containers/c2/json":
			json.NewEncoder(w).Encode(map[string]any{"Id": "c2", "State": map[string]any{"Running": false, "Pid": 0}})
		default:
			w.WriteHeader(http.StatusNotFound)
			json.NewEncoder(w).Encode(map[string]any{"message": "No such container"})
		}
	})
	srv := &http.Server{Handler: h}
	go srv.Serve(lis)
	t.Cleanup(func() { srv.Close() })
	return "unix://" + sock
}

func TestDockerAPI(t *testing.T) {
	ctx := context.Background()
	d := DockerAPI{Host: fakeDockerd(t, true), Version: "1.44"}
	if err := d.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	on, err := d.LiveRestoreEnabled(ctx)
	if err != nil || !on {
		t.Fatalf("live restore = %v, %v", on, err)
	}
	got, err := d.Running(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got["c1"] != (Container{Pid: 4242, StartedAt: "2026-12-01T00:00:00.1Z"}) {
		t.Fatalf("running = %v", got)
	}
	off, err := DockerAPI{Host: fakeDockerd(t, false), Version: "1.44"}.LiveRestoreEnabled(ctx)
	if err != nil || off {
		t.Fatalf("live restore = %v, %v", off, err)
	}
	if err := (DockerAPI{Host: "unix://" + filepath.Join(t.TempDir(), "none.sock")}).Ping(ctx); err == nil {
		t.Fatal("ping on an absent socket succeeded")
	}
}

func TestCommandRestarter(t *testing.T) {
	if err := CommandRestarter([]string{"true"})(context.Background()); err != nil {
		t.Fatal(err)
	}
	err := CommandRestarter([]string{"sh", "-c", "echo boom >&2; exit 3"})(context.Background())
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("err = %v", err)
	}
	if CommandRestarter(nil)(context.Background()) == nil {
		t.Fatal("empty command accepted")
	}
}

// pacedGateway answers DOCKER_SERVER Renew like the gateway when paced.
type pacedGateway struct {
	*fleettest.Server
}

func (g *pacedGateway) Renew(ctx context.Context, req *fleetv1.RenewRequest) (*fleetv1.RenewResponse, error) {
	if _, err := fleettest.PeerNodeID(ctx); err != nil {
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	_ = grpc.SetTrailer(ctx, map[string][]string{retryAfterKey: {"42"}})
	return nil, status.Error(codes.ResourceExhausted, "paced")
}

// The real dialer authenticates with the node identity and the manager reads
// the gateway's retry-after trailer.
func TestFleetDialerRetryAfter(t *testing.T) {
	ca := fleettest.Shared(t)
	gw := &pacedGateway{Server: &fleettest.Server{CA: ca, NodeID: 7}}
	cert, err := ca.GatewayCert("gateway.test")
	if err != nil {
		t.Fatal(err)
	}
	addr := fleettest.Start(t, ca, gw, cert)
	dir := t.TempDir()
	st := identity.NewStore(dir, ca.WriteRoot(t, dir))
	key, chain, err := ca.NodeIdentity(7, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Save(key, chain); err != nil {
		t.Fatal(err)
	}

	e := newEnv(t, IssuerVault, 365*24*time.Hour)
	e.m.d.Dial = FleetDialer(addr, "gateway.test", st)
	e.m.step(context.Background())
	if want := e.now.Add(42 * time.Second); !e.m.backoffUntil.Equal(want) {
		t.Fatalf("backoffUntil = %v, want %v", e.m.backoffUntil, want)
	}
	if e.restarts != 0 {
		t.Fatal("restarted")
	}
	e.assertUnchanged()
}
