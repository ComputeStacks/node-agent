package dockercert

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"os"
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
			json.NewEncoder(w).Encode([]map[string]any{{"Id": "c1", "State": "running", "Labels": map[string]string{ManagedLabel: "7"}}, {"Id": "gone", "State": "running"}, {"Id": "c2", "State": "running"}})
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
	if len(got) != 1 || got["c1"] != (Container{Pid: 4242, StartedAt: "2026-12-01T00:00:00.1Z", Managed: true}) {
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

func TestDropInAddr(t *testing.T) {
	cases := []struct{ conf, want string }{
		{"[Service]\nExecStart=\nExecStart=/usr/bin/dockerd -H fd:// -H tcp://10.0.0.5:2376 --tlsverify --tlscacert=/etc/docker/certs/ca.crt --tlscert=/etc/docker/certs/server.crt\n", "10.0.0.5:2376"},
		{"[Service]\nExecStart=\nExecStart=/usr/bin/dockerd \\\n  --tlsverify --tlscert=/x \\\n  -H=tcp://0.0.0.0:2376 -H unix:///var/run/docker.sock\n", "127.0.0.1:2376"},
		{"[Service]\nExecStart=/usr/bin/dockerd --host tcp://node1.example:2376 --tlscert /x\n", "node1.example:2376"},
	}
	for i, c := range cases {
		dir := t.TempDir()
		os.WriteFile(filepath.Join(dir, "other.conf"), []byte("[Service]\nExecStart=/usr/bin/dockerd -H tcp://9.9.9.9:2375\n"), 0o644)
		os.WriteFile(filepath.Join(dir, "tls.conf"), []byte(c.conf), 0o644)
		got, err := DropInAddr(dir)
		if err != nil || got != c.want {
			t.Errorf("case %d: %q, %v; want %q", i, got, err, c.want)
		}
	}
	if _, err := DropInAddr(t.TempDir()); err == nil {
		t.Error("empty dir accepted")
	}
}

// ServedCert reads the leaf from a listener that requires a client cert.
func TestServedCert(t *testing.T) {
	ca := newTestCA(t, DockerCACommonName)
	k, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	leaf := ca.leaf(t, &k.PublicKey, nodeDNS, nodeIPs, time.Now().Add(time.Hour), x509.ExtKeyUsageServerAuth)
	pool := x509.NewCertPool()
	pool.AddCert(ca.cert)
	lis, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{leaf.Raw, ca.cert.Raw}, PrivateKey: k}},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	go func() {
		for {
			c, err := lis.Accept()
			if err != nil {
				return
			}
			go func() { c.(*tls.Conn).Handshake(); c.Close() }()
		}
	}()
	got, err := DropInServedCert("", lis.Addr().String())(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fingerprint(got) != fingerprint(leaf) {
		t.Fatal("wrong leaf")
	}
	closed, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := closed.Addr().String()
	closed.Close()
	if _, err := ServedCert(context.Background(), addr); err == nil {
		t.Fatal("unreachable endpoint returned a cert")
	}
}
