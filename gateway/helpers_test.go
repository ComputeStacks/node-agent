package gateway

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const testPassphrase = "test passphrase"

var (
	caDir  string
	caOnce sync.Once
	caErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if caDir != "" {
		os.RemoveAll(caDir)
	}
	os.Exit(code)
}

// testCADir builds a root and both intermediates once and writes them in the
// FLEET_CA_DIR layout.
func testCADir(t *testing.T) string {
	t.Helper()
	caOnce.Do(func() {
		caErr = func() error {
			dir, err := os.MkdirTemp("", "gateway-ca")
			if err != nil {
				return err
			}
			caDir = dir
			rk, err := pki.NewECKey(elliptic.P384())
			if err != nil {
				return err
			}
			root, err := pki.NewRoot(rk, "Test Root", 20*365*24*time.Hour)
			if err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(dir, "root.pem"), root.PEM(), 0o644); err != nil {
				return err
			}
			for _, c := range []struct{ prefix, cn string }{{"node-ca", "Node Identity CA"}, {"docker-ca", "Docker API CA"}} {
				k, err := pki.NewECKey(elliptic.P384())
				if err != nil {
					return err
				}
				csr, err := pki.NewIntermediateCSR(k, c.cn)
				if err != nil {
					return err
				}
				iss, err := pki.SignIntermediate(root.Cert, rk, csr, c.cn, 5*365*24*time.Hour)
				if err != nil {
					return err
				}
				kp, err := pki.MarshalKeyPEM(k)
				if err != nil {
					return err
				}
				enc, err := pki.EncryptKey(kp, testPassphrase)
				if err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(dir, c.prefix+".pem"), iss.PEM(), 0o644); err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(dir, c.prefix+".key.age"), enc, 0o600); err != nil {
					return err
				}
			}
			return nil
		}()
	})
	if caErr != nil {
		t.Fatalf("test CA: %v", caErr)
	}
	return caDir
}

func testCAs(t *testing.T) *CAs {
	t.Helper()
	cas, err := LoadCAs(testCADir(t), testPassphrase)
	if err != nil {
		t.Fatal(err)
	}
	return cas
}

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type nopRecorder struct {
	mu    sync.Mutex
	kinds []string
}

func (n *nopRecorder) RecordCertificate(_ context.Context, kind string, _ *int64, _ *pki.Issued) error {
	n.mu.Lock()
	n.kinds = append(n.kinds, kind)
	n.mu.Unlock()
	return nil
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := pki.NewECKey(elliptic.P256())
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func csrFor(t *testing.T, k *ecdsa.PrivateKey) []byte {
	t.Helper()
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, k)
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func digest(token string) string {
	s := sha256.Sum256([]byte(token))
	return hex.EncodeToString(s[:])
}

const testServerName = "gateway.test"

// startServer runs a gateway gRPC server on a loopback port. rec records the
// gateway certificate; store may be nil for tests that never pass TLS.
func startServer(t *testing.T, cas *CAs, store *Store, rec certRecorder, pace time.Duration) (*Server, string) {
	t.Helper()
	cert := NewGatewayCert(cas.Node, []string{testServerName}, []net.IP{net.IPv4(127, 0, 0, 1)}, rec, discardLog())
	if err := cert.Rotate(context.Background()); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(store, cas, NewRegistry(), cert, pace, discardLog())
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := srv.GRPCServer()
	go g.Serve(lis)
	t.Cleanup(g.Stop)
	return srv, lis.Addr().String()
}

// dial connects to the gateway trusting the root, presenting cert if non-nil.
func dial(t *testing.T, cas *CAs, addr string, cert *tls.Certificate) fleetv1.FleetClient {
	t.Helper()
	roots := x509.NewCertPool()
	roots.AddCert(cas.Node.Root)
	cfg := &tls.Config{RootCAs: roots, ServerName: testServerName, MinVersion: tls.VersionTLS13}
	if cert != nil {
		// Always send the certificate, even when its issuer is not among the
		// server's acceptable CAs, so the server's verification decides.
		cfg.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return cert, nil }
	}
	cc, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })
	return fleetv1.NewFleetClient(cc)
}

// tlsCert builds a client certificate from a PEM chain and key.
func tlsCert(t *testing.T, chainPEM []byte, key *ecdsa.PrivateKey) *tls.Certificate {
	t.Helper()
	var c tls.Certificate
	for rest := chainPEM; ; {
		var b *pem.Block
		b, rest = pem.Decode(rest)
		if b == nil {
			break
		}
		c.Certificate = append(c.Certificate, b.Bytes)
	}
	if len(c.Certificate) == 0 {
		t.Fatal("no certificates in chain")
	}
	c.PrivateKey = key
	return &c
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// dbStore returns a store on FLEET_TEST_DATABASE_URL with empty tables, or
// skips the test.
func dbStore(t *testing.T) *Store {
	t.Helper()
	url := os.Getenv("FLEET_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("FLEET_TEST_DATABASE_URL not set (run scripts/test-gateway-db.sh)")
	}
	s, err := OpenStore(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	_, err = s.pool.Exec(context.Background(), `TRUNCATE nodes, fleet_enrollment_tokens, fleet_certificates,
		fleet_gateway_status, agent_changelog_inbox, fleet_node_streams RESTART IDENTITY CASCADE`)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func insertNode(t *testing.T, s *Store, hostname string, active, dockerByAgent bool) int64 {
	t.Helper()
	var id int64
	err := s.pool.QueryRow(context.Background(), `
		INSERT INTO nodes (hostname, primary_ip, public_ip, active, docker_certs_by_agent)
		VALUES ($1, '10.0.0.5', '203.0.113.5', $2, $3) RETURNING id`, hostname, active, dockerByAgent).Scan(&id)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func insertToken(t *testing.T, s *Store, nodeID int64, token string, expiresIn time.Duration) {
	t.Helper()
	_, err := s.pool.Exec(context.Background(), `
		INSERT INTO fleet_enrollment_tokens (node_id, token_digest, expires_at, created_at, updated_at)
		VALUES ($1, $2, now() + $3::interval, now(), now())`, nodeID, digest(token), fmt.Sprintf("%d seconds", int(expiresIn.Seconds())))
	if err != nil {
		t.Fatal(err)
	}
}

func exec(t *testing.T, s *Store, sql string, args ...any) {
	t.Helper()
	if _, err := s.pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatal(err)
	}
}
