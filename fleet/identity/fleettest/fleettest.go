// Package fleettest provides a throwaway fleet CA and an in-process fake
// gateway for tests. It is not used by production code.
package fleettest

import (
	"context"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// CA is a test root with a Node Identity CA under it.
type CA struct {
	Root    *pki.Issued
	RootPEM []byte
	Node    *pki.CA
}

const passphrase = "fleettest"

// NewCA runs a root -> Node Identity CA ceremony. Key decryption uses scrypt
// and is slow; share one CA per test binary where possible (see Shared).
func NewCA() (*CA, error) {
	rk, err := pki.NewECKey(elliptic.P384())
	if err != nil {
		return nil, err
	}
	root, err := pki.NewRoot(rk, "Test Fleet Root", 24*time.Hour*365)
	if err != nil {
		return nil, err
	}
	k, err := pki.NewECKey(elliptic.P384())
	if err != nil {
		return nil, err
	}
	csr, err := pki.NewIntermediateCSR(k, "ignored")
	if err != nil {
		return nil, err
	}
	iss, err := pki.SignIntermediate(root.Cert, rk, csr, "Test Node Identity CA", 24*time.Hour*180)
	if err != nil {
		return nil, err
	}
	kp, err := pki.MarshalKeyPEM(k)
	if err != nil {
		return nil, err
	}
	enc, err := pki.EncryptKey(kp, passphrase)
	if err != nil {
		return nil, err
	}
	node, err := pki.LoadCA(iss.PEM(), root.PEM(), enc, passphrase)
	if err != nil {
		return nil, err
	}
	return &CA{Root: root, RootPEM: root.PEM(), Node: node}, nil
}

var (
	sharedOnce sync.Once
	shared     *CA
	sharedErr  error
)

// Shared returns one CA per test binary.
func Shared(t testing.TB) *CA {
	t.Helper()
	sharedOnce.Do(func() { shared, sharedErr = NewCA() })
	if sharedErr != nil {
		t.Fatalf("fleettest CA: %v", sharedErr)
	}
	return shared
}

// WriteRoot writes the root certificate to dir/root.pem and returns its path.
func (c *CA) WriteRoot(t testing.TB, dir string) string {
	t.Helper()
	p := filepath.Join(dir, "root.pem")
	if err := os.WriteFile(p, c.RootPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

// NodeIdentity issues a node identity for nodeID and returns its key and
// chain PEM (leaf then intermediate).
func (c *CA) NodeIdentity(nodeID int64, ttl time.Duration) (keyPEM, chainPEM []byte, err error) {
	k, err := pki.NewECKey(elliptic.P256())
	if err != nil {
		return nil, nil, err
	}
	iss, err := c.Node.SignNodeIdentity(&k.PublicKey, nodeID, ttl)
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err = pki.MarshalKeyPEM(k)
	if err != nil {
		return nil, nil, err
	}
	return keyPEM, c.Node.ChainPEM(iss), nil
}

// GatewayCert issues a gateway server certificate for 127.0.0.1 and the
// given DNS names.
func (c *CA) GatewayCert(dnsNames ...string) (tls.Certificate, error) {
	k, err := pki.NewECKey(elliptic.P256())
	if err != nil {
		return tls.Certificate{}, err
	}
	iss, err := c.Node.SignGatewayServer(&k.PublicKey, dnsNames, []net.IP{net.IPv4(127, 0, 0, 1)}, time.Hour)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{iss.DER, c.Node.Cert.Raw}, PrivateKey: k, Leaf: iss.Cert}, nil
}

// PlainServerCert issues a serverAuth certificate for 127.0.0.1 from the
// Node Identity CA without the gateway URI SAN: it passes chain and name
// verification but is not a gateway.
func (c *CA) PlainServerCert() (tls.Certificate, error) {
	k, err := pki.NewECKey(elliptic.P256())
	if err != nil {
		return tls.Certificate{}, err
	}
	iss, err := c.Node.SignDockerServer(&k.PublicKey, nil, []net.IP{net.IPv4(127, 0, 0, 1)}, time.Hour)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.Certificate{Certificate: [][]byte{iss.DER, c.Node.Cert.Raw}, PrivateKey: k, Leaf: iss.Cert}, nil
}

// TLSCert turns a key and chain PEM into a tls.Certificate.
func TLSCert(keyPEM, chainPEM []byte) (tls.Certificate, error) {
	return tls.X509KeyPair(chainPEM, keyPEM)
}

// Server is a fake gateway implementing Enroll and Renew.
type Server struct {
	fleetv1.UnimplementedFleetServer

	CA     *CA
	Token  string // accepted enrollment token
	NodeID int64  // node id issued on Enroll
	TTL    time.Duration
	// RootPEM, when set, replaces the root returned by Enroll.
	RootPEM []byte

	mu     sync.Mutex
	Renews int
}

func (s *Server) ttl() time.Duration {
	if s.TTL == 0 {
		return time.Hour
	}
	return s.TTL
}

// Enroll checks the token and signs the CSR's key as s.NodeID.
func (s *Server) Enroll(_ context.Context, req *fleetv1.EnrollRequest) (*fleetv1.EnrollResponse, error) {
	if req.GetToken() != s.Token {
		return nil, status.Error(codes.PermissionDenied, "bad token")
	}
	pub, err := pki.ParseCSR(req.GetCsrDer())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	iss, err := s.CA.Node.SignNodeIdentity(pub, s.NodeID, s.ttl())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	root := s.CA.RootPEM
	if s.RootPEM != nil {
		root = s.RootPEM
	}
	return &fleetv1.EnrollResponse{CertChainPem: s.CA.Node.ChainPEM(iss), RootPem: root, NodeId: s.NodeID}, nil
}

// Renew signs a new node identity for the caller's verified client cert.
func (s *Server) Renew(ctx context.Context, req *fleetv1.RenewRequest) (*fleetv1.RenewResponse, error) {
	id, err := PeerNodeID(ctx)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, err.Error())
	}
	if req.GetKind() != fleetv1.RenewRequest_NODE_IDENTITY {
		return nil, status.Error(codes.Unimplemented, "only NODE_IDENTITY")
	}
	pub, err := pki.ParseCSR(req.GetCsrDer())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	iss, err := s.CA.Node.SignNodeIdentity(pub, id, s.ttl())
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	s.mu.Lock()
	s.Renews++
	s.mu.Unlock()
	return &fleetv1.RenewResponse{CertChainPem: s.CA.Node.ChainPEM(iss), CaPem: s.CA.RootPEM}, nil
}

// PeerNodeID returns the node id of the caller's verified client certificate.
func PeerNodeID(ctx context.Context) (int64, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return 0, errors.New("no peer")
	}
	ti, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(ti.State.VerifiedChains) == 0 {
		return 0, errors.New("no verified client certificate")
	}
	return pki.NodeIDFromCert(ti.State.VerifiedChains[0][0])
}

// Start serves srv over TLS on 127.0.0.1 with serverCert, verifying client
// certificates (when given) against the Node Identity CA. It returns the
// listen address; the server stops when the test ends.
func Start(t testing.TB, ca *CA, srv fleetv1.FleetServer, serverCert tls.Certificate) string {
	t.Helper()
	pool := x509.NewCertPool()
	pool.AddCert(ca.Node.Cert)
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.VerifyClientCertIfGiven,
		ClientCAs:    pool,
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(cfg)),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
	)
	fleetv1.RegisterFleetServer(gs, srv)
	go gs.Serve(lis)
	t.Cleanup(gs.Stop)
	return lis.Addr().String()
}
