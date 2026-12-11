package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"strconv"
	"time"

	"cs-agent/fleet/identity"
	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// RetryAfterKey is the trailer carrying the seconds to wait after a
// ResourceExhausted reply.
const RetryAfterKey = "retry-after-seconds"

// Enrollment failures allowed per peer IP before it is refused; one more
// attempt is allowed per enrollFailEvery.
const (
	enrollFailBurst = 10
	enrollFailEvery = time.Minute
)

// Server implements the Fleet gRPC service. Stream methods live in other
// files of this package.
type Server struct {
	fleetv1.UnimplementedFleetServer

	Store      *Store
	CAs        *CAs
	Registry   *Registry
	Cert       *GatewayCert
	DockerPace time.Duration
	Log        *slog.Logger

	enrollFails *failLimiter
	live        liveSessions // Connect/Calls streams served here (live.go)
}

// NewServer returns a Server. cert serves the gateway's TLS certificate.
func NewServer(store *Store, cas *CAs, reg *Registry, cert *GatewayCert, dockerPace time.Duration, log *slog.Logger) *Server {
	return &Server{
		Store:       store,
		CAs:         cas,
		Registry:    reg,
		Cert:        cert,
		DockerPace:  dockerPace,
		Log:         log,
		enrollFails: newFailLimiter(enrollFailBurst, enrollFailEvery),
	}
}

// TLSConfig is the server TLS configuration: TLS 1.3, gateway certificate,
// and client certificates verified against the Node Identity CA only.
func (s *Server) TLSConfig() *tls.Config {
	return &tls.Config{
		MinVersion:     tls.VersionTLS13,
		GetCertificate: s.Cert.GetCertificate,
		ClientAuth:     tls.VerifyClientCertIfGiven,
		ClientCAs:      nodeCAPool(s.CAs.Node),
	}
}

// GRPCServer builds the gRPC server with TLS, keepalive and the auth
// interceptors, and registers s on it.
func (s *Server) GRPCServer(opts ...grpc.ServerOption) *grpc.Server {
	opts = append([]grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(s.TLSConfig())),
		grpc.MaxRecvMsgSize(identity.MaxMessageBytes),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
		grpc.UnaryInterceptor(s.unaryAuth),
		grpc.StreamInterceptor(s.streamAuth),
	}, opts...)
	g := grpc.NewServer(opts...)
	fleetv1.RegisterFleetServer(g, s)
	return g
}

type nodeCtxKey struct{}

type nodeIdent struct {
	id       int64
	serial   string
	notAfter time.Time
}

// NodeFromContext returns the authenticated node of an RPC.
func NodeFromContext(ctx context.Context) (nodeID int64, serial string, ok bool) {
	n, ok := ctx.Value(nodeCtxKey{}).(nodeIdent)
	return n.id, n.serial, ok
}

// sessionCertFromContext returns the certificate an RPC authenticated with.
func sessionCertFromContext(ctx context.Context) SessionCert {
	n, _ := ctx.Value(nodeCtxKey{}).(nodeIdent)
	return SessionCert{Serial: n.serial, NotAfter: n.notAfter}
}

// noAuth lists methods that need no client certificate.
var noAuth = map[string]bool{fleetv1.Fleet_Enroll_FullMethodName: true}

// authenticate checks the verified client certificate and returns a context
// carrying the node.
func (s *Server) authenticate(ctx context.Context) (context.Context, error) {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "no peer")
	}
	ti, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok || len(ti.State.VerifiedChains) == 0 || len(ti.State.VerifiedChains[0]) == 0 {
		return nil, status.Error(codes.Unauthenticated, "client certificate required")
	}
	leaf := ti.State.VerifiedChains[0][0]
	nodeID, err := pki.NodeIDFromCert(leaf)
	if err != nil {
		return nil, status.Error(codes.Unauthenticated, "not a node identity certificate")
	}
	serial := SerialHex(leaf.SerialNumber)
	revoked, err := s.Store.SerialRevoked(ctx, serial)
	if err != nil {
		s.Log.Error("auth: revocation check failed", "node", nodeID, "err", err)
		return nil, status.Error(codes.Unavailable, "revocation check failed")
	}
	if revoked {
		s.Log.Warn("auth: revoked certificate", "node", nodeID, "serial", serial, "peer", p.Addr.String())
		return nil, status.Error(codes.PermissionDenied, "certificate revoked")
	}
	pol, err := s.Store.NodePolicy(ctx, nodeID)
	if errors.Is(err, ErrNotFound) {
		return nil, status.Error(codes.PermissionDenied, "node not found")
	}
	if err != nil {
		s.Log.Error("auth: node lookup failed", "node", nodeID, "err", err)
		return nil, status.Error(codes.Unavailable, "node lookup failed")
	}
	if !pol.Active {
		return nil, status.Error(codes.PermissionDenied, "node is not active")
	}
	return context.WithValue(ctx, nodeCtxKey{}, nodeIdent{id: nodeID, serial: serial, notAfter: leaf.NotAfter}), nil
}

func (s *Server) unaryAuth(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	if noAuth[info.FullMethod] {
		return h(ctx, req)
	}
	ctx, err := s.authenticate(ctx)
	if err != nil {
		return nil, err
	}
	return h(ctx, req)
}

type authedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (a *authedStream) Context() context.Context { return a.ctx }

func (s *Server) streamAuth(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) error {
	if noAuth[info.FullMethod] {
		return h(srv, ss)
	}
	ctx, err := s.authenticate(ss.Context())
	if err != nil {
		return err
	}
	return h(srv, &authedStream{ServerStream: ss, ctx: ctx})
}

func peerIP(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return "unknown"
	}
	if host, _, err := net.SplitHostPort(p.Addr.String()); err == nil {
		return host
	}
	return p.Addr.String()
}

var errEnrollRejected = status.Error(codes.PermissionDenied, "enrollment rejected")

// Enroll exchanges a one-time token and a CSR for a node identity.
func (s *Server) Enroll(ctx context.Context, req *fleetv1.EnrollRequest) (*fleetv1.EnrollResponse, error) {
	ip := peerIP(ctx)
	if !s.enrollFails.Allow(ip) {
		s.Log.Warn("enroll: refused, too many failures", "peer", ip)
		return nil, status.Error(codes.ResourceExhausted, "too many failed enrollments")
	}
	fail := func(reason string, err error) {
		s.enrollFails.Fail(ip)
		s.Log.Warn("enroll: failed", "peer", ip, "reason", reason, "err", err, "agent_version", req.GetAgentVersion())
	}
	if req.GetToken() == "" {
		fail("empty token", nil)
		return nil, errEnrollRejected
	}
	pub, err := pki.ParseCSR(req.GetCsrDer())
	if err != nil {
		fail("bad csr", err)
		return nil, status.Error(codes.InvalidArgument, "invalid CSR")
	}
	sum := sha256.Sum256([]byte(req.GetToken()))
	nodeID, iss, revoked, err := s.Store.EnrollNode(ctx, hex.EncodeToString(sum[:]), func(nodeID int64) (*pki.Issued, error) {
		return s.CAs.Node.SignNodeIdentity(pub, nodeID, NodeIdentityTTL)
	})
	switch {
	case errors.Is(err, ErrTokenUnknown), errors.Is(err, ErrTokenUsed), errors.Is(err, ErrTokenExpired):
		fail("token", err)
		return nil, errEnrollRejected
	case err != nil:
		s.Log.Error("enroll: failed", "peer", ip, "err", err)
		return nil, status.Error(codes.Internal, "enrollment failed")
	}
	// Every earlier identity of the node is now revoked: close each session
	// not holding the new one (none can yet). The fleet_revoke notifications
	// close by serial too, so a session the agent opens with the new identity
	// before they arrive stays open.
	for _, ls := range s.Registry.CloseNodeExcept(nodeID, SerialHex(iss.Serial)) {
		s.Log.Info("enroll: closed session of earlier identity", "node", nodeID, "stream", ls.Kind,
			"session", ls.ID, "serial", ls.Cert.Serial)
	}
	s.Log.Info("enroll: node enrolled", "node", nodeID, "serial", SerialHex(iss.Serial),
		"revoked", revoked, "peer", ip, "agent_version", req.GetAgentVersion())
	return &fleetv1.EnrollResponse{
		CertChainPem: s.CAs.Node.ChainPEM(iss),
		RootPem:      s.CAs.Node.RootPEM(),
		NodeId:       nodeID,
	}, nil
}

// Renew issues a node identity or dockerd server certificate for the
// authenticated node.
func (s *Server) Renew(ctx context.Context, req *fleetv1.RenewRequest) (*fleetv1.RenewResponse, error) {
	nodeID, serial, ok := NodeFromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "client certificate required")
	}
	pub, err := pki.ParseCSR(req.GetCsrDer())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid CSR")
	}
	switch req.GetKind() {
	case fleetv1.RenewRequest_NODE_IDENTITY:
		iss, err := s.CAs.Node.SignNodeIdentity(pub, nodeID, NodeIdentityTTL)
		if err != nil {
			s.Log.Error("renew: sign failed", "node", nodeID, "err", err)
			return nil, status.Error(codes.Internal, "signing failed")
		}
		if err := s.Store.RecordCertificate(ctx, KindNodeIdentity, &nodeID, iss); err != nil {
			s.Log.Error("renew: record failed", "node", nodeID, "err", err)
			return nil, status.Error(codes.Unavailable, "recording certificate failed")
		}
		s.Log.Info("renew: node identity issued", "node", nodeID, "serial", SerialHex(iss.Serial), "previous", serial)
		return &fleetv1.RenewResponse{CertChainPem: s.CAs.Node.ChainPEM(iss), CaPem: s.CAs.Node.RootPEM()}, nil
	case fleetv1.RenewRequest_DOCKER_SERVER:
		return s.renewDocker(ctx, nodeID, pub)
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown certificate kind")
	}
}

func (s *Server) renewDocker(ctx context.Context, nodeID int64, pub any) (*fleetv1.RenewResponse, error) {
	pol, err := s.Store.NodePolicy(ctx, nodeID)
	if err != nil {
		s.Log.Error("renew docker: node lookup failed", "node", nodeID, "err", err)
		return nil, status.Error(codes.Unavailable, "node lookup failed")
	}
	if !pol.DockerCertsByAgent {
		return nil, status.Error(codes.FailedPrecondition, "docker certificates are not issued by the gateway for this node")
	}
	var dns []string
	if pol.Hostname != "" {
		dns = append(dns, pol.Hostname)
	}
	dns = append(dns, "localhost")
	var ips []net.IP
	for _, a := range []string{pol.PrimaryIP, pol.PublicIP} {
		if ip := net.ParseIP(a); ip != nil {
			ips = append(ips, ip)
		}
	}
	ips = append(ips, net.IPv4(127, 0, 0, 1))
	iss, wait, err := s.Store.IssueDockerServer(ctx, nodeID, s.DockerPace, func() (*pki.Issued, error) {
		return s.CAs.Docker.SignDockerServer(pub, dns, ips, DockerServerTTL)
	})
	if err != nil {
		s.Log.Error("renew docker: issue failed", "node", nodeID, "err", err)
		return nil, status.Error(codes.Unavailable, "docker certificate issuance failed")
	}
	if iss == nil {
		secs := int64(math.Ceil(wait.Seconds()))
		if secs < 1 {
			secs = 1
		}
		_ = grpc.SetTrailer(ctx, metadata.Pairs(RetryAfterKey, strconv.FormatInt(secs, 10)))
		return nil, status.Error(codes.ResourceExhausted,
			fmt.Sprintf("docker certificate issuance is paced fleet-wide; retry after %d seconds", secs))
	}
	s.Log.Info("renew: docker server certificate issued", "node", nodeID, "serial", SerialHex(iss.Serial))
	return &fleetv1.RenewResponse{CertChainPem: s.CAs.Docker.ChainPEM(iss), CaPem: s.CAs.Docker.CertPEM()}, nil
}
