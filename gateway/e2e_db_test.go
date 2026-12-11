package gateway

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/x509"
	"strconv"
	"strings"
	"testing"
	"time"

	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func enroll(t *testing.T, c fleetv1.FleetClient, token string) (*fleetv1.EnrollResponse, *ecdsa.PrivateKey, error) {
	t.Helper()
	key := newKey(t)
	resp, err := c.Enroll(ctxT(t), &fleetv1.EnrollRequest{Token: token, CsrDer: csrFor(t, key), AgentVersion: "test"})
	return resp, key, err
}

func wantCode(t *testing.T, what string, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("%s: got %v, want %v", what, err, code)
	}
}

func renew(t *testing.T, c fleetv1.FleetClient, kind fleetv1.RenewRequest_Kind, opts ...grpc.CallOption) (*fleetv1.RenewResponse, error) {
	t.Helper()
	return c.Renew(ctxT(t), &fleetv1.RenewRequest{Kind: kind, CsrDer: csrFor(t, newKey(t))}, opts...)
}

func TestEnrollEndToEnd(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	srv, addr := startServer(t, cas, s, s, 10*time.Minute)
	anon := dial(t, cas, addr, nil)

	node := insertNode(t, s, "n1.example.test", true, false)
	insertToken(t, s, node, "tok-1", time.Hour)
	insertToken(t, s, node, "tok-expired", -time.Second)

	// Bad tokens all look the same to the caller.
	for _, tok := range []string{"", "nope", "tok-expired"} {
		_, _, err := enroll(t, anon, tok)
		wantCode(t, "token "+tok, err, codes.PermissionDenied)
	}

	resp, key, err := enroll(t, anon, "tok-1")
	if err != nil {
		t.Fatal(err)
	}
	if resp.NodeId != node || !bytes.Equal(resp.RootPem, cas.Node.RootPEM()) {
		t.Fatalf("enroll response: node %d", resp.NodeId)
	}
	cert := tlsCert(t, resp.CertChainPem, key)
	leaf, _ := x509.ParseCertificate(cert.Certificate[0])
	if id, err := pki.NodeIDFromCert(leaf); err != nil || id != node {
		t.Fatalf("leaf identity %d %v", id, err)
	}
	_, _, err = enroll(t, anon, "tok-1")
	wantCode(t, "reused token", err, codes.PermissionDenied)

	// mTLS call accepted.
	c := dial(t, cas, addr, cert)
	r, err := renew(t, c, fleetv1.RenewRequest_NODE_IDENTITY)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(r.CaPem, cas.Node.RootPEM()) {
		t.Fatal("NODE_IDENTITY ca_pem must be the root")
	}
	renewed := tlsCert(t, r.CertChainPem, nil)
	rl, _ := x509.ParseCertificate(renewed.Certificate[0])
	if id, _ := pki.NodeIDFromCert(rl); id != node {
		t.Fatalf("renewed identity for node %d", id)
	}

	// Re-enrollment revokes the earlier identities and closes the node's
	// sessions; the new identity works.
	closed := make(chan struct{})
	srv.Registry.Register(node, SessionConnect, SessionCert{Serial: SerialHex(rl.SerialNumber)}, func() { close(closed) })
	insertToken(t, s, node, "tok-2", time.Hour)
	resp2, key2, err := enroll(t, anon, "tok-2")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-closed:
	default:
		t.Fatal("re-enroll did not close the node's sessions")
	}
	_, err = renew(t, c, fleetv1.RenewRequest_NODE_IDENTITY)
	wantCode(t, "revoked by re-enroll", err, codes.PermissionDenied)
	c2 := dial(t, cas, addr, tlsCert(t, resp2.CertChainPem, key2))
	if _, err := renew(t, c2, fleetv1.RenewRequest_NODE_IDENTITY); err != nil {
		t.Fatal(err)
	}

	// Explicit revoke → rejected on the same connection.
	if _, err := s.RevokeNodeIdentities(ctxT(t), node, "test"); err != nil {
		t.Fatal(err)
	}
	_, err = renew(t, c2, fleetv1.RenewRequest_NODE_IDENTITY)
	wantCode(t, "revoked", err, codes.PermissionDenied)

	// A valid certificate for an unrecorded serial is rejected.
	k := newKey(t)
	stray, _ := cas.Node.SignNodeIdentity(&k.PublicKey, node, time.Hour)
	_, err = renew(t, dial(t, cas, addr, tlsCert(t, cas.Node.ChainPEM(stray), k)), fleetv1.RenewRequest_NODE_IDENTITY)
	wantCode(t, "unrecorded serial", err, codes.PermissionDenied)

	// Docker API CA client cert never authenticates.
	dk := newKey(t)
	dc, _ := cas.Docker.SignDockerClient(&dk.PublicKey, "portal", time.Hour)
	_, err = renew(t, dial(t, cas, addr, tlsCert(t, cas.Docker.ChainPEM(dc), dk)), fleetv1.RenewRequest_NODE_IDENTITY)
	wantCode(t, "docker CA client cert", err, codes.Unavailable)

	// The gateway server certificate was recorded.
	var n int
	if err := s.pool.QueryRow(ctxT(t), `SELECT count(*) FROM fleet_certificates WHERE kind='gateway_server' AND node_id IS NULL`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("gateway_server rows: %d %v", n, err)
	}
}

// enrolled returns a client authenticated as a fresh node.
func enrolled(t *testing.T, s *Store, cas *CAs, addr, host string, active, docker bool) (fleetv1.FleetClient, int64) {
	t.Helper()
	node := insertNode(t, s, host, true, docker)
	tok := "tok-" + host
	insertToken(t, s, node, tok, time.Hour)
	resp, key, err := enroll(t, dial(t, cas, addr, nil), tok)
	if err != nil {
		t.Fatal(err)
	}
	if !active {
		exec(t, s, `UPDATE nodes SET active = false WHERE id = $1`, node)
	}
	return dial(t, cas, addr, tlsCert(t, resp.CertChainPem, key)), node
}

func TestInactiveNodeRejected(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	_, addr := startServer(t, cas, s, s, time.Minute)
	c, node := enrolled(t, s, cas, addr, "n1", false, false)
	_, err := renew(t, c, fleetv1.RenewRequest_NODE_IDENTITY)
	wantCode(t, "inactive", err, codes.PermissionDenied)
	exec(t, s, `UPDATE nodes SET active = true WHERE id = $1`, node)
	if _, err := renew(t, c, fleetv1.RenewRequest_NODE_IDENTITY); err != nil {
		t.Fatal(err)
	}
}

func TestRenewDockerServer(t *testing.T) {
	s := dbStore(t)
	cas := testCAs(t)
	_, addr := startServer(t, cas, s, s, 10*time.Minute)

	off, _ := enrolled(t, s, cas, addr, "off.example.test", true, false)
	_, err := renew(t, off, fleetv1.RenewRequest_DOCKER_SERVER)
	wantCode(t, "docker_certs_by_agent=false", err, codes.FailedPrecondition)

	on, _ := enrolled(t, s, cas, addr, "on.example.test", true, true)
	r, err := renew(t, on, fleetv1.RenewRequest_DOCKER_SERVER)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(r.CaPem, cas.Docker.CertPEM()) {
		t.Fatal("DOCKER_SERVER ca_pem must be the Docker API CA only")
	}
	leaf, err := x509.ParseCertificate(tlsCert(t, r.CertChainPem, nil).Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(leaf.DNSNames, ",") != "on.example.test,localhost" {
		t.Errorf("DNS SANs %v", leaf.DNSNames)
	}
	var ips []string
	for _, ip := range leaf.IPAddresses {
		ips = append(ips, ip.String())
	}
	if strings.Join(ips, ",") != "10.0.0.5,203.0.113.5,127.0.0.1" {
		t.Errorf("IP SANs %v", ips)
	}
	if d := leaf.NotAfter.Sub(leaf.NotBefore); d < 89*24*time.Hour || d > 91*24*time.Hour {
		t.Errorf("lifetime %v", d)
	}
	if err := leaf.CheckSignatureFrom(cas.Docker.Cert); err != nil {
		t.Error(err)
	}

	// Second issuance inside the pace window, from another node.
	other, _ := enrolled(t, s, cas, addr, "other.example.test", true, true)
	var trailer metadata.MD
	_, err = renew(t, other, fleetv1.RenewRequest_DOCKER_SERVER, grpc.Trailer(&trailer))
	wantCode(t, "paced", err, codes.ResourceExhausted)
	vals := trailer.Get(RetryAfterKey)
	if len(vals) != 1 {
		t.Fatalf("trailer %v", trailer)
	}
	secs, _ := strconv.Atoi(vals[0])
	if secs < 590 || secs > 600 || !strings.Contains(status.Convert(err).Message(), vals[0]+" seconds") {
		t.Fatalf("retry-after %q, message %q", vals[0], status.Convert(err).Message())
	}
}
