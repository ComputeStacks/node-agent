package identity

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"time"

	"cs-agent/fleet/pki"
	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

// Client keepalive. The gateway's keepalive enforcement policy must allow
// pings this often, without active streams.
const (
	keepaliveTime    = 30 * time.Second
	keepaliveTimeout = 10 * time.Second
)

// TLSConfig returns the client TLS configuration for the gateway: TLS 1.3,
// the pinned fleet root, serverName (or the host part of address when empty),
// and a peer that must present the gateway identity. When rl is non-nil the
// node identity is offered as the client certificate.
func TLSConfig(address, serverName string, st *Store, rl *Reloader) (*tls.Config, error) {
	roots, _, err := st.Root()
	if err != nil {
		return nil, err
	}
	if serverName == "" {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return nil, fmt.Errorf("identity: gateway address %q: %w", address, err)
		}
		serverName = host
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    roots,
		ServerName: serverName,
		// Runs after the standard chain and name verification.
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 || !pki.IsGatewayCert(cs.PeerCertificates[0]) {
				return errors.New("identity: peer is not the fleet gateway")
			}
			return nil
		},
	}
	if rl != nil {
		cfg.GetClientCertificate = rl.GetClientCertificate
	}
	return cfg, nil
}

// Dial returns a gRPC client connection to the fleet gateway. The connection
// is lazy: it is established by the first RPC. withClientCert selects mTLS
// with the node identity served by rl (required for everything but Enroll).
func Dial(ctx context.Context, address, serverName string, st *Store, rl *Reloader, withClientCert bool) (*grpc.ClientConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if withClientCert && rl == nil {
		return nil, errors.New("identity: client certificate requested without a reloader")
	}
	if !withClientCert {
		rl = nil
	}
	cfg, err := TLSConfig(address, serverName, st, rl)
	if err != nil {
		return nil, err
	}
	return grpc.NewClient(address,
		grpc.WithTransportCredentials(credentials.NewTLS(cfg)),
		// Relayed admin calls carry up to the admin API's 10 MiB body.
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMessageBytes)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                keepaliveTime,
			Timeout:             keepaliveTimeout,
			PermitWithoutStream: true,
		}),
	)
}

// MaxMessageBytes is the largest gRPC message either side accepts: room for a
// 10 MiB admin request or response body plus framing, and for a full
// changelog batch.
const MaxMessageBytes = 16 << 20

// RenewIdentity replaces the node identity: a new key and CSR, Renew
// (NODE_IDENTITY) over the mTLS connection c, Save, then rl.Reload. The
// renewed certificate must name the same node as the current one.
func RenewIdentity(ctx context.Context, c fleetv1.FleetClient, st *Store, rl *Reloader) error {
	cur, err := st.Load()
	if err != nil {
		return err
	}
	keyPEM, csrDER, err := NewKeyAndCSR()
	if err != nil {
		return err
	}
	resp, err := c.Renew(ctx, &fleetv1.RenewRequest{
		Kind:   fleetv1.RenewRequest_NODE_IDENTITY,
		CsrDer: csrDER,
	})
	if err != nil {
		return fmt.Errorf("identity: renew: %w", err)
	}
	next, err := st.verify(keyPEM, resp.GetCertChainPem(), time.Now())
	if err != nil {
		return err
	}
	if next.NodeID != cur.NodeID {
		return fmt.Errorf("identity: renewed certificate is for node %d, this node is %d", next.NodeID, cur.NodeID)
	}
	if err := st.Save(keyPEM, resp.GetCertChainPem()); err != nil {
		return err
	}
	if rl != nil {
		return rl.Reload()
	}
	return nil
}
