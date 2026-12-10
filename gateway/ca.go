package gateway

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"cs-agent/fleet/pki"
)

// Leaf lifetimes.
const (
	NodeIdentityTTL  = 30 * 24 * time.Hour
	GatewayServerTTL = 30 * 24 * time.Hour
	DockerServerTTL  = 90 * 24 * time.Hour
	DockerClientTTL  = 30 * 24 * time.Hour

	gatewayCertEvery  = 24 * time.Hour
	gatewayCertRetry  = time.Hour
	dockerClientCheck = time.Hour
	dockerClientCN    = "portal"
)

// CAs holds the two online intermediates.
type CAs struct {
	Node   *pki.CA // Node Identity CA: node identities and the gateway server cert
	Docker *pki.CA // Docker API CA: dockerd server and controller client certs
}

// LoadCAs reads root.pem, node-ca.pem, node-ca.key.age, docker-ca.pem and
// docker-ca.key.age from dir.
func LoadCAs(dir, passphrase string) (*CAs, error) {
	read := func(name string) ([]byte, error) {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return nil, fmt.Errorf("CA: %w", err)
		}
		return b, nil
	}
	root, err := read("root.pem")
	if err != nil {
		return nil, err
	}
	load := func(prefix string) (*pki.CA, error) {
		cert, err := read(prefix + ".pem")
		if err != nil {
			return nil, err
		}
		key, err := read(prefix + ".key.age")
		if err != nil {
			return nil, err
		}
		ca, err := pki.LoadCA(cert, root, key, passphrase)
		if err != nil {
			return nil, fmt.Errorf("CA %s: %w", prefix, err)
		}
		return ca, nil
	}
	cas := &CAs{}
	if cas.Node, err = load("node-ca"); err != nil {
		return nil, err
	}
	if cas.Docker, err = load("docker-ca"); err != nil {
		return nil, err
	}
	if cas.Node.Cert.Equal(cas.Docker.Cert) {
		return nil, errors.New("CA: node-ca.pem and docker-ca.pem are the same certificate")
	}
	return cas, nil
}

// certRecorder is the audit write the certificate managers need.
type certRecorder interface {
	RecordCertificate(ctx context.Context, kind string, nodeID *int64, iss *pki.Issued) error
}

// GatewayCert is the gateway's own TLS server certificate, issued at boot
// from the Node Identity CA with a fresh key and re-issued daily.
type GatewayCert struct {
	ca    *pki.CA
	dns   []string
	ips   []net.IP
	store certRecorder
	log   *slog.Logger
	cur   atomic.Pointer[tls.Certificate]
}

// NewGatewayCert returns a manager with no certificate yet; call Rotate.
func NewGatewayCert(ca *pki.CA, dnsNames []string, ips []net.IP, store certRecorder, log *slog.Logger) *GatewayCert {
	return &GatewayCert{ca: ca, dns: dnsNames, ips: ips, store: store, log: log}
}

// Rotate issues and records a new certificate and starts serving it.
func (g *GatewayCert) Rotate(ctx context.Context) error {
	key, err := pki.NewECKey(elliptic.P256())
	if err != nil {
		return err
	}
	iss, err := g.ca.SignGatewayServer(&key.PublicKey, g.dns, g.ips, GatewayServerTTL)
	if err != nil {
		return err
	}
	if err := g.store.RecordCertificate(ctx, KindGatewayServer, nil, iss); err != nil {
		return err
	}
	g.cur.Store(&tls.Certificate{
		Certificate: [][]byte{iss.DER, g.ca.Cert.Raw},
		PrivateKey:  key,
		Leaf:        iss.Cert,
	})
	g.log.Info("gateway server certificate issued", "serial", SerialHex(iss.Serial), "not_after", iss.NotAfter)
	return nil
}

// GetCertificate is the tls.Config hook.
func (g *GatewayCert) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	c := g.cur.Load()
	if c == nil {
		return nil, errors.New("gateway certificate not issued yet")
	}
	return c, nil
}

// Run re-issues the certificate daily (hourly retries on failure) until ctx
// ends.
func (g *GatewayCert) Run(ctx context.Context) {
	wait := gatewayCertEvery
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if err := g.Rotate(ctx); err != nil {
			g.log.Error("gateway server certificate rotation failed", "err", err)
			wait = gatewayCertRetry
		} else {
			wait = gatewayCertEvery
		}
	}
}

// DockerClientCert keeps the controller's Docker API client certificate
// (key.pem, cert.pem) fresh in a directory.
type DockerClientCert struct {
	ca    *pki.CA
	dir   string
	store certRecorder
	log   *slog.Logger
	now   func() time.Time
}

// NewDockerClientCert returns a writer for dir, signing with the Docker API CA.
func NewDockerClientCert(ca *pki.CA, dir string, store certRecorder, log *slog.Logger) *DockerClientCert {
	return &DockerClientCert{ca: ca, dir: dir, store: store, log: log, now: time.Now}
}

// Ensure issues a new certificate when the current one is missing, not from
// this CA, or has less than a third of its lifetime left.
func (d *DockerClientCert) Ensure(ctx context.Context) error {
	if d.fresh() {
		return nil
	}
	key, err := pki.NewECKey(elliptic.P256())
	if err != nil {
		return err
	}
	iss, err := d.ca.SignDockerClient(&key.PublicKey, dockerClientCN, DockerClientTTL)
	if err != nil {
		return err
	}
	if err := d.store.RecordCertificate(ctx, KindDockerClient, nil, iss); err != nil {
		return err
	}
	if err := d.write(key, iss); err != nil {
		return err
	}
	d.log.Info("docker client certificate written", "dir", d.dir, "serial", SerialHex(iss.Serial), "not_after", iss.NotAfter)
	return nil
}

func (d *DockerClientCert) fresh() bool {
	b, err := os.ReadFile(filepath.Join(d.dir, "cert.pem"))
	if err != nil {
		return false
	}
	cert, err := pki.ParseCertPEM(b)
	if err != nil || cert.CheckSignatureFrom(d.ca.Cert) != nil {
		return false
	}
	if _, err := os.Stat(filepath.Join(d.dir, "key.pem")); err != nil {
		return false
	}
	life := cert.NotAfter.Sub(cert.NotBefore)
	return cert.NotAfter.Sub(d.now()) > life/3
}

func (d *DockerClientCert) write(key *ecdsa.PrivateKey, iss *pki.Issued) error {
	keyPEM, err := pki.MarshalKeyPEM(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(d.dir, 0o755); err != nil {
		return err
	}
	// Key first: a reader that catches the gap sees a new key with the old
	// cert and fails one handshake, never a cert whose key is gone.
	if err := writeAtomic(filepath.Join(d.dir, "key.pem"), keyPEM, 0o600); err != nil {
		return err
	}
	return writeAtomic(filepath.Join(d.dir, "cert.pem"), d.ca.ChainPEM(iss), 0o644)
}

// Run checks the certificate hourly until ctx ends.
func (d *DockerClientCert) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(dockerClientCheck):
		}
		if err := d.Ensure(ctx); err != nil {
			d.log.Error("docker client certificate renewal failed", "err", err)
		}
	}
}

// writeAtomic writes data to a temp file in the same directory, syncs it,
// sets perm and renames it over path.
func writeAtomic(path string, data []byte, perm os.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".tmp*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if err := f.Chmod(perm); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// nodeCAPool is the client-certificate trust pool: the Node Identity CA
// only. A Docker API CA certificate must never authenticate to the gateway.
func nodeCAPool(node *pki.CA) *x509.CertPool {
	p := x509.NewCertPool()
	p.AddCert(node.Cert)
	return p
}
