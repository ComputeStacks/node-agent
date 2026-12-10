// Package pki issues and checks the certificates used by the fleet protocol.
//
// Hierarchy: an offline root (ECDSA P-384, pathlen 1) signs two online
// intermediates (pathlen 0): the Node Identity CA, which issues node identity
// and gateway server certificates, and the Docker API CA, which issues dockerd
// server certificates and the controller's Docker client certificate.
//
// Certificate identity (SANs, CN) always comes from the caller's arguments.
// A CSR only ever contributes its public key.
package pki

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	nodeURIPrefix = "urn:computestacks:node:"
	gatewayURI    = "urn:computestacks:gateway"

	// backdate is subtracted from NotBefore to tolerate clock skew.
	backdate = 5 * time.Minute
)

// Issued is a freshly signed certificate.
type Issued struct {
	DER               []byte
	Cert              *x509.Certificate
	Serial            *big.Int
	NotBefore         time.Time
	NotAfter          time.Time
	FingerprintSHA256 string // lowercase hex SHA-256 of DER
}

// PEM returns the certificate as a PEM block.
func (i *Issued) PEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: i.DER})
}

// CA is an online intermediate CA with its signing key.
type CA struct {
	Cert *x509.Certificate
	Root *x509.Certificate

	signer crypto.Signer
}

// LoadCA loads an intermediate CA. certPEM and rootPEM are PEM certificates;
// encKey is the age-encrypted PEM private key. It checks that the certificate
// is a CA, chains to root, and matches the key.
func LoadCA(certPEM, rootPEM, encKey []byte, passphrase string) (*CA, error) {
	cert, err := ParseCertPEM(certPEM)
	if err != nil {
		return nil, fmt.Errorf("pki: CA cert: %w", err)
	}
	root, err := ParseCertPEM(rootPEM)
	if err != nil {
		return nil, fmt.Errorf("pki: root cert: %w", err)
	}
	if !cert.IsCA || !cert.BasicConstraintsValid {
		return nil, errors.New("pki: CA cert is not a CA")
	}
	if !root.IsCA || !root.BasicConstraintsValid {
		return nil, errors.New("pki: root cert is not a CA")
	}
	if err := root.CheckSignatureFrom(root); err != nil {
		return nil, fmt.Errorf("pki: root is not self-signed: %w", err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	if _, err := cert.Verify(x509.VerifyOptions{
		Roots:       roots,
		KeyUsages:   []x509.ExtKeyUsage{x509.ExtKeyUsageAny},
		CurrentTime: time.Now(),
	}); err != nil {
		return nil, fmt.Errorf("pki: CA cert does not chain to root: %w", err)
	}
	keyPEM, err := DecryptKey(encKey, passphrase)
	if err != nil {
		return nil, err
	}
	key, err := ParseKeyPEM(keyPEM)
	if err != nil {
		return nil, err
	}
	pub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || !pub.Equal(&key.PublicKey) {
		return nil, errors.New("pki: CA key does not match CA cert")
	}
	return &CA{Cert: cert, Root: root, signer: key}, nil
}

// ParseCertPEM parses the first CERTIFICATE block in data.
func ParseCertPEM(data []byte) (*x509.Certificate, error) {
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			return nil, errors.New("no CERTIFICATE PEM block")
		}
		if block.Type == "CERTIFICATE" {
			return x509.ParseCertificate(block.Bytes)
		}
	}
}

// CertPEM returns this intermediate's certificate as PEM.
func (c *CA) CertPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Cert.Raw})
}

// RootPEM returns the root certificate as PEM.
func (c *CA) RootPEM() []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Root.Raw})
}

// ChainPEM returns leaf followed by this intermediate (not the root).
func (c *CA) ChainPEM(leaf *Issued) []byte {
	var b bytes.Buffer
	b.Write(leaf.PEM())
	b.Write(c.CertPEM())
	return b.Bytes()
}

// SignNodeIdentity issues a node identity certificate (serverAuth and
// clientAuth) with URI SAN urn:computestacks:node:<nodeID> and CN node-<nodeID>.
func (c *CA) SignNodeIdentity(pub crypto.PublicKey, nodeID int64, ttl time.Duration) (*Issued, error) {
	if nodeID <= 0 {
		return nil, fmt.Errorf("pki: invalid node id %d", nodeID)
	}
	u, err := url.Parse(nodeURIPrefix + strconv.FormatInt(nodeID, 10))
	if err != nil {
		return nil, err
	}
	return c.issue(pub, ttl, &x509.Certificate{
		Subject:     pkix.Name{CommonName: "node-" + strconv.FormatInt(nodeID, 10)},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		URIs:        []*url.URL{u},
	})
}

// SignGatewayServer issues the gateway's TLS server certificate with URI SAN
// urn:computestacks:gateway.
func (c *CA) SignGatewayServer(pub crypto.PublicKey, dnsNames []string, ips []net.IP, ttl time.Duration) (*Issued, error) {
	if len(dnsNames) == 0 && len(ips) == 0 {
		return nil, errors.New("pki: gateway cert needs a DNS name or IP")
	}
	u, err := url.Parse(gatewayURI)
	if err != nil {
		return nil, err
	}
	return c.issue(pub, ttl, &x509.Certificate{
		Subject:     pkix.Name{CommonName: serverCN(dnsNames, ips, "gateway")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:    dnsNames,
		IPAddresses: ips,
		URIs:        []*url.URL{u},
	})
}

// SignDockerServer issues a dockerd TLS server certificate (serverAuth only).
func (c *CA) SignDockerServer(pub crypto.PublicKey, dnsNames []string, ips []net.IP, ttl time.Duration) (*Issued, error) {
	if len(dnsNames) == 0 && len(ips) == 0 {
		return nil, errors.New("pki: docker server cert needs a DNS name or IP")
	}
	return c.issue(pub, ttl, &x509.Certificate{
		Subject:     pkix.Name{CommonName: serverCN(dnsNames, ips, "dockerd")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:    dnsNames,
		IPAddresses: ips,
	})
}

// SignDockerClient issues a Docker API client certificate (clientAuth only).
func (c *CA) SignDockerClient(pub crypto.PublicKey, cn string, ttl time.Duration) (*Issued, error) {
	if cn == "" {
		return nil, errors.New("pki: docker client cert needs a CN")
	}
	return c.issue(pub, ttl, &x509.Certificate{
		Subject:     pkix.Name{CommonName: cn},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	})
}

func serverCN(dnsNames []string, ips []net.IP, fallback string) string {
	if len(dnsNames) > 0 {
		return dnsNames[0]
	}
	if len(ips) > 0 {
		return ips[0].String()
	}
	return fallback
}

// issue fills the rules common to all leaves and signs tmpl.
func (c *CA) issue(pub crypto.PublicKey, ttl time.Duration, tmpl *x509.Certificate) (*Issued, error) {
	if err := checkPublicKey(pub); err != nil {
		return nil, err
	}
	now := time.Now()
	notBefore, notAfter, err := validity(now, ttl, c.Cert.NotAfter)
	if err != nil {
		return nil, err
	}
	serial, err := newSerial()
	if err != nil {
		return nil, err
	}
	tmpl.SerialNumber = serial
	tmpl.NotBefore = notBefore
	tmpl.NotAfter = notAfter
	tmpl.KeyUsage = x509.KeyUsageDigitalSignature
	tmpl.BasicConstraintsValid = true
	tmpl.IsCA = false
	tmpl.AuthorityKeyId = c.Cert.SubjectKeyId
	der, err := x509.CreateCertificate(rand.Reader, tmpl, c.Cert, pub, c.signer)
	if err != nil {
		return nil, fmt.Errorf("pki: sign: %w", err)
	}
	return newIssued(der)
}

// validity returns [now-backdate, min(now+ttl, cap)].
func validity(now time.Time, ttl time.Duration, cap time.Time) (time.Time, time.Time, error) {
	if ttl <= 0 {
		return time.Time{}, time.Time{}, errors.New("pki: ttl must be positive")
	}
	if !now.Before(cap) {
		return time.Time{}, time.Time{}, errors.New("pki: issuing CA has expired")
	}
	notAfter := now.Add(ttl)
	if notAfter.After(cap) {
		notAfter = cap
	}
	return now.Add(-backdate), notAfter, nil
}

var serialLimit = new(big.Int).Lsh(big.NewInt(1), 128)

// newSerial returns a random positive serial below 2^128.
func newSerial() (*big.Int, error) {
	for {
		n, err := rand.Int(rand.Reader, serialLimit)
		if err != nil {
			return nil, err
		}
		if n.Sign() > 0 {
			return n, nil
		}
	}
}

func newIssued(der []byte) (*Issued, error) {
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(der)
	return &Issued{
		DER:               der,
		Cert:              cert,
		Serial:            cert.SerialNumber,
		NotBefore:         cert.NotBefore,
		NotAfter:          cert.NotAfter,
		FingerprintSHA256: hex.EncodeToString(sum[:]),
	}, nil
}

func checkPublicKey(pub crypto.PublicKey) error {
	ec, ok := pub.(*ecdsa.PublicKey)
	if !ok {
		return fmt.Errorf("pki: public key is %T, want ECDSA", pub)
	}
	if ec.Curve != elliptic.P256() && ec.Curve != elliptic.P384() {
		return errors.New("pki: only P-256 and P-384 keys are accepted")
	}
	return nil
}

// ParseCSR parses a DER PKCS#10 request, checks its signature and returns its
// public key. Only ECDSA P-256/P-384 keys are accepted. The CSR's subject and
// SANs are ignored.
func ParseCSR(der []byte) (crypto.PublicKey, error) {
	csr, err := x509.ParseCertificateRequest(der)
	if err != nil {
		return nil, fmt.Errorf("pki: parse CSR: %w", err)
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, fmt.Errorf("pki: CSR signature: %w", err)
	}
	if err := checkPublicKey(csr.PublicKey); err != nil {
		return nil, err
	}
	return csr.PublicKey, nil
}

// NodeIDFromCert returns the node id from the certificate's single
// urn:computestacks:node:<id> URI SAN.
func NodeIDFromCert(cert *x509.Certificate) (int64, error) {
	if cert == nil {
		return 0, errors.New("pki: nil certificate")
	}
	var id int64
	found := 0
	for _, u := range cert.URIs {
		s := u.String()
		if !strings.HasPrefix(s, nodeURIPrefix) {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimPrefix(s, nodeURIPrefix), 10, 64)
		if err != nil || n <= 0 {
			return 0, fmt.Errorf("pki: malformed node URI %q", s)
		}
		id = n
		found++
	}
	switch found {
	case 0:
		return 0, errors.New("pki: certificate has no node identity")
	case 1:
		return id, nil
	default:
		return 0, errors.New("pki: certificate has more than one node identity")
	}
}

// IsGatewayCert reports whether cert carries the gateway URI SAN.
func IsGatewayCert(cert *x509.Certificate) bool {
	if cert == nil {
		return false
	}
	for _, u := range cert.URIs {
		if u.String() == gatewayURI {
			return true
		}
	}
	return false
}
