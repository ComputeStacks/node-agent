// Package identity manages the node's fleet identity: the ECDSA key and the
// certificate chain issued by the Node Identity CA, the pinned fleet root, and
// the TLS client used to dial the fleet gateway.
//
// Files in Store.Dir: key.pem (0600) and cert.pem (0644, leaf followed by the
// issuing intermediate). The root certificate is installed out of band and is
// never taken from the network.
package identity

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"cs-agent/fleet/pki"
)

const (
	keyFile  = "key.pem"
	certFile = "cert.pem"
)

var (
	// ErrNotEnrolled means key.pem or cert.pem is absent.
	ErrNotEnrolled = errors.New("identity: node is not enrolled")
	// ErrExpired means the identity certificate is outside its validity period.
	ErrExpired = errors.New("identity: certificate expired or not yet valid")
)

// Store reads and writes the node identity files.
type Store struct {
	Dir      string
	RootPath string
}

// NewStore returns a Store for dir, trusting the root certificate at rootPath.
func NewStore(dir, rootPath string) *Store {
	return &Store{Dir: dir, RootPath: rootPath}
}

// Identity is a loaded, verified node identity.
type Identity struct {
	Cert     tls.Certificate
	Leaf     *x509.Certificate
	NodeID   int64
	NotAfter time.Time
}

func (s *Store) keyPath() string  { return filepath.Join(s.Dir, keyFile) }
func (s *Store) certPath() string { return filepath.Join(s.Dir, certFile) }

// Root returns the pinned fleet root as a pool and as a certificate.
func (s *Store) Root() (*x509.CertPool, *x509.Certificate, error) {
	data, err := os.ReadFile(s.RootPath)
	if err != nil {
		return nil, nil, fmt.Errorf("identity: fleet root: %w", err)
	}
	root, err := pki.ParseCertPEM(data)
	if err != nil {
		return nil, nil, fmt.Errorf("identity: fleet root %s: %w", s.RootPath, err)
	}
	if !root.IsCA || !root.BasicConstraintsValid {
		return nil, nil, fmt.Errorf("identity: fleet root %s is not a CA", s.RootPath)
	}
	if err := root.CheckSignatureFrom(root); err != nil {
		return nil, nil, fmt.Errorf("identity: fleet root %s is not self-signed: %w", s.RootPath, err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(root)
	return pool, root, nil
}

// Load reads and verifies the identity: the chain must lead to the root, the
// leaf must carry a node identity and match the key. It returns ErrNotEnrolled
// when either file is absent, and an error wrapping ErrExpired when the leaf is
// outside its validity period.
func (s *Store) Load() (*Identity, error) {
	keyPEM, err := os.ReadFile(s.keyPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotEnrolled
	} else if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	chainPEM, err := os.ReadFile(s.certPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotEnrolled
	} else if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	return s.verify(keyPEM, chainPEM, time.Now())
}

// Save verifies keyPEM and chainPEM like Load, then replaces key.pem and
// cert.pem. Each file is written to a temporary file in Dir, synced and
// renamed into place; the directory is synced last. Nothing is changed when
// verification fails. Dir is created 0700 if missing.
func (s *Store) Save(keyPEM, chainPEM []byte) error {
	if _, err := s.verify(keyPEM, chainPEM, time.Now()); err != nil {
		return err
	}
	if err := os.MkdirAll(s.Dir, 0o700); err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	keyTmp, err := writeTemp(s.Dir, keyFile, keyPEM, 0o600)
	if err != nil {
		return err
	}
	certTmp, err := writeTemp(s.Dir, certFile, chainPEM, 0o644)
	if err != nil {
		os.Remove(keyTmp)
		return err
	}
	if err := os.Rename(keyTmp, s.keyPath()); err != nil {
		os.Remove(keyTmp)
		os.Remove(certTmp)
		return fmt.Errorf("identity: %w", err)
	}
	if err := os.Rename(certTmp, s.certPath()); err != nil {
		os.Remove(certTmp)
		return fmt.Errorf("identity: %w", err)
	}
	return syncDir(s.Dir)
}

// writeTemp writes data to a new temporary file in dir and syncs it.
func writeTemp(dir, name string, data []byte, perm os.FileMode) (string, error) {
	f, err := os.CreateTemp(dir, "."+name+".tmp-*")
	if err != nil {
		return "", fmt.Errorf("identity: %w", err)
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
			os.Remove(f.Name())
		}
	}()
	if err := f.Chmod(perm); err != nil {
		return "", fmt.Errorf("identity: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		return "", fmt.Errorf("identity: %w", err)
	}
	if err := f.Sync(); err != nil {
		return "", fmt.Errorf("identity: %w", err)
	}
	if err := f.Close(); err != nil {
		return "", fmt.Errorf("identity: %w", err)
	}
	ok = true
	return f.Name(), nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("identity: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("identity: sync %s: %w", dir, err)
	}
	return nil
}

func (s *Store) verify(keyPEM, chainPEM []byte, now time.Time) (*Identity, error) {
	certs, err := parseCerts(chainPEM)
	if err != nil {
		return nil, err
	}
	leaf := certs[0]
	if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return nil, fmt.Errorf("%w (valid %s to %s)", ErrExpired,
			leaf.NotBefore.UTC().Format(time.RFC3339), leaf.NotAfter.UTC().Format(time.RFC3339))
	}
	roots, _, err := s.Root()
	if err != nil {
		return nil, err
	}
	inter := x509.NewCertPool()
	for _, c := range certs[1:] {
		inter.AddCert(c)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: inter,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		CurrentTime:   now,
	}); err != nil {
		return nil, fmt.Errorf("identity: certificate does not chain to the fleet root: %w", err)
	}
	nodeID, err := pki.NodeIDFromCert(leaf)
	if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	key, err := pki.ParseKeyPEM(keyPEM)
	if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	pub, ok := leaf.PublicKey.(*ecdsa.PublicKey)
	if !ok || !pub.Equal(&key.PublicKey) {
		return nil, errors.New("identity: key does not match certificate")
	}
	tc := tls.Certificate{PrivateKey: key, Leaf: leaf}
	for _, c := range certs {
		tc.Certificate = append(tc.Certificate, c.Raw)
	}
	return &Identity{Cert: tc, Leaf: leaf, NodeID: nodeID, NotAfter: leaf.NotAfter}, nil
}

// parseCerts returns every CERTIFICATE block in data, leaf first.
func parseCerts(data []byte) ([]*x509.Certificate, error) {
	var out []*x509.Certificate
	for {
		var block *pem.Block
		block, data = pem.Decode(data)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		c, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("identity: parse certificate: %w", err)
		}
		out = append(out, c)
	}
	if len(out) == 0 {
		return nil, errors.New("identity: no certificate in chain")
	}
	return out, nil
}

// NeedsRenewal reports whether less than a third of the certificate's
// lifetime remains at now.
func NeedsRenewal(id *Identity, now time.Time) bool {
	if id == nil || id.Leaf == nil {
		return true
	}
	life := id.Leaf.NotAfter.Sub(id.Leaf.NotBefore)
	return id.Leaf.NotAfter.Sub(now) < life/3
}

// NewKeyAndCSR generates an ECDSA P-256 key and a CSR for it. The CSR carries
// no identity: the gateway only uses its public key.
func NewKeyAndCSR() (keyPEM []byte, csrDER []byte, err error) {
	key, err := pki.NewECKey(elliptic.P256())
	if err != nil {
		return nil, nil, err
	}
	keyPEM, err = pki.MarshalKeyPEM(key)
	if err != nil {
		return nil, nil, err
	}
	csrDER, err = x509.CreateCertificateRequest(rand.Reader,
		&x509.CertificateRequest{Subject: pkix.Name{CommonName: "cs-agent"}}, key)
	if err != nil {
		return nil, nil, fmt.Errorf("identity: create CSR: %w", err)
	}
	return keyPEM, csrDER, nil
}
