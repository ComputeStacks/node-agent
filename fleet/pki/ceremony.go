package pki

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"time"
)

// NewRoot creates a self-signed root CA (P-384 key, pathlen 1).
func NewRoot(key *ecdsa.PrivateKey, cn string, ttl time.Duration) (*Issued, error) {
	if key == nil || key.Curve != elliptic.P384() {
		return nil, errors.New("pki: root key must be ECDSA P-384")
	}
	if cn == "" {
		return nil, errors.New("pki: root needs a CN")
	}
	if ttl <= 0 {
		return nil, errors.New("pki: ttl must be positive")
	}
	serial, err := newSerial()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             now.Add(-backdate),
		NotAfter:              now.Add(ttl),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            1,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, fmt.Errorf("pki: sign root: %w", err)
	}
	return newIssued(der)
}

// NewIntermediateCSR returns a DER CSR for an intermediate CA key. The CN is
// informational; SignIntermediate sets the subject itself.
func NewIntermediateCSR(key *ecdsa.PrivateKey, cn string) ([]byte, error) {
	if key == nil {
		return nil, errors.New("pki: nil key")
	}
	return x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: cn},
	}, key)
}

// SignIntermediate signs an intermediate CA (pathlen 0) for the public key in
// csrDER, with subject CN cn. NotAfter is capped at the root's NotAfter.
func SignIntermediate(root *x509.Certificate, rootKey crypto.Signer, csrDER []byte, cn string, ttl time.Duration) (*Issued, error) {
	if root == nil || !root.IsCA {
		return nil, errors.New("pki: root is not a CA")
	}
	if cn == "" {
		return nil, errors.New("pki: intermediate needs a CN")
	}
	pub, err := ParseCSR(csrDER)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	notBefore, notAfter, err := validity(now, ttl, root.NotAfter)
	if err != nil {
		return nil, err
	}
	serial, err := newSerial()
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
		AuthorityKeyId:        root.SubjectKeyId,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, root, pub, rootKey)
	if err != nil {
		return nil, fmt.Errorf("pki: sign intermediate: %w", err)
	}
	return newIssued(der)
}
