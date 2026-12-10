package pki

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"

	"filippo.io/age"
	"filippo.io/age/armor"
)

// NewECKey generates an ECDSA key on curve (P-256 or P-384).
func NewECKey(curve elliptic.Curve) (*ecdsa.PrivateKey, error) {
	if curve != elliptic.P256() && curve != elliptic.P384() {
		return nil, errors.New("pki: only P-256 and P-384 keys are supported")
	}
	return ecdsa.GenerateKey(curve, rand.Reader)
}

// MarshalKeyPEM encodes key as a PKCS#8 "PRIVATE KEY" PEM block.
func MarshalKeyPEM(key *ecdsa.PrivateKey) ([]byte, error) {
	if key == nil {
		return nil, errors.New("pki: nil key")
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// ParseKeyPEM decodes an ECDSA private key from a PKCS#8 "PRIVATE KEY" or
// SEC 1 "EC PRIVATE KEY" PEM block.
func ParseKeyPEM(data []byte) (*ecdsa.PrivateKey, error) {
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, errors.New("pki: no PEM block in key data")
	}
	switch block.Type {
	case "PRIVATE KEY":
		k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("pki: parse key: %w", err)
		}
		ec, ok := k.(*ecdsa.PrivateKey)
		if !ok {
			return nil, fmt.Errorf("pki: key is %T, want ECDSA", k)
		}
		return ec, nil
	case "EC PRIVATE KEY":
		k, err := x509.ParseECPrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("pki: parse key: %w", err)
		}
		return k, nil
	default:
		return nil, fmt.Errorf("pki: unexpected PEM block %q", block.Type)
	}
}

// EncryptKey encrypts keyPEM to an ASCII-armored age file protected by an
// scrypt passphrase.
func EncryptKey(keyPEM []byte, passphrase string) ([]byte, error) {
	if passphrase == "" {
		return nil, errors.New("pki: empty passphrase")
	}
	r, err := age.NewScryptRecipient(passphrase)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	aw := armor.NewWriter(&buf)
	w, err := age.Encrypt(aw, r)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(keyPEM); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	if err := aw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecryptKey reverses EncryptKey. A wrong passphrase returns an error.
func DecryptKey(enc []byte, passphrase string) ([]byte, error) {
	if passphrase == "" {
		return nil, errors.New("pki: empty passphrase")
	}
	id, err := age.NewScryptIdentity(passphrase)
	if err != nil {
		return nil, err
	}
	r, err := age.Decrypt(armor.NewReader(bytes.NewReader(enc)), id)
	if err != nil {
		return nil, fmt.Errorf("pki: decrypt key: %w", err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("pki: decrypt key: %w", err)
	}
	return out, nil
}
