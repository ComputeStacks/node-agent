package pki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"net"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"
)

const passphrase = "correct horse battery staple"

type fixture struct {
	root    *Issued
	rootKey *ecdsa.PrivateKey
	node    *CA
	docker  *CA
}

var (
	fixOnce sync.Once
	fix     fixture
	fixErr  error
)

// ceremony runs the full root -> intermediates flow once per test binary
// (scrypt makes key decryption deliberately slow).
func ceremony(t *testing.T) fixture {
	t.Helper()
	fixOnce.Do(func() {
		fixErr = func() error {
			rk, err := NewECKey(elliptic.P384())
			if err != nil {
				return err
			}
			root, err := NewRoot(rk, "Test Root", 20*365*24*time.Hour)
			if err != nil {
				return err
			}
			fix.root, fix.rootKey = root, rk
			mk := func(cn string, ttl time.Duration) (*CA, error) {
				k, err := NewECKey(elliptic.P384())
				if err != nil {
					return nil, err
				}
				csr, err := NewIntermediateCSR(k, "ignored")
				if err != nil {
					return nil, err
				}
				iss, err := SignIntermediate(root.Cert, rk, csr, cn, ttl)
				if err != nil {
					return nil, err
				}
				kp, err := MarshalKeyPEM(k)
				if err != nil {
					return nil, err
				}
				enc, err := EncryptKey(kp, passphrase)
				if err != nil {
					return nil, err
				}
				return LoadCA(iss.PEM(), root.PEM(), enc, passphrase)
			}
			if fix.node, err = mk("Node Identity CA", 5*365*24*time.Hour); err != nil {
				return err
			}
			fix.docker, err = mk("Docker API CA", 5*365*24*time.Hour)
			return err
		}()
	})
	if fixErr != nil {
		t.Fatalf("ceremony: %v", fixErr)
	}
	return fix
}

func leafKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := NewECKey(elliptic.P256())
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// checkLeaf asserts the rules shared by every leaf.
func checkLeaf(t *testing.T, ca *CA, iss *Issued, ttl time.Duration, eku []x509.ExtKeyUsage) {
	t.Helper()
	c := iss.Cert
	if c.IsCA || !c.BasicConstraintsValid {
		t.Errorf("leaf: IsCA=%v BasicConstraintsValid=%v", c.IsCA, c.BasicConstraintsValid)
	}
	if c.KeyUsage != x509.KeyUsageDigitalSignature {
		t.Errorf("KeyUsage = %v", c.KeyUsage)
	}
	if !slices.Equal(c.ExtKeyUsage, eku) {
		t.Errorf("EKU = %v, want %v", c.ExtKeyUsage, eku)
	}
	if c.SerialNumber.Sign() <= 0 || c.SerialNumber.BitLen() > 128 {
		t.Errorf("serial %v not a positive 128-bit value", c.SerialNumber)
	}
	if iss.Serial.Cmp(c.SerialNumber) != 0 {
		t.Error("Issued.Serial mismatch")
	}
	if len(ca.Cert.SubjectKeyId) == 0 || !slices.Equal(c.AuthorityKeyId, ca.Cert.SubjectKeyId) {
		t.Errorf("AuthorityKeyId %x, CA SKID %x", c.AuthorityKeyId, ca.Cert.SubjectKeyId)
	}
	now := time.Now()
	if d := now.Sub(c.NotBefore); d < 4*time.Minute || d > 6*time.Minute {
		t.Errorf("NotBefore offset %v, want ~5m", d)
	}
	if d := c.NotAfter.Sub(now.Add(ttl)); d > time.Minute || d < -time.Minute {
		t.Errorf("NotAfter off by %v", d)
	}
	if !iss.NotBefore.Equal(c.NotBefore) || !iss.NotAfter.Equal(c.NotAfter) {
		t.Error("Issued validity mismatch")
	}
	if len(iss.FingerprintSHA256) != 64 {
		t.Errorf("fingerprint %q", iss.FingerprintSHA256)
	}
	if err := c.CheckSignatureFrom(ca.Cert); err != nil {
		t.Errorf("signature: %v", err)
	}
}

func TestSignNodeIdentity(t *testing.T) {
	f := ceremony(t)
	ttl := 30 * 24 * time.Hour
	iss, err := f.node.SignNodeIdentity(&leafKey(t).PublicKey, 42, ttl)
	if err != nil {
		t.Fatal(err)
	}
	checkLeaf(t, f.node, iss, ttl, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth})
	if iss.Cert.Subject.CommonName != "node-42" {
		t.Errorf("CN = %q", iss.Cert.Subject.CommonName)
	}
	if len(iss.Cert.URIs) != 1 || iss.Cert.URIs[0].String() != "urn:computestacks:node:42" {
		t.Errorf("URIs = %v", iss.Cert.URIs)
	}
	if len(iss.Cert.DNSNames) != 0 || len(iss.Cert.IPAddresses) != 0 {
		t.Error("node cert has DNS/IP SANs")
	}
	id, err := NodeIDFromCert(iss.Cert)
	if err != nil || id != 42 {
		t.Errorf("NodeIDFromCert = %d, %v", id, err)
	}
	if IsGatewayCert(iss.Cert) {
		t.Error("node cert reported as gateway")
	}
	for _, bad := range []int64{0, -1} {
		if _, err := f.node.SignNodeIdentity(&leafKey(t).PublicKey, bad, ttl); err == nil {
			t.Errorf("node id %d accepted", bad)
		}
	}
}

func TestSignGatewayServer(t *testing.T) {
	f := ceremony(t)
	ttl := 30 * 24 * time.Hour
	ips := []net.IP{net.ParseIP("192.0.2.10")}
	iss, err := f.node.SignGatewayServer(&leafKey(t).PublicKey, []string{"gw.example.test"}, ips, ttl)
	if err != nil {
		t.Fatal(err)
	}
	checkLeaf(t, f.node, iss, ttl, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	if !IsGatewayCert(iss.Cert) {
		t.Error("IsGatewayCert = false")
	}
	if !slices.Equal(iss.Cert.DNSNames, []string{"gw.example.test"}) || len(iss.Cert.IPAddresses) != 1 || !iss.Cert.IPAddresses[0].Equal(ips[0]) {
		t.Errorf("SANs = %v %v", iss.Cert.DNSNames, iss.Cert.IPAddresses)
	}
	if _, err := NodeIDFromCert(iss.Cert); err == nil {
		t.Error("gateway cert yielded a node id")
	}
	if _, err := f.node.SignGatewayServer(&leafKey(t).PublicKey, nil, nil, ttl); err == nil {
		t.Error("gateway cert without SANs accepted")
	}
}

func TestSignDockerServer(t *testing.T) {
	f := ceremony(t)
	ttl := 90 * 24 * time.Hour
	ips := []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("198.51.100.7")}
	iss, err := f.docker.SignDockerServer(&leafKey(t).PublicKey, []string{"node1", "localhost"}, ips, ttl)
	if err != nil {
		t.Fatal(err)
	}
	checkLeaf(t, f.docker, iss, ttl, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	if len(iss.Cert.URIs) != 0 {
		t.Error("docker server cert has URI SANs")
	}
	if !slices.Equal(iss.Cert.DNSNames, []string{"node1", "localhost"}) || len(iss.Cert.IPAddresses) != 2 {
		t.Errorf("SANs = %v %v", iss.Cert.DNSNames, iss.Cert.IPAddresses)
	}
}

func TestSignDockerClient(t *testing.T) {
	f := ceremony(t)
	ttl := 30 * 24 * time.Hour
	iss, err := f.docker.SignDockerClient(&leafKey(t).PublicKey, "portal", ttl)
	if err != nil {
		t.Fatal(err)
	}
	checkLeaf(t, f.docker, iss, ttl, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})
	if iss.Cert.Subject.CommonName != "portal" || len(iss.Cert.URIs)+len(iss.Cert.DNSNames)+len(iss.Cert.IPAddresses) != 0 {
		t.Errorf("subject/SANs: %v %v %v %v", iss.Cert.Subject, iss.Cert.URIs, iss.Cert.DNSNames, iss.Cert.IPAddresses)
	}
}

func TestSerialsUnique(t *testing.T) {
	f := ceremony(t)
	pub := &leafKey(t).PublicKey
	seen := map[string]bool{}
	for i := 0; i < 20; i++ {
		iss, err := f.docker.SignDockerClient(pub, "portal", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if seen[iss.Serial.String()] {
			t.Fatal("duplicate serial")
		}
		seen[iss.Serial.String()] = true
	}
}

func TestLeafCappedAtCAExpiry(t *testing.T) {
	f := ceremony(t)
	iss, err := f.node.SignNodeIdentity(&leafKey(t).PublicKey, 7, 50*365*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !iss.NotAfter.Equal(f.node.Cert.NotAfter) {
		t.Errorf("NotAfter %v, want CA NotAfter %v", iss.NotAfter, f.node.Cert.NotAfter)
	}
	if _, err := f.node.SignNodeIdentity(&leafKey(t).PublicKey, 7, 0); err == nil {
		t.Error("zero ttl accepted")
	}
}

func TestIntermediateRules(t *testing.T) {
	f := ceremony(t)
	for _, ca := range []*CA{f.node, f.docker} {
		c := ca.Cert
		if !c.IsCA || c.MaxPathLen != 0 || !c.MaxPathLenZero {
			t.Errorf("%s: IsCA=%v MaxPathLen=%d Zero=%v", c.Subject.CommonName, c.IsCA, c.MaxPathLen, c.MaxPathLenZero)
		}
		if c.KeyUsage&x509.KeyUsageCertSign == 0 {
			t.Errorf("%s: no CertSign", c.Subject.CommonName)
		}
		if !slices.Equal(c.AuthorityKeyId, f.root.Cert.SubjectKeyId) {
			t.Errorf("%s: AKID mismatch", c.Subject.CommonName)
		}
	}
	if f.node.Cert.Subject.CommonName != "Node Identity CA" {
		t.Errorf("CSR CN leaked into intermediate: %q", f.node.Cert.Subject.CommonName)
	}
	r := f.root.Cert
	if !r.IsCA || r.MaxPathLen != 1 || r.KeyUsage != x509.KeyUsageCertSign|x509.KeyUsageCRLSign {
		t.Errorf("root: IsCA=%v MaxPathLen=%d KeyUsage=%v", r.IsCA, r.MaxPathLen, r.KeyUsage)
	}
	if _, ok := r.PublicKey.(*ecdsa.PublicKey); !ok || r.PublicKey.(*ecdsa.PublicKey).Curve != elliptic.P384() {
		t.Error("root is not P-384")
	}
	if _, err := NewRoot(leafKey(t), "x", time.Hour); err == nil {
		t.Error("P-256 root key accepted")
	}

	// An intermediate signed for longer than the root lives is capped.
	k, _ := NewECKey(elliptic.P256())
	csr, _ := NewIntermediateCSR(k, "x")
	iss, err := SignIntermediate(r, f.rootKey, csr, "Long CA", 100*365*24*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if !iss.NotAfter.Equal(r.NotAfter) {
		t.Errorf("intermediate NotAfter %v, want root's %v", iss.NotAfter, r.NotAfter)
	}
}

func verify(leaf *Issued, ca *CA, roots []*x509.Certificate, eku x509.ExtKeyUsage) error {
	rp := x509.NewCertPool()
	for _, r := range roots {
		rp.AddCert(r)
	}
	ip := x509.NewCertPool()
	if ca != nil {
		ip.AddCert(ca.Cert)
	}
	_, err := leaf.Cert.Verify(x509.VerifyOptions{Roots: rp, Intermediates: ip, KeyUsages: []x509.ExtKeyUsage{eku}})
	return err
}

func TestChainVerify(t *testing.T) {
	f := ceremony(t)
	nodeLeaf, err := f.node.SignNodeIdentity(&leafKey(t).PublicKey, 9, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	dockerLeaf, err := f.docker.SignDockerServer(&leafKey(t).PublicKey, []string{"localhost"}, nil, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// Full chain to the root.
	if err := verify(nodeLeaf, f.node, []*x509.Certificate{f.root.Cert}, x509.ExtKeyUsageClientAuth); err != nil {
		t.Errorf("node leaf via root: %v", err)
	}
	if err := verify(dockerLeaf, f.docker, []*x509.Certificate{f.root.Cert}, x509.ExtKeyUsageServerAuth); err != nil {
		t.Errorf("docker leaf via root: %v", err)
	}
	// Pinned to one intermediate as the only trust anchor.
	if err := verify(nodeLeaf, nil, []*x509.Certificate{f.node.Cert}, x509.ExtKeyUsageClientAuth); err != nil {
		t.Errorf("node leaf via node CA: %v", err)
	}
	if err := verify(nodeLeaf, nil, []*x509.Certificate{f.docker.Cert}, x509.ExtKeyUsageClientAuth); err == nil {
		t.Error("node leaf verified against Docker API CA")
	}
	if err := verify(dockerLeaf, nil, []*x509.Certificate{f.node.Cert}, x509.ExtKeyUsageServerAuth); err == nil {
		t.Error("docker leaf verified against Node Identity CA")
	}
	// A server-only leaf is not a client cert.
	if err := verify(dockerLeaf, f.docker, []*x509.Certificate{f.root.Cert}, x509.ExtKeyUsageClientAuth); err == nil {
		t.Error("docker server leaf verified for clientAuth")
	}

	chain := f.node.ChainPEM(nodeLeaf)
	var n int
	for rest := chain; ; n++ {
		var b *pem.Block
		if b, rest = pem.Decode(rest); b == nil {
			break
		}
		if n == 1 {
			if c, _ := x509.ParseCertificate(b.Bytes); !c.Equal(f.node.Cert) {
				t.Error("chain[1] is not the intermediate")
			}
		}
	}
	if n != 2 {
		t.Errorf("chain has %d certs, want 2 (leaf + intermediate)", n)
	}
	if c, _ := ParseCertPEM(f.node.RootPEM()); !c.Equal(f.root.Cert) {
		t.Error("RootPEM mismatch")
	}
	if c, _ := ParseCertPEM(f.node.CertPEM()); !c.Equal(f.node.Cert) {
		t.Error("CertPEM mismatch")
	}
}

func TestLoadCARejects(t *testing.T) {
	f := ceremony(t)
	k, _ := NewECKey(elliptic.P384())
	kp, _ := MarshalKeyPEM(k)
	enc, err := EncryptKey(kp, passphrase)
	if err != nil {
		t.Fatal(err)
	}
	// Key that does not match the cert.
	if _, err := LoadCA(f.node.CertPEM(), f.root.PEM(), enc, passphrase); err == nil {
		t.Error("mismatched key accepted")
	}
	// Cert that does not chain to the given root.
	otherKey, _ := NewECKey(elliptic.P384())
	other, _ := NewRoot(otherKey, "Other Root", time.Hour)
	if _, err := LoadCA(f.node.CertPEM(), other.PEM(), enc, passphrase); err == nil {
		t.Error("foreign root accepted")
	}
	// A leaf is not a CA.
	leaf, _ := f.node.SignNodeIdentity(&k.PublicKey, 1, time.Hour)
	if _, err := LoadCA(leaf.PEM(), f.root.PEM(), enc, passphrase); err == nil {
		t.Error("leaf accepted as CA")
	}
}

func csrDER(t *testing.T, key any, tmpl *x509.CertificateRequest) []byte {
	t.Helper()
	der, err := x509.CreateCertificateRequest(rand.Reader, tmpl, key)
	if err != nil {
		t.Fatal(err)
	}
	return der
}

func TestParseCSR(t *testing.T) {
	k := leafKey(t)
	u, _ := url.Parse("urn:computestacks:node:1")
	der := csrDER(t, k, &x509.CertificateRequest{
		Subject:  pkix.Name{CommonName: "node-1"},
		DNSNames: []string{"evil.example"},
		URIs:     []*url.URL{u},
	})
	pub, err := ParseCSR(der)
	if err != nil {
		t.Fatal(err)
	}
	if !pub.(*ecdsa.PublicKey).Equal(&k.PublicKey) {
		t.Error("public key mismatch")
	}
	// The CSR's SANs never reach the cert.
	f := ceremony(t)
	iss, err := f.node.SignNodeIdentity(pub, 5, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if id, _ := NodeIDFromCert(iss.Cert); id != 5 || len(iss.Cert.DNSNames) != 0 {
		t.Errorf("CSR identity leaked: id=%d dns=%v", id, iss.Cert.DNSNames)
	}

	k384, _ := NewECKey(elliptic.P384())
	if _, err := ParseCSR(csrDER(t, k384, &x509.CertificateRequest{})); err != nil {
		t.Errorf("P-384 rejected: %v", err)
	}

	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ParseCSR(csrDER(t, rk, &x509.CertificateRequest{})); err == nil {
		t.Error("RSA CSR accepted")
	}
	k521, _ := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	if _, err := ParseCSR(csrDER(t, k521, &x509.CertificateRequest{})); err == nil {
		t.Error("P-521 CSR accepted")
	}

	// Corrupt the signature (last byte of the DER is inside it).
	bad := slices.Clone(der)
	bad[len(bad)-1] ^= 0xff
	if _, err := ParseCSR(bad); err == nil {
		t.Error("bad signature accepted")
	}
	if _, err := ParseCSR([]byte("garbage")); err == nil {
		t.Error("garbage accepted")
	}
}

func TestNodeIDFromCert(t *testing.T) {
	mk := func(uris ...string) *x509.Certificate {
		c := &x509.Certificate{}
		for _, s := range uris {
			u, _ := url.Parse(s)
			c.URIs = append(c.URIs, u)
		}
		return c
	}
	if id, err := NodeIDFromCert(mk("urn:computestacks:node:9223372036854775807")); err != nil || id != 9223372036854775807 {
		t.Errorf("max id: %d %v", id, err)
	}
	for _, c := range []*x509.Certificate{
		mk(), mk("urn:computestacks:node:abc"), mk("urn:computestacks:node:0"),
		mk("urn:computestacks:node:-3"), mk("urn:computestacks:node:1", "urn:computestacks:node:2"),
		mk("urn:computestacks:gateway"), nil,
	} {
		if id, err := NodeIDFromCert(c); err == nil {
			t.Errorf("accepted %v -> %d", c, id)
		}
	}
	if IsGatewayCert(nil) || !IsGatewayCert(mk("urn:computestacks:gateway")) {
		t.Error("IsGatewayCert")
	}
}

func TestKeyEncryption(t *testing.T) {
	k := leafKey(t)
	kp, err := MarshalKeyPEM(k)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := pem.Decode(kp); b == nil || b.Type != "PRIVATE KEY" {
		t.Fatal("not PKCS#8 PEM")
	}
	enc, err := EncryptKey(kp, "pw-one")
	if err != nil {
		t.Fatal(err)
	}
	if string(enc[:len("-----BEGIN AGE ENCRYPTED FILE-----")]) != "-----BEGIN AGE ENCRYPTED FILE-----" {
		t.Error("not armored")
	}
	dec, err := DecryptKey(enc, "pw-one")
	if err != nil {
		t.Fatal(err)
	}
	k2, err := ParseKeyPEM(dec)
	if err != nil || !k2.Equal(k) {
		t.Fatalf("round trip: %v", err)
	}
	if _, err := DecryptKey(enc, "pw-two"); err == nil {
		t.Error("wrong passphrase accepted")
	}
	if _, err := EncryptKey(kp, ""); err == nil {
		t.Error("empty passphrase accepted")
	}
	if _, err := NewECKey(elliptic.P224()); err == nil {
		t.Error("P-224 accepted")
	}
}

