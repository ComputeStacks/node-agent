package dockercert

import (
	"bytes"
	"crypto"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// DockerCACommonName is the subject CN of the gateway's Docker API CA. A
// dockerd certificate issued by any other CA is a pre-fleet (Vault) one.
const DockerCACommonName = "ComputeStacks Docker API CA"

// Issuer values reported in DockerCertState.
const (
	IssuerFleet = "fleet"
	IssuerVault = "vault"
)

// Files in the dockerd TLS directory.
const (
	certFile   = "server.crt"
	keyFile    = "server.key"
	caFile     = "ca.crt"
	prevSuffix = ".prev"
	stateFile  = ".cs-agent-dockercert.json"
)

// installed lists the files Install replaces, in rename order, with modes.
var installed = []struct {
	name string
	perm os.FileMode
}{
	{keyFile, 0o600},
	{certFile, 0o644},
	{caFile, 0o644},
}

// issuerOf classifies a dockerd server certificate.
func issuerOf(leaf *x509.Certificate) string {
	if leaf.Issuer.CommonName == DockerCACommonName {
		return IssuerFleet
	}
	return IssuerVault
}

func fingerprint(c *x509.Certificate) string {
	sum := sha256.Sum256(c.Raw)
	return hex.EncodeToString(sum[:])
}

// readCurrent returns the leaf of dir/server.crt after checking that
// server.key matches it and ca.crt is present. Any inconsistency is an error:
// the manager never acts on a directory it does not understand.
func readCurrent(dir string) (*x509.Certificate, error) {
	certPEM, err := os.ReadFile(filepath.Join(dir, certFile))
	if err != nil {
		return nil, err
	}
	keyPEM, err := os.ReadFile(filepath.Join(dir, keyFile))
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(filepath.Join(dir, caFile)); err != nil {
		return nil, err
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("%s and %s do not form a key pair: %w", certFile, keyFile, err)
	}
	return x509.ParseCertificate(pair.Certificate[0])
}

func parseCerts(data []byte) ([]*x509.Certificate, error) {
	var out []*x509.Certificate
	for {
		var b *pem.Block
		b, data = pem.Decode(data)
		if b == nil {
			break
		}
		if b.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("unexpected PEM block %q", b.Type)
		}
		c, err := x509.ParseCertificate(b.Bytes)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	if len(bytes.TrimSpace(data)) != 0 {
		return nil, errors.New("trailing data after PEM certificates")
	}
	return out, nil
}

func certPEM(c *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Raw})
}

// validated is a Renew response that passed validate.
type validated struct {
	leaf     *x509.Certificate
	chainPEM []byte // leaf + Docker API CA
	caPEM    []byte // Docker API CA only
}

// validate checks a DOCKER_SERVER Renew response: exactly leaf + issuing
// intermediate, the intermediate is the returned Docker API CA, the leaf
// verifies to it for serverAuth, carries pub, has more than minLeft left, and
// names every DNS name and IP address the current certificate names (extra
// names are fine).
func validate(chainPEM, caPEMIn []byte, pub crypto.PublicKey, cur *x509.Certificate, now time.Time, minLeft time.Duration) (*validated, error) {
	chain, err := parseCerts(chainPEM)
	if err != nil {
		return nil, fmt.Errorf("cert chain: %w", err)
	}
	if len(chain) != 2 {
		return nil, fmt.Errorf("cert chain has %d certificates, want leaf + intermediate", len(chain))
	}
	cas, err := parseCerts(caPEMIn)
	if err != nil {
		return nil, fmt.Errorf("ca: %w", err)
	}
	if len(cas) != 1 {
		return nil, fmt.Errorf("ca has %d certificates, want the Docker API CA only", len(cas))
	}
	ca, leaf := cas[0], chain[0]
	if !ca.IsCA || ca.Subject.CommonName != DockerCACommonName {
		return nil, fmt.Errorf("ca %q is not the Docker API CA", ca.Subject.CommonName)
	}
	if !bytes.Equal(chain[1].Raw, ca.Raw) {
		return nil, errors.New("chain intermediate is not the returned Docker API CA")
	}
	if issuerOf(leaf) != IssuerFleet {
		return nil, fmt.Errorf("leaf issuer %q is not the Docker API CA", leaf.Issuer.CommonName)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: pool, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}); err != nil {
		return nil, fmt.Errorf("leaf does not verify to the Docker API CA: %w", err)
	}
	serverAuth := false
	for _, u := range leaf.ExtKeyUsage {
		serverAuth = serverAuth || u == x509.ExtKeyUsageServerAuth
	}
	if !serverAuth {
		return nil, errors.New("leaf lacks serverAuth")
	}
	type equaler interface{ Equal(crypto.PublicKey) bool }
	if k, ok := leaf.PublicKey.(equaler); !ok || !k.Equal(pub) {
		return nil, errors.New("leaf is not for the requested key")
	}
	if left := leaf.NotAfter.Sub(now); left <= minLeft {
		return nil, fmt.Errorf("leaf has only %s left", left.Round(time.Minute))
	}
	if missing := missingNames(cur, leaf); len(missing) > 0 {
		return nil, fmt.Errorf("leaf lacks names the current certificate has: %s", strings.Join(missing, ", "))
	}
	return &validated{leaf: leaf, chainPEM: append(certPEM(leaf), certPEM(ca)...), caPEM: certPEM(ca)}, nil
}

// missingNames lists the names (DNS SANs, IP SANs, and the CN when the
// current certificate has no SANs) of cur that next does not carry.
func missingNames(cur, next *x509.Certificate) []string {
	dns := map[string]bool{}
	for _, n := range next.DNSNames {
		dns[strings.ToLower(n)] = true
	}
	hasIP := func(ip net.IP) bool {
		for _, n := range next.IPAddresses {
			if n.Equal(ip) {
				return true
			}
		}
		return false
	}
	var missing []string
	for _, n := range cur.DNSNames {
		if !dns[strings.ToLower(n)] {
			missing = append(missing, n)
		}
	}
	for _, ip := range cur.IPAddresses {
		if !hasIP(ip) {
			missing = append(missing, ip.String())
		}
	}
	if len(cur.DNSNames) == 0 && len(cur.IPAddresses) == 0 && cur.Subject.CommonName != "" {
		cn := cur.Subject.CommonName
		if ip := net.ParseIP(cn); ip != nil {
			if !hasIP(ip) {
				missing = append(missing, cn)
			}
		} else if !dns[strings.ToLower(cn)] {
			missing = append(missing, cn)
		}
	}
	return missing
}

// writeAtomic writes data to dir/name via a synced temp file and rename.
func writeAtomic(dir, name string, data []byte, perm os.FileMode) error {
	f, err := os.CreateTemp(dir, "."+name+".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	ok := false
	defer func() {
		if !ok {
			f.Close()
			os.Remove(tmp)
		}
	}()
	if err := f.Chmod(perm); err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		return err
	}
	ok = true
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// install backs the three current files up to *.prev, then replaces them
// with the new key, chain and CA. Each file is replaced atomically; all new
// contents are written to temp files before the first rename.
func install(dir string, keyPEM []byte, v *validated) error {
	for _, f := range installed {
		old, err := os.ReadFile(filepath.Join(dir, f.name))
		if err != nil {
			return fmt.Errorf("backup %s: %w", f.name, err)
		}
		if err := writeAtomic(dir, f.name+prevSuffix, old, f.perm); err != nil {
			return fmt.Errorf("backup %s: %w", f.name, err)
		}
	}
	data := map[string][]byte{keyFile: keyPEM, certFile: v.chainPEM, caFile: v.caPEM}
	tmps := map[string]string{}
	defer func() {
		for _, t := range tmps {
			os.Remove(t)
		}
	}()
	for _, f := range installed {
		t, err := os.CreateTemp(dir, "."+f.name+".tmp-*")
		if err != nil {
			return err
		}
		tmps[f.name] = t.Name()
		err = t.Chmod(f.perm)
		if err == nil {
			_, err = t.Write(data[f.name])
		}
		if err == nil {
			err = t.Sync()
		}
		if cerr := t.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return fmt.Errorf("write %s: %w", f.name, err)
		}
	}
	for _, f := range installed {
		if err := os.Rename(tmps[f.name], filepath.Join(dir, f.name)); err != nil {
			return fmt.Errorf("install %s: %w", f.name, err)
		}
		delete(tmps, f.name)
	}
	return syncDir(dir)
}

// restorePrev puts the *.prev files back in place (the backups are kept).
func restorePrev(dir string) error {
	var errs []error
	for _, f := range installed {
		old, err := os.ReadFile(filepath.Join(dir, f.name+prevSuffix))
		if err == nil {
			err = writeAtomic(dir, f.name, old, f.perm)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("restore %s: %w", f.name, err))
		}
	}
	if err := syncDir(dir); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// record is the last restart outcome, kept next to the certificates so a
// restarted agent reports it again for the same certificate.
type record struct {
	Fingerprint string `json:"fingerprint"`
	RestartedAt int64  `json:"restarted_at_unix"`
	Verified    bool   `json:"verified"`
}

func readRecord(dir string) (record, bool) {
	b, err := os.ReadFile(filepath.Join(dir, stateFile))
	if err != nil {
		return record{}, false
	}
	var r record
	if json.Unmarshal(b, &r) != nil {
		return record{}, false
	}
	return r, true
}

func writeRecord(dir string, r record) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return writeAtomic(dir, stateFile, b, 0o600)
}
