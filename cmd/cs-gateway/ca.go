package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"cs-agent/fleet/pki"

	"golang.org/x/term"
)

// Passphrase sources for scripted use. The root passphrase protects the
// offline root key; the online passphrase protects the intermediate keys the
// gateway loads at boot.
const (
	envRootPassphrase   = "CS_CA_PASSPHRASE"
	envOnlinePassphrase = "FLEET_CA_PASSPHRASE"
)

var intermediateCN = map[string]string{
	"node":   "ComputeStacks Node Identity CA",
	"docker": "ComputeStacks Docker API CA",
}

func init() {
	commands["ca"] = caMain
}

const caUsage = `usage: cs-gateway ca <subcommand> [flags]

subcommands:
  init-root --out DIR --cn NAME [--years 20]
      Create the offline root CA: DIR/root.pem and DIR/root.key.age.
      Passphrase: $CS_CA_PASSPHRASE or prompt.
  new-intermediate --kind node|docker --out DIR
      Create an intermediate key and CSR: DIR/<kind>-ca.key.age, DIR/<kind>-ca.csr.
      Passphrase: $FLEET_CA_PASSPHRASE or prompt.
  sign-intermediate --root-dir DIR --csr FILE --kind node|docker --out FILE [--years 5]
      Sign an intermediate CSR with the root (offline).
      Passphrase: $CS_CA_PASSPHRASE or prompt.
  verify --dir DIR
      Check DIR/node-ca.pem and DIR/docker-ca.pem chain to DIR/root.pem and
      that their keys decrypt. Passphrase: $FLEET_CA_PASSPHRASE or prompt.
`

func caMain(args []string) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, caUsage)
		return 2
	}
	var err error
	switch args[0] {
	case "init-root":
		err = caInitRoot(args[1:])
	case "new-intermediate":
		err = caNewIntermediate(args[1:])
	case "sign-intermediate":
		err = caSignIntermediate(args[1:])
	case "verify":
		err = caVerify(args[1:])
	case "-h", "--help", "help":
		fmt.Fprint(stdout, caUsage)
		return 0
	default:
		fmt.Fprintf(stderr, "cs-gateway ca: unknown subcommand %q\n\n%s", args[0], caUsage)
		return 2
	}
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "cs-gateway ca %s: %v\n", args[0], err)
		return 1
	}
	return 0
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet("cs-gateway ca "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func years(n int) time.Duration {
	now := time.Now()
	return now.AddDate(n, 0, 0).Sub(now)
}

func caInitRoot(args []string) error {
	fs := newFlagSet("init-root")
	out := fs.String("out", "", "output directory")
	cn := fs.String("cn", "", "root CA common name")
	yrs := fs.Int("years", 20, "validity in years")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *out == "" || *cn == "" || *yrs <= 0 {
		return errors.New("--out and --cn are required; --years must be positive")
	}
	certPath := filepath.Join(*out, "root.pem")
	keyPath := filepath.Join(*out, "root.key.age")
	if err := refuseExisting(certPath, keyPath); err != nil {
		return err
	}
	pass, err := newPassphrase(envRootPassphrase, "root CA")
	if err != nil {
		return err
	}
	key, err := pki.NewECKey(elliptic.P384())
	if err != nil {
		return err
	}
	root, err := pki.NewRoot(key, *cn, years(*yrs))
	if err != nil {
		return err
	}
	enc, err := encryptKey(key, pass)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*out, 0o700); err != nil {
		return err
	}
	if err := writeNew(keyPath, enc, 0o600); err != nil {
		return err
	}
	if err := writeNew(certPath, root.PEM(), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "root CA %q written to %s\n  not after: %s\n  sha256:    %s\n",
		*cn, *out, root.NotAfter.UTC().Format(time.RFC3339), root.FingerprintSHA256)
	return nil
}

func caNewIntermediate(args []string) error {
	fs := newFlagSet("new-intermediate")
	kind := fs.String("kind", "", "node or docker")
	out := fs.String("out", "", "output directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cn, ok := intermediateCN[*kind]
	if !ok {
		return errors.New("--kind must be node or docker")
	}
	if *out == "" {
		return errors.New("--out is required")
	}
	keyPath := filepath.Join(*out, *kind+"-ca.key.age")
	csrPath := filepath.Join(*out, *kind+"-ca.csr")
	if err := refuseExisting(keyPath, csrPath); err != nil {
		return err
	}
	pass, err := newPassphrase(envOnlinePassphrase, "online CA")
	if err != nil {
		return err
	}
	key, err := pki.NewECKey(elliptic.P384())
	if err != nil {
		return err
	}
	csr, err := pki.NewIntermediateCSR(key, cn)
	if err != nil {
		return err
	}
	enc, err := encryptKey(key, pass)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(*out, 0o700); err != nil {
		return err
	}
	if err := writeNew(keyPath, enc, 0o600); err != nil {
		return err
	}
	if err := writeNew(csrPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr}), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "%s CA key and CSR written to %s\n", *kind, *out)
	return nil
}

func caSignIntermediate(args []string) error {
	fs := newFlagSet("sign-intermediate")
	rootDir := fs.String("root-dir", "", "directory holding root.pem and root.key.age")
	csrPath := fs.String("csr", "", "intermediate CSR (PEM or DER)")
	kind := fs.String("kind", "", "node or docker")
	out := fs.String("out", "", "output certificate file")
	yrs := fs.Int("years", 5, "validity in years")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cn, ok := intermediateCN[*kind]
	if !ok {
		return errors.New("--kind must be node or docker")
	}
	if *rootDir == "" || *csrPath == "" || *out == "" || *yrs <= 0 {
		return errors.New("--root-dir, --csr and --out are required; --years must be positive")
	}
	if err := refuseExisting(*out); err != nil {
		return err
	}
	rootPEM, err := os.ReadFile(filepath.Join(*rootDir, "root.pem"))
	if err != nil {
		return err
	}
	root, err := pki.ParseCertPEM(rootPEM)
	if err != nil {
		return fmt.Errorf("root.pem: %w", err)
	}
	encKey, err := os.ReadFile(filepath.Join(*rootDir, "root.key.age"))
	if err != nil {
		return err
	}
	csrData, err := os.ReadFile(*csrPath)
	if err != nil {
		return err
	}
	if b, _ := pem.Decode(csrData); b != nil {
		if b.Type != "CERTIFICATE REQUEST" {
			return fmt.Errorf("%s: unexpected PEM block %q", *csrPath, b.Type)
		}
		csrData = b.Bytes
	}
	pass, err := passphrase(envRootPassphrase, "root CA")
	if err != nil {
		return err
	}
	keyPEM, err := pki.DecryptKey(encKey, pass)
	if err != nil {
		return err
	}
	key, err := pki.ParseKeyPEM(keyPEM)
	if err != nil {
		return err
	}
	if !key.PublicKey.Equal(root.PublicKey) {
		return errors.New("root.key.age does not match root.pem")
	}
	iss, err := pki.SignIntermediate(root, key, csrData, cn, years(*yrs))
	if err != nil {
		return err
	}
	if err := writeNew(*out, iss.PEM(), 0o644); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "%q written to %s\n  not after: %s\n  sha256:    %s\n",
		cn, *out, iss.NotAfter.UTC().Format(time.RFC3339), iss.FingerprintSHA256)
	return nil
}

func caVerify(args []string) error {
	fs := newFlagSet("verify")
	dir := fs.String("dir", "", "directory with root.pem, <kind>-ca.pem and <kind>-ca.key.age")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dir == "" {
		return errors.New("--dir is required")
	}
	rootPEM, err := os.ReadFile(filepath.Join(*dir, "root.pem"))
	if err != nil {
		return err
	}
	pass, err := passphrase(envOnlinePassphrase, "online CA")
	if err != nil {
		return err
	}
	cas := map[string]*pki.CA{}
	for _, kind := range []string{"node", "docker"} {
		certPEM, err := os.ReadFile(filepath.Join(*dir, kind+"-ca.pem"))
		if err != nil {
			return err
		}
		enc, err := os.ReadFile(filepath.Join(*dir, kind+"-ca.key.age"))
		if err != nil {
			return err
		}
		ca, err := pki.LoadCA(certPEM, rootPEM, enc, pass)
		if err != nil {
			return fmt.Errorf("%s CA: %w", kind, err)
		}
		if ca.Cert.Subject.CommonName != intermediateCN[kind] {
			return fmt.Errorf("%s CA: CN is %q, want %q", kind, ca.Cert.Subject.CommonName, intermediateCN[kind])
		}
		if !ca.Cert.MaxPathLenZero || ca.Cert.MaxPathLen != 0 {
			return fmt.Errorf("%s CA: path length is not 0", kind)
		}
		cas[kind] = ca
		fmt.Fprintf(stdout, "%s CA ok: %q not after %s\n", kind, ca.Cert.Subject.CommonName,
			ca.Cert.NotAfter.UTC().Format(time.RFC3339))
	}
	if bytes.Equal(cas["node"].Cert.RawSubjectPublicKeyInfo, cas["docker"].Cert.RawSubjectPublicKeyInfo) {
		return errors.New("node and docker CAs share a key")
	}
	return nil
}

func encryptKey(key *ecdsa.PrivateKey, pass string) ([]byte, error) {
	keyPEM, err := pki.MarshalKeyPEM(key)
	if err != nil {
		return nil, err
	}
	return pki.EncryptKey(keyPEM, pass)
}

// refuseExisting fails if any of paths exists.
func refuseExisting(paths ...string) error {
	for _, p := range paths {
		if _, err := os.Lstat(p); err == nil {
			return fmt.Errorf("%s already exists; refusing to overwrite", p)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// writeNew creates path exclusively with perm and writes data.
func writeNew(path string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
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
	return f.Close()
}

// passphrase returns $env if set, else prompts once on the terminal.
func passphrase(env, what string) (string, error) {
	if p := os.Getenv(env); p != "" {
		return p, nil
	}
	return prompt(fmt.Sprintf("%s passphrase: ", what))
}

// newPassphrase returns $env if set, else prompts twice on the terminal.
func newPassphrase(env, what string) (string, error) {
	if p := os.Getenv(env); p != "" {
		return p, nil
	}
	p1, err := prompt(fmt.Sprintf("new %s passphrase: ", what))
	if err != nil {
		return "", err
	}
	p2, err := prompt(fmt.Sprintf("repeat %s passphrase: ", what))
	if err != nil {
		return "", err
	}
	if p1 != p2 {
		return "", errors.New("passphrases do not match")
	}
	return p1, nil
}

func prompt(msg string) (string, error) {
	fd := int(os.Stdin.Fd())
	if !term.IsTerminal(fd) {
		return "", errors.New("no passphrase: stdin is not a terminal and the passphrase variable is unset")
	}
	fmt.Fprint(os.Stderr, msg)
	b, err := term.ReadPassword(fd)
	fmt.Fprintln(os.Stderr)
	if err != nil {
		return "", err
	}
	if len(b) == 0 {
		return "", errors.New("empty passphrase")
	}
	return string(b), nil
}
