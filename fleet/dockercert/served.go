package dockercert

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// DefaultDropInDir holds dockerd's systemd drop-ins; the one whose ExecStart
// carries --tlscert also carries the TCP listener (-H tcp://host:port).
const DefaultDropInDir = "/etc/systemd/system/docker.service.d"

// DropInAddr returns dockerd's TLS listener (host:port) from the drop-in in
// dir whose ExecStart sets --tlscert. A wildcard host becomes 127.0.0.1.
func DropInAddr(dir string) (string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.conf"))
	if err != nil {
		return "", err
	}
	sort.Strings(files)
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return "", err
		}
		for _, line := range execStarts(string(b)) {
			if !strings.Contains(line, "--tlscert") {
				continue
			}
			if addr, ok := tcpHost(strings.Fields(line)); ok {
				return addr, nil
			}
		}
	}
	return "", fmt.Errorf("no ExecStart with --tlscert and -H tcp://… in %s", dir)
}

// execStarts returns the ExecStart= values, with \-continued lines joined.
func execStarts(s string) []string {
	var out []string
	var cur strings.Builder
	in := false
	for _, l := range strings.Split(s, "\n") {
		l = strings.TrimSpace(l)
		if !in {
			v, ok := strings.CutPrefix(l, "ExecStart=")
			if !ok {
				continue
			}
			in, l = true, v
		}
		cont := strings.HasSuffix(l, "\\")
		cur.WriteString(strings.TrimSuffix(l, "\\"))
		cur.WriteString(" ")
		if !cont {
			out = append(out, cur.String())
			cur.Reset()
			in = false
		}
	}
	if in {
		out = append(out, cur.String())
	}
	return out
}

func tcpHost(args []string) (string, bool) {
	for i, a := range args {
		var v string
		switch {
		case a == "-H" || a == "--host":
			if i+1 < len(args) {
				v = args[i+1]
			}
		case strings.HasPrefix(a, "-H="), strings.HasPrefix(a, "--host="):
			v = a[strings.Index(a, "=")+1:]
		case strings.HasPrefix(a, "-Htcp://"):
			v = a[2:]
		}
		v = strings.Trim(v, `"'`)
		if !strings.HasPrefix(v, "tcp://") {
			continue
		}
		u, err := url.Parse(v)
		if err != nil || u.Port() == "" {
			continue
		}
		host := u.Hostname()
		if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
			host = "127.0.0.1"
		}
		return net.JoinHostPort(host, u.Port()), true
	}
	return "", false
}

// ServedCert returns the leaf certificate dockerd presents at addr. It needs
// no client certificate: the leaf is captured during the handshake, and a
// handshake that fails after that (dockerd requiring a client cert) is fine.
func ServedCert(ctx context.Context, addr string) (*x509.Certificate, error) {
	var leaf *x509.Certificate
	cfg := &tls.Config{
		InsecureSkipVerify: true, // only reading the presented certificate
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) > 0 {
				leaf = cs.PeerCertificates[0]
			}
			return nil
		},
	}
	d := tls.Dialer{NetDialer: &net.Dialer{Timeout: 5 * time.Second}, Config: cfg}
	dctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := d.DialContext(dctx, "tcp", addr)
	if conn != nil {
		conn.Close()
	}
	if leaf != nil {
		return leaf, nil
	}
	if err == nil {
		err = errors.New("no certificate presented")
	}
	return nil, fmt.Errorf("dockerd TLS at %s: %w", addr, err)
}

// DropInServedCert probes the listener named by the drop-ins in dir, or addr
// when it is set.
func DropInServedCert(dir, addr string) func(context.Context) (*x509.Certificate, error) {
	return func(ctx context.Context) (*x509.Certificate, error) {
		a := addr
		if a == "" {
			var err error
			if a, err = DropInAddr(dir); err != nil {
				return nil, err
			}
		}
		return ServedCert(ctx, a)
	}
}
