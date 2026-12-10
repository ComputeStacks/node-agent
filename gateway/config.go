// Package gateway is the fleet gateway: it terminates mTLS gRPC connections
// from node agents, issues node certificates from the online intermediate
// CAs, and records what it issues in the controller database.
package gateway

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"time"
)

// Config is the gateway configuration, read from the environment.
type Config struct {
	DatabaseURL     string
	Listen          string
	ServerDNSNames  []string
	ServerIPs       []net.IP
	CADir           string
	CAPassphrase    string
	Socket          string
	DockerClientDir string
	DockerPace      time.Duration
	LogLevel        slog.Level
}

// Defaults for optional settings.
const (
	DefaultListen     = ":7443"
	DefaultCADir      = "/etc/computestacks/fleet-ca"
	DefaultSocket     = "/run/computestacks/fleet/gateway.sock"
	DefaultDockerPace = 10 * time.Minute
)

// LoadConfig reads the configuration using getenv (normally os.Getenv) and
// validates it. Error messages never include the CA passphrase.
func LoadConfig(getenv func(string) string) (*Config, error) {
	get := func(k string) string { return strings.TrimSpace(getenv(k)) }
	c := &Config{
		DatabaseURL:     get("DATABASE_URL"),
		Listen:          get("FLEET_LISTEN"),
		CADir:           get("FLEET_CA_DIR"),
		CAPassphrase:    getenv("FLEET_CA_PASSPHRASE"),
		Socket:          get("FLEET_SOCKET"),
		DockerClientDir: get("FLEET_DOCKER_CLIENT_DIR"),
		DockerPace:      DefaultDockerPace,
	}
	if c.Listen == "" {
		c.Listen = DefaultListen
	}
	if c.CADir == "" {
		c.CADir = DefaultCADir
	}
	if c.Socket == "" {
		c.Socket = DefaultSocket
	}
	var errs []error
	if c.DatabaseURL == "" {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}
	if c.CAPassphrase == "" {
		errs = append(errs, errors.New("FLEET_CA_PASSPHRASE is required"))
	}
	if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		errs = append(errs, fmt.Errorf("FLEET_LISTEN %q: %v", c.Listen, err))
	}
	for _, n := range strings.Split(get("FLEET_SERVER_NAMES"), ",") {
		n = strings.TrimSpace(n)
		if n == "" {
			continue
		}
		if ip := net.ParseIP(n); ip != nil {
			c.ServerIPs = append(c.ServerIPs, ip)
		} else {
			c.ServerDNSNames = append(c.ServerDNSNames, n)
		}
	}
	if len(c.ServerDNSNames) == 0 && len(c.ServerIPs) == 0 {
		errs = append(errs, errors.New("FLEET_SERVER_NAMES is required"))
	}
	if v := get("FLEET_DOCKER_PACE"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			errs = append(errs, fmt.Errorf("FLEET_DOCKER_PACE %q: want a non-negative duration such as 10m", v))
		} else {
			c.DockerPace = d
		}
	}
	if v := get("FLEET_LOG_LEVEL"); v != "" {
		if err := c.LogLevel.UnmarshalText([]byte(v)); err != nil {
			errs = append(errs, fmt.Errorf("FLEET_LOG_LEVEL %q: want debug, info, warn or error", v))
		}
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return c, nil
}

// LogValue keeps the passphrase and database URL (which may hold a password)
// out of logs.
func (c *Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("listen", c.Listen),
		slog.Any("server_names", c.ServerDNSNames),
		slog.Any("server_ips", c.ServerIPs),
		slog.String("ca_dir", c.CADir),
		slog.String("socket", c.Socket),
		slog.String("docker_client_dir", c.DockerClientDir),
		slog.Duration("docker_pace", c.DockerPace),
		slog.String("log_level", c.LogLevel.String()),
	)
}
