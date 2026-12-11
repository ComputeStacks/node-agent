package gateway

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strings"
	"time"

	"cs-agent/fleet/pki"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Certificate kinds recorded in fleet_certificates.
const (
	KindNodeIdentity  = "node_identity"
	KindDockerServer  = "docker_server"
	KindGatewayServer = "gateway_server"
	KindDockerClient  = "docker_client"
)

// Enrollment token failures. The Enroll RPC maps all of them to one generic
// PermissionDenied; they are distinct only for logs and tests.
var (
	ErrTokenUnknown = errors.New("enrollment token unknown")
	ErrTokenUsed    = errors.New("enrollment token already used")
	ErrTokenExpired = errors.New("enrollment token expired")
)

// ErrNotFound is returned when a node or certificate row does not exist.
var ErrNotFound = errors.New("not found")

// dockerIssuanceLockKey is the pg advisory lock serializing docker_server
// issuance so the fleet-wide pace check cannot be passed twice concurrently.
const dockerIssuanceLockKey int64 = 0x666c656574646b72 // "fleetdkr"

// Policy is the gateway's view of a nodes row.
type Policy struct {
	NodeID             int64
	Hostname           string
	PrimaryIP          string
	PublicIP           string
	Active             bool
	ControlTransport   string // "http_admin" or "fleet"
	DockerCertsByAgent bool
	ChangelogCursor    int64
	AgentInstanceID    string
}

// Store is the gateway's access to the controller database. Rails owns the
// schema; the gateway reads nodes and writes only the fleet_* tables.
type Store struct {
	pool *pgxpool.Pool
}

// OpenStore connects a pool to databaseURL and checks it with a ping.
func OpenStore(ctx context.Context, databaseURL string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(poolURL(databaseURL))
	if err != nil {
		return nil, fmt.Errorf("database: %w", err)
	}
	// Rails stores timestamp without time zone in UTC; bare now() must agree.
	cfg.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("database: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("database: %w", err)
	}
	return &Store{pool: pool}, nil
}

// NewStore wraps an existing pool.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Pool returns the underlying pool.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Close closes the pool.
func (s *Store) Close() { s.pool.Close() }

// SerialHex is the fleet_certificates.serial form of a serial number.
func SerialHex(n *big.Int) string { return strings.ToLower(n.Text(16)) }

type querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ConsumeEnrollmentToken marks the unused, unexpired token with this sha256
// hex digest as used and returns its node.
func (s *Store) ConsumeEnrollmentToken(ctx context.Context, digestHex string) (int64, error) {
	var nodeID int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		nodeID, err = consumeToken(ctx, tx, digestHex)
		return err
	})
	return nodeID, err
}

func consumeToken(ctx context.Context, q querier, digestHex string) (int64, error) {
	var (
		nodeID  int64
		used    bool
		expired bool
	)
	err := q.QueryRow(ctx, `
		SELECT node_id, used_at IS NOT NULL, expires_at <= now()
		  FROM fleet_enrollment_tokens
		 WHERE token_digest = $1
		   FOR UPDATE`, strings.ToLower(digestHex)).Scan(&nodeID, &used, &expired)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrTokenUnknown
	}
	if err != nil {
		return 0, err
	}
	switch {
	case used:
		return 0, ErrTokenUsed
	case expired:
		return 0, ErrTokenExpired
	}
	_, err = q.Exec(ctx, `
		UPDATE fleet_enrollment_tokens SET used_at = now(), updated_at = now()
		 WHERE token_digest = $1`, strings.ToLower(digestHex))
	if err != nil {
		return 0, err
	}
	return nodeID, nil
}

// RecordCertificate writes the audit row for an issued certificate. nodeID
// is nil for certificates that belong to no node.
func (s *Store) RecordCertificate(ctx context.Context, kind string, nodeID *int64, iss *pki.Issued) error {
	return recordCert(ctx, s.pool, kind, nodeID, iss)
}

func recordCert(ctx context.Context, q querier, kind string, nodeID *int64, iss *pki.Issued) error {
	_, err := q.Exec(ctx, `
		INSERT INTO fleet_certificates
		  (node_id, kind, serial, not_before, not_after, fingerprint_sha256)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		nodeID, kind, SerialHex(iss.Serial), iss.NotBefore, iss.NotAfter, iss.FingerprintSHA256)
	if err != nil {
		return fmt.Errorf("record %s certificate: %w", kind, err)
	}
	return nil
}

// RevokeNodeIdentities revokes every unrevoked node_identity certificate of
// the node and sends NOTIFY fleet_revoke '<serial>' for each, in one
// transaction. It returns the revoked serials.
func (s *Store) RevokeNodeIdentities(ctx context.Context, nodeID int64, reason string) ([]string, error) {
	var serials []string
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		serials, err = revokeIdentities(ctx, tx, nodeID, reason)
		return err
	})
	return serials, err
}

func revokeIdentities(ctx context.Context, q querier, nodeID int64, reason string) ([]string, error) {
	rows, err := q.Query(ctx, `
		UPDATE fleet_certificates SET revoked_at = now(), revoked_reason = $2
		 WHERE node_id = $1 AND kind = 'node_identity' AND revoked_at IS NULL
		RETURNING serial`, nodeID, reason)
	if err != nil {
		return nil, err
	}
	serials, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	for _, s := range serials {
		if _, err := q.Exec(ctx, `SELECT pg_notify('fleet_revoke', $1)`, s); err != nil {
			return nil, err
		}
	}
	return serials, nil
}

// EnrollNode consumes the token, revokes the node's previous identities,
// issues a new identity with issue and records it, all in one transaction:
// if issuing or recording fails the token stays unused.
func (s *Store) EnrollNode(ctx context.Context, digestHex string, issue func(nodeID int64) (*pki.Issued, error)) (nodeID int64, iss *pki.Issued, revoked []string, err error) {
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		if nodeID, err = consumeToken(ctx, tx, digestHex); err != nil {
			return err
		}
		if revoked, err = revokeIdentities(ctx, tx, nodeID, "re-enrolled"); err != nil {
			return err
		}
		if iss, err = issue(nodeID); err != nil {
			return err
		}
		return recordCert(ctx, tx, KindNodeIdentity, &nodeID, iss)
	})
	if err != nil {
		return 0, nil, nil, err
	}
	return nodeID, iss, revoked, nil
}

// SerialRevoked reports whether the certificate is revoked. A serial the
// gateway never recorded counts as revoked.
func (s *Store) SerialRevoked(ctx context.Context, serial string) (bool, error) {
	var revoked bool
	err := s.pool.QueryRow(ctx,
		`SELECT revoked_at IS NOT NULL FROM fleet_certificates WHERE serial = $1`,
		strings.ToLower(serial)).Scan(&revoked)
	if errors.Is(err, pgx.ErrNoRows) {
		return true, nil
	}
	return revoked, err
}

// SerialsRevoked reports, for each of serials the gateway recorded, whether
// it is revoked (any row with the serial revoked counts). A serial missing
// from the result was never recorded and, as in SerialRevoked, counts as
// revoked.
func (s *Store) SerialsRevoked(ctx context.Context, serials []string) (map[string]bool, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT serial, bool_or(revoked_at IS NOT NULL)
		  FROM fleet_certificates
		 WHERE serial = ANY($1::varchar[])
		 GROUP BY serial`, serials)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(serials))
	var serial string
	var revoked bool
	_, err = pgx.ForEachRow(rows, []any{&serial, &revoked}, func() error {
		out[serial] = revoked
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// NodeForSerial returns the node a certificate was issued to.
func (s *Store) NodeForSerial(ctx context.Context, serial string) (int64, error) {
	var nodeID *int64
	err := s.pool.QueryRow(ctx,
		`SELECT node_id FROM fleet_certificates WHERE serial = $1`,
		strings.ToLower(serial)).Scan(&nodeID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && nodeID == nil) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	return *nodeID, nil
}

// NodePolicy reads the node's row.
func (s *Store) NodePolicy(ctx context.Context, nodeID int64) (Policy, error) {
	p := Policy{NodeID: nodeID}
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(hostname, ''), COALESCE(primary_ip::text, ''), COALESCE(public_ip::text, ''),
		       COALESCE(active, false), COALESCE(control_transport, 'http_admin'),
		       COALESCE(docker_certs_by_agent, false), COALESCE(changelog_cursor, 0),
		       COALESCE(agent_instance_id, '')
		  FROM nodes WHERE id = $1`, nodeID).Scan(
		&p.Hostname, &p.PrimaryIP, &p.PublicIP, &p.Active, &p.ControlTransport,
		&p.DockerCertsByAgent, &p.ChangelogCursor, &p.AgentInstanceID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Policy{}, ErrNotFound
	}
	if err != nil {
		return Policy{}, err
	}
	p.PrimaryIP = stripPrefixLen(p.PrimaryIP)
	p.PublicIP = stripPrefixLen(p.PublicIP)
	return p, nil
}

// stripPrefixLen turns an inet text form such as "10.0.0.1/32" into an
// address.
func stripPrefixLen(s string) string {
	if i := strings.IndexByte(s, '/'); i >= 0 {
		if net.ParseIP(s[:i]) != nil {
			return s[:i]
		}
	}
	return s
}

// LastDockerServerIssuance returns when the most recent docker_server
// certificate was recorded, or the zero time if none was.
func (s *Store) LastDockerServerIssuance(ctx context.Context) (time.Time, error) {
	var t *time.Time
	err := s.pool.QueryRow(ctx,
		`SELECT max(created_at) FROM fleet_certificates WHERE kind = 'docker_server'`).Scan(&t)
	if err != nil || t == nil {
		return time.Time{}, err
	}
	return *t, nil
}

// IssueDockerServer issues and records a docker_server certificate unless
// one was issued fleet-wide within pace; then it returns how long to wait.
// A transaction-scoped advisory lock serializes the check and the insert.
func (s *Store) IssueDockerServer(ctx context.Context, nodeID int64, pace time.Duration, issue func() (*pki.Issued, error)) (*pki.Issued, time.Duration, error) {
	var (
		iss  *pki.Issued
		wait time.Duration
	)
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, dockerIssuanceLockKey); err != nil {
			return err
		}
		var since *float64
		err := tx.QueryRow(ctx, `
			SELECT EXTRACT(EPOCH FROM clock_timestamp() - max(created_at))::float8
			  FROM fleet_certificates WHERE kind = 'docker_server'`).Scan(&since)
		if err != nil {
			return err
		}
		if since != nil {
			elapsed := time.Duration(*since * float64(time.Second))
			if elapsed < pace {
				wait = pace - elapsed
				return nil
			}
		}
		if iss, err = issue(); err != nil {
			return err
		}
		return recordCert(ctx, tx, KindDockerServer, &nodeID, iss)
	})
	if err != nil {
		return nil, 0, err
	}
	return iss, wait, nil
}

// HeartbeatStatus upserts the single fleet_gateway_status row.
func (s *Store) HeartbeatStatus(ctx context.Context, version string, startedAt time.Time) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO fleet_gateway_status (id, heartbeat_at, started_at, version)
		VALUES (1, now(), $1, $2)
		ON CONFLICT (id) DO UPDATE
		   SET heartbeat_at = now(), started_at = EXCLUDED.started_at, version = EXCLUDED.version`,
		startedAt, version)
	return err
}
