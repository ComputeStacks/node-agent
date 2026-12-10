package main

import (
	"bytes"
	"context"
	"cs-agent/config"
	"cs-agent/fleet/identity"
	"cs-agent/fleet/pki"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"

	"github.com/spf13/viper"
)

const enrollUsage = `Usage: cs-agent enroll [flags]

Enrolls this node with the fleet gateway: generates a new key, exchanges a
one-time enrollment token for a node identity certificate, and writes
key.pem and cert.pem to the fleet directory. Works whether or not the agent
daemon is running; a running daemon picks up the new identity on its own.

The fleet root certificate must already be installed (fleet.root); the
gateway is verified against it and the root is never taken from the network.

Pass the token in the environment so it does not show up in shell history or
the process list:

  CS_ENROLL_TOKEN=... cs-agent enroll

Flags:
  --token T          enrollment token (default $CS_ENROLL_TOKEN)
  --gateway H:P      gateway address (default fleet.address)
  --server-name N    TLS name of the gateway (default fleet.server_name, then
                     the host part of the gateway address)
  --root PATH        fleet root certificate (default fleet.root)
  --dir PATH         directory for key.pem and cert.pem (default fleet.dir)
  --force            enroll even if a valid identity is already present
  --timeout D        give up after this long (default 30s)

Defaults come from /etc/computestacks/agent.yml, or the file named by
CS_AGENT_CONFIG.

Exit codes: 0 enrolled, 1 usage error, 2 refused or failed.
`

const (
	enrollExitOK      = 0
	enrollExitUsage   = 1
	enrollExitRefused = 2
)

// enrollDefaults are the agent.yml values the command falls back to.
type enrollDefaults struct {
	address, serverName, dir, root string
}

// Injection points for tests.
var (
	enrollLoadDefaults = loadEnrollDefaults
	enrollNow          = time.Now
)

func loadEnrollDefaults() enrollDefaults {
	path := defaultAgentConfig
	if p := os.Getenv("CS_AGENT_CONFIG"); p != "" {
		path = p
	}
	viper.SetConfigFile(path)
	config.ConfigureApp()
	return enrollDefaults{
		address:    viper.GetString("fleet.address"),
		serverName: viper.GetString("fleet.server_name"),
		dir:        viper.GetString("fleet.dir"),
		root:       viper.GetString("fleet.root"),
	}
}

func runEnrollCLI(args []string) int {
	return runEnroll(args, os.Stdout, os.Stderr)
}

func runEnroll(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("cs-agent enroll", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, enrollUsage) }
	token := fs.String("token", "", "enrollment token")
	gateway := fs.String("gateway", "", "gateway host:port")
	serverName := fs.String("server-name", "", "gateway TLS name")
	root := fs.String("root", "", "fleet root certificate")
	dir := fs.String("dir", "", "identity directory")
	force := fs.Bool("force", false, "replace a valid identity")
	timeout := fs.Duration("timeout", 30*time.Second, "overall timeout")
	if len(args) > 0 && args[0] == "help" {
		fmt.Fprint(stdout, enrollUsage)
		return enrollExitOK
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return enrollExitOK
		}
		return enrollExitUsage
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(stderr, "enroll: unexpected argument %q\n\n%s", fs.Arg(0), enrollUsage)
		return enrollExitUsage
	}
	if *token == "" {
		*token = os.Getenv("CS_ENROLL_TOKEN")
	}
	if *token == "" {
		fmt.Fprint(stderr, "enroll: no token (set CS_ENROLL_TOKEN or pass --token)\n")
		return enrollExitUsage
	}
	if *timeout <= 0 {
		fmt.Fprint(stderr, "enroll: --timeout must be positive\n")
		return enrollExitUsage
	}

	def := enrollLoadDefaults()
	pick := func(flagVal, cfgVal string) string {
		if flagVal != "" {
			return flagVal
		}
		return cfgVal
	}
	*gateway = pick(*gateway, def.address)
	*serverName = pick(*serverName, def.serverName)
	*root = pick(*root, def.root)
	*dir = pick(*dir, def.dir)
	if *gateway == "" {
		fmt.Fprint(stderr, "enroll: no gateway address (set fleet.address in agent.yml or pass --gateway)\n")
		return enrollExitUsage
	}
	if *root == "" || *dir == "" {
		fmt.Fprint(stderr, "enroll: fleet.root and fleet.dir must be set\n")
		return enrollExitUsage
	}

	fail := func(format string, a ...any) int {
		fmt.Fprintf(stderr, "enroll: "+format+"\n", a...)
		return enrollExitRefused
	}

	st := identity.NewStore(*dir, *root)
	_, rootCert, err := st.Root()
	if err != nil {
		return fail("%v\nInstall the fleet root certificate at %s before enrolling.", err, *root)
	}

	if cur, err := st.Load(); err == nil {
		if !*force {
			return fail("already enrolled as node %d (certificate valid until %s); pass --force to replace it",
				cur.NodeID, cur.NotAfter.UTC().Format(time.RFC3339))
		}
	} else if !errors.Is(err, identity.ErrNotEnrolled) {
		fmt.Fprintf(stderr, "enroll: existing identity is unusable, replacing it: %v\n", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	keyPEM, csrDER, err := identity.NewKeyAndCSR()
	if err != nil {
		return fail("%v", err)
	}
	conn, err := identity.Dial(ctx, *gateway, *serverName, st, nil, false)
	if err != nil {
		return fail("%v", err)
	}
	defer conn.Close()
	resp, err := fleetv1.NewFleetClient(conn).Enroll(ctx, &fleetv1.EnrollRequest{
		Token:        *token,
		CsrDer:       csrDER,
		AgentVersion: version,
	})
	if err != nil {
		return fail("gateway refused enrollment: %v", err)
	}

	// The root is pinned on disk; the gateway must agree with it.
	if !samePEMCert(resp.GetRootPem(), rootCert.Raw) {
		return fail("gateway returned a different fleet root than %s; refusing", *root)
	}
	if err := st.Save(keyPEM, resp.GetCertChainPem()); err != nil {
		return fail("%v", err)
	}
	id, err := st.Load()
	if err != nil {
		return fail("saved identity does not load: %v", err)
	}
	if resp.GetNodeId() != 0 && resp.GetNodeId() != id.NodeID {
		fmt.Fprintf(stderr, "enroll: warning: gateway reported node %d but the certificate names node %d\n",
			resp.GetNodeId(), id.NodeID)
	}
	fmt.Fprintf(stdout, "Enrolled as node %d; certificate valid until %s (%s).\n",
		id.NodeID, id.NotAfter.UTC().Format(time.RFC3339), id.NotAfter.Sub(enrollNow()).Round(time.Minute))
	return enrollExitOK
}

// samePEMCert reports whether pemData's first certificate is exactly der.
func samePEMCert(pemData, der []byte) bool {
	c, err := pki.ParseCertPEM(pemData)
	return err == nil && bytes.Equal(c.Raw, der)
}
