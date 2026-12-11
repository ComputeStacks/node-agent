package main

import (
	"context"
	"cs-agent/backup"
	"cs-agent/config"
	"cs-agent/dbbackup"
	"cs-agent/diskusage"
	"cs-agent/firewall"
	fleetclient "cs-agent/fleet/client"
	"cs-agent/fleet/dockercert"
	"cs-agent/fleet/identity"
	"cs-agent/httpapi"
	"cs-agent/job"
	"cs-agent/log"
	"cs-agent/maintenance"
	"cs-agent/s3upload"
	"cs-agent/store"
	"cs-agent/watchdog"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/viper"
)

// Build-info, injected at release time via GoReleaser ldflags
// (-X main.version / -X main.commit / -X main.date). Defaults apply to
// `go build` / `go run` so behavior is unchanged when unset.
var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

// agentUsage is the top-level help. TestHelpCoversCLI fails when a command in
// agentCommands or a flag from registerAgentFlags is missing from it.
const agentUsage = `Usage:
  cs-agent [-version]
        Run the agent daemon (normally started by systemd). With -version,
        print version, commit and build date, then exit.
  cs-agent maintenance <on|off|status> [flags]
        Local maintenance mode: pause backups, restores and other agent work
        on this node. Run "cs-agent maintenance help" for its flags.
  cs-agent store-restore <list|control|project|node> [flags]
        Restore the agent's databases from off-node backups. The agent must
        be stopped. Run "cs-agent store-restore help" for its flags.
  cs-agent enroll [flags]
        Enroll this node with the fleet gateway using a one-time token.
        Run "cs-agent enroll help" for its flags.
  cs-agent help
        Show this help.

Flags:
  -version    print version information and exit
  -h, -help   show this help

The daemon reads agent.yml from /etc/computestacks, then the working directory.
`

// agentCommands are the subcommands; anything else runs the daemon. Each is
// dispatched before flag parsing so its own flags are not seen by the daemon.
var agentCommands = map[string]func(args []string) int{
	"enroll":        runEnrollCLI,
	"maintenance":   runMaintenanceCLI,
	"store-restore": runStoreRestoreCLI,
	"help": func([]string) int {
		fmt.Fprint(os.Stdout, agentUsage)
		return 0
	},
}

// registerAgentFlags defines the daemon's flags on fs.
func registerAgentFlags(fs *flag.FlagSet) (showVersion *bool) {
	return fs.Bool("version", false, "print version information and exit")
}

func main() {
	if len(os.Args) > 1 {
		if run, ok := agentCommands[os.Args[1]]; ok {
			os.Exit(run(os.Args[2:]))
		}
	}

	flag.Usage = func() { fmt.Fprint(flag.CommandLine.Output(), agentUsage) }
	showVersion := registerAgentFlags(flag.CommandLine)
	flag.Parse()
	// Anything left over is a mistyped subcommand; refuse rather than start a
	// second daemon.
	if flag.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", flag.Arg(0), agentUsage)
		os.Exit(2)
	}
	if *showVersion {
		fmt.Printf("cs-agent %s (commit %s, built %s)\n", version, commit, date)
		return
	}

	config.ConfigureApp()
	configureSentry(version)
	log.New().Info("Starting CS-Agent", "version", version, "commit", commit, "date", date)
	validateExportConfig()

	// Hold the data dir lock for the life of the process, before store.Open
	// migrates or writes anything, so `cs-agent store-restore` can never swap
	// databases underneath a running agent. Exit non-zero if it is held;
	// systemd restarts the agent once the restore has finished.
	releaseLock, err := store.LockDataDir(viper.GetString("store.data_dir"))
	if err != nil {
		log.New().Error("Cannot lock the data dir; is a store-restore running?", "error", err.Error())
		os.Exit(1)
	}
	defer releaseLock()

	// Open the embedded data plane. control.db is the sole source of truth for
	// coordination state now (no Consul); opening it also runs migrations.
	st, err := store.Open(viper.GetString("store.data_dir"), store.Options{})
	if err != nil {
		log.New().Error("Failed to open control store", "error", err.Error())
		sentry.CaptureException(err)
		panic(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup

	// In-process coordination components (all read/write control.db).
	dispatcher := job.NewDispatcher(st)
	fwReconciler := firewall.NewReconciler(st)

	// systemd watchdog: the keepalive is only sent while these loops keep beating.
	// Their backstops are 30s/60s; the generous limit avoids killing in-flight
	// backups over a slow-but-alive reconcile.
	wd := watchdog.New()
	dispatcher.Heartbeat = wd.Register("dispatcher", loopStallLimit)
	fwReconciler.Heartbeat = wd.Register("firewall", loopStallLimit)
	// control.db retention runs unconditionally (independent of backups.enabled).
	housekeeper := backup.NewHousekeeper(st)
	var scheduler *backup.Scheduler
	if viper.GetBool("backups.enabled") {
		scheduler = backup.NewScheduler(st, dispatcher.Signal)
	}

	// Off-node SQLite backups. Any setup error leaves them off; never fatal.
	storeBackup := buildStoreBackup(st)

	// Customer-metadata + admin HTTP front door. Reconcile hooks wake the
	// in-process consumers after a controller DOWN write (all non-blocking).
	srv := httpapi.New(httpapi.Config{
		ListenAddr:        viper.GetString("metadata.listen_addr"),
		AdminTokenHash:    viper.GetString("metadata.admin_token_hash"),
		MaxBodyBytes:      viper.GetInt64("metadata.max_body_bytes"),
		OnTaskCreated:     dispatcher.Signal,
		OnFirewallChanged: fwReconciler.Signal,
		StoreBackup:       storeBackup.status(),
		OnVolumesChanged: func() {
			if scheduler != nil {
				scheduler.ReconcileSignal()
			}
		},
	}, st, log.New())

	// No maintenance job (prune, compact) survives a restart; a marker left by
	// the previous process would otherwise block that job from ever starting.
	if err := st.ClearMaintJobMarkers(ctx); err != nil {
		log.New().Error("Failed to clear maintenance job markers", "error", err.Error())
		sentry.CaptureException(err)
	}

	// Start order: components (dispatcher runs its boot crash-reconcile before
	// accepting work) → then the HTTP front door LAST, so the DOWN surface only
	// opens once the consumers that react to it are running.
	dispatcher.Start(ctx, &wg) // registers its own worker/loop wg counts
	wg.Add(1)
	go func() { defer wg.Done(); fwReconciler.Run(ctx) }()
	wg.Add(1)
	go func() { defer wg.Done(); housekeeper.Run(ctx) }()
	if scheduler != nil {
		wg.Add(1)
		go func() { defer wg.Done(); scheduler.Run(ctx) }()
	}
	if storeBackup.runner != nil {
		wg.Add(1)
		go func() { defer wg.Done(); storeBackup.runner.Run(ctx) }()
	}
	// Container writable-layer metric. Off unless metrics.textfile_dir is set;
	// any setup error leaves it off. Not watched: a stalled scanner must not
	// restart the agent (the metric file carries its own freshness timestamp).
	diskPath, closeDiskUsage := startDiskUsage(ctx, &wg)
	staleHold := time.Duration(viper.GetInt("maintenance.stale_hold_hours")) * time.Hour
	wg.Add(1)
	go func() { defer wg.Done(); maintenance.Watch(ctx, st, staleHold) }()

	go func() {
		if err := srv.Start(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.New().Error("metadata HTTP server stopped", "error", err.Error())
			sentry.CaptureException(err)
		}
	}()

	// Fleet gateway channel (inert unless fleet.address is set; waits for
	// enrollment). Started after the HTTP front door, for the same reason: its
	// Calls stream is another DOWN surface. Own context so it stops with :8500.
	fleetCtx, fleetCancel := context.WithCancel(ctx)
	fleetDone := make(chan struct{})
	fleetIdentity := identity.NewStore(viper.GetString("fleet.dir"), viper.GetString("fleet.root"))
	fleet := fleetclient.New(fleetclient.Deps{
		Store:        st,
		Identity:     fleetIdentity,
		Admin:        srv.AdminHandler(),
		AgentVersion: version,
		Address:      viper.GetString("fleet.address"),
		ServerName:   viper.GetString("fleet.server_name"),
		Logger:       log.New(),
	})
	go func() {
		defer close(fleetDone)
		if err := fleet.Run(fleetCtx); err != nil {
			log.New().Error("fleet client stopped", "error", err.Error())
			sentry.CaptureException(err)
		}
	}()

	// dockerd certificate manager: acts only while the gateway's policy hands
	// this node's docker certificates to the agent (HelloAck), and restarts
	// dockerd only with live-restore on.
	dockerCertDone := make(chan struct{})
	if addr := viper.GetString("fleet.address"); addr != "" {
		dc := dockercert.New(dockercert.Deps{
			Fleet:   fleet,
			Dial:    dockercert.FleetDialer(addr, viper.GetString("fleet.server_name"), fleetIdentity),
			Docker:  dockercert.DockerAPI{Version: viper.GetString("docker.version")},
			Quiet:   dockercert.MaintenanceQuiet(st, maintenance.DockerLister()),
			Restart: dockercert.CommandRestarter(strings.Fields(viper.GetString("fleet.docker_restart_cmd"))),
			Served:  dockercert.DropInServedCert(viper.GetString("fleet.docker_dropin_dir"), viper.GetString("fleet.docker_tls_addr")),
			Dir:     viper.GetString("fleet.docker_certs_dir"),
			Logger:  log.New(),
		})
		go func() { defer close(dockerCertDone); dc.Run(fleetCtx) }()
	} else {
		close(dockerCertDone)
	}

	// Not tied to ctx: the keepalive continues through the bounded shutdown drain.
	go wd.Run(context.Background())
	if err := watchdog.Notify("READY=1"); err != nil {
		log.New().Warn("systemd notify READY", "error", err.Error())
	}

	log.New().Info("Agent Configuration", "environment", config.ReleaseEnvironment())
	log.New().Info("Agent Configuration", "backupWorkers", viper.GetInt("queue.numworkers")+1)
	log.New().Info("Agent Configuration", "backingFS", currentBackupMethod())
	log.New().Info("Agent Configuration", "diskUsageTextfileEnabled", diskPath != "", "diskUsageTextfile", diskPath)

	// Ordered shutdown. On SIGTERM/SIGINT:
	//  1. Shut the HTTP DOWN surface and the fleet streams first (drain in-flight
	//     customer and controller requests; they use the store) so a late DOWN
	//     write can't signal a reconciler we're about to stop. In-process signals are non-blocking, so this order is safe.
	//  2. Cancel ctx → dispatcher/workers/scheduler/firewall observe it and drain.
	//  3. Bounded wait for the workers/loops to finish an in-flight job.
	//  4. Close the store (nothing uses it after the workers stop).
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, syscall.SIGINT)
	<-sig
	log.New().Info("Shutdown signal received, draining")
	_ = watchdog.Notify("STOPPING=1")

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.New().Warn("metadata server shutdown", "error", err)
	}
	fleetCancel()
	select {
	case <-fleetDone:
	case <-shutdownCtx.Done():
		log.New().Warn("fleet client did not stop before the shutdown deadline")
	}
	select {
	case <-dockerCertDone:
	case <-shutdownCtx.Done():
		log.New().Warn("docker certificate manager did not stop before the shutdown deadline")
	}

	cancel()
	waitWorkers(&wg, 25*time.Second)
	closeDiskUsage()

	if err := st.Close(); err != nil {
		log.New().Warn("control store close", "error", err)
	}
	log.New().Info("Shutdown complete")
}

// waitWorkers blocks until wg drains or timeout elapses, whichever is first. The
// dispatcher/scheduler/firewall loops all observe ctx cancel, so wg normally
// drains promptly; the bound is a safety net so a worker stuck in a long-running
// borg job can't hold shutdown open forever.
// loopStallLimit is how long a watched loop may go without a heartbeat before the
// systemd watchdog keepalive is withheld.
const loopStallLimit = 5 * time.Minute

func waitWorkers(wg *sync.WaitGroup, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		log.New().Info("Workers stopped")
	case <-time.After(timeout):
		log.New().Warn("Workers did not stop within timeout; proceeding with shutdown", "timeout", timeout.String())
	}
}

func currentBackupMethod() string {
	if viper.GetBool("backups.borg.ssh.enabled") {
		return "ssh"
	} else if viper.GetBool("backups.borg.nfs") {
		return "nfs"
	} else {
		return "local"
	}
}

// validateExportConfig loudly surfaces export misconfiguration at startup. It
// does not abort the agent (export jobs fail individually if misconfigured), but
// the no-compactor combination is dangerous enough to flag prominently: with
// export enabled and the host compact cron retired, an empty compact_freq means
// nothing ever compacts repos and they grow unbounded.
func validateExportConfig() {
	if viper.GetString("backups.export.s3.bucket") == "" {
		return // export disabled (no bucket)
	}
	if viper.GetString("backups.compact_freq") == "" {
		log.New().Error("backups.export is enabled but backups.compact_freq is empty: with the host compact cron retired, nothing compacts repositories and they will grow unbounded. Set backups.compact_freq.")
		sentry.CaptureMessage("backup export enabled with compaction disabled (no compactor)")
	}
	if err := s3upload.ConfigFromViper().Validate(0); err != nil {
		log.New().Error("Invalid backups.export.s3 configuration", "error", err.Error())
		sentry.CaptureException(err)
	}
}

/*
*
Configure Sentry

Resources:
  - https://github.com/getsentry/sentry-go
  - https://github.com/getsentry/sentry-go/blob/master/MIGRATION.md
  - https://docs.sentry.io/clients/go/
*/
func configureSentry(v string) {
	env := config.ReleaseEnvironment()
	hostname, _ := os.Hostname()
	err := sentry.Init(sentry.ClientOptions{
		Dsn:              viper.GetString("sentry.dsn"),
		Environment:      env,
		Debug:            env != "production",
		ServerName:       hostname,
		AttachStacktrace: true,
		Release:          v,
	})
	if err != nil {
		panic(err)
	}
}

// storeBackupHandle holds the backup runner, which is nil when backups are off
// or failed to set up. configErr is the setup failure when backups are enabled
// but misconfigured.
type storeBackupHandle struct {
	runner      *dbbackup.Runner
	configErr   error
	configErrAt time.Time
}

// status returns the runner as the HTTP status source; for enabled backups
// that failed to set up, a fixed status carrying the error; or a true nil
// interface when backups are off (a nil *Runner in an interface would not
// compare nil).
func (h storeBackupHandle) status() httpapi.StoreBackupStatus {
	switch {
	case h.runner != nil:
		return h.runner
	case h.configErr != nil:
		return httpapi.StoreBackupConfigError(h.configErr, h.configErrAt)
	}
	return nil
}

// buildStoreBackup builds the off-node backup runner when store.backup.enabled.
// Misconfiguration is logged and reported, and the agent carries on with
// backups off.
func buildStoreBackup(st *store.Store) storeBackupHandle {
	if !viper.GetBool("store.backup.enabled") {
		return storeBackupHandle{}
	}
	fail := func(err error) storeBackupHandle {
		log.New().Error("Off-node SQLite backup disabled", "error", err.Error())
		sentry.CaptureException(err)
		return storeBackupHandle{configErr: err, configErrAt: time.Now()}
	}
	cfg, err := dbbackup.ConfigFromViper()
	if err != nil {
		return fail(err)
	}
	cfg.IsProjectGone = func(err error) bool { return errors.Is(err, store.ErrProjectNotFound) }
	s3cfg := s3upload.ConfigFromViperKey("store.backup.s3", "backups.export.s3")
	if err := validateStoreBackupS3(s3cfg); err != nil {
		return fail(err)
	}
	up, err := s3upload.New(s3cfg)
	if err != nil {
		return fail(err)
	}
	runner, err := dbbackup.NewRunner(cfg, st, up)
	if err != nil {
		return fail(err)
	}
	return storeBackupHandle{runner: runner}
}

// startDiskUsage starts the container writable-layer scanner and its textfile
// writer under ctx and wg when metrics.textfile_dir is set. It returns the
// file path (empty when the feature is off) and a func that closes the Docker
// and containerd clients; call it after the loops have stopped. Setup errors
// are logged and reported, and leave the feature off; never fatal.
func startDiskUsage(ctx context.Context, wg *sync.WaitGroup) (string, func()) {
	noop := func() {}
	dir := viper.GetString("metrics.textfile_dir")
	if dir == "" {
		return "", noop
	}
	interval := viper.GetDuration("metrics.writable_scan_interval")
	if interval < time.Second {
		// Unparseable or unitless (e.g. "900" reads as nanoseconds): keep the default pace.
		log.New().Warn("metrics.writable_scan_interval is not a valid duration such as \"15m\"; using 15m", "configured", viper.GetString("metrics.writable_scan_interval"))
		interval = 15 * time.Minute
	} else if interval < time.Minute {
		log.New().Warn("metrics.writable_scan_interval below the 1m minimum; using 1m", "configured", interval.String())
		interval = time.Minute
	}
	fail := func(err error) (string, func()) {
		log.New().Error("Container disk usage metric disabled", "error", err.Error())
		sentry.CaptureException(err)
		return "", noop
	}
	dk, err := diskusage.NewDocker(viper.GetString("docker.version"))
	if err != nil {
		return fail(err)
	}
	cd, err := diskusage.NewContainerd(viper.GetString("metrics.containerd_socket"), viper.GetString("metrics.containerd_namespace"))
	if err != nil {
		_ = dk.Close()
		return fail(err)
	}
	scanner := diskusage.NewScanner(dk, dk, cd, interval, log.New())
	registry := prometheus.NewRegistry()
	registry.MustRegister(diskusage.NewCollector(scanner))
	path := filepath.Join(dir, "cs_agent_container_writable.prom")

	wg.Add(1)
	go func() { defer wg.Done(); scanner.Run(ctx) }()
	wg.Add(1)
	go func() {
		defer wg.Done()
		diskusage.RunWriter(ctx, path, registry, scanner.FirstPassDone(), time.Minute, scanner.CountError, log.New())
	}()
	return path, func() {
		_ = dk.Close()
		_ = cd.Close()
	}
}

// validateStoreBackupS3 checks the effective store.backup.s3 settings. Messages
// name the store.backup.s3.* keys (unset keys fall back to backups.export.s3.*).
func validateStoreBackupS3(c s3upload.Config) error {
	if c.Bucket == "" {
		return errors.New("store.backup.s3.bucket is required")
	}
	if c.Endpoint != "" && !strings.HasPrefix(c.Endpoint, "https://") {
		return errors.New("store.backup.s3.endpoint must be an https:// URL")
	}
	if c.AccessKey == "" || c.SecretKey == "" {
		return errors.New("store.backup.s3.access_key and store.backup.s3.secret_key must both be set")
	}
	return nil
}
