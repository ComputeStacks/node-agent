package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"cs-agent/gateway"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

// gracefulStopCap bounds how long serve waits for RPCs to finish on SIGTERM.
const gracefulStopCap = 10 * time.Second

func init() {
	commands["serve"] = serveMain
}

func serveMain(args []string) int {
	if len(args) > 0 {
		fmt.Fprintln(stderr, "usage: cs-gateway serve (configured from the environment)")
		return 2
	}
	cfg, err := gateway.LoadConfig(os.Getenv)
	if err != nil {
		fmt.Fprintf(stderr, "cs-gateway serve: configuration: %v\n", err)
		return 1
	}
	log := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if err := serve(ctx, cfg, log); err != nil {
		log.Error("cs-gateway serve failed", "err", err)
		fmt.Fprintf(stderr, "cs-gateway serve: %v\n", err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, cfg *gateway.Config, log *slog.Logger) error {
	startedAt := time.Now()
	log.Info("cs-gateway starting", "version", version, "config", cfg)

	cas, err := gateway.LoadCAs(cfg.CADir, cfg.CAPassphrase)
	if err != nil {
		return err
	}
	octx, ocancel := context.WithTimeout(ctx, 30*time.Second)
	defer ocancel()
	store, err := gateway.OpenStore(octx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer store.Close()

	cert := gateway.NewGatewayCert(cas.Node, cfg.ServerDNSNames, cfg.ServerIPs, store, log)
	if err := cert.Rotate(octx); err != nil {
		return fmt.Errorf("gateway server certificate: %w", err)
	}
	var dockerClient *gateway.DockerClientCert
	if cfg.DockerClientDir != "" {
		dockerClient = gateway.NewDockerClientCert(cas.Docker, cfg.DockerClientDir, store, log)
		if err := dockerClient.Ensure(octx); err != nil {
			return fmt.Errorf("docker client certificate: %w", err)
		}
	}

	reg := gateway.NewRegistry()
	srv := gateway.NewServer(store, cas, reg, cert, cfg.DockerPace, log)
	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	g := srv.GRPCServer()

	bg, bgCancel := context.WithCancel(ctx)
	defer bgCancel()
	listener := gateway.NewListener(cfg.DatabaseURL, store, reg, log)
	go listener.Run(bg)
	go cert.Run(bg)
	if dockerClient != nil {
		go dockerClient.Run(bg)
	}
	go gateway.RunHeartbeat(bg, store, version, startedAt, gateway.HeartbeatEvery, log)

	errc := make(chan error, 1)
	go func() { errc <- g.Serve(lis) }()
	log.Info("cs-gateway serving", "listen", lis.Addr().String())

	select {
	case err := <-errc:
		return fmt.Errorf("grpc: %w", err)
	case <-ctx.Done():
	}
	log.Info("cs-gateway stopping")
	done := make(chan struct{})
	go func() { g.GracefulStop(); close(done) }()
	select {
	case <-done:
	case <-time.After(gracefulStopCap):
		log.Warn("graceful stop timed out; closing connections")
		g.Stop()
	}
	return nil
}
