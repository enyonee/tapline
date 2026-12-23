// Command tapline holds long-lived connections to sources without webhooks and posts their events to a
// receiver API in signed batches.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/enyonee/tapline/internal/api"
	"github.com/enyonee/tapline/internal/metrics"
	"github.com/enyonee/tapline/internal/netguard"
	"github.com/enyonee/tapline/internal/server"
	"github.com/enyonee/tapline/internal/supervisor"
)

type config struct {
	apiURL       string
	secret       []byte
	commandAddr  string
	healthAddr   string
	deny         []netip.Prefix
	perTenant    int
	total        int
	logLevel     slog.Level
	shutdownWait time.Duration
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("component", "tapline")
	cfg, err := load()
	if err != nil {
		log.Error("bad configuration", "event", "tapline_config_invalid", "error", err.Error())
		os.Exit(2)
	}
	log = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.logLevel})).With("component", "tapline")
	if err := run(cfg, log); err != nil {
		log.Error("stopped", "event", "tapline_failed", "error", err.Error())
		os.Exit(1)
	}
}

func load() (config, error) {
	cfg := config{
		apiURL: os.Getenv("TAPLINE_API_URL"), secret: []byte(os.Getenv("TAPLINE_SECRET")),
		commandAddr: envOr("TAPLINE_COMMAND_ADDR", ":8080"), healthAddr: envOr("TAPLINE_HEALTH_ADDR", ":9090"),
		shutdownWait: 20 * time.Second,
	}
	if cfg.apiURL == "" {
		return cfg, errors.New("TAPLINE_API_URL is required")
	}
	if len(cfg.secret) < api.MinSecretBytes {
		return cfg, fmt.Errorf("TAPLINE_SECRET must be at least %d bytes", api.MinSecretBytes)
	}
	var err error
	if cfg.perTenant, err = intEnv("TAPLINE_CONNECTIONS_PER_TENANT", 10); err != nil {
		return cfg, err
	}
	if cfg.total, err = intEnv("TAPLINE_CONNECTIONS_TOTAL", 2000); err != nil {
		return cfg, err
	}
	for _, raw := range strings.FieldsFunc(os.Getenv("TAPLINE_DENY_CIDRS"), func(r rune) bool { return r == ',' || r == ' ' }) {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil {
			return cfg, fmt.Errorf("TAPLINE_DENY_CIDRS: %q is not a CIDR", raw)
		}
		cfg.deny = append(cfg.deny, prefix)
	}
	if err := cfg.logLevel.UnmarshalText([]byte(envOr("TAPLINE_LOG_LEVEL", "info"))); err != nil {
		return cfg, fmt.Errorf("TAPLINE_LOG_LEVEL: %w", err)
	}
	return cfg, nil
}

func run(cfg config, log *slog.Logger) error {
	client, err := api.NewClient(cfg.apiURL, cfg.secret)
	if err != nil {
		return err
	}
	guard := netguard.New(netguard.WithDeny(cfg.deny...))
	sup := supervisor.New(client, guard, log, supervisor.Limits{ConnectionsPerTenant: cfg.perTenant, Connections: cfg.total})
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	metrics.Register(registry)
	commands := &server.Commands{Secret: cfg.secret, Guard: guard, Runner: sup, Log: log}
	servers := []*http.Server{
		{Addr: cfg.commandAddr, Handler: commands.Handler(), ReadHeaderTimeout: 10 * time.Second, WriteTimeout: 60 * time.Second},
		{Addr: cfg.healthAddr, Handler: server.Health(sup, registry), ReadHeaderTimeout: 5 * time.Second},
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	failed := make(chan error, len(servers))
	for _, srv := range servers {
		go func(srv *http.Server) {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		}(srv)
	}
	done := make(chan struct{})
	go func() { sup.Run(ctx); close(done) }()
	log.Info("started", "event", "tapline_started", "commands", cfg.commandAddr, "health", cfg.healthAddr)
	select {
	case <-ctx.Done():
	case err = <-failed:
		stop()
	}
	shutdown, cancel := context.WithTimeout(context.Background(), cfg.shutdownWait)
	defer cancel()
	for _, srv := range servers {
		_ = srv.Shutdown(shutdown)
	}
	select {
	case <-done:
	case <-shutdown.Done():
	}
	return err
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func intEnv(name string, fallback int) (int, error) {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return n, nil
}
