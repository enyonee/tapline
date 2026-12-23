//go:build loadtest

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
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

// loadSecret signs calls to the fake API only; it is not a real secret.
var loadSecret = []byte("loadtest-only-signing-secret-0123456789abcdef")

// runListener is the measured process: the production supervisor, API client and health handler, with a guard
// that may reach the loopback sources.
func runListener(args []string) error {
	fs := flag.NewFlagSet("listener", flag.ContinueOnError)
	apiURL := fs.String("api", "", "fake API base URL")
	health := fs.String("health", "127.0.0.1:0", "health and metrics address")
	perTenant := fs.Int("per-tenant", 10, "connections per tenant")
	total := fs.Int("total", 100000, "connections in total")
	if err := fs.Parse(args); err != nil {
		return err
	}
	client, err := api.NewClient(*apiURL, loadSecret)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})).With("component", "tapline")
	guard := netguard.New(netguard.AllowPrivateForTests())
	sup := supervisor.New(client, guard, log, supervisor.Limits{ConnectionsPerTenant: *perTenant, Connections: *total})
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	metrics.Register(registry)
	mux := http.NewServeMux()
	mux.Handle("/", server.Health(sup, registry))
	mux.HandleFunc("GET /goroutines", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, runtime.NumGoroutine())
	})
	srv := &http.Server{Addr: *health, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("health server", "error", err.Error())
		}
	}()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	sup.Run(ctx)
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}
