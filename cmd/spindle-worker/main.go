// Command spindle-worker runs a distributed worker: it registers with the
// control plane over gRPC, consumes task dispatches from its durable JetStream
// consumer, executes registered handlers with bounded concurrency and reports
// results under lease fencing.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/spindle-workflow/spindle/internal/app"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
	"github.com/spindle-workflow/spindle/internal/workers"
)

func main() {
	if err := run(); err != nil {
		slog.Error("spindle-worker exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := app.LoadConfig()
	if err != nil {
		return err
	}
	version := observability.Version()
	logger := observability.NewLogger("spindle-worker", cfg.Log.Level, cfg.Log.Format, os.Stdout).With("service", "spindle-worker", "version", version)
	metrics := observability.NewMetrics(version)

	registry := workers.NewRegistry(cfg.Worker.DemoHandlers)
	if len(registry.TaskTypes()) == 0 {
		return errors.New("no task handlers registered: enable demo handlers (SPINDLE_DEMO_HANDLERS=true) or provide a custom worker binary")
	}

	rt, err := workers.NewRuntime(ctx, *cfg, workers.RuntimeConfig{
		Name:                 cfg.Worker.Name,
		Version:              version,
		Concurrency:          cfg.Worker.Concurrency,
		DrainTimeout:         cfg.Worker.DrainTimeout,
		ResultSubmitAttempts: cfg.Worker.ResultSubmitAttempts,
	}, registry, logger, metrics)
	if err != nil {
		return err
	}

	// Admin HTTP endpoint: liveness, readiness and Prometheus metrics.
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "service": "spindle-worker", "version": version, "worker_id": rt.WorkerID().String()})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		select {
		case <-rt.Registered():
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "ready", "worker_id": rt.WorkerID().String(), "task_types": rt.TaskTypes()})
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "registering", "worker_id": rt.WorkerID().String()})
		}
	})
	mux.Handle("/metrics", promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}))
	adminSrv := &http.Server{Addr: cfg.Worker.HTTPAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		logger.Info("worker admin server listening", "addr", cfg.Worker.HTTPAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Warn("worker admin server stopped", "error", err)
			stop()
		}
	}()

	logger.Info("spindle-worker starting",
		"worker_id", rt.WorkerID().String(), "name", cfg.Worker.Name, "concurrency", cfg.Worker.Concurrency,
		"task_types", rt.TaskTypes(), "demo_handlers", cfg.Worker.DemoHandlers)

	runErr := rt.Run(ctx)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = adminSrv.Shutdown(shutdownCtx)
	logger.Info("spindle-worker stopped")
	return runErr
}
