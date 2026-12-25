// Command spindle-scheduler runs Spindle's durable scheduling loops: run
// promotion, task dispatch into the transactional outbox, outbox publishing to
// JetStream, lease/deadline/cancellation reconciliation and cron schedules.
// Many replicas may run concurrently; all coordination happens in PostgreSQL.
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
	"github.com/spindle-workflow/spindle/internal/scheduler"
)

func main() {
	if err := run(); err != nil {
		slog.Error("spindle-scheduler exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	version := observability.Version()
	core, err := app.NewCore(ctx, version, app.CoreOptions{
		Service: "spindle-scheduler", ConnectNATS: true, ConnectStore: true, Migrate: false,
	})
	if err != nil {
		return err
	}
	defer core.Close()
	logger := core.Logger

	sched := scheduler.New(core.Engine, core.Bus, core.Metrics, logger, core.Cfg.Scheduler)

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "service": "spindle-scheduler", "version": version})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		rctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		ready := core.Pool.Ping(rctx) == nil && core.Bus.Connected()
		status := http.StatusOK
		state := "ready"
		if !ready {
			status = http.StatusServiceUnavailable
			state = "not_ready"
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": state, "version": version})
	})
	if core.Metrics != nil {
		mux.Handle("/metrics", promhttp.HandlerFor(core.Metrics.Registry, promhttp.HandlerOpts{}))
	}
	adminSrv := &http.Server{Addr: core.Cfg.Scheduler.HTTPAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}

	adminErr := make(chan error, 1)
	go func() {
		logger.Info("scheduler admin server listening", "addr", core.Cfg.Scheduler.HTTPAddr)
		if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			adminErr <- err
		}
	}()

	schedDone := make(chan struct{})
	go func() {
		defer close(schedDone)
		sched.Run(ctx)
	}()
	logger.Info("spindle-scheduler started",
		"poll_interval", core.Cfg.Scheduler.PollInterval.String(),
		"reconcile_interval", core.Cfg.Scheduler.ReconcileInterval.String(),
		"schedule_interval", core.Cfg.Scheduler.ScheduleInterval.String(),
		"outbox_interval", core.Cfg.Scheduler.OutboxPollInterval.String(),
		"batch_size", core.Cfg.Scheduler.BatchSize)

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case runErr = <-adminErr:
		logger.Error("scheduler admin server failed", "error", runErr)
		stop()
	}
	<-schedDone

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = adminSrv.Shutdown(shutdownCtx)
	logger.Info("spindle-scheduler stopped")
	return runErr
}
