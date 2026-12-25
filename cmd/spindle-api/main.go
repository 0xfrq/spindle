// Command spindle-api runs Spindle's HTTP control plane and the WorkerControl
// gRPC service. It never executes workflow tasks itself: tasks are dispatched
// through JetStream to workers, and the scheduler process promotes and
// dispatches work.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spindle-workflow/spindle/internal/api"
	"github.com/spindle-workflow/spindle/internal/app"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
	redisc "github.com/spindle-workflow/spindle/internal/platform/redis"
	"github.com/spindle-workflow/spindle/internal/platform/security"
	"github.com/spindle-workflow/spindle/internal/workers"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

func main() {
	if err := run(); err != nil {
		slog.Error("spindle-api exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	version := observability.Version()
	core, err := app.NewCore(ctx, version, app.CoreOptions{
		Service: "spindle-api", ConnectNATS: true, ConnectRedis: true, ConnectStore: true, Migrate: true,
	})
	if err != nil {
		return err
	}
	defer core.Close()
	cfg := core.Cfg
	logger := core.Logger

	var limiter, authLimiter *redisc.Limiter
	if cfg.RateLimit.Enabled && core.Redis != nil {
		limiter = redisc.NewLimiter(core.Redis, cfg.Redis.KeyPrefix, "api", cfg.RateLimit.RequestsPerMinute, time.Minute)
		authLimiter = redisc.NewLimiter(core.Redis, cfg.Redis.KeyPrefix, "auth", cfg.RateLimit.AuthRequestsPerMinute, time.Minute)
	}

	handler := api.NewServer(api.Deps{
		Config: cfg, Pool: core.Pool, Tokens: core.Tokens, Identity: core.Identity,
		Workflows: core.Workflows, Engine: core.Engine, Audit: core.Audit,
		Limiter: limiter, AuthLimiter: authLimiter, Bus: core.Bus,
		Logger: logger, Metrics: core.Metrics, Version: version,
	}).Handler()

	httpSrv := &http.Server{
		Addr:              cfg.API.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: cfg.API.ReadHeaderTimeout,
		IdleTimeout:       120 * time.Second,
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelError),
	}

	// WorkerControl gRPC server.
	wserver := workers.NewServer(core.Pool, core.Engine, workers.ServerConfig{
		WorkerToken:       cfg.Security.WorkerToken,
		HeartbeatInterval: cfg.Scheduler.LeaseHeartbeatInterval,
		LeaseTTL:          cfg.Scheduler.LeaseTTL,
	}, core.Metrics, logger)
	grpcOpts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(workers.UnaryMetricsInterceptor(core.Metrics, logger), wserver.AuthUnaryInterceptor),
		grpc.ChainStreamInterceptor(workers.StreamMetricsInterceptor(core.Metrics, logger), wserver.AuthStreamInterceptor),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.MaxRecvMsgSize(8 << 20),
		grpc.MaxSendMsgSize(8 << 20),
	}
	tlsCfg, err := security.ServerTLSFromConfig(cfg.Security)
	if err != nil {
		return fmt.Errorf("configure grpc TLS: %w", err)
	}
	if tlsCfg != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(tlsCfg)))
	}
	grpcSrv := grpc.NewServer(grpcOpts...)
	wserver.Register(grpcSrv)

	httpLn, err := net.Listen("tcp", cfg.API.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen http %s: %w", cfg.API.HTTPAddr, err)
	}
	grpcLn, err := net.Listen("tcp", cfg.API.GRPCAddr)
	if err != nil {
		_ = httpLn.Close()
		return fmt.Errorf("listen grpc %s: %w", cfg.API.GRPCAddr, err)
	}

	errCh := make(chan error, 3)
	go func() {
		logger.Info("http api listening", "addr", httpLn.Addr().String())
		if err := httpSrv.Serve(httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	}()
	go func() {
		logger.Info("worker control grpc listening", "addr", grpcLn.Addr().String(), "tls", tlsCfg != nil)
		if err := grpcSrv.Serve(grpcLn); err != nil {
			errCh <- fmt.Errorf("grpc server: %w", err)
		}
	}()
	go wserver.RunCancelNotifier(ctx, cfg.Scheduler.CancelNotifyInterval)

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case runErr = <-errCh:
		logger.Error("server failed", "error", runErr)
	}

	// Graceful shutdown bounded by ShutdownTimeout.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.API.ShutdownTimeout)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http shutdown timed out; forcing close", "error", err)
		_ = httpSrv.Close()
	}
	grpcDone := make(chan struct{})
	go func() { grpcSrv.GracefulStop(); close(grpcDone) }()
	select {
	case <-grpcDone:
	case <-shutdownCtx.Done():
		grpcSrv.Stop()
	}
	logger.Info("spindle-api stopped")
	return runErr
}
