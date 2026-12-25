// Package app wires Spindle's configuration, logging, telemetry and shared
// services together for the API, scheduler and worker binaries.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/spindle-workflow/spindle/internal/audit"
	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/identity"
	"github.com/spindle-workflow/spindle/internal/platform/natsbus"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
	"github.com/spindle-workflow/spindle/internal/platform/postgres"
	redisc "github.com/spindle-workflow/spindle/internal/platform/redis"
	"github.com/spindle-workflow/spindle/internal/platform/security"
	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// Core holds the process-wide services shared by Spindle binaries.
type Core struct {
	Cfg       *config.Config
	Logger    *slog.Logger
	Metrics   *observability.Metrics
	Pool      *pgxpool.Pool
	Bus       *natsbus.Bus
	Redis     *redis.Client
	Store     storage.Store
	Tokens    *security.TokenManager
	Workflows *workflows.Service
	Engine    *execution.Engine
	Identity  *identity.Service
	Audit     *audit.Writer
	Version   string
}

// CoreOptions controls optional dependencies. The API needs NATS, Redis and a
// store; the scheduler needs NATS and a store; workers use their own runtime.
type CoreOptions struct {
	Service      string
	ConnectNATS  bool
	ConnectRedis bool
	ConnectStore bool
	Migrate      bool
}

// LoadConfig loads and validates configuration from the environment.
func LoadConfig() (*config.Config, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

// NewCore connects every dependency for a control-plane process.
func NewCore(ctx context.Context, version string, opts CoreOptions) (*Core, error) {
	cfg, err := LoadConfig()
	if err != nil {
		return nil, err
	}
	if opts.Service == "" {
		opts.Service = "spindle"
	}
	logger := observability.NewLogger(opts.Service, cfg.Log.Level, cfg.Log.Format, os.Stdout)
	logger = logger.With("service", opts.Service, "version", version)
	metrics := observability.NewMetrics(version)
	if metrics.BuildInfo != nil {
		metrics.BuildInfo.WithLabelValues(version, runtime.Version()).Set(1)
	}

	c := &Core{Cfg: cfg, Logger: logger, Metrics: metrics, Version: version}
	cleanupOnError := true
	defer func() {
		if cleanupOnError {
			c.Close()
		}
	}()

	pool, err := postgres.Connect(ctx, cfg.Database)
	if err != nil {
		return nil, fmt.Errorf("connect database: %w", err)
	}
	c.Pool = pool
	if opts.Migrate {
		if err := postgres.Migrate(ctx, pool, logger); err != nil {
			return nil, fmt.Errorf("run migrations: %w", err)
		}
	}

	if opts.ConnectNATS {
		bus, err := natsbus.Connect(ctx, cfg.NATS, logger, metrics)
		if err != nil {
			return nil, fmt.Errorf("connect nats: %w", err)
		}
		c.Bus = bus
		if err := bus.EnsureStreams(ctx); err != nil {
			return nil, fmt.Errorf("ensure jetstream streams: %w", err)
		}
	}

	if opts.ConnectRedis {
		rc, err := redisc.Connect(ctx, cfg.Redis)
		if err != nil {
			logger.Warn("redis unavailable; rate limiting and caching disabled (fail-open)", "error", err)
		} else {
			c.Redis = rc
		}
	}

	if opts.ConnectStore {
		store, err := storage.New(ctx, cfg.Storage, metrics)
		if err != nil {
			return nil, fmt.Errorf("init object storage: %w", err)
		}
		c.Store = store
	}

	tokens, err := security.NewTokenManager(cfg.Auth.JWTSecret, cfg.Auth.Issuer, cfg.Auth.Audience, cfg.Auth.AccessTokenTTL)
	if err != nil {
		return nil, fmt.Errorf("init token manager: %w", err)
	}
	c.Tokens = tokens

	var cache workflows.MetaCache
	if rc := c.Redis; rc != nil {
		cache = redisc.NewCache(rc, cfg.Redis.KeyPrefix, 5*time.Minute)
	}
	c.Workflows = workflows.NewService(pool, workflows.Defaults{
		TaskTimeout:         cfg.Scheduler.DefaultTaskTimeout,
		WorkflowTimeout:     cfg.Scheduler.DefaultWorkflowTimeout,
		MaxAttempts:         cfg.Scheduler.DefaultMaxAttempts,
		WorkflowConcurrency: cfg.Scheduler.DefaultWorkflowConcurrency,
		TaskQueue:           cfg.Scheduler.DefaultTaskQueue,
	}, cache)
	c.Engine = execution.NewEngine(pool, c.Workflows, c.Store, metrics, logger, execution.Config{
		NATSPrefix:        cfg.NATS.Prefix,
		PayloadThreshold:  cfg.Storage.ThresholdBytes,
		MaxLogLines:       cfg.Security.MaxLogLines,
		LeaseTTL:          cfg.Scheduler.LeaseTTL,
		CancelGracePeriod: cfg.Scheduler.CancelGracePeriod,
		WorkerStaleAfter:  cfg.Scheduler.WorkerStaleAfter,
		MaxRunInputBytes:  cfg.Security.MaxRunInputBytes,
		DefaultTaskQueue:  cfg.Scheduler.DefaultTaskQueue,
	})
	c.Identity = identity.NewService(pool, tokens, cfg.Auth)
	c.Audit = audit.NewWriter(pool, logger)

	cleanupOnError = false
	return c, nil
}

// Close releases every connection held by the core. Safe to call on a
// partially initialised core.
func (c *Core) Close() {
	if c == nil {
		return
	}
	if c.Bus != nil {
		c.Bus.Close()
	}
	if c.Redis != nil {
		_ = c.Redis.Close()
	}
	if c.Pool != nil {
		c.Pool.Close()
	}
}

// EnsureSuperuserCount is a startup sanity check helper used by tests.
func (c *Core) EnsureSuperuserCount(ctx context.Context) (int, error) {
	if c.Pool == nil {
		return 0, errors.New("core has no database pool")
	}
	var n int
	if err := c.Pool.QueryRow(ctx, `SELECT count(*) FROM users`).Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}
