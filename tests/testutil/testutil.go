// Package testutil provisions isolated real-infrastructure environments for
// Spindle's integration, concurrency, resilience and end-to-end tests: a fresh
// PostgreSQL database with migrations applied, a uniquely prefixed NATS
// JetStream namespace, a filesystem object store and a Redis client.
package testutil

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/platform/natsbus"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
	"github.com/spindle-workflow/spindle/internal/platform/postgres"
	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func randHex(n int) string {
	b := make([]byte, (n+1)/2)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)[:n]
}

// Env is one isolated test environment.
type Env struct {
	Cfg        *config.Config
	Pool       *pgxpool.Pool
	Bus        *natsbus.Bus
	Redis      *redis.Client
	Store      storage.Store
	Metrics    *observability.Metrics
	Workflows  *workflows.Service
	Engine     *execution.Engine
	DBName     string
	Prefix     string
	StorageDir string
}

// NewEnv creates the isolated environment and registers cleanup with t.
// Connections use SPINDLE_TEST_DATABASE_URL (admin connection, default
// postgres://postgres@127.0.0.1:55432/postgres?sslmode=disable),
// SPINDLE_TEST_NATS_URL (default nats://127.0.0.1:44222) and
// SPINDLE_TEST_REDIS_URL (default redis://127.0.0.1:46379/0). The test is
// skipped when PostgreSQL or NATS cannot be reached.
func NewEnv(t testing.TB, tune func(*config.Config)) *Env {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	adminURL := envOr("SPINDLE_TEST_DATABASE_URL", "postgres://postgres@127.0.0.1:55432/postgres?sslmode=disable")
	natsURL := envOr("SPINDLE_TEST_NATS_URL", "nats://127.0.0.1:44222")
	redisURL := envOr("SPINDLE_TEST_REDIS_URL", "redis://127.0.0.1:46379/0")

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("testutil: load config: %v", err)
	}
	cfg.Env = "test"
	cfg.NATS.URL = natsURL
	cfg.NATS.Prefix = "t" + randHex(10)
	cfg.NATS.ConnectTimeout = 5 * time.Second
	cfg.NATS.AckWait = 3 * time.Second
	cfg.NATS.MaxDeliver = 6
	cfg.NATS.InactiveThreshold = 5 * time.Second
	cfg.NATS.StreamMaxAge = time.Hour
	cfg.Redis.URL = redisURL
	cfg.Scheduler.LeaseTTL = 2 * time.Second
	cfg.Scheduler.LeaseHeartbeatInterval = 400 * time.Millisecond
	cfg.Scheduler.CancelGracePeriod = 900 * time.Millisecond
	cfg.Scheduler.WorkerStaleAfter = 2 * time.Second
	cfg.Scheduler.PollInterval = 20 * time.Millisecond
	cfg.Scheduler.ReconcileInterval = 50 * time.Millisecond
	cfg.Scheduler.ScheduleInterval = 50 * time.Millisecond
	cfg.Scheduler.CancelNotifyInterval = 30 * time.Millisecond
	cfg.Scheduler.OutboxPollInterval = 30 * time.Millisecond
	cfg.Scheduler.BatchSize = 50
	cfg.Scheduler.OutboxBatchSize = 100
	cfg.Scheduler.DefaultTaskTimeout = 20 * time.Second
	cfg.Scheduler.DefaultWorkflowTimeout = time.Hour
	cfg.Scheduler.CancelNotifyInterval = 30 * time.Millisecond
	cfg.Security.GRPCInsecure = true
	if tune != nil {
		tune(cfg)
	}

	// Admin connection to create a unique database.
	adminPool, err := pgxpool.New(ctx, adminURL)
	if err != nil {
		t.Skipf("testutil: admin database connection: %v", err)
	}
	if err := adminPool.Ping(ctx); err != nil {
		adminPool.Close()
		t.Skipf("testutil: PostgreSQL not reachable at SPINDLE_TEST_DATABASE_URL: %v", err)
	}
	dbName := "spindle_test_" + randHex(10)
	if _, err := adminPool.Exec(ctx, `CREATE DATABASE "`+dbName+`"`); err != nil {
		adminPool.Close()
		t.Fatalf("testutil: create database: %v", err)
	}

	u, err := url.Parse(adminURL)
	if err != nil {
		t.Fatalf("testutil: parse admin url: %v", err)
	}
	u.Path = "/" + dbName
	cfg.Database.URL = u.String()

	pool, err := postgres.Connect(ctx, cfg.Database)
	if err != nil {
		t.Fatalf("testutil: connect test db: %v", err)
	}
	if err := postgres.Migrate(ctx, pool, nil); err != nil {
		t.Fatalf("testutil: migrate: %v", err)
	}

	logger := observability.NewLogger("test", "error", "text", os.Stderr)
	metrics := observability.NewMetrics("test")
	bus, err := natsbus.Connect(ctx, cfg.NATS, logger, metrics)
	if err != nil {
		pool.Close()
		t.Skipf("testutil: NATS not reachable at SPINDLE_TEST_NATS_URL: %v", err)
	}
	if err := bus.EnsureStreams(ctx); err != nil {
		t.Fatalf("testutil: ensure streams: %v", err)
	}

	rc, err := redisConnect(ctx, redisURL)
	if err != nil {
		t.Logf("testutil: Redis unavailable (%v); rate limiting/caching disabled in this environment", err)
		rc = nil
	}

	storeDir := t.TempDir()
	store, err := storage.NewFS(storeDir, metrics)
	if err != nil {
		t.Fatalf("testutil: fs storage: %v", err)
	}

	wf := workflows.NewService(pool, workflows.Defaults{
		TaskTimeout:         cfg.Scheduler.DefaultTaskTimeout,
		WorkflowTimeout:     cfg.Scheduler.DefaultWorkflowTimeout,
		MaxAttempts:         cfg.Scheduler.DefaultMaxAttempts,
		WorkflowConcurrency: cfg.Scheduler.DefaultWorkflowConcurrency,
		TaskQueue:           cfg.Scheduler.DefaultTaskQueue,
	}, nil)

	eng := execution.NewEngine(pool, wf, store, metrics, logger, execution.Config{
		NATSPrefix:        cfg.NATS.Prefix,
		PayloadThreshold:  cfg.Storage.ThresholdBytes,
		MaxLogLines:       cfg.Security.MaxLogLines,
		LeaseTTL:          cfg.Scheduler.LeaseTTL,
		CancelGracePeriod: cfg.Scheduler.CancelGracePeriod,
		WorkerStaleAfter:  cfg.Scheduler.WorkerStaleAfter,
		MaxRunInputBytes:  cfg.Security.MaxRunInputBytes,
		DefaultTaskQueue:  cfg.Scheduler.DefaultTaskQueue,
	})
	env := &Env{
		Cfg: cfg, Pool: pool, Bus: bus, Redis: rc, Store: store, Metrics: metrics,
		Workflows: wf, Engine: eng,
		DBName: dbName, Prefix: cfg.NATS.Prefix, StorageDir: storeDir,
	}
	t.Cleanup(func() {
		cleanupCtx, ccancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer ccancel()
		_ = bus.DeleteWorkerConsumer(cleanupCtx, "cleanup-noop")
		_ = bus.JetStream().DeleteStream(cleanupCtx, bus.TasksStream())
		_ = bus.JetStream().DeleteStream(cleanupCtx, bus.EventsStream())
		bus.Close()
		if rc != nil {
			_ = rc.Close()
		}
		pool.Close()
		// Terminate stragglers and drop the database.
		_, _ = adminPool.Exec(cleanupCtx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`, dbName)
		_, _ = adminPool.Exec(cleanupCtx, `DROP DATABASE IF EXISTS "`+dbName+`"`)
		adminPool.Close()
	})
	return env
}

func redisConnect(ctx context.Context, raw string) (*redis.Client, error) {
	opts, err := redis.ParseURL(raw)
	if err != nil {
		return nil, err
	}
	c := redis.NewClient(opts)
	if err := c.Ping(ctx).Err(); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

// CreateOrg inserts an organization and returns its ID.
func (e *Env) CreateOrg(t testing.TB, name string, maxConcurrent int) uuid.UUID {
	t.Helper()
	id := uuid.New()
	if maxConcurrent <= 0 {
		maxConcurrent = 50
	}
	_, err := e.Pool.Exec(context.Background(), `INSERT INTO organizations (id, name, slug, max_concurrent_tasks) VALUES ($1, $2, $3, $4)`,
		id, name, "org-"+randHex(8), maxConcurrent)
	if err != nil {
		t.Fatalf("create org: %v", err)
	}
	return id
}

// RegisterWorkflow registers (or adds a version to) a workflow from YAML and
// returns the workflow and version.
func (e *Env) RegisterWorkflow(t testing.TB, orgID uuid.UUID, yamlDef string) (*workflows.Workflow, *workflows.Version, error) {
	t.Helper()
	ctx := context.Background()
	def, err := workflows.Parse([]byte(yamlDef))
	if err != nil {
		return nil, nil, err
	}
	existing, gerr := e.Workflows.GetWorkflowByName(ctx, orgID, def.Name)
	if gerr == nil {
		v, aerr := e.Workflows.AddVersion(ctx, orgID, existing.ID, uuid.Nil, []byte(yamlDef))
		if aerr != nil {
			return existing, nil, aerr
		}
		w, werr := e.Workflows.GetWorkflow(ctx, orgID, existing.ID)
		return w, v, werr
	}
	w, v, cerr := e.Workflows.CreateWorkflow(ctx, orgID, uuid.Nil, []byte(yamlDef))
	return w, v, cerr
}

// RegisterWorker inserts an ONLINE worker row and returns its id.
func (e *Env) RegisterWorker(t testing.TB, name string, taskTypes []string, maxConcurrency int) uuid.UUID {
	t.Helper()
	if maxConcurrency <= 0 {
		maxConcurrency = 4
	}
	id := uuid.New()
	_, err := e.Pool.Exec(context.Background(), `
		INSERT INTO workers (id, name, hostname, version, supported_task_types, max_concurrency, status, metadata, last_heartbeat_at)
		VALUES ($1, $2, 'test-host', 'test', $3, $4, 'ONLINE', '{}'::jsonb, now())`,
		id, name, taskTypes, maxConcurrency)
	if err != nil {
		t.Fatalf("register worker: %v", err)
	}
	return id
}

// OutboxDispatch returns the newest task.dispatched outbox payload for a task run.
func (e *Env) OutboxDispatch(t testing.TB, taskRunID uuid.UUID) events.DispatchMessage {
	t.Helper()
	var payload []byte
	err := e.Pool.QueryRow(context.Background(), `
		SELECT payload FROM outbox_events
		WHERE event_type = 'task.dispatched' AND aggregate_id = $1
		ORDER BY created_at DESC LIMIT 1`, taskRunID).Scan(&payload)
	if err != nil {
		t.Fatalf("load dispatch outbox row: %v", err)
	}
	var dm events.DispatchMessage
	if err := json.Unmarshal(payload, &dm); err != nil {
		t.Fatalf("decode dispatch payload: %v", err)
	}
	return dm
}
