// Package config loads all Spindle runtime configuration from environment
// variables. Every binary (api, scheduler, worker, cli) uses the same loader so
// that shared settings such as the database URL and lease TTL are consistent.
package config

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	// DevJWTSecret is only ever accepted outside production.
	DevJWTSecret = "spindle-development-only-jwt-secret-do-not-use-in-production"
	// DevWorkerToken is only ever accepted outside production.
	DevWorkerToken = "spindle-development-worker-token"
)

// Config is the root configuration for every Spindle process.
type Config struct {
	Env       string
	Log       LogConfig
	API       APIConfig
	Database  DatabaseConfig
	NATS      NATSConfig
	Redis     RedisConfig
	RateLimit RateLimitConfig
	Auth      AuthConfig
	Security  SecurityConfig
	Scheduler SchedulerConfig
	Worker    WorkerConfig
	Storage   StorageConfig
}

type LogConfig struct {
	Level  string
	Format string // json | text
}

type APIConfig struct {
	HTTPAddr           string
	GRPCAddr           string
	ShutdownTimeout    time.Duration
	ReadHeaderTimeout  time.Duration
	RequestTimeout     time.Duration
	CORSAllowedOrigins []string
}

type DatabaseConfig struct {
	URL             string
	MaxConns        int32
	MinConns        int32
	MaxConnLifetime time.Duration
	MaxConnIdleTime time.Duration
	ConnectTimeout  time.Duration
	QueryTimeout    time.Duration
}

type NATSConfig struct {
	URL            string
	Prefix         string
	ConnectTimeout time.Duration
	ReconnectWait  time.Duration
	StreamMaxAge   time.Duration
	AckWait        time.Duration
	MaxDeliver     int
	MaxAckPending  int
	PublishTimeout time.Duration
	// InactiveThreshold is how long a crashed worker's durable consumer survives
	// before JetStream garbage-collects it.
	InactiveThreshold time.Duration
}

type RedisConfig struct {
	URL          string
	KeyPrefix    string
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

type RateLimitConfig struct {
	Enabled               bool
	RequestsPerMinute     int
	AuthRequestsPerMinute int
}

type AuthConfig struct {
	JWTSecret       string
	Issuer          string
	Audience        string
	AccessTokenTTL  time.Duration
	RefreshTokenTTL time.Duration
	CookieSecure    bool
}

type SecurityConfig struct {
	WorkerToken      string
	GRPCInsecure     bool
	GRPCTLSCertFile  string
	GRPCTLSKeyFile   string
	GRPCTLSCAFile    string
	MaxBodyBytes     int64
	MaxWorkflowBytes int64
	MaxRunInputBytes int64
	MaxLogLines      int
}

type SchedulerConfig struct {
	PollInterval               time.Duration
	ReconcileInterval          time.Duration
	ScheduleInterval           time.Duration
	CancelNotifyInterval       time.Duration
	HTTPAddr                   string
	BatchSize                  int
	LeaseTTL                   time.Duration
	LeaseHeartbeatInterval     time.Duration
	CancelGracePeriod          time.Duration
	WorkerStaleAfter           time.Duration
	DefaultTaskTimeout         time.Duration
	DefaultWorkflowTimeout     time.Duration
	DefaultMaxAttempts         int
	DefaultOrgConcurrency      int
	DefaultWorkflowConcurrency int
	DefaultTaskQueue           string
	OutboxPollInterval         time.Duration
	OutboxBatchSize            int
	MaxInlineAttemptLogs       int
}

type WorkerConfig struct {
	Name                 string
	Concurrency          int
	GRPCAddr             string
	HTTPAddr             string
	DrainTimeout         time.Duration
	DemoHandlers         bool
	TaskTypes            []string
	ConsumerInactiveTTL  time.Duration
	ResultSubmitAttempts int
	LogLevel             string
}

type StorageConfig struct {
	Backend        string // fs | s3 | none
	ThresholdBytes int
	FSPath         string
	S3             S3Config
}

type S3Config struct {
	Endpoint       string
	Region         string
	Bucket         string
	AccessKey      string
	SecretKey      string
	ForcePathStyle bool
	Timeout        time.Duration
}

// IsProduction reports whether the process runs with production guardrails.
func (c *Config) IsProduction() bool { return c.Env == "production" }

// Load reads configuration from the environment, applying development-friendly
// defaults for anything unset and failing on malformed values.
func Load() (*Config, error) {
	l := &loader{}

	c := &Config{}
	c.Env = l.str("SPINDLE_ENV", "development")
	c.Log.Level = l.str("SPINDLE_LOG_LEVEL", "info")
	c.Log.Format = l.str("SPINDLE_LOG_FORMAT", "json")

	c.API.HTTPAddr = l.str("SPINDLE_HTTP_ADDR", ":8080")
	c.API.GRPCAddr = l.str("SPINDLE_GRPC_ADDR", ":9090")
	c.API.ShutdownTimeout = l.dur("SPINDLE_SHUTDOWN_TIMEOUT", 20*time.Second)
	c.API.ReadHeaderTimeout = l.dur("SPINDLE_HTTP_READ_HEADER_TIMEOUT", 10*time.Second)
	c.API.RequestTimeout = l.dur("SPINDLE_HTTP_REQUEST_TIMEOUT", 30*time.Second)
	c.API.CORSAllowedOrigins = l.csv("SPINDLE_CORS_ALLOWED_ORIGINS", nil)

	c.Database.URL = l.str("SPINDLE_DATABASE_URL", "postgres://spindle:spindle@127.0.0.1:5432/spindle?sslmode=disable")
	c.Database.MaxConns = int32(l.integer("SPINDLE_DB_MAX_CONNS", 20, 1, 1000))
	c.Database.MinConns = int32(l.integer("SPINDLE_DB_MIN_CONNS", 2, 0, 1000))
	c.Database.MaxConnLifetime = l.dur("SPINDLE_DB_MAX_CONN_LIFETIME", 30*time.Minute)
	c.Database.MaxConnIdleTime = l.dur("SPINDLE_DB_MAX_CONN_IDLE_TIME", 5*time.Minute)
	c.Database.ConnectTimeout = l.dur("SPINDLE_DB_CONNECT_TIMEOUT", 10*time.Second)
	c.Database.QueryTimeout = l.dur("SPINDLE_DB_QUERY_TIMEOUT", 10*time.Second)

	c.NATS.URL = l.str("SPINDLE_NATS_URL", "nats://127.0.0.1:4222")
	c.NATS.Prefix = l.str("SPINDLE_NATS_PREFIX", "spindle")
	c.NATS.ConnectTimeout = l.dur("SPINDLE_NATS_CONNECT_TIMEOUT", 15*time.Second)
	c.NATS.ReconnectWait = l.dur("SPINDLE_NATS_RECONNECT_WAIT", 1*time.Second)
	c.NATS.StreamMaxAge = l.dur("SPINDLE_NATS_STREAM_MAX_AGE", 24*time.Hour)
	c.NATS.AckWait = l.dur("SPINDLE_NATS_ACK_WAIT", 30*time.Second)
	c.NATS.MaxDeliver = l.integer("SPINDLE_NATS_MAX_DELIVER", 10, 1, 1000)
	c.NATS.MaxAckPending = l.integer("SPINDLE_NATS_MAX_ACK_PENDING", 1000, 1, 1000000)
	c.NATS.PublishTimeout = l.dur("SPINDLE_NATS_PUBLISH_TIMEOUT", 5*time.Second)
	c.NATS.InactiveThreshold = l.dur("SPINDLE_NATS_INACTIVE_THRESHOLD", 30*time.Second)

	c.Redis.URL = l.str("SPINDLE_REDIS_URL", "redis://127.0.0.1:6379/0")
	c.Redis.KeyPrefix = l.str("SPINDLE_REDIS_KEY_PREFIX", "spindle")
	c.Redis.DialTimeout = l.dur("SPINDLE_REDIS_DIAL_TIMEOUT", 2*time.Second)
	c.Redis.ReadTimeout = l.dur("SPINDLE_REDIS_READ_TIMEOUT", 1*time.Second)
	c.Redis.WriteTimeout = l.dur("SPINDLE_REDIS_WRITE_TIMEOUT", 1*time.Second)

	c.RateLimit.Enabled = l.boolean("SPINDLE_RATE_LIMIT_ENABLED", true)
	c.RateLimit.RequestsPerMinute = l.integer("SPINDLE_RATE_LIMIT_RPM", 600, 0, 1000000)
	c.RateLimit.AuthRequestsPerMinute = l.integer("SPINDLE_AUTH_RATE_LIMIT_RPM", 60, 0, 1000000)

	c.Auth.JWTSecret = l.str("SPINDLE_JWT_SECRET", "")
	c.Auth.Issuer = l.str("SPINDLE_JWT_ISSUER", "spindle")
	c.Auth.Audience = l.str("SPINDLE_JWT_AUDIENCE", "spindle-api")
	c.Auth.AccessTokenTTL = l.dur("SPINDLE_ACCESS_TOKEN_TTL", 15*time.Minute)
	c.Auth.RefreshTokenTTL = l.dur("SPINDLE_REFRESH_TOKEN_TTL", 168*time.Hour)
	c.Auth.CookieSecure = l.boolean("SPINDLE_COOKIE_SECURE", true)

	c.Security.WorkerToken = l.str("SPINDLE_WORKER_TOKEN", "")
	c.Security.GRPCInsecure = l.boolean("SPINDLE_GRPC_INSECURE", false)
	c.Security.GRPCTLSCertFile = l.str("SPINDLE_GRPC_TLS_CERT_FILE", "")
	c.Security.GRPCTLSKeyFile = l.str("SPINDLE_GRPC_TLS_KEY_FILE", "")
	c.Security.GRPCTLSCAFile = l.str("SPINDLE_GRPC_TLS_CA_FILE", "")
	c.Security.MaxBodyBytes = int64(l.integer("SPINDLE_MAX_BODY_BYTES", 1<<20, 1024, 64<<20))
	c.Security.MaxWorkflowBytes = int64(l.integer("SPINDLE_MAX_WORKFLOW_BYTES", 512<<10, 1024, 16<<20))
	c.Security.MaxRunInputBytes = int64(l.integer("SPINDLE_MAX_RUN_INPUT_BYTES", 1<<20, 1024, 64<<20))
	c.Security.MaxLogLines = l.integer("SPINDLE_MAX_ATTEMPT_LOG_LINES", 500, 1, 5000)

	c.Scheduler.PollInterval = l.dur("SPINDLE_SCHEDULER_POLL_INTERVAL", 150*time.Millisecond)
	c.Scheduler.ReconcileInterval = l.dur("SPINDLE_RECONCILE_INTERVAL", 400*time.Millisecond)
	c.Scheduler.ScheduleInterval = l.dur("SPINDLE_SCHEDULE_INTERVAL", 500*time.Millisecond)
	c.Scheduler.CancelNotifyInterval = l.dur("SPINDLE_CANCEL_NOTIFY_INTERVAL", 250*time.Millisecond)
	c.Scheduler.HTTPAddr = l.str("SPINDLE_SCHEDULER_HTTP_ADDR", ":8082")
	c.Scheduler.BatchSize = l.integer("SPINDLE_SCHEDULER_BATCH_SIZE", 50, 1, 10000)
	c.Scheduler.LeaseTTL = l.dur("SPINDLE_LEASE_TTL", 15*time.Second)
	c.Scheduler.LeaseHeartbeatInterval = l.dur("SPINDLE_LEASE_HEARTBEAT_INTERVAL", 3*time.Second)
	c.Scheduler.CancelGracePeriod = l.dur("SPINDLE_CANCEL_GRACE_PERIOD", 15*time.Second)
	c.Scheduler.WorkerStaleAfter = l.dur("SPINDLE_WORKER_STALE_AFTER", 20*time.Second)
	c.Scheduler.DefaultTaskTimeout = l.dur("SPINDLE_DEFAULT_TASK_TIMEOUT", 5*time.Minute)
	c.Scheduler.DefaultWorkflowTimeout = l.dur("SPINDLE_DEFAULT_WORKFLOW_TIMEOUT", 24*time.Hour)
	c.Scheduler.DefaultMaxAttempts = l.integer("SPINDLE_DEFAULT_MAX_ATTEMPTS", 1, 1, 20)
	c.Scheduler.DefaultOrgConcurrency = l.integer("SPINDLE_DEFAULT_ORG_CONCURRENCY", 50, 1, 100000)
	c.Scheduler.DefaultWorkflowConcurrency = l.integer("SPINDLE_DEFAULT_WORKFLOW_CONCURRENCY", 100, 1, 1000000)
	c.Scheduler.DefaultTaskQueue = l.str("SPINDLE_DEFAULT_TASK_QUEUE", "default")
	c.Scheduler.OutboxPollInterval = l.dur("SPINDLE_OUTBOX_POLL_INTERVAL", 150*time.Millisecond)
	c.Scheduler.OutboxBatchSize = l.integer("SPINDLE_OUTBOX_BATCH_SIZE", 100, 1, 10000)
	c.Scheduler.MaxInlineAttemptLogs = l.integer("SPINDLE_MAX_INLINE_ATTEMPT_LOGS", 500, 1, 5000)

	c.Worker.Name = l.str("SPINDLE_WORKER_NAME", "")
	c.Worker.Concurrency = l.integer("SPINDLE_WORKER_CONCURRENCY", 4, 1, 10000)
	c.Worker.GRPCAddr = l.str("SPINDLE_WORKER_GRPC_ADDR", "127.0.0.1:9090")
	c.Worker.HTTPAddr = l.str("SPINDLE_WORKER_HTTP_ADDR", ":8083")
	c.Worker.DrainTimeout = l.dur("SPINDLE_WORKER_DRAIN_TIMEOUT", 30*time.Second)
	c.Worker.DemoHandlers = l.boolean("SPINDLE_DEMO_HANDLERS", true)
	c.Worker.TaskTypes = l.csv("SPINDLE_WORKER_TASK_TYPES", nil)
	c.Worker.ConsumerInactiveTTL = l.dur("SPINDLE_WORKER_CONSUMER_INACTIVE_TTL", 30*time.Second)
	c.Worker.ResultSubmitAttempts = l.integer("SPINDLE_WORKER_RESULT_SUBMIT_ATTEMPTS", 5, 1, 100)

	c.Storage.Backend = l.str("SPINDLE_STORAGE_BACKEND", "fs")
	c.Storage.ThresholdBytes = l.integer("SPINDLE_PAYLOAD_THRESHOLD_BYTES", 64<<10, 0, 1<<30)
	c.Storage.FSPath = l.str("SPINDLE_STORAGE_FS_DIR", "./data/objects")
	c.Storage.S3.Endpoint = l.str("SPINDLE_S3_ENDPOINT", "")
	c.Storage.S3.Region = l.str("SPINDLE_S3_REGION", "us-east-1")
	c.Storage.S3.Bucket = l.str("SPINDLE_S3_BUCKET", "")
	c.Storage.S3.AccessKey = l.str("SPINDLE_S3_ACCESS_KEY", "")
	c.Storage.S3.SecretKey = l.str("SPINDLE_S3_SECRET_KEY", "")
	c.Storage.S3.ForcePathStyle = l.boolean("SPINDLE_S3_FORCE_PATH_STYLE", true)
	c.Storage.S3.Timeout = l.dur("SPINDLE_S3_TIMEOUT", 15*time.Second)

	if len(l.errs) > 0 {
		return nil, errors.Join(l.errs...)
	}
	c.applyDevDefaults()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Config) applyDevDefaults() {
	if c.IsProduction() {
		return
	}
	if c.Auth.JWTSecret == "" {
		c.Auth.JWTSecret = DevJWTSecret
	}
	if c.Security.WorkerToken == "" {
		c.Security.WorkerToken = DevWorkerToken
	}
}

// Validate enforces cross-field invariants and production guardrails.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	switch c.Env {
	case "development", "test", "production":
	default:
		add("SPINDLE_ENV must be development, test or production, got %q", c.Env)
	}
	if c.Database.MinConns > c.Database.MaxConns {
		add("SPINDLE_DB_MIN_CONNS (%d) cannot exceed SPINDLE_DB_MAX_CONNS (%d)", c.Database.MinConns, c.Database.MaxConns)
	}
	if c.Log.Format != "json" && c.Log.Format != "text" {
		add("SPINDLE_LOG_FORMAT must be json or text, got %q", c.Log.Format)
	}
	if c.Scheduler.LeaseHeartbeatInterval*2 > c.Scheduler.LeaseTTL {
		add("SPINDLE_LEASE_HEARTBEAT_INTERVAL (%s) must be at most half of SPINDLE_LEASE_TTL (%s)", c.Scheduler.LeaseHeartbeatInterval, c.Scheduler.LeaseTTL)
	}
	if c.Scheduler.LeaseTTL > c.Scheduler.DefaultTaskTimeout {
		add("SPINDLE_LEASE_TTL (%s) cannot exceed SPINDLE_DEFAULT_TASK_TIMEOUT (%s)", c.Scheduler.LeaseTTL, c.Scheduler.DefaultTaskTimeout)
	}
	if c.Worker.ConsumerInactiveTTL < 3*c.Scheduler.LeaseHeartbeatInterval {
		add("SPINDLE_WORKER_CONSUMER_INACTIVE_TTL must be at least 3x SPINDLE_LEASE_HEARTBEAT_INTERVAL")
	}
	switch c.Storage.Backend {
	case "fs", "s3", "none":
	default:
		add("SPINDLE_STORAGE_BACKEND must be fs, s3 or none, got %q", c.Storage.Backend)
	}
	if c.Storage.Backend == "s3" && c.Storage.S3.Bucket == "" {
		add("SPINDLE_S3_BUCKET is required when SPINDLE_STORAGE_BACKEND=s3")
	}
	if c.IsProduction() {
		if len(c.Auth.JWTSecret) < 32 {
			add("SPINDLE_JWT_SECRET must be set to at least 32 characters in production")
		}
		if len(c.Security.WorkerToken) < 16 {
			add("SPINDLE_WORKER_TOKEN must be set to at least 16 characters in production")
		}
		if !c.Auth.CookieSecure {
			add("SPINDLE_COOKIE_SECURE must be true in production")
		}
		if c.Security.GRPCInsecure {
			add("SPINDLE_GRPC_INSECURE must be false in production")
		}
	} else {
		// Insecure transport is allowed in development/test only when TLS
		// material is absent.
		if c.Security.GRPCTLSCertFile == "" && c.Security.GRPCTLSKeyFile == "" && os.Getenv("SPINDLE_GRPC_INSECURE") == "" {
			c.Security.GRPCInsecure = true
		}
	}
	if c.Security.GRPCInsecure && (c.Security.GRPCTLSCertFile != "" || c.Security.GRPCTLSKeyFile != "") {
		add("SPINDLE_GRPC_INSECURE cannot be combined with TLS certificate settings")
	}
	if !c.Security.GRPCInsecure && (c.Security.GRPCTLSCertFile == "" || c.Security.GRPCTLSKeyFile == "") {
		add("TLS requires both SPINDLE_GRPC_TLS_CERT_FILE and SPINDLE_GRPC_TLS_KEY_FILE (or set SPINDLE_GRPC_INSECURE=true outside production)")
	}
	for _, origin := range c.API.CORSAllowedOrigins {
		if origin == "*" && c.IsProduction() {
			add("SPINDLE_CORS_ALLOWED_ORIGINS cannot contain '*' in production")
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("invalid configuration: %w", errors.Join(errs...))
	}
	return nil
}

type loader struct{ errs []error }

func (l *loader) str(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return strings.TrimSpace(v)
	}
	return def
}

func (l *loader) dur(key string, def time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: invalid duration %q: %w", key, v, err))
		return def
	}
	if d <= 0 {
		l.errs = append(l.errs, fmt.Errorf("%s: duration must be positive, got %q", key, v))
		return def
	}
	return d
}

func (l *loader) integer(key string, def, min, max int) int {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: invalid integer %q: %w", key, v, err))
		return def
	}
	if n < min || n > max {
		l.errs = append(l.errs, fmt.Errorf("%s: value %d out of range [%d, %d]", key, n, min, max))
		return def
	}
	return n
}

func (l *loader) boolean(key string, def bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	b, err := strconv.ParseBool(strings.TrimSpace(v))
	if err != nil {
		l.errs = append(l.errs, fmt.Errorf("%s: invalid boolean %q: %w", key, v, err))
		return def
	}
	return b
}

func (l *loader) csv(key string, def []string) []string {
	v, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(v) == "" {
		return def
	}
	parts := strings.Split(v, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
