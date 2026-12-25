package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadDefaultsAreUsableInDevelopment(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() with defaults failed: %v", err)
	}
	if cfg.Env != "development" {
		t.Errorf("env = %q", cfg.Env)
	}
	if cfg.Auth.JWTSecret != DevJWTSecret {
		t.Errorf("development should fall back to the documented dev JWT secret")
	}
	if cfg.Security.WorkerToken != DevWorkerToken {
		t.Errorf("development should fall back to the documented dev worker token")
	}
	if cfg.Scheduler.LeaseTTL != 15*time.Second || cfg.Scheduler.LeaseHeartbeatInterval != 3*time.Second {
		t.Errorf("unexpected lease defaults: %s / %s", cfg.Scheduler.LeaseTTL, cfg.Scheduler.LeaseHeartbeatInterval)
	}
	if !cfg.Security.GRPCInsecure {
		t.Errorf("development without TLS material should allow insecure gRPC")
	}
}

func TestLoadOverrides(t *testing.T) {
	t.Setenv("SPINDLE_ENV", "test")
	t.Setenv("SPINDLE_HTTP_ADDR", "127.0.0.1:18080")
	t.Setenv("SPINDLE_LEASE_TTL", "4s")
	t.Setenv("SPINDLE_LEASE_HEARTBEAT_INTERVAL", "1s")
	t.Setenv("SPINDLE_RATE_LIMIT_ENABLED", "false")
	t.Setenv("SPINDLE_WORKER_TASK_TYPES", "core.echo, payment.validate ,")
	t.Setenv("SPINDLE_CORS_ALLOWED_ORIGINS", "https://console.example.com,https://other.example.com")
	t.Setenv("SPINDLE_S3_ENDPOINT", "http://localhost:9000")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.API.HTTPAddr != "127.0.0.1:18080" || cfg.Scheduler.LeaseTTL != 4*time.Second {
		t.Errorf("override not applied")
	}
	if cfg.RateLimit.Enabled {
		t.Error("rate limit should be disabled")
	}
	if strings.Join(cfg.Worker.TaskTypes, "|") != "core.echo|payment.validate" {
		t.Errorf("task types = %v", cfg.Worker.TaskTypes)
	}
	if len(cfg.API.CORSAllowedOrigins) != 2 {
		t.Errorf("cors origins = %v", cfg.API.CORSAllowedOrigins)
	}
}

func TestLoadRejectsMalformedValues(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"SPINDLE_LEASE_TTL", "soon"},
		{"SPINDLE_SCHEDULER_BATCH_SIZE", "many"},
		{"SPINDLE_RATE_LIMIT_ENABLED", "perhaps"},
		{"SPINDLE_DB_MAX_CONNS", "0"},
		{"SPINDLE_LEASE_TTL", "-5s"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if _, err := Load(); err == nil {
				t.Fatalf("expected error for %s=%s", tc.key, tc.value)
			}
		})
	}
}

func TestCrossFieldValidation(t *testing.T) {
	t.Setenv("SPINDLE_LEASE_TTL", "4s")
	t.Setenv("SPINDLE_LEASE_HEARTBEAT_INTERVAL", "3s") // more than half the lease
	if _, err := Load(); err == nil || !strings.Contains(err.Error(), "SPINDLE_LEASE_HEARTBEAT_INTERVAL") {
		t.Fatalf("expected heartbeat/lease validation error, got %v", err)
	}
}

func TestProductionGuardrails(t *testing.T) {
	t.Setenv("SPINDLE_ENV", "production")
	// Nothing else set: JWT secret, worker token, cookie secure, gRPC TLS.
	_, err := Load()
	if err == nil {
		t.Fatal("production with development defaults must fail validation")
	}
	for _, want := range []string{"SPINDLE_JWT_SECRET", "SPINDLE_WORKER_TOKEN", "SPINDLE_GRPC_INSECURE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %s: %v", want, err)
		}
	}

	t.Setenv("SPINDLE_JWT_SECRET", "0123456789abcdef0123456789abcdef-production")
	t.Setenv("SPINDLE_WORKER_TOKEN", "production-worker-token-0123456789")
	t.Setenv("SPINDLE_GRPC_INSECURE", "false")
	t.Setenv("SPINDLE_GRPC_TLS_CERT_FILE", "/etc/spindle/tls/server.crt")
	t.Setenv("SPINDLE_GRPC_TLS_KEY_FILE", "/etc/spindle/tls/server.key")
	if _, err := Load(); err != nil {
		t.Fatalf("fully configured production config should be valid: %v", err)
	}
}

func TestProductionRejectsShortSecrets(t *testing.T) {
	t.Setenv("SPINDLE_ENV", "production")
	t.Setenv("SPINDLE_JWT_SECRET", "short")
	t.Setenv("SPINDLE_WORKER_TOKEN", "short")
	t.Setenv("SPINDLE_GRPC_INSECURE", "true")
	_, err := Load()
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"at least 32 characters", "at least 16 characters", "SPINDLE_GRPC_INSECURE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %q: %v", want, err)
		}
	}
}
