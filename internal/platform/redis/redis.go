// Package redisc wraps Redis usage. Redis is deliberately limited to ephemeral
// concerns: distributed API rate limiting, short-lived metadata caching and
// optional presence hints. Authoritative workflow state never lives here.
package redisc

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/spindle-workflow/spindle/internal/config"
)

// Connect creates a Redis client and verifies it with a ping. The client
// reconnects automatically if Redis restarts later.
func Connect(ctx context.Context, cfg config.RedisConfig) (*redis.Client, error) {
	opts, err := redis.ParseURL(cfg.URL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}
	opts.DialTimeout = cfg.DialTimeout
	opts.ReadTimeout = cfg.ReadTimeout
	opts.WriteTimeout = cfg.WriteTimeout
	opts.MaxRetries = 1
	client := redis.NewClient(opts)
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := client.Ping(pingCtx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return client, nil
}

// AllowResult describes a rate limit decision.
type AllowResult struct {
	Allowed    bool
	Remaining  int
	RetryAfter time.Duration
}

// fixedWindowScript atomically increments the window counter and sets its
// expiry on first use. Redis executes the script atomically, so concurrent API
// replicas share one consistent counter.
var fixedWindowScript = redis.NewScript(`
local current = redis.call("INCR", KEYS[1])
if current == 1 then
  redis.call("PEXPIRE", KEYS[1], ARGV[1])
end
return current
`)

// FixedWindowLimiter enforces a per-key request budget per fixed window using
// an atomic Redis script. If Redis is unavailable or the limiter is disabled,
// requests are allowed (fail-open) and the caller records the failure metric.
type FixedWindowLimiter struct {
	Client *redis.Client
	Prefix string
}

// Allow consumes one unit from the subject's budget.
// A nil client means the limiter is disabled and always allows.
func (l *FixedWindowLimiter) Allow(ctx context.Context, subject string, limit int, window time.Duration) (AllowResult, error) {
	if l == nil || l.Client == nil || limit <= 0 {
		return AllowResult{Allowed: true, Remaining: limit}, nil
	}
	if window <= 0 {
		window = time.Minute
	}
	now := time.Now().UnixMilli()
	windowMs := window.Milliseconds()
	bucket := now / windowMs
	key := fmt.Sprintf("%s:ratelimit:%s:%d", l.Prefix, subject, bucket)

	callCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	n, err := fixedWindowScript.Run(callCtx, l.Client, []string{key}, windowMs).Int64()
	if err != nil {
		return AllowResult{}, err
	}
	remaining := limit - int(n)
	if remaining < 0 {
		remaining = 0
	}
	// Time until the next fixed window starts.
	retryAfter := time.Duration((bucket+1)*windowMs-now) * time.Millisecond
	return AllowResult{Allowed: int(n) <= limit, Remaining: remaining, RetryAfter: retryAfter}, nil
}
