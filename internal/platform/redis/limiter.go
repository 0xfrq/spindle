package redisc

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

// LimitResult is the outcome of one fixed-window rate limit check.
type LimitResult struct {
	Allowed    bool
	Remaining  int
	ResetAfter time.Duration
	Limit      int
}

// Limiter binds a FixedWindowLimiter to one bucket name and budget. Redis is
// allowed to fail: when it is unavailable checks fail open so the control plane
// keeps serving reads and writes, while a metric records the degradation.
type Limiter struct {
	fw     *FixedWindowLimiter
	bucket string
	window time.Duration
	limit  int
}

// NewLimiter builds a limiter for a fixed window. A non-positive limit disables
// enforcement and lets every request through.
func NewLimiter(client *redis.Client, prefix, bucket string, limit int, window time.Duration) *Limiter {
	if window <= 0 {
		window = time.Minute
	}
	return &Limiter{
		fw:     &FixedWindowLimiter{Client: client, Prefix: prefix},
		bucket: bucket, window: window, limit: limit,
	}
}

// Allow checks and consumes one unit for key. When Redis returns an error the
// check fails open and allowed is true.
func (l *Limiter) Allow(ctx context.Context, key string, metrics *observability.Metrics) (LimitResult, error) {
	if l == nil || l.limit <= 0 || l.fw == nil || l.fw.Client == nil {
		return LimitResult{Allowed: true, Limit: l.limitOrDefault()}, nil
	}
	res, err := l.fw.Allow(ctx, l.bucket+":"+key, l.limit, l.window)
	if err != nil {
		if metrics != nil {
			metrics.RedisFailuresTotal.Inc()
		}
		return LimitResult{Allowed: true, Limit: l.limit}, fmt.Errorf("rate limit check failed open: %w", err)
	}
	return LimitResult{Allowed: res.Allowed, Remaining: res.Remaining, ResetAfter: res.RetryAfter, Limit: l.limit}, nil
}

func (l *Limiter) limitOrDefault() int {
	if l == nil {
		return 0
	}
	return l.limit
}

// Cache is a small JSON metadata cache used for workflow versions. Values are
// advisory only: a miss or an unavailable Redis simply falls through to
// PostgreSQL.
type Cache struct {
	client *redis.Client
	prefix string
	ttl    time.Duration
}

// NewCache builds a metadata cache with the given TTL.
func NewCache(client *redis.Client, prefix string, ttl time.Duration) *Cache {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	return &Cache{client: client, prefix: prefix + ":cache:", ttl: ttl}
}

// Get returns the cached bytes for key.
func (c *Cache) Get(ctx context.Context, key string) ([]byte, bool) {
	if c == nil || c.client == nil {
		return nil, false
	}
	b, err := c.client.Get(ctx, c.prefix+key).Bytes()
	if err != nil {
		return nil, false
	}
	return b, true
}

// Set stores value under key, ignoring failures.
func (c *Cache) Set(ctx context.Context, key string, value []byte) {
	if c == nil || c.client == nil {
		return
	}
	_ = c.client.Set(ctx, c.prefix+key, value, c.ttl).Err()
}

// Delete removes keys from the cache, ignoring failures.
func (c *Cache) Delete(ctx context.Context, keys ...string) {
	if c == nil || c.client == nil || len(keys) == 0 {
		return
	}
	full := make([]string, len(keys))
	for i, k := range keys {
		full[i] = c.prefix + k
	}
	_ = c.client.Del(ctx, full...).Err()
}
