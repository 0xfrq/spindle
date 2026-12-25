// Package retries implements retry policy validation and backoff computation.
// Delays are computed once when a failure is recorded and persisted as an
// absolute next_run_at timestamp so no in-memory timer is needed for durable
// scheduling.
package retries

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"time"
)

// Policy is the resolved retry configuration for a task.
type Policy struct {
	// MaxAttempts is the total number of attempts allowed (first try included).
	MaxAttempts int
	// InitialDelay is the delay before the second attempt.
	InitialDelay time.Duration
	// MaxDelay caps the computed backoff.
	MaxDelay time.Duration
	// Multiplier grows the delay after every failed attempt (>= 1).
	Multiplier float64
	// Jitter applies equal jitter: delay in [base/2, base].
	Jitter bool
}

const (
	MaxAllowedAttempts = 20
	maxDelayUpperBound = 24 * time.Hour
	maxMultiplier      = 100
)

// Validate checks policy invariants.
func (p Policy) Validate() error {
	var errs []error
	if p.MaxAttempts < 1 || p.MaxAttempts > MaxAllowedAttempts {
		errs = append(errs, fmt.Errorf("max_attempts must be between 1 and %d, got %d", MaxAllowedAttempts, p.MaxAttempts))
	}
	if p.InitialDelay < 0 {
		errs = append(errs, errors.New("initial_delay must not be negative"))
	}
	if p.MaxDelay < p.InitialDelay {
		errs = append(errs, errors.New("max_delay must be greater than or equal to initial_delay"))
	}
	if p.MaxDelay > maxDelayUpperBound {
		errs = append(errs, fmt.Errorf("max_delay must not exceed %s", maxDelayUpperBound))
	}
	if p.Multiplier < 1 || p.Multiplier > maxMultiplier || math.IsNaN(p.Multiplier) || math.IsInf(p.Multiplier, 0) {
		errs = append(errs, fmt.Errorf("multiplier must be between 1 and %d", maxMultiplier))
	}
	return errors.Join(errs...)
}

// ShouldRetry reports whether another attempt is allowed after attemptsUsed
// attempts have been consumed in the current retry budget.
func (p Policy) ShouldRetry(attemptsUsed int) bool {
	return attemptsUsed < p.MaxAttempts
}

// RandFloat64 is the subset of *rand.Rand used for jitter.
type RandFloat64 interface{ Float64() float64 }

// Delay returns the backoff before the next attempt after the failedAttempt-th
// attempt failed (failedAttempt is 1-based within the current retry budget).
// With Jitter enabled the result is equal jitter: uniform in [base/2, base].
// r may be nil only when Jitter is false.
func (p Policy) Delay(failedAttempt int, r RandFloat64) time.Duration {
	if p.InitialDelay <= 0 {
		return 0
	}
	if failedAttempt < 1 {
		failedAttempt = 1
	}
	mult := p.Multiplier
	if mult < 1 {
		mult = 1
	}
	base := float64(p.InitialDelay) * math.Pow(mult, float64(failedAttempt-1))
	if math.IsInf(base, 0) || math.IsNaN(base) || base > float64(p.MaxDelay) || base <= 0 {
		base = float64(p.MaxDelay)
	}
	if p.Jitter && r != nil {
		half := base / 2
		base = half + r.Float64()*half
	}
	d := time.Duration(base)
	if d > p.MaxDelay {
		d = p.MaxDelay
	}
	if d < 0 {
		return 0
	}
	return d
}

// NewSeededRand returns a deterministic random source for tests.
func NewSeededRand(seed int64) *rand.Rand { return rand.New(rand.NewSource(seed)) }
