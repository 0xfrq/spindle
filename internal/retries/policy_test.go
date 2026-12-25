package retries

import (
	"testing"
	"time"
)

func TestDelayExponential(t *testing.T) {
	p := Policy{MaxAttempts: 6, InitialDelay: time.Second, MaxDelay: 10 * time.Second, Multiplier: 2}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 10 * time.Second, 10 * time.Second}
	for i, w := range want {
		if got := p.Delay(i+1, nil); got != w {
			t.Errorf("attempt %d delay = %s, want %s", i+1, got, w)
		}
	}
}

func TestDelayFixed(t *testing.T) {
	p := Policy{MaxAttempts: 3, InitialDelay: 500 * time.Millisecond, MaxDelay: 500 * time.Millisecond, Multiplier: 1}
	for i := 1; i <= 3; i++ {
		if got := p.Delay(i, nil); got != 500*time.Millisecond {
			t.Errorf("fixed delay attempt %d = %s", i, got)
		}
	}
}

func TestDelayZeroAndOverflow(t *testing.T) {
	if got := (Policy{MaxAttempts: 3, MaxDelay: time.Second, Multiplier: 2}).Delay(1, nil); got != 0 {
		t.Errorf("zero initial delay should stay zero, got %s", got)
	}
	p := Policy{MaxAttempts: 20, InitialDelay: time.Second, MaxDelay: 24 * time.Hour, Multiplier: 100}
	if got := p.Delay(19, nil); got != 24*time.Hour {
		t.Errorf("overflow should cap at max delay, got %s", got)
	}
}

func TestDelayJitterBounds(t *testing.T) {
	p := Policy{MaxAttempts: 5, InitialDelay: 4 * time.Second, MaxDelay: time.Minute, Multiplier: 2, Jitter: true}
	r := NewSeededRand(42)
	for i := 0; i < 200; i++ {
		got := p.Delay(1, r)
		if got < 2*time.Second || got > 4*time.Second {
			t.Fatalf("jittered delay %s outside [2s, 4s]", got)
		}
	}
	// Deterministic for a fixed seed.
	d1 := p.Delay(2, NewSeededRand(7))
	d2 := p.Delay(2, NewSeededRand(7))
	if d1 != d2 {
		t.Errorf("seeded jitter should be deterministic")
	}
}

func TestDelayNoNegativeAttempt(t *testing.T) {
	p := Policy{MaxAttempts: 2, InitialDelay: time.Second, MaxDelay: time.Minute, Multiplier: 2}
	if got := p.Delay(0, nil); got != time.Second {
		t.Errorf("attempt 0 should behave like attempt 1, got %s", got)
	}
	if got := p.Delay(-5, nil); got != time.Second {
		t.Errorf("negative attempt should behave like attempt 1, got %s", got)
	}
}

func TestPolicyValidate(t *testing.T) {
	valid := Policy{MaxAttempts: 3, InitialDelay: time.Second, MaxDelay: time.Minute, Multiplier: 2}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid policy rejected: %v", err)
	}
	invalid := []Policy{
		{MaxAttempts: 0, Multiplier: 2},
		{MaxAttempts: 21, Multiplier: 2},
		{MaxAttempts: 3, InitialDelay: -time.Second, MaxDelay: time.Second, Multiplier: 2},
		{MaxAttempts: 3, InitialDelay: 5 * time.Second, MaxDelay: time.Second, Multiplier: 2},
		{MaxAttempts: 3, MaxDelay: 25 * time.Hour, Multiplier: 2},
		{MaxAttempts: 3, MaxDelay: time.Second, Multiplier: 0.5},
		{MaxAttempts: 3, MaxDelay: time.Second, Multiplier: 1000},
	}
	for i, p := range invalid {
		if err := p.Validate(); err == nil {
			t.Errorf("case %d: expected validation error for %+v", i, p)
		}
	}
}

func TestShouldRetry(t *testing.T) {
	p := Policy{MaxAttempts: 3}
	if !p.ShouldRetry(0) || !p.ShouldRetry(2) {
		t.Error("should retry while attempts used < max")
	}
	if p.ShouldRetry(3) || p.ShouldRetry(4) {
		t.Error("should not retry once budget is exhausted")
	}
}
