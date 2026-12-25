# ADR 0003: Retry policy resolution, backoff and timeout ownership

## Status
Accepted. Implemented and verified by unit and integration tests.

## Decision
- Retry configuration is resolved to a canonical form at workflow registration: `retries: N` is a
  shorthand for `retry.max_attempts` (total attempts, not extra retries). Defaults: `max_attempts` from
  deployment configuration (default 1), `initial_delay` 1s, `max_delay` 60s (at least initial),
  `multiplier` 2, `jitter` false. Validation ranges: attempts 1..20, multiplier 1..100, max delay up to
  24h.
- Backoff is exponential: delay = `initial_delay * multiplier^(attempt-1)` capped at `max_delay`. With
  `jitter: true`, equal jitter is applied: delay is uniformly distributed in `[delay/2, delay]`. The
  computed delay is persisted as `task_runs.next_run_at`, so retries survive restarts and are visible
  to the scheduler without recomputation.
- Handler errors are classified: `sdk.Retryable`/`sdk.Permanent` errors carry explicit retryability;
  context deadline maps to a retryable timeout; context cancellation maps to a permanent cancellation;
  unknown errors are permanent. Only retryable failures consume the retry budget.
- Timeouts come in three layers: each attempt has an authoritative `deadline_at` stored in PostgreSQL;
  the worker derives a context deadline for the handler; the reconciler expires attempts past their
  deadline or lease. Workflow-level timeouts put the run into `CANCELLING` with reason `timeout` and
  finalize it as `TIMED_OUT`.

## Consequences
- Retry behavior is deterministic (apart from intentional jitter) and identical across workers and
  restarts.
- Attempt creation doubles as lease reservation, keeping dead-line recalculation in one place.
