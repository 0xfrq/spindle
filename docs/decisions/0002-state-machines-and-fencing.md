# ADR 0002: Explicit state machines, lease fencing and folded states

## Status
Accepted. Implemented and verified by integration tests (duplicate/stale results, lease expiry,
deadlines, cancellation, fail-fast).

## Decision
- Run, task and attempt transitions go through tables in `internal/execution/types.go`; illegal
  transitions fail.
- An attempt is identified by a random lease token plus the assigned `worker_id`. A result is accepted
  only if the attempt is the task's `current_attempt_id`, the token and worker match and the attempt is
  still active. Same-outcome duplicates are acknowledged as `already_recorded`; other terminal states are
  `rejected` without error; wrong token/worker returns a stale-lease error.
- Every attempt has a lease expiry (renewed by heartbeats) and an authoritative deadline. A result that
  arrives after the deadline is recorded as `TIMED_OUT` regardless of the reported outcome.
- `DISPATCHED` is folded into task state `SCHEDULED`: the attempt and dispatch intent are committed
  together, so there is no observable state between "scheduled" and "dispatched". Workers accept a
  `SCHEDULED` attempt to move it to `RUNNING`.
- Attempt state `CREATED` is never persisted: creating the attempt row, reserving the lease and setting
  `current_attempt_id` happen atomically, so attempts are inserted as `LEASED`.
- `processed_messages` exists in the schema for a future dedupe consumer but is not used; correctness
  relies on database state checks and fencing.

## Consequences
- Exactly one active attempt per task is enforceable in the database, independent of broker behavior.
- A late result from a paused or partitioned worker cannot overwrite the outcome of a retry attempt.
- Operators see a simpler state set; the schema still accepts `CREATED` and `DISPATCHED` terminology
  where third-party tools expect it (attempts only for `CREATED`).
