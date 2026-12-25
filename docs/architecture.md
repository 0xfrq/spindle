# Architecture

## Overview

Spindle separates durable coordination (PostgreSQL), transport (NATS JetStream), execution (workers) and
presentation (HTTP API, SSE, CLI, console). Nothing important is decided in memory or in the broker:

1. A client creates a run through the API. PostgreSQL stores the run as `PENDING` with all tasks
   `BLOCKED` and records a `workflow.run_created` event and outbox row in the same transaction.
2. A scheduler replica promotes pending runs to `RUNNING`, making root tasks `READY`.
3. The scheduler's dispatch loop picks due `READY` / `RETRY_WAIT` tasks with `FOR UPDATE SKIP LOCKED`,
   creates an attempt as `LEASED` with a random lease token, marks the task `SCHEDULED`, resolves input
   mappings (loading offloaded objects), and writes a `task.dispatched` outbox row, all in one
   transaction.
4. An outbox loop publishes unpublished rows to JetStream subjects `<prefix>.tasks.ready.<task_type>`
   with `Nats-Msg-Id` set to the outbox row id (JetStream deduplicates within its duplicate window).
5. Every worker owns a durable pull consumer filtered to its task types. A worker that receives a
   dispatch calls `AcceptTask`; the engine atomically transitions `SCHEDULED -> RUNNING` (attempt
   `LEASED -> RUNNING`) only for the attempt's lease token and an ONLINE worker. Only the winning worker
   executes the handler. Losers acknowledge and drop the message.
6. While a handler runs, the worker heartbeats: leases are renewed, cancellation directives are
   returned, and progress is recorded. Handlers receive a context with the attempt deadline.
7. When a handler finishes, `ReportTaskResult` records the outcome under fencing checks. Success
   completes the task, releases dependents and may finalize the run. Failure applies the retry policy or
   fails the run (fail-fast), cancelling not-yet-started tasks and skipping dependents.
8. The reconciler loop detects expired leases and deadlines, emits retries or timeouts, delivers cancel
   notifications and finalizes `CANCELLING` runs after the grace period. Schedule firing happens in the
   same scheduler process: due schedules are claimed and advanced atomically with run creation.

## Data model highlights

- `workflow_definitions` + immutable `workflow_versions` (canonical JSON, checksum). Runs reference a
  version id, so editing a workflow never changes in-flight runs.
- `workflow_runs` holds status, input (inline JSON or object reference), output, error, deadline,
  cancel reason/timestamp, schedule id and correlation id.
- `task_runs` holds per-task state, dependencies, remaining dependency count, attempt counters, next
  run time, current attempt, output/error.
- `task_attempts` holds attempt number, worker, lease token and expiry, deadline, heartbeat, cancel
  timestamp, output/error/progress and captured logs. Unique on (task_run_id, attempt_number).
- `execution_events` is the append-only run history; `outbox_events` is the transactional outbox;
  `scheduled_workflows` stores cron schedules; `workers` stores registration and heartbeat;
  `users`, `organizations`, `organization_members`, `refresh_tokens` cover identity;
  `audit_logs` and `idempotency_keys` cover API governance.

## Concurrency and locking

- Lock order is always `workflow_run -> task_run -> task_attempt`, which prevents deadlocks between
  result reporting, cancellation and reconciliation.
- Per-run serialization is achieved by locking the run row first. Scheduler candidate selection uses
  `FOR UPDATE SKIP LOCKED` so any number of scheduler replicas can run concurrently.
- Organization and per-workflow concurrency limits are enforced when claiming tasks using transaction
  advisory locks (`hashtextextended('spindle:org:' || org_id, 0)` and
  `hashtextextended('spindle:wf:' || workflow_definition_id, 0)`). Candidates blocked by a limit remain
  ready and are retried on later ticks.
- JetStream consumers are durable per worker id. If a worker process dies, a replacement process with
  the same worker id can resume; the reconciler re-dispatches attempts after their lease expires. Stale
  worker rows are excluded from claiming.

## State machines

Run: `PENDING -> RUNNING -> {COMPLETED, FAILED, CANCELLING}`; `CANCELLING -> {CANCELLED, TIMED_OUT}`;
`FAILED | TIMED_OUT -> RUNNING` only through explicit retry-run.

Task: `BLOCKED -> READY | CANCELLED | SKIPPED`; `READY -> SCHEDULED | CANCELLED`;
`SCHEDULED -> RUNNING | READY | FAILED | CANCELLED`; `RUNNING -> COMPLETED | FAILED | TIMED_OUT |
RETRY_WAIT | CANCELLED`; `RETRY_WAIT -> SCHEDULED | RUNNING | CANCELLED`. Retry-run resets
`FAILED/TIMED_OUT -> READY` and `CANCELLED -> BLOCKED`.

Attempt: created as `LEASED`; `LEASED -> RUNNING | CANCELLED | TIMED_OUT | LEASE_EXPIRED`;
`RUNNING -> SUCCEEDED | FAILED | TIMED_OUT | LEASE_EXPIRED | CANCELLED`. `CREATED` exists in the schema
for forward compatibility but is never written.

## Large payloads and object storage

When a payload exceeds `SPINDLE_PAYLOAD_THRESHOLD_BYTES`:

- Run input is written to `runs/<org>/<run>/input.json`; the row stores `{}` inline plus
  `input_ref`.
- Task dispatch input is written to `inputs/<org>/<run>/<task>/<attempt>.json` and sent by reference in
  the dispatch message; the worker loads it from the shared store.
- Task outputs are written to `outputs/<org>/<run>/<task>/<attempt>.json`; the run output substitutes
  the stored reference for offloaded task outputs.

References record backend, bucket, key, size, content type, SHA-256 and creation time. Retrieval verifies
size and checksum. The filesystem store is exercised end to end. The S3 store (AWS SDK v2, path-style
requests) targets any S3-compatible service such as MinIO or AWS S3; it is exercised against an
in-process S3-compatible HTTP stub (SigV4-signed path-style PUT/GET/DELETE, metadata, checksum mismatch
and missing-object mapping) but has not been run against a live MinIO/S3 endpoint.

## Worker runtime details

- Each runtime registers over gRPC (retrying with backoff), creates its durable consumer before
  registering as ONLINE so no dispatch can be published for a worker without a consumer, and then runs
  dispatch, heartbeat and command-stream loops.
- The gRPC control channel uses TLS outside development: workers verify the server certificate using
  the CA in `SPINDLE_GRPC_TLS_CA_FILE` (the dial address host is used as the server name). When the
  server is also given a CA file it requires and verifies client certificates (mutual TLS). Both one-way
  TLS and mTLS are exercised by `TestWorkerStackTLS` with generated certificates.
- Concurrency is bounded by a semaphore. Handler panics are recovered and reported as permanent
  `TASK_PANIC` failures. Logs written through `TaskContext.Logger()` or `TaskContext.Log` are captured
  (up to 500 lines per attempt, truncated) and shipped with the result.
- Results are retried on transient gRPC errors. If submission cannot be confirmed the message is
  negatively acknowledged and redelivered; the engine treats duplicate submissions idempotently.
- On shutdown the worker stops accepting work, waits up to the drain timeout for running tasks, cancels
  the remainder, deregisters and deletes its consumer.

## Observability

- Prometheus metrics: workflow/task counters and durations, retries, worker registrations and active
  tasks, scheduler iterations/claimed tasks/ready queue gauge, queue dispatch outcomes, lease
  expirations, task timeouts, outbox pending/published, HTTP and gRPC request metrics, Redis failures,
  storage operations, build info. Label values are bounded (workflow names, task types, routes, methods);
  run/task/attempt ids are never labels.
- Health: `GET /healthz`, `GET /readyz` (database + NATS connectivity) on API, scheduler and worker
  admin listeners; `GET /metrics` on each.
- Structured logs use `log/slog` with request ids and execution identity context.
