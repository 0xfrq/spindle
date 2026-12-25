# Operations guide

## Topologies

Development runs one API, one scheduler, one worker, and local PostgreSQL/NATS/Redis/FS storage.

The production baseline uses 2+ API replicas behind a load balancer (SSE requires proxy buffering off
and long read timeouts), 2+ scheduler replicas (safe because all coordination is in PostgreSQL), and N
workers sized by handler concurrency and task-type mix, backed by managed PostgreSQL 16, a 3-node NATS
JetStream cluster, Redis for rate limiting and S3-compatible object storage. The API runs schema
migrations at startup (`postgres.Migrate` is idempotent); with many replicas applying the same migration
concurrently the advisory lock in the migration runner serializes them.

## Health endpoints

| Process | Liveness | Readiness | Metrics |
|---|---|---|---|
| API | `GET :8080/healthz` | `GET :8080/readyz` (DB ping + NATS connected) | `GET :8080/metrics` |
| Scheduler | `GET :8082/healthz` | `GET :8082/readyz` | `GET :8082/metrics` |
| Worker | `GET :8083/healthz` | `GET :8083/readyz` (200 after gRPC registration) | `GET :8083/metrics` |

## Key metrics and suggested alerts

- `spindle_workflow_runs_total{workflow,status}`, `spindle_workflow_duration_seconds{workflow}`
- `spindle_task_runs_total{task_type,status}`, `spindle_task_retry_total{task_type,reason}`
- `spindle_lease_expirations_total`, `spindle_task_timeouts_total`
- `spindle_scheduler_ready_tasks`, `spindle_scheduler_claimed_total`, `spindle_scheduler_iterations_total{loop}`
- `spindle_outbox_pending_events` (sustained growth means the publisher cannot reach NATS)
- `spindle_queue_dead_lettered_total`, `spindle_queue_redelivery_total`
- `spindle_worker_active_tasks{worker_id}`, `spindle_worker_registered_total`, `spindle_worker_heartbeat_failures_total`
- `spindle_redis_failures_total` (rate limiting is failing open)
- `spindle_http_requests_total{method,route,status}`, `spindle_http_request_duration_seconds`
- `spindle_storage_operations_total{op,result}`

A Prometheus scrape config is in `deployments/compose/prometheus.yml` and a provisioned Grafana dashboard
`Spindle Overview` is in `deployments/grafana/dashboards/spindle-overview.json`. Neither was verified
with a running Prometheus/Grafana in the development environment.

## Scaling and tuning

Worker concurrency is controlled by `SPINDLE_WORKER_CONCURRENCY`, `SPINDLE_WORKER_TASK_TYPES` (a comma
list that restricts a worker to some task types) and `SPINDLE_NATS_MAX_ACK_PENDING`. A worker's JetStream
consumer is named `w_<worker_id>`; after a permanent crash its consumer is garbage collected after
`SPINDLE_WORKER_CONSUMER_INACTIVE_TTL` / the NATS inactive threshold.

Lease timings use `SPINDLE_LEASE_TTL` (default 15s) and `SPINDLE_LEASE_HEARTBEAT_INTERVAL` (default 3s,
at most half the TTL). Shorter leases recover crashed workers faster but increase heartbeat load.

Scheduler intervals use `SPINDLE_SCHEDULER_POLL_INTERVAL` for run promotion and dispatch,
`SPINDLE_RECONCILE_INTERVAL` for lease/deadline/cancel reconciliation, `SPINDLE_SCHEDULE_INTERVAL` for
cron, `SPINDLE_OUTBOX_POLL_INTERVAL`, and the loop batch sizes.

Concurrency limits come from `organizations.max_concurrent_tasks` and
`workflow_definitions.concurrency.max_running` (definition `concurrency.max_running`, default
`SPINDLE_DEFAULT_WORKFLOW_CONCURRENCY`). Tasks blocked by a limit stay READY and are retried.

Payload offload is controlled by `SPINDLE_PAYLOAD_THRESHOLD_BYTES`. Choose `fs` for single-host setups or
`s3` with `SPINDLE_S3_*` settings for shared object storage.

## Failure behavior

When a worker process crashes, lease heartbeats stop, the reconciler expires the attempt (`LEASE_EXPIRED`),
the retry policy decides whether to re-queue, and the next dispatch is picked up by any online worker
with that task type. This was verified locally by killing a worker mid-task (the run completed on
attempt 2 after a replacement worker registered). In-flight handlers must tolerate re-execution and use
`TaskContext.IdempotencyKey`.

During a NATS outage, PostgreSQL keeps accepting runs and outbox rows accumulate
(`spindle_outbox_pending_events`, `readyz` fails). API writes still succeed because the API only commits
to the outbox; workers reconnect and the outbox loop publishes once NATS returns.

During a Redis outage, API rate limiting fails open and increments `spindle_redis_failures_total`; the
metadata cache falls through to PostgreSQL.

During an API outage, workers' heartbeats and result submissions fail while running handlers continue
until their deadline. Results are retried locally and, if still unconfirmed, the JetStream message is
redelivered. After the lease expires the reconciler re-dispatches; stale results from the old attempt
are rejected by fencing.

During a scheduler outage, no new tasks are dispatched or schedules fired until a scheduler replica
returns; committed state is unaffected.

## Backup and disaster recovery

- PostgreSQL is the source of truth. Use continuous archiving / PITR; a restore brings back all runs,
  attempts, events, schedules and outbox state. Unpublished outbox rows are re-published after restore.
- Object storage holds offloaded inputs and outputs referenced by rows. Back it up consistently with the
  database; missing objects cause tasks that reference them to fail with an input resolution error.
- NATS JetStream state is transient transport: losing it delays dispatches until the reconciler
  re-dispatches attempts whose leases expire. No workflow state is lost.
- Redis can be flushed at any time.

## Maintenance

- Prune old data with SQL appropriate to your retention policy, for example: delete terminal
  `workflow_runs` older than N days (cascades to task_runs, attempts, events) and expired
  `idempotency_keys`/`refresh_tokens` rows. Outbox rows with `published_at` set can be deleted after a
  retention window. There is no built-in retention job yet.
- Demo handlers: set `SPINDLE_DEMO_HANDLERS=false` and ship your own worker image with real handlers.
- Changing lease/reconcile timings only requires configuration changes and restarts; no schema change.
