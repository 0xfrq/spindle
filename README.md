# Spindle

Spindle is a self-hosted, distributed workflow orchestration engine written in Go. PostgreSQL is the
authoritative source of truth for every workflow definition, run, task, attempt, lease, retry and
schedule. NATS JetStream is used only as transport, with a transactional outbox bridging committed
database transactions to the message broker. Workers execute trusted Go task handlers delivered over
gRPC and JetStream, and a React console, CLI, REST API and Prometheus metrics expose the whole system.

```
                 HTTP (REST + SSE)                gRPC WorkerControl                JetStream
 console / CLI / API clients  ───────────▶  spindle-api  ◀──────────────▶  workers  ◀─── outbox ───┐
                                               │   ▲                                             │
                                               ▼   │                                             │
                                          PostgreSQL 16 ◀─────────────  spindle-scheduler ───────┘
                                               ▲
                                               └── durable state: definitions, runs, tasks, attempts,
                                                   leases, events, outbox, schedules, audit, idempotency
```

## Components

| Component | Binary | Responsibility |
|---|---|---|
| Control plane API | `spindle-api` | REST API, SSE run stream, auth, RBAC, audit, idempotency keys, rate limiting, WorkerControl gRPC server, cancel notifications |
| Scheduler | `spindle-scheduler` | Promotes pending runs, claims ready tasks into the outbox, publishes outbox rows, expires leases, enforces deadlines, finalizes cancellations, fires cron schedules. Safe to run as many replicas |
| Worker | `spindle-worker` | Registers over gRPC, consumes its durable JetStream consumer, executes Go handlers with bounded concurrency, renews leases, reports results with lease fencing, drains gracefully |
| CLI | `spindle` | Cobra-based client with JSON output and run watching |
| Console | `console/` | React + TypeScript + Vite console using real API data |

## Status (honest summary)

The execution engine, worker stack, API, CLI and console are implemented and were verified locally
against real PostgreSQL, NATS JetStream and Redis. Full details and the list of unverified items live in
[`docs/IMPLEMENTATION_STATUS.md`](docs/IMPLEMENTATION_STATUS.md). In short:

- Verified locally: 24 integration tests (DAG execution through real workers, retries, timeouts, lease
  expiry recovery, fail-fast, cancellation, workflow deadlines, organization and workflow concurrency
  limits, schedules, retry-run, object offload, auth/RBAC/CSRF/idempotency/rate limiting, SSE, and the
  worker stack over TLS and mutual TLS with generated certificates) plus unit tests, including the S3
  storage adapter against an in-process S3-compatible HTTP stub. A real-binary end-to-end run (API +
  scheduler + worker + CLI) passed, including killing a worker mid-task and observing lease recovery,
  and the console was clicked through in headless Chrome.
- Authored but **not verified** in this environment: Docker images and Compose stack (Docker was not
  installed), Kubernetes manifests and Helm chart (no cluster), S3/MinIO storage against a live endpoint
  (the adapter is tested only against an in-process stub; the filesystem store is exercised end to end),
  and `go test -race` locally (the local C toolchain cannot build the race runtime; CI runs it on
  Linux).
- Spindle provides **at-least-once** task execution with idempotency keys and lease fencing. It does not
  promise exactly-once external side effects; handlers must use `TaskContext.IdempotencyKey`.

## Quick start (native binaries)

Prerequisites: Go 1.23+ (the module is built with Go 1.27.5), PostgreSQL 16, NATS with JetStream, Redis
(optional, used for rate limiting and metadata caching only) and Node 20+ for the console.

```bash
# 1. Start infrastructure (any way you like). Example connection strings are in .env-style variables.
export SPINDLE_DATABASE_URL='postgres://spindle:spindle@127.0.0.1:5432/spindle?sslmode=disable'
export SPINDLE_NATS_URL='nats://127.0.0.1:4222'
export SPINDLE_REDIS_URL='redis://127.0.0.1:6379/0'
export SPINDLE_ENV=development                 # development allows the built-in dev secrets

# 2. Build
make build                                    # or: go build -o bin/ ./cmd/...

# 3. Run the three processes (separate terminals)
./bin/spindle-api                              # runs migrations, listens on :8080 (HTTP) and :9090 (gRPC)
./bin/spindle-scheduler
./bin/spindle-worker                           # demo handlers enabled by default

# 4. Use the API / CLI
./bin/spindle login --email you@example.com --password 'a-strong-password'   # after registering
./bin/spindle workflows register examples/hello-world.yaml
./bin/spindle run hello-world --input '{"name":"Spindle"}' --watch

# 5. Console in development (proxies /api to http://localhost:8080)
cd console && npm install && npm run dev
```

Register the first user through the console ("Create account") or `POST /api/v1/auth/register`.

### Docker Compose

```bash
cd deployments/compose
cp .env.example .env        # replace every secret
docker compose up -d --build
# console http://localhost:8088, API http://localhost:8080, Prometheus http://localhost:9095, Grafana http://localhost:3001
```

The Compose file and Dockerfiles have not been executed in the environment where this project was
developed because Docker was unavailable. Treat them as reviewed source, not as a tested deployment.

## Workflow definitions

Workflows are YAML or JSON, validated strictly (unknown fields rejected, DAG acyclicity, `$ref` input
mappings must reference declared parameters or transitive ancestor tasks).

```yaml
name: order-processing
version: 1
description: Validate payment, reserve inventory, invoice and notify
timeout: 1h
parameters:
  - name: order_id
    type: string
    required: true
  - name: amount
    type: number
    required: true
  - name: email
    type: string
    required: true
  - name: currency
    type: string
    default: USD
tasks:
  validate-payment:
    type: payment.validate
    timeout: 30s
    retry: {max_attempts: 3, initial_delay: 300ms, max_delay: 5s, multiplier: 2, jitter: true}
    input:
      order_id: {$ref: "input.order_id"}
      amount: {$ref: "input.amount"}
      currency: {$ref: "input.currency"}
      customer_email: {$ref: "input.email"}
  reserve-inventory:
    type: inventory.reserve
    depends_on: [validate-payment]
    retries: 2                       # shorthand for retry.max_attempts
    input:
      order_id: {$ref: "input.order_id"}
      items: [{sku: SKU-100, quantity: 2}]
  generate-invoice:
    type: invoice.generate
    depends_on: [validate-payment]
    input:
      order_id: {$ref: "input.order_id"}
      amount: {$ref: "input.amount"}
      currency: {$ref: "input.currency"}
      tax_rate: 0.1
  send-confirmation:
    type: notification.send
    depends_on: [reserve-inventory, generate-invoice]
    input:
      channel: email
      to: {$ref: "input.email"}
      template: order-confirmed
      data:
        invoice: {$ref: "tasks.generate-invoice.output"}
        reservation: {$ref: "tasks.reserve-inventory.output"}
```

More examples are in [`examples/`](examples): `hello-world.yaml`, `order-processing.yaml`,
`parallel-processing.yaml` and `failure-recovery.yaml`. All four are registered by the integration test
suite, and three of them are executed end to end through real workers.

Input mapping rules:

- Omit `input` to pass the whole run input to the task.
- `$ref` values may be `"input"`, `"input.<path>"`, `"tasks.<key>.output"` or
  `"tasks.<key>.output.<path>"`. References must target declared parameters or transitive ancestor tasks.
- A task's input is resolved when it is dispatched, from the run input and the outputs of completed
  ancestor tasks. Large payloads are offloaded to object storage and loaded transparently.
- The workflow run output is a JSON object keyed by task key containing the output of every completed
  task. Offloaded outputs are represented by their stored object reference.

## Execution semantics

- **Run states**: `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `CANCELLING`, `CANCELLED`, `TIMED_OUT`.
- **Task states**: `BLOCKED`, `READY`, `SCHEDULED`, `RUNNING`, `RETRY_WAIT`, `COMPLETED`, `FAILED`,
  `CANCELLED`, `TIMED_OUT`, `SKIPPED`. `DISPATCHED` is intentionally folded into `SCHEDULED`: a task is
  `SCHEDULED` from the moment an attempt and dispatch intent are committed until a worker accepts the
  lease.
- **Attempt states**: `CREATED`, `LEASED`, `RUNNING`, `SUCCEEDED`, `FAILED`, `TIMED_OUT`,
  `LEASE_EXPIRED`, `CANCELLED`. `CREATED` is never persisted: attempts are inserted directly as `LEASED`
  because attempt creation and lease reservation happen in one transaction.
- **Leases and fencing**: workers renew leases through heartbeats. Every result is checked against the
  lease token, the assigned worker and `task_runs.current_attempt_id`; results from a stale or superseded
  attempt are rejected. Results arriving after the attempt deadline are recorded as timeouts.
- **Retries**: exponential backoff computed from `retry` (`retries: N` is shorthand for `max_attempts`),
  with equal jitter when enabled (`jitter: true` uses `[delay/2, delay]`). The computed delay is persisted
  as `task_runs.next_run_at`.
- **Failure policy**: fail-fast. A terminal task failure fails the run, cancels not-yet-started tasks and
  marks dependents `SKIPPED`; attempts already running settle truthfully.
- **Cancellation**: cooperative. `POST /api/v1/runs/{id}/cancel` moves the run to `CANCELLING`, workers
  receive cancel directives through heartbeats, and after the grace period remaining attempts are force
  cancelled and the run is finalized as `CANCELLED`.
- **Workflow timeouts**: a run past its deadline moves to `CANCELLING` with reason `timeout` and is
  finalized as `TIMED_OUT`.
- **Retry-run**: `POST /api/v1/runs/{id}/retry` restarts a `FAILED` or `TIMED_OUT` run. Completed tasks
  are preserved; remaining tasks are reset and attempt numbers continue monotonically.
- **Idempotency**: `Idempotency-Key` on `POST` endpoints reserves the key in PostgreSQL, stores the
  response for 24 hours and replays it for identical requests. Reusing a key with a different request
  body returns `409 idempotency_conflict`.
- **Worker dispatch**: each worker has a durable JetStream pull consumer (`w_<worker_id>`) filtered to
  its task types. Dispatches fan out through NATS subjects; the first worker to win `AcceptTask` in
  PostgreSQL runs the task. Duplicate deliveries are acknowledged and ignored.
- **Schedules**: 5-field cron with IANA timezones (tzdata is embedded). A firing creates the run and
  advances `next_run_at` in one transaction. Missed slots are skipped, not replayed.

## Configuration

All configuration is environment driven (`internal/config`). Important variables:

| Variable | Default | Notes |
|---|---|---|
| `SPINDLE_ENV` | `development` | `development`, `test` or `production`. Production enforces real secrets and TLS |
| `SPINDLE_DATABASE_URL` | local dev URL | PostgreSQL 16 connection string |
| `SPINDLE_NATS_URL` / `SPINDLE_NATS_PREFIX` | `nats://127.0.0.1:4222` / `spindle` | JetStream connection and stream/subject prefix |
| `SPINDLE_REDIS_URL` | `redis://127.0.0.1:6379/0` | Optional. Rate limit and metadata cache only, fail-open |
| `SPINDLE_JWT_SECRET` | dev default | HS256 signing secret, at least 32 characters in production |
| `SPINDLE_WORKER_TOKEN` | dev default | Shared bearer token for the WorkerControl gRPC service |
| `SPINDLE_GRPC_INSECURE` | `true` outside production | Must be `false` in production; use `SPINDLE_GRPC_TLS_CERT_FILE`, `SPINDLE_GRPC_TLS_KEY_FILE`, `SPINDLE_GRPC_TLS_CA_FILE` |
| `SPINDLE_COOKIE_SECURE` | `true` | Must be `true` in production; set `false` for plain HTTP localhost |
| `SPINDLE_STORAGE_BACKEND` | `fs` | `fs`, `s3` or `none`. S3 settings: `SPINDLE_S3_ENDPOINT`, `SPINDLE_S3_BUCKET`, `SPINDLE_S3_ACCESS_KEY`, `SPINDLE_S3_SECRET_KEY`, `SPINDLE_S3_FORCE_PATH_STYLE` |
| `SPINDLE_PAYLOAD_THRESHOLD_BYTES` | `65536` | Payloads larger than this are stored as objects |
| `SPINDLE_HTTP_ADDR` / `SPINDLE_GRPC_ADDR` | `:8080` / `:9090` | API listeners |
| `SPINDLE_SCHEDULER_HTTP_ADDR` | `:8082` | Scheduler admin/metrics listener |
| `SPINDLE_WORKER_GRPC_ADDR` / `SPINDLE_WORKER_HTTP_ADDR` | `127.0.0.1:9090` / `:8083` | Worker control-plane address and admin listener |
| `SPINDLE_WORKER_CONCURRENCY` | `4` | Parallel task slots per worker |
| `SPINDLE_DEMO_HANDLERS` | `true` | Registers the built-in demonstration task handlers |
| `SPINDLE_LEASE_TTL` / `SPINDLE_LEASE_HEARTBEAT_INTERVAL` | `15s` / `3s` | Heartbeat must be at most half of the lease TTL |
| `SPINDLE_CANCEL_GRACE_PERIOD` | `15s` | Cooperative cancellation grace before force cancel |
| `SPINDLE_RATE_LIMIT_RPM` / `SPINDLE_AUTH_RATE_LIMIT_RPM` | `600` / `60` | Fixed-window per-IP limits |
| `SPINDLE_MAX_BODY_BYTES` / `SPINDLE_MAX_WORKFLOW_BYTES` / `SPINDLE_MAX_RUN_INPUT_BYTES` | `1MiB` / `512KiB` / `1MiB` | Request and payload limits |

`internal/config/config.go` is the complete list.

## API, CLI and console

- OpenAPI 3.1 description: [`api/openapi/openapi.yaml`](api/openapi/openapi.yaml).
- Authentication: JWT access tokens (15 minutes) as `Authorization: Bearer` or HttpOnly cookie for the
  console, with rotating refresh tokens (7 days) stored hashed in PostgreSQL. Reuse of a rotated token
  revokes the whole token family. Cookie-authenticated state-changing requests require the
  `X-CSRF-Token` header matching the `spindle_csrf` cookie. Roles: `owner`, `admin`, `developer`,
  `viewer`.
- SSE: `GET /api/v1/runs/{id}/stream` streams durable execution events (`id:`, `data:`) and ends with
  `{"type":"stream.end","status":"..."}` after the run becomes terminal.
- CLI: `spindle --help`. Commands cover login/logout/whoami, workflow registration and versions, runs
  (start, list, inspect, logs, events, watch, cancel, retry), workers, schedules and shell completion.
  `spindle run --watch` and `spindle runs watch` exit with the run outcome: `0` completed, `3` failed,
  `4` cancelled, `5` timed out; usage/other errors exit `1` or `2`.
- Console: see [`docs/console.md`](docs/console.md). It renders only real API data. The console is
  labelled a *draft without direction*: it was built without an interactive design brief and uses
  conservative default dials (ENERGY 1 / RHYTHM 1 / MOTION 1).

## Testing

```bash
make test-unit          # fast unit tests, no external services
make test-integration   # real PostgreSQL + NATS JetStream + Redis (see env vars below)
make test-race          # requires a working C toolchain for the race runtime
```

Integration tests read `SPINDLE_TEST_DATABASE_URL`, `SPINDLE_TEST_NATS_URL` and
`SPINDLE_TEST_REDIS_URL`, create an isolated database and NATS prefix per test and clean up afterwards.
The suite covers: the engine state machine, fail-fast, lease expiry, deadlines, cancellation, workflow
timeouts, organization and workflow concurrency limits, schedules, retry-run, object offload, real
worker execution over gRPC and JetStream (plaintext, TLS and mutual TLS), auth/RBAC/refresh reuse,
cookie CSRF, SSE, idempotency, rate limiting and fail-open behavior, and all shipped examples. Unit
tests additionally exercise the S3 storage adapter against an in-process S3-compatible HTTP stub.

## Repository layout

```
api/openapi/            OpenAPI specification
api/proto/              protobuf contract for WorkerControl (generated code in gen/proto)
cmd/                    spindle, spindle-api, spindle-scheduler, spindle-worker
console/                React console (Vite, Tailwind, TanStack Query, React Flow, Recharts)
deployments/            Dockerfiles, nginx template, Compose stack, Kubernetes manifests, Helm chart, Grafana
docs/                   architecture, decisions, operations, security, console, implementation status
examples/               workflow definitions
gen/proto/              generated Go gRPC code
internal/               config, execution engine, scheduler, workers runtime and server, workflows,
                        identity, api, audit, app, platform packages (postgres, natsbus, redis, storage,
                        security, observability, payload), events, retries
migrations/             embedded SQL migrations (PostgreSQL is the source of truth)
pkg/sdk/                task handler SDK (Handler, TaskContext, Registry, error classification)
tests/                  integration tests and isolated test environment helper
```

## Documentation

- [Architecture](docs/architecture.md)
- [Architecture decisions](docs/decisions/)
- [Development guide](docs/development.md)
- [Operations guide](docs/operations.md)
- [Security](docs/security.md)
- [Console notes](docs/console.md)
- [Implementation status and known limitations](docs/IMPLEMENTATION_STATUS.md)

## License

MIT. See [`LICENSE`](LICENSE).
