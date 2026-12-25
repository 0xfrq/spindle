# Implementation status

This file records what is implemented and how it was verified, and what is not verified or not
implemented. It reflects the state of the repository at the time of the latest commit. Nothing in the
"not verified" or "not implemented" sections should be read as working.

Legend: **VERIFIED** = exercised by committed tests or recorded real-process runs in this environment;
**VERIFIED (stub only)** = exercised against an in-process S3-compatible HTTP test double, not against
a live S3/MinIO service; **UNVERIFIED** = code or manifests exist and compile, but were not exercised
against real infrastructure; **NOT IMPLEMENTED** = absent or deliberately deferred.

## Verified locally

| Area | Status | Evidence |
|---|---|---|
| PostgreSQL schema and embedded migrations | VERIFIED | Applied by every integration test environment and by API startup in the real-binary run |
| Workflow parsing, strict validation, DAG checks, canonical immutable versions, input mapping (`$ref`) | VERIFIED | Unit tests (`internal/workflows`) and integration tests |
| Execution engine state machines, fail-fast, dependency release, run finalization | VERIFIED | `tests/integration/engine_test.go` |
| Retries with exponential backoff, jitter, `next_run_at`, retry exhaustion | VERIFIED | `TestRetryThenSuccess`, `TestRetryExhaustionFailsRun`, `TestWorkerStackRetriesFlakyTask`; unit tests in `internal/retries` |
| Leases, heartbeats, fencing, duplicate/stale results, lease expiry | VERIFIED | `TestDuplicateAndStaleResults`, `TestLeaseExpirySchedulesRetry`, real-binary worker kill recovery |
| Task deadlines and workflow timeouts | VERIFIED | `TestTaskDeadlineConvertsResultToTimeout`, `TestWorkflowDeadlineCancelsAsTimedOut` |
| Cooperative cancellation with grace period, force cancel, cancelling leaked tasks | VERIFIED | `TestCancelGraceAndFinalization`, `TestWorkerStackCooperativeCancel`, API cancel test, real-binary CLI cancel |
| Retry-run reset preserving completed tasks | VERIFIED | `TestRetryRunResetsFailedTasks`, API retry-run test |
| Organization concurrency limit | VERIFIED | `TestConcurrencyLimitPreventsOverclaim` |
| Workflow concurrency limit (`concurrency.max_running`) | VERIFIED | `TestWorkflowConcurrencyLimitPreventsOverclaim`: two runs of one workflow are limited to one in-flight task; the second claim is rejected with `workflow_concurrency_limit` and succeeds after the first task completes |
| Cron schedules: create/list/get/patch/delete, firing and advancing atomically, missed slots skipped | VERIFIED | `TestScheduleFiresAndAdvances`, API schedule CRUD test, real-binary CLI schedule lifecycle |
| Transactional outbox and JetStream publisher, worker dispatch subjects | VERIFIED | Engine tests drain outbox manually; worker stack tests and real-binary run exercise the scheduler publisher end to end |
| Worker runtime: registration, durable consumer, accept fencing, bounded concurrency, heartbeat renewal, progress, log capture, retry of result submission, drain/deregister | VERIFIED | `tests/integration/stack_test.go`, `api_test.go`, real-binary run |
| WorkerControl gRPC service, token auth interceptors, metrics interceptors | VERIFIED | Worker stack tests use the real gRPC server, bearer token metadata and interceptors over TCP |
| WorkerControl transport security: one-way TLS and mutual TLS | VERIFIED | `TestWorkerStackTLS` runs the real gRPC server, scheduler loops and worker runtime over TLS with a generated CA, server certificate and client certificate; a plaintext client is rejected by the TLS server and a TLS client without a client certificate is rejected by the mTLS server. `internal/platform/security/tls_test.go` covers TLS configuration validation |
| Handler SDK (`pkg/sdk`) and demo handlers (`core.echo`, `core.delay`, `core.fail`, `core.flaky`, `core.side_effect`, `payment.validate`, `inventory.reserve`, `invoice.generate`, `notification.send`) | VERIFIED | Worker stack tests, examples test, real-binary run |
| Object storage offload and retrieval (filesystem backend) | VERIFIED | `TestObjectStorageOffloadRoundTrip`, E2E object threshold path in tests |
| S3 storage adapter (AWS SDK v2) against an in-process S3-compatible HTTP stub | VERIFIED (stub only) | `internal/platform/storage/s3_test.go`: path-style PUT/GET/DELETE, SigV4 `Authorization` header carrying the static access key, content type and `sha256` metadata forwarded, checksum mismatch detected, missing object maps to `ErrNotFound`, invalid keys rejected before any request, factory wiring |
| Identity: Argon2id password hashing, HS256 access tokens, rotating refresh tokens, reuse detection, logout, organizations, switch-org | VERIFIED | Unit tests (`internal/platform/security`), `TestAPIAuthRBACAndRefreshReuse`, `TestAPICookieCSRFFlow` |
| HTTP API endpoints (auth, workflows, versions, runs, events, logs, SSE, workers, schedules, overview, metrics overview, audit logs, health, readiness, metrics) | VERIFIED | `tests/integration/api_test.go`, browser click-through against the live API |
| RBAC (viewer/developer/admin/owner), tenant isolation (404 cross-org) | VERIFIED | API tests |
| Cookie sessions with double-submit CSRF | VERIFIED | `TestAPICookieCSRFFlow`, browser click-through |
| Idempotency-Key on POST endpoints (reservation, replay, conflict) | VERIFIED | API run creation test |
| Rate limiting with Redis and fail-open on outage | VERIFIED | `TestAPIRateLimitFailsOpen` |
| Audit logging of security-relevant actions | VERIFIED | API tests query `audit_logs` and the endpoint |
| SSE run stream with backfill (`after` / Last-Event-ID), live events, `stream.end`, auth and tenant checks | VERIFIED | API test (`readSSE`), browser click-through live run |
| CLI: login/logout/whoami, workflows list/register/describe/versions, run (--watch), runs list/inspect/logs/events/watch/cancel/retry, workers list/inspect, schedules list/get/create/pause/resume/delete, completion, --json, exit codes | VERIFIED (main paths) | Real-binary E2E script: login, whoami, register 4 examples, 4 watched runs, order logs, workers list, schedule create/pause/resume/delete, lease recovery watch, cancel watch |
| Console: login/register, overview, workflows, workflow graph/inspector/run dialog/version dialog, runs filters/pagination, run detail with DAG/attempts/logs/events/cancel/retry, workers, schedules, metrics charts, audit log, mobile navigation | VERIFIED (build + scripted Chrome click-through) | `npm run build` and Playwright-driven Chrome against the real stack (see `docs/console.md`) |
| Examples `hello-world`, `order-processing`, `parallel-processing`, `failure-recovery` | VERIFIED | `TestExamplesValidateAndRun` + real-binary run |
| Prometheus metrics on API, scheduler and worker; Grafana dashboard JSON | Metrics VERIFIED (exposed and asserted); Grafana/Prometheus stack UNVERIFIED | API test scrapes `/metrics`; dashboard JSON is hand-authored |
| `go build`, `go vet`, unit and integration tests | VERIFIED | Recorded below |

## Implemented but not verified in this environment

| Area | Status | Why / what is needed |
|---|---|---|
| Docker images (`deployments/docker/Dockerfile.backend`, `Dockerfile.console`) and Compose stack (`deployments/compose/docker-compose.yml`) | UNVERIFIED | Docker was not installed. The Dockerfiles assume `golang:1.27-alpine` matching `go.mod`; the MinIO healthcheck assumes `curl` exists in the MinIO image. Build and run once on a Docker host |
| Kubernetes manifests (`deployments/kubernetes/*.yaml`) | UNVERIFIED | No cluster, `kubectl` or schema validator was available. Secret placeholders must be replaced; TLS and data services must exist |
| Helm chart (`deployments/helm/spindle/`) | UNVERIFIED | `helm` was not installed; templates were not rendered or linted |
| S3 / MinIO object storage against a live endpoint (Compose MinIO, AWS S3) | UNVERIFIED | The adapter passes its in-process stub tests, but no live S3-compatible server was available (Docker/MinIO absent). Run the Compose stack or point `SPINDLE_S3_ENDPOINT` at a real bucket before relying on it |
| `go test -race` | UNVERIFIED locally | Local gcc (`cc1.exe`) cannot compile 64-bit code, so the race runtime cannot be built on this machine. CI (`.github/workflows/ci.yml`) runs `go test -race` on Linux; it has not been executed on GitHub from here |
| GitHub Actions workflow, Makefile targets | UNVERIFIED | Authored; not executed in this environment (Make targets were run as equivalent commands) |
| Redis metadata cache for workflow versions | UNVERIFIED | Falls back to PostgreSQL on miss; cache invalidation on version changes is implemented but not specifically asserted |

## Not implemented or deliberately simplified

| Item | Status | Notes |
|---|---|---|
| Exactly-once external side effects | NOT IMPLEMENTED (by design) | At-least-once execution with lease fencing and `TaskContext.IdempotencyKey`; handlers must make side effects idempotent |
| Task state `DISPATCHED` | Folded | Represented by `SCHEDULED`; see ADR 0002 |
| Attempt state `CREATED` persisted | Folded | Attempts are inserted directly as `LEASED` |
| `processed_messages` table usage | NOT USED | Table exists for forward compatibility; correctness uses database state checks and JetStream dedupe window |
| Missed schedule slots | NOT IMPLEMENTED | Slots skipped while no scheduler is running are not replayed |
| Workflow deletion / archive API | NOT IMPLEMENTED | No `DELETE /workflows/{id}` endpoint |
| CLI signup/register command | NOT IMPLEMENTED | Register via console or `POST /api/v1/auth/register` |
| Password reset, email verification, MFA | NOT IMPLEMENTED | |
| Access-token revocation list | NOT IMPLEMENTED | Logout / reuse revocation affects refresh tokens; access tokens remain valid until expiry (15 minutes default) |
| Rate limiting per user/org or trusted proxy headers | NOT IMPLEMENTED | Fixed window keyed on TCP peer IP |
| Redis-backed scheduler or locks | NOT IMPLEMENTED (by design) | All coordination is in PostgreSQL |
| Built-in data retention / cleanup job | NOT IMPLEMENTED | Suggested SQL is in `docs/operations.md`; object-store garbage collection is manual |
| Live log streaming during execution | NOT IMPLEMENTED | Handler logs are captured per attempt and visible after the result is recorded |
| Dark theme, organization creation dialog in the console | NOT IMPLEMENTED | Console is a light-theme draft with an inline SVG "S" favicon; see `docs/console.md` |
| Committed frontend automated tests | NOT IMPLEMENTED | Console has strict type checking and a production build; a browser click-through was run from a gitignored local script |
| Custom handler plugin loading | NOT IMPLEMENTED (by design) | Handlers are compiled into a worker binary; the shipped `spindle-worker` registers demo handlers only |
| NATS authentication/TLS in shipped examples | NOT IMPLEMENTED | Examples run plaintext NATS on a private network; configure `SPINDLE_NATS_URL` accordingly |
| Kubernetes manifests for Prometheus/Grafana | NOT IMPLEMENTED | Compose includes Prometheus and Grafana; Kubernetes manifests cover Spindle and optional dev data services only |
| S3/MinIO bootstrapping bucket in Kubernetes manifests | NOT IMPLEMENTED | Compose creates the bucket with `minio-init`; Kubernetes users must create it |
| Multi-region / HA NATS and PostgreSQL | NOT IMPLEMENTED | Deployment examples assume external managed or clustered services |
| `antislop` design direction | UNRESOLVED | The console shows "draft without direction" in its footer and on the login screen; console, copy and comment findings from a 2026-12-25 anti-slop audit were fixed and re-verified |

## Verification log (this environment)

Environment: Windows, Go 1.27.5, Node v24.22.0, npm 12.2.2, PostgreSQL 16.16 on port 55432, NATS 2.15.4
on port 44222 (JetStream enabled), Redis 8.12.2 on port 46379. Docker unavailable; Helm/kubectl
unavailable; local gcc unable to build 64-bit code.

- `gofmt -w cmd internal pkg tests migrations` then `gofmt -l ...` prints nothing.
- `go vet ./...` and `go build ./...` exit 0.
- `go test -count=1 ./...` exits 0:
  - `internal/config`, `internal/platform/security`, `internal/platform/storage`, `internal/retries`,
    `internal/workflows`: ok
  - `tests/integration`: ok (79.3s in the final run) with 24 tests: 14 engine, 5 worker stack, 4 API,
    1 examples. The worker-stack count includes `TestWorkerStackTLS` (subtests `server_tls` and
    `mutual_tls`); the engine count includes `TestWorkflowConcurrencyLimitPreventsOverclaim`.
  - New since the initial commit: `internal/platform/storage/s3_test.go` (S3 adapter against an
    in-process S3-compatible HTTP stub), `internal/platform/security/tls_test.go` (TLS config
    validation) and `tests/integration/tls_test.go` (real worker stack over TLS and mTLS).
- `cd console && npm run build` exits 0 (strict TypeScript check via `console/tsconfigs/app.json` and
  `node.json`, Vite 6.4.6 production build; the only warning is a chunk over 500 kB).
- Real-binary end-to-end (gitignored `.tools/e2e.ps1`): built all four binaries, created a fresh
  database, started `spindle-api`, `spindle-scheduler` and `spindle-worker`, and verified through the
  `spindle` CLI: register (HTTP) + login + whoami; registered all four examples; ran hello-world,
  order-processing, failure-recovery and parallel-processing to completion with `--watch` (exit 0); four
  task log groups returned for order-processing; workers list showed the worker ONLINE with 9 task types;
  schedule create/list/pause/resume/delete; **lease recovery**: started a 12 s task, force-killed the
  worker while the task was RUNNING, started a replacement worker, observed the run finish COMPLETED on
  attempt 2 (exit 0); **cancel**: started another run, cancelled via CLI, observed CANCELLED with reason
  user and watch exit code 4; overview reported 5 workflows, 6 runs in 24h, 1 worker online, 5 completed.
- Console click-through: scripted headless Chrome (Playwright core with the installed Chrome channel)
  against Vite dev server + live API/scheduler/worker: login, overview, workflow list, workflow graph
  with 4 DAG nodes, run dialog template fill and submit, live run to COMPLETED (4 DAG nodes), logs tab,
  events tab containing `workflow.completed`, UI cancel to CANCELLED, runs list, worker detail, schedule
  create/pause/delete, metrics page with 9 chart surfaces, audit log, mobile viewport checks (horizontal
  overflow 0 px on `/`, `/workflows`, `/runs`, `/metrics`), mobile nav and sign out. Console errors
  recorded: two 401s from the logged-out `/auth/me` probes (initial load and after sign-out reload); no
  other console errors and no 404.
- 2026-12-25 anti-slop console and copy fixes: `gofmt -l cmd internal pkg tests migrations` printed
  nothing; `go vet ./...` and `go build ./...` exited 0; `go test -count=1
  ./...` exited 0 (`tests/integration` ok, 66.7s; all unit packages ok); `cd console && npm run build`
  exited 0 (strict TypeScript + Vite, chunk size warning only); markdown link check found 0 missing
  links across 16 files; the local grep scan found 0 comment banners, 0 comment blocks over two lines and
  0 TODOs. A second scripted Chrome pass against the rebuilt console verified: draft-without-direction
  footer on login and app pages; login mode switch as `role="group"` with `aria-pressed` and no
  `role="tab"`; inline SVG favicon present; input border 3.32:1 against its background and placeholder
  CSS rule using full `muted-foreground` (computed token contrast 7.31:1 on paper, 7.63:1 on card);
  versions tab loading state, simulated 500 error state with Try again, and recovery; DAG nodes are
  `<button aria-pressed>` elements and Enter/Space select and update the inspector; highlighted select
  option has a 2px ring and secondary fill; mobile overflow 0 px on `/`, `/workflows`, `/runs`,
  `/metrics` with 44px table link heights; mobile drawer opens as a labelled modal dialog, keeps focus
  inside over 14 Tab presses, closes on Escape and restores focus to the trigger; fast runs show
  `workflow.completed` in the events tab; sign-out returns to the login screen.
- `go test -race` could not be compiled locally (`runtime/cgo`: `cc1.exe: sorry, unimplemented: 64-bit
  mode not compiled in`). Not run.

## Known deviations from a typical production deployment

- The Compose and Kubernetes examples run in development-friendly modes (Compose: `SPINDLE_ENV=development`,
  plaintext gRPC; Kubernetes/Helm: production flags with placeholder TLS secrets and demo handlers on
  workers). Both need real secrets, TLS and custom worker images before production use.
- The API applies migrations at startup. This is convenient for single-node runs; review the migration
  strategy for your production change-management process.
- The outbox publisher publishes batches and marks rows published; a crash between publish and mark can
  publish duplicates, which consumers tolerate.
- The scheduler's failure/lease/batch tuning defaults are conservative for small clusters; see
  `docs/operations.md`.
