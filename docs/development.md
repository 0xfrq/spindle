# Development guide

## Prerequisites

- Go toolchain matching `go.mod` (developed with Go 1.27.5; the code targets Go 1.23+ language features
  but the dependency set requires a recent toolchain).
- PostgreSQL 16, NATS with JetStream (2.10+), Redis 7+ (optional).
- Node 20+ (developed with Node 24) and npm for the console.
- For protobuf changes: `protoc`, `protoc-gen-go` and `protoc-gen-go-grpc`.

## Running locally

```bash
export SPINDLE_DATABASE_URL='postgres://spindle:spindle@127.0.0.1:5432/spindle?sslmode=disable'
export SPINDLE_NATS_URL='nats://127.0.0.1:4222'
export SPINDLE_REDIS_URL='redis://127.0.0.1:6379/0'
export SPINDLE_ENV=development
go run ./cmd/spindle-api            # applies migrations on start
go run ./cmd/spindle-scheduler
SPINDLE_WORKER_GRPC_ADDR=127.0.0.1:9090 go run ./cmd/spindle-worker
cd console && npm install && npm run dev
```

Outside production, `SPINDLE_JWT_SECRET` and `SPINDLE_WORKER_TOKEN` default to development values and
`SPINDLE_GRPC_INSECURE` defaults to true. Set `SPINDLE_COOKIE_SECURE=false` when using the console over
plain HTTP on localhost (the API defaults to secure cookies).

## Tests

- Unit tests: `go test ./internal/... ./pkg/...` (no external services).
- Integration tests: `go test -count=1 ./tests/integration/...` with
  `SPINDLE_TEST_DATABASE_URL` (admin URL used to create per-test databases),
  `SPINDLE_TEST_NATS_URL` and `SPINDLE_TEST_REDIS_URL`. Each test creates an isolated database, a unique
  NATS prefix/stream pair and a temporary filesystem object store, and drops them on cleanup. Tests skip
  if PostgreSQL or NATS cannot be reached; Redis failures only disable rate-limit assertions.
- Useful filters: `go test ./tests/integration -run 'TestAPI|TestWorkerStack' -v`.
- `-race` is recommended and used in CI. On Windows it requires a 64-bit C toolchain (the development
  machine used for the initial build had a 32-bit-only gcc, so the race-enabled suite was not run
  locally).

Integration test files:

- `engine_test.go`: engine state machine without workers (manual accept/report via the gRPC service or
  direct engine calls), lease expiry, deadlines, cancellation, workflow timeout, concurrency limit,
  schedules, retry-run, object offload.
- `stack_test.go`: launches the real scheduler loops, WorkerControl gRPC server and worker runtimes
  against the test environment; covers order workflows, retries, permanent failures, cooperative
  cancellation.
- `api_test.go`: real HTTP handler with auth/RBAC/refresh reuse, cookie CSRF, the full run lifecycle
  through workers, idempotency, SSE streaming and terminal stream events, cancellation/retry-run,
  schedule CRUD, tenant isolation, rate limiting and fail-open behavior.
- `examples_test.go`: registers every example definition and executes three of them end to end.

## Protobuf

The worker control contract is `api/proto/spindle/v1/worker.proto`; generated code lives in
`gen/proto/spindle/v1`. With `protoc`, `protoc-gen-go` and `protoc-gen-go-grpc` on PATH:

```bash
protoc -I api/proto \
  --go_out=gen/proto --go_opt=paths=source_relative \
  --go-grpc_out=gen/proto --go-grpc_opt=paths=source_relative \
  api/proto/spindle/v1/worker.proto
```

The module path option is configured through `go_package` in the proto file.

## Database migrations

Migrations are SQL files in `migrations/` embedded by `migrations/embed.go` and applied in lexical
order by `postgres.Migrate`, which records applied versions in `schema_migrations`. Add new files as
`000N_description.sql`; never edit an applied migration.

## Writing task handlers

Handlers implement `sdk.Handler` and are registered in a `sdk.Registry`:

```go
reg.RegisterFunc("my.task", func(ctx context.Context, tc *sdk.TaskContext, input []byte) ([]byte, error) {
    var in struct{ ID string `json:"id"` }
    if err := json.Unmarshal(input, &in); err != nil {
        return nil, sdk.Permanent("INVALID_INPUT", err.Error())
    }
    tc.Log("INFO", "processing", "id", in.ID, "key", tc.IdempotencyKey)
    // Use tc.IdempotencyKey ("<run>/<task>") to deduplicate external side effects.
    return json.Marshal(map[string]any{"ok": true})
})
```

Return `sdk.Retryable` / `sdk.Retryable(code, msg)` for transient failures and `sdk.Permanent` for
non-retryable ones. Plain errors are permanent by default. Respect `ctx` cancellation and deadlines.
The bundled `spindle-worker` binary registers the demonstration handlers in `internal/workers/demo.go`
when `SPINDLE_DEMO_HANDLERS=true`; build your own `cmd/worker` (copying the small `cmd/spindle-worker`
main) with your registry for real deployments.

## Console

`cd console && npm install`; `npm run dev` proxies `/api`, `/healthz` and `/readyz` to
`VITE_DEV_API_TARGET` (default `http://localhost:8080`). `npm run build` runs TypeScript type checking
and a Vite production build. TypeScript configuration files live in `console/tsconfigs/`.
