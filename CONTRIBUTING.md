# Contributing to Spindle

## Development setup

1. Install Go (the repository's `go.mod` declares the toolchain version used in CI), Node 20+ and
   PostgreSQL 16, NATS with JetStream and Redis (Redis is optional).
2. Start the infrastructure and export the connection strings listed in `README.md`.
3. Run `make test-unit` and `make test-integration`. Integration tests create and drop their own
   databases, JetStream streams and object directories.
4. For console work: `cd console && npm install && npm run dev`. The Vite dev server proxies `/api`
   to `http://localhost:8080` by default (override with `VITE_DEV_API_TARGET`).

## Ground rules

- PostgreSQL is the source of truth. Never make Redis or NATS authoritative for workflow state.
- Every state transition that changes run, task or attempt state must happen in one database
  transaction that also records execution events and outbox rows where applicable. Keep the lock order
  `workflow_run -> task_run -> task_attempt`.
- Fencing checks (lease token, worker id, current attempt id) must stay in `ReportResult`; do not add
  paths that update attempts without them.
- No placeholder implementations, fake data or fabricated numbers. If something is not verified, say so
  in `docs/IMPLEMENTATION_STATUS.md`.
- Task handlers must be idempotent using `TaskContext.IdempotencyKey`: Spindle guarantees at-least-once
  execution, not exactly-once external side effects.
- SQL must be parameterized. Never build queries with string-concatenated values.

## Before opening a pull request

- `gofmt -l cmd internal pkg tests migrations` prints nothing.
- `go vet ./...` and `go build ./...` pass.
- `go test -count=1 ./...` passes with the integration environment variables set (and `-race` on a
  machine with a working C toolchain).
- `cd console && npm run build` passes when console code changed.
- Update `api/openapi/openapi.yaml`, the relevant docs and `docs/IMPLEMENTATION_STATUS.md` when
  behavior changes.

## Commit style

Use short imperative subjects (`engine: expire leases on worker heartbeat loss`) and describe the
verification you ran in the body.
