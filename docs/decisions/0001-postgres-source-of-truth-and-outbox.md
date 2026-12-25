# ADR 0001: PostgreSQL is the source of truth; NATS is transport via an outbox

## Status
Accepted. Implemented and verified by integration tests.

## Context
Workflow engines need durable, crash-consistent state. Message brokers deliver at least once and can
drop or duplicate messages, and in-memory timers vanish on restart.

## Decision
- Every state transition is committed to PostgreSQL in a single transaction together with the
  execution events and outbox rows it implies.
- Schedulers never publish to NATS directly inside business logic. They write `outbox_events` rows in
  the same transaction; a dedicated loop publishes unpublished rows (marking `published_at`) with the
  outbox row id as `Nats-Msg-Id` and JetStream's duplicate window for deduplication.
- Workers treat NATS messages as hints: a dispatch only takes effect after `AcceptTask` succeeds in
  PostgreSQL with the right lease token and an ONLINE worker. Duplicate or stale dispatches are dropped.
- Redis is restricted to rate limiting and advisory metadata caching and must fail open.

## Consequences
- No dual-write problem: committed runs/tasks always have their intents, and broker outages only delay
  delivery until the outbox loop catches up.
- Scheduler replicas can be scaled horizontally using row locks and `SKIP LOCKED`.
- At-least-once delivery is explicit. Outbox rows may be published more than once after a crash between
  publish and marking published; consumers deduplicate by state or `Nats-Msg-Id`.
