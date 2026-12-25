-- 0001_init.sql
-- Spindle authoritative state schema. PostgreSQL is the source of truth for
-- every workflow, task, attempt, lease, retry and scheduling decision.

-- ---------------------------------------------------------------------------
-- Identity
-- ---------------------------------------------------------------------------

CREATE TABLE users (
    id            UUID PRIMARY KEY,
    email         TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX users_email_lower_uidx ON users (lower(email));

CREATE TABLE organizations (
    id                    UUID PRIMARY KEY,
    name                  TEXT NOT NULL CHECK (name <> ''),
    slug                  TEXT NOT NULL UNIQUE CHECK (slug <> ''),
    -- Per-organization in-flight task limit enforced by the scheduler.
    max_concurrent_tasks  INT NOT NULL DEFAULT 50 CHECK (max_concurrent_tasks BETWEEN 1 AND 100000),
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE organization_members (
    organization_id UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    user_id         UUID NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    role            TEXT NOT NULL CHECK (role IN ('owner', 'admin', 'developer', 'viewer')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (organization_id, user_id)
);
CREATE INDEX organization_members_user_idx ON organization_members (user_id);

-- Rotating refresh sessions. Only the SHA-256 hash of the opaque token is stored.
CREATE TABLE refresh_tokens (
    id              UUID PRIMARY KEY,
    user_id         UUID NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    organization_id UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    family_id       UUID NOT NULL,
    token_hash      BYTEA NOT NULL UNIQUE,
    expires_at      TIMESTAMPTZ NOT NULL,
    revoked_at      TIMESTAMPTZ,
    replaced_by     UUID,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX refresh_tokens_user_idx ON refresh_tokens (user_id);
CREATE INDEX refresh_tokens_family_idx ON refresh_tokens (family_id);

-- ---------------------------------------------------------------------------
-- Workflow definitions (immutable versions)
-- ---------------------------------------------------------------------------

CREATE TABLE workflow_definitions (
    id              UUID PRIMARY KEY,
    organization_id UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    name            TEXT NOT NULL CHECK (name <> ''),
    description     TEXT NOT NULL DEFAULT '',
    created_by      UUID REFERENCES users (id) ON DELETE SET NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (organization_id, name)
);

CREATE TABLE workflow_versions (
    id                     UUID PRIMARY KEY,
    workflow_definition_id UUID NOT NULL REFERENCES workflow_definitions (id) ON DELETE CASCADE,
    version                INT NOT NULL CHECK (version >= 1),
    definition_json        JSONB NOT NULL,
    checksum               TEXT NOT NULL,
    created_by             UUID REFERENCES users (id) ON DELETE SET NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workflow_definition_id, version)
);

-- ---------------------------------------------------------------------------
-- Workers
-- ---------------------------------------------------------------------------

CREATE TABLE workers (
    id                   UUID PRIMARY KEY,
    name                 TEXT NOT NULL,
    hostname             TEXT NOT NULL DEFAULT '',
    version              TEXT NOT NULL DEFAULT '',
    supported_task_types TEXT[] NOT NULL DEFAULT '{}',
    max_concurrency      INT NOT NULL CHECK (max_concurrency BETWEEN 1 AND 10000),
    status               TEXT NOT NULL CHECK (status IN ('ONLINE', 'DRAINING', 'OFFLINE')),
    metadata             JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_heartbeat_at    TIMESTAMPTZ NOT NULL,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX workers_status_idx ON workers (status, last_heartbeat_at);

-- ---------------------------------------------------------------------------
-- Workflow runs
-- ---------------------------------------------------------------------------

CREATE TABLE workflow_runs (
    id                  UUID PRIMARY KEY,
    workflow_version_id UUID NOT NULL REFERENCES workflow_versions (id),
    organization_id     UUID NOT NULL REFERENCES organizations (id),
    schedule_id         UUID,
    status              TEXT NOT NULL CHECK (status IN (
                            'PENDING', 'RUNNING', 'COMPLETED', 'FAILED',
                            'CANCELLING', 'CANCELLED', 'TIMED_OUT')),
    input_json          JSONB NOT NULL DEFAULT '{}'::jsonb,
    input_ref           JSONB,
    output_json         JSONB,
    error_json          JSONB,
    cancel_reason       TEXT CHECK (cancel_reason IN ('user', 'timeout')),
    cancel_requested_at TIMESTAMPTZ,
    deadline_at         TIMESTAMPTZ,
    started_at          TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    created_by          UUID REFERENCES users (id) ON DELETE SET NULL,
    correlation_id      UUID NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (status <> 'CANCELLING' OR cancel_requested_at IS NOT NULL)
);
CREATE INDEX workflow_runs_org_created_idx ON workflow_runs (organization_id, created_at DESC, id DESC);
CREATE INDEX workflow_runs_org_status_idx ON workflow_runs (organization_id, status, created_at DESC);
CREATE INDEX workflow_runs_version_idx ON workflow_runs (workflow_version_id);
CREATE INDEX workflow_runs_active_idx ON workflow_runs (status) WHERE status IN ('PENDING', 'RUNNING', 'CANCELLING');
CREATE INDEX workflow_runs_deadline_idx ON workflow_runs (deadline_at) WHERE status IN ('PENDING', 'RUNNING');
CREATE INDEX workflow_runs_cancelling_idx ON workflow_runs (cancel_requested_at) WHERE status = 'CANCELLING';

-- ---------------------------------------------------------------------------
-- Task runs
-- ---------------------------------------------------------------------------

CREATE TABLE task_runs (
    id                    UUID PRIMARY KEY,
    workflow_run_id       UUID NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    organization_id       UUID NOT NULL REFERENCES organizations (id),
    task_key              TEXT NOT NULL,
    task_type             TEXT NOT NULL,
    queue                 TEXT NOT NULL DEFAULT 'default',
    status                TEXT NOT NULL CHECK (status IN (
                              'BLOCKED', 'READY', 'SCHEDULED', 'RUNNING', 'RETRY_WAIT',
                              'COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT', 'SKIPPED')),
    depends_on            TEXT[] NOT NULL DEFAULT '{}',
    dependency_count      INT NOT NULL CHECK (dependency_count >= 0),
    remaining_dependencies INT NOT NULL CHECK (remaining_dependencies >= 0
                                               AND remaining_dependencies <= dependency_count),
    attempt_count         INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    max_attempts          INT NOT NULL CHECK (max_attempts >= 1),
    next_run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    current_attempt_id    UUID,
    started_at            TIMESTAMPTZ,
    completed_at          TIMESTAMPTZ,
    output_json           JSONB,
    output_ref            JSONB,
    error_json            JSONB,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (workflow_run_id, task_key)
);
CREATE INDEX task_runs_ready_idx ON task_runs (next_run_at, created_at) WHERE status IN ('READY', 'RETRY_WAIT');
CREATE INDEX task_runs_run_idx ON task_runs (workflow_run_id, status);
CREATE INDEX task_runs_inflight_org_idx ON task_runs (organization_id) WHERE status IN ('SCHEDULED', 'RUNNING');
CREATE INDEX task_runs_inflight_version_idx ON task_runs (status, workflow_run_id) WHERE status IN ('SCHEDULED', 'RUNNING');
CREATE INDEX task_runs_depends_on_idx ON task_runs USING GIN (depends_on);
CREATE INDEX task_runs_org_completed_idx ON task_runs (organization_id, completed_at) WHERE completed_at IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Task attempts (leases + fencing)
-- ---------------------------------------------------------------------------

CREATE TABLE task_attempts (
    id                  UUID PRIMARY KEY,
    task_run_id         UUID NOT NULL REFERENCES task_runs (id) ON DELETE CASCADE,
    workflow_run_id     UUID NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    organization_id     UUID NOT NULL REFERENCES organizations (id),
    attempt_number      INT NOT NULL CHECK (attempt_number >= 1),
    task_type           TEXT NOT NULL,
    worker_id           UUID REFERENCES workers (id) ON DELETE SET NULL,
    lease_token         UUID NOT NULL,
    status              TEXT NOT NULL CHECK (status IN (
                            'CREATED', 'LEASED', 'RUNNING', 'SUCCEEDED', 'FAILED',
                            'TIMED_OUT', 'LEASE_EXPIRED', 'CANCELLED')),
    lease_expires_at    TIMESTAMPTZ NOT NULL,
    deadline_at         TIMESTAMPTZ NOT NULL,
    started_at          TIMESTAMPTZ,
    heartbeat_at        TIMESTAMPTZ,
    completed_at        TIMESTAMPTZ,
    cancel_requested_at TIMESTAMPTZ,
    output_json         JSONB,
    output_ref          JSONB,
    error_json          JSONB,
    progress            JSONB,
    log_lines           JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (task_run_id, attempt_number)
);
CREATE INDEX task_attempts_active_idx ON task_attempts (lease_expires_at, deadline_at)
    WHERE status IN ('LEASED', 'RUNNING');
CREATE INDEX task_attempts_run_idx ON task_attempts (workflow_run_id, id);
CREATE INDEX task_attempts_worker_idx ON task_attempts (worker_id, status) WHERE worker_id IS NOT NULL;
CREATE INDEX task_attempts_task_idx ON task_attempts (task_run_id, attempt_number DESC);
CREATE INDEX task_attempts_unnotified_cancel_idx ON task_attempts (worker_id)
    WHERE cancel_requested_at IS NULL AND status = 'RUNNING';

-- ---------------------------------------------------------------------------
-- Durable execution history
-- ---------------------------------------------------------------------------

CREATE TABLE execution_events (
    id              BIGSERIAL PRIMARY KEY,
    workflow_run_id UUID NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    organization_id UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    task_run_id     UUID,
    attempt_id      UUID,
    event_type      TEXT NOT NULL,
    event_payload   JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX execution_events_run_idx ON execution_events (workflow_run_id, id);
CREATE INDEX execution_events_org_time_idx ON execution_events (organization_id, occurred_at);

-- ---------------------------------------------------------------------------
-- Transactional outbox + consumer dedupe
-- ---------------------------------------------------------------------------

CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY,
    organization_id UUID,
    event_type      TEXT NOT NULL,
    aggregate_id    UUID NOT NULL,
    subject         TEXT NOT NULL,
    payload         JSONB NOT NULL,
    published_at    TIMESTAMPTZ,
    attempts        INT NOT NULL DEFAULT 0,
    last_error      TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX outbox_events_pending_idx ON outbox_events (created_at, id) WHERE published_at IS NULL;
CREATE INDEX outbox_events_aggregate_idx ON outbox_events (aggregate_id, created_at);

CREATE TABLE processed_messages (
    consumer_name TEXT NOT NULL,
    message_id    TEXT NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_name, message_id)
);

-- ---------------------------------------------------------------------------
-- Schedules
-- ---------------------------------------------------------------------------

CREATE TABLE scheduled_workflows (
    id                     UUID PRIMARY KEY,
    organization_id        UUID NOT NULL REFERENCES organizations (id) ON DELETE CASCADE,
    workflow_definition_id UUID NOT NULL REFERENCES workflow_definitions (id) ON DELETE CASCADE,
    workflow_version_id    UUID NOT NULL REFERENCES workflow_versions (id) ON DELETE CASCADE,
    name                   TEXT NOT NULL DEFAULT '',
    schedule_expression    TEXT NOT NULL,
    timezone               TEXT NOT NULL DEFAULT 'UTC',
    input_json             JSONB NOT NULL DEFAULT '{}'::jsonb,
    next_run_at            TIMESTAMPTZ NOT NULL,
    last_run_at            TIMESTAMPTZ,
    last_workflow_run_id   UUID,
    enabled                BOOLEAN NOT NULL DEFAULT TRUE,
    created_by             UUID REFERENCES users (id) ON DELETE SET NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX scheduled_workflows_due_idx ON scheduled_workflows (next_run_at) WHERE enabled;
CREATE INDEX scheduled_workflows_org_idx ON scheduled_workflows (organization_id, created_at DESC);

ALTER TABLE workflow_runs
    ADD CONSTRAINT workflow_runs_schedule_fk
    FOREIGN KEY (schedule_id) REFERENCES scheduled_workflows (id) ON DELETE SET NULL;

-- ---------------------------------------------------------------------------
-- Audit + idempotency
-- ---------------------------------------------------------------------------

CREATE TABLE audit_logs (
    id              BIGSERIAL PRIMARY KEY,
    organization_id UUID,
    actor_id        UUID,
    action          TEXT NOT NULL,
    resource_type   TEXT NOT NULL,
    resource_id     TEXT,
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    ip              TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX audit_logs_org_time_idx ON audit_logs (organization_id, created_at DESC);

CREATE TABLE idempotency_keys (
    organization_id UUID NOT NULL,
    idempotency_key TEXT NOT NULL,
    endpoint        TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    response_status INT NOT NULL,
    response_body   JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, idempotency_key, endpoint)
);
CREATE INDEX idempotency_keys_expiry_idx ON idempotency_keys (expires_at);
