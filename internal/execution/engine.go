package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
	"github.com/spindle-workflow/spindle/internal/platform/postgres"
	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// Config holds execution engine tuning parameters.
type Config struct {
	NATSPrefix        string
	PayloadThreshold  int
	MaxLogLines       int
	LeaseTTL          time.Duration
	CancelGracePeriod time.Duration
	WorkerStaleAfter  time.Duration
	MaxRunInputBytes  int64
	DefaultTaskQueue  string
}

// Engine is the authoritative execution state machine.
type Engine struct {
	pool    *pgxpool.Pool
	wf      *workflows.Service
	store   storage.Store
	metrics *observability.Metrics
	logger  *slog.Logger
	cfg     Config

	rngMu sync.Mutex
	rng   *rand.Rand
}

// NewEngine constructs the execution engine.
func NewEngine(pool *pgxpool.Pool, wf *workflows.Service, store storage.Store, metrics *observability.Metrics, logger *slog.Logger, cfg Config) *Engine {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg.MaxLogLines <= 0 {
		cfg.MaxLogLines = 500
	}
	if cfg.DefaultTaskQueue == "" {
		cfg.DefaultTaskQueue = "default"
	}
	return &Engine{
		pool: pool, wf: wf, store: store, metrics: metrics, logger: logger, cfg: cfg,
		rng: rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Float64 implements retries.RandFloat64 behind a mutex so jitter is safe
// under concurrent reconciliation.
func (e *Engine) Float64() float64 {
	e.rngMu.Lock()
	defer e.rngMu.Unlock()
	return e.rng.Float64()
}

// SeedRand makes jitter deterministic (tests).
func (e *Engine) SeedRand(seed int64) {
	e.rngMu.Lock()
	defer e.rngMu.Unlock()
	e.rng = rand.New(rand.NewSource(seed))
}

// Config returns a copy of the engine configuration.
func (e *Engine) Config() Config { return e.cfg }

// Pool exposes the underlying connection pool for read-only queries owned by
// adjacent packages (worker registration, scheduler gauges, health probes).
func (e *Engine) Pool() *pgxpool.Pool { return e.pool }

// querier is satisfied by both *pgxpool.Pool and pgx.Tx.
type querier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// WithTx runs fn in a transaction.
func (e *Engine) WithTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return postgres.WithTx(ctx, e.pool, fn)
}

func dbNow(ctx context.Context, q querier) (time.Time, error) {
	var now time.Time
	if err := q.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read database time: %w", err)
	}
	return now, nil
}

func marshalJSON(v any) []byte {
	if v == nil {
		return []byte("{}")
	}
	if raw, ok := v.(json.RawMessage); ok {
		if len(raw) == 0 {
			return []byte("{}")
		}
		return raw
	}
	b, err := json.Marshal(v)
	if err != nil {
		return []byte("{}")
	}
	return b
}

func parseRef(raw []byte) *storage.ObjectRef {
	if len(raw) == 0 {
		return nil
	}
	var ref storage.ObjectRef
	if err := json.Unmarshal(raw, &ref); err != nil || ref.Key == "" {
		return nil
	}
	return &ref
}

func refJSON(ref *storage.ObjectRef) []byte {
	if ref == nil {
		return nil
	}
	b, _ := json.Marshal(ref)
	return b
}

// eventRow is an execution_events insert.
type eventRow struct {
	RunID     uuid.UUID
	OrgID     uuid.UUID
	TaskRunID *uuid.UUID
	AttemptID *uuid.UUID
	Type      string
	Payload   any
}

func (e *Engine) insertEvent(ctx context.Context, q querier, ev eventRow) error {
	_, err := q.Exec(ctx,
		`INSERT INTO execution_events (workflow_run_id, organization_id, task_run_id, attempt_id, event_type, event_payload)
		 VALUES ($1,$2,$3,$4,$5,$6)`,
		ev.RunID, ev.OrgID, ev.TaskRunID, ev.AttemptID, ev.Type, marshalJSON(ev.Payload))
	if err != nil {
		return fmt.Errorf("insert execution event %s: %w", ev.Type, err)
	}
	return nil
}

type eventRefs struct {
	runID uuid.UUID
	orgID uuid.UUID
	corr  uuid.UUID
}

// enqueueEvent writes a lifecycle event to the transactional outbox. The
// outbox row commits atomically with the state transition; the publisher
// forwards it to JetStream afterwards.
func (e *Engine) enqueueEvent(ctx context.Context, q querier, refs eventRefs, eventType string, taskRunID, attemptID *uuid.UUID, data any) error {
	id := uuid.New()
	env := events.Envelope{
		Version:        events.EnvelopeVersion,
		ID:             id.String(),
		Type:           eventType,
		OccurredAt:     time.Now().UTC(),
		OrganizationID: &refs.orgID,
		WorkflowRunID:  &refs.runID,
		TaskRunID:      taskRunID,
		AttemptID:      attemptID,
		CorrelationID:  &refs.corr,
		Data:           json.RawMessage(marshalJSON(data)),
	}
	body, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal outbox envelope: %w", err)
	}
	subject := events.Subject(e.cfg.NATSPrefix, eventType)
	_, err = q.Exec(ctx,
		`INSERT INTO outbox_events (id, organization_id, event_type, aggregate_id, subject, payload)
		 VALUES ($1,$2,$3,$4,$5,$6)`,
		id, refs.orgID, eventType, refs.runID, subject, body)
	if err != nil {
		return fmt.Errorf("insert outbox event %s: %w", eventType, err)
	}
	return nil
}

// dbtx is implemented by *pgxpool.Pool and pgx.Tx.
type dbtx interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func rawOrNil(b []byte) json.RawMessage {
	if b == nil {
		return nil
	}
	return json.RawMessage(b)
}

// TruncateLogs bounds captured handler logs to the newest max lines.
func TruncateLogs(lines []LogLine, max int) []LogLine {
	if max <= 0 || len(lines) <= max {
		return lines
	}
	return lines[len(lines)-max:]
}

// composeRunOutput builds the workflow output document: an object keyed by
// task key. Offloaded task outputs are represented by their object reference.
func composeRunOutput(ctx context.Context, tx pgx.Tx, runID uuid.UUID) (json.RawMessage, error) {
	rows, err := tx.Query(ctx, `
		SELECT task_key, output_json, output_ref FROM task_runs
		WHERE workflow_run_id = $1 AND status = 'COMPLETED' ORDER BY task_key`, runID)
	if err != nil {
		return nil, fmt.Errorf("load completed task outputs: %w", err)
	}
	defer rows.Close()
	out := map[string]json.RawMessage{}
	for rows.Next() {
		var key string
		var outJSON, outRef []byte
		if err := rows.Scan(&key, &outJSON, &outRef); err != nil {
			return nil, err
		}
		switch {
		case len(outRef) > 0:
			out[key] = json.RawMessage(outRef)
		case len(outJSON) > 0:
			out[key] = json.RawMessage(outJSON)
		default:
			out[key] = json.RawMessage("null")
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return json.Marshal(out)
}

func loadDefinition(ctx context.Context, q rowQuerier, versionID uuid.UUID) (*workflows.Definition, error) {
	var raw []byte
	if err := q.QueryRow(ctx, `SELECT definition_json FROM workflow_versions WHERE id = $1`, versionID).Scan(&raw); err != nil {
		return nil, fmt.Errorf("load workflow definition: %w", err)
	}
	return workflows.UnmarshalDefinition(raw)
}

// loadRunInput resolves the run input from inline JSON or object storage.
func (e *Engine) loadRunInput(ctx context.Context, run *runState) (json.RawMessage, error) {
	if run.InputRef == nil {
		if len(run.InputJSON) == 0 {
			return json.RawMessage("{}"), nil
		}
		return json.RawMessage(run.InputJSON), nil
	}
	if e.store == nil {
		return nil, fmt.Errorf("run input is stored as object %q but no storage backend is configured", run.InputRef.Key)
	}
	data, err := e.store.Get(ctx, *run.InputRef)
	if err != nil {
		return nil, fmt.Errorf("load run input object: %w", err)
	}
	return data, nil
}

// enqueueDispatch inserts the task dispatch message into the transactional
// outbox. The message ID is the outbox row ID, so broker-side de-duplication
// and republishing share one identity.
func (e *Engine) enqueueDispatch(ctx context.Context, tx pgx.Tx, now time.Time, msg *events.DispatchMessage) error {
	id := uuid.NewString()
	msg.MessageID = id
	msg.Version = events.EnvelopeVersion
	msg.CreatedAt = now
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal dispatch message: %w", err)
	}
	subject := events.TaskReadySubject(e.cfg.NATSPrefix, msg.TaskType)
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox_events (id, organization_id, event_type, aggregate_id, subject, payload, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		id, msg.OrganizationID, events.TaskDispatched, msg.TaskRunID, subject, payload, now); err != nil {
		return fmt.Errorf("insert dispatch outbox event: %w", err)
	}
	return nil
}

// runState is the mutable row representation loaded under FOR UPDATE.
type runState struct {
	ID                uuid.UUID
	OrganizationID    uuid.UUID
	WorkflowVersionID uuid.UUID
	Status            string
	InputJSON         []byte
	InputRef          *storage.ObjectRef
	CancelReason      *string
	CancelRequestedAt *time.Time
	DeadlineAt        *time.Time
	StartedAt         *time.Time
	CorrelationID     uuid.UUID
}

func scanRunState(row pgx.Row) (*runState, error) {
	r := &runState{}
	var inputRefRaw []byte
	if err := row.Scan(&r.ID, &r.OrganizationID, &r.WorkflowVersionID, &r.Status, &r.InputJSON, &inputRefRaw,
		&r.CancelReason, &r.CancelRequestedAt, &r.DeadlineAt, &r.StartedAt, &r.CorrelationID); err != nil {
		return nil, err
	}
	r.InputRef = parseRef(inputRefRaw)
	return r, nil
}

const lockRunSQL = `
SELECT id, organization_id, workflow_version_id, status, input_json, input_ref,
       cancel_reason, cancel_requested_at, deadline_at, started_at, correlation_id
FROM workflow_runs WHERE id = $1 FOR UPDATE`

func lockRun(ctx context.Context, tx pgx.Tx, runID uuid.UUID) (*runState, error) {
	r, err := scanRunState(tx.QueryRow(ctx, lockRunSQL, runID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock workflow run: %w", err)
	}
	return r, nil
}

// taskState is the mutable task row loaded under FOR UPDATE.
type taskState struct {
	ID                    uuid.UUID
	WorkflowRunID         uuid.UUID
	OrganizationID        uuid.UUID
	TaskKey               string
	TaskType              string
	Queue                 string
	Status                string
	DependsOn             []string
	DependencyCount       int
	RemainingDependencies int
	AttemptCount          int
	MaxAttempts           int
	NextRunAt             time.Time
	CurrentAttemptID      *uuid.UUID
	StartedAt             *time.Time
	CompletedAt           *time.Time
	OutputJSON            []byte
	OutputRef             *storage.ObjectRef
	ErrorJSON             []byte
}

func scanTaskState(row pgx.Row) (*taskState, error) {
	t := &taskState{}
	var outRefRaw []byte
	if err := row.Scan(&t.ID, &t.WorkflowRunID, &t.OrganizationID, &t.TaskKey, &t.TaskType, &t.Queue, &t.Status,
		&t.DependsOn, &t.DependencyCount, &t.RemainingDependencies, &t.AttemptCount, &t.MaxAttempts, &t.NextRunAt,
		&t.CurrentAttemptID, &t.StartedAt, &t.CompletedAt, &t.OutputJSON, &outRefRaw, &t.ErrorJSON); err != nil {
		return nil, err
	}
	t.OutputRef = parseRef(outRefRaw)
	return t, nil
}

const taskColumns = `id, workflow_run_id, organization_id, task_key, task_type, queue, status,
       depends_on, dependency_count, remaining_dependencies, attempt_count, max_attempts, next_run_at,
       current_attempt_id, started_at, completed_at, output_json, output_ref, error_json`

func lockTask(ctx context.Context, tx pgx.Tx, taskID uuid.UUID) (*taskState, error) {
	t, err := scanTaskState(tx.QueryRow(ctx, `SELECT `+taskColumns+` FROM task_runs WHERE id = $1 FOR UPDATE`, taskID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock task run: %w", err)
	}
	return t, nil
}

// attemptState is the mutable attempt row loaded under FOR UPDATE.
type attemptState struct {
	ID                uuid.UUID
	TaskRunID         uuid.UUID
	WorkflowRunID     uuid.UUID
	OrganizationID    uuid.UUID
	AttemptNumber     int
	TaskType          string
	WorkerID          *uuid.UUID
	LeaseToken        uuid.UUID
	Status            string
	LeaseExpiresAt    time.Time
	DeadlineAt        time.Time
	StartedAt         *time.Time
	HeartbeatAt       *time.Time
	CompletedAt       *time.Time
	CancelRequestedAt *time.Time
	ErrorJSON         []byte
}

const attemptColumns = `id, task_run_id, workflow_run_id, organization_id, attempt_number, task_type, worker_id,
       lease_token, status, lease_expires_at, deadline_at, started_at, heartbeat_at, completed_at, cancel_requested_at, error_json`

func scanAttemptState(row pgx.Row) (*attemptState, error) {
	a := &attemptState{}
	if err := row.Scan(&a.ID, &a.TaskRunID, &a.WorkflowRunID, &a.OrganizationID, &a.AttemptNumber, &a.TaskType,
		&a.WorkerID, &a.LeaseToken, &a.Status, &a.LeaseExpiresAt, &a.DeadlineAt, &a.StartedAt, &a.HeartbeatAt,
		&a.CompletedAt, &a.CancelRequestedAt, &a.ErrorJSON); err != nil {
		return nil, err
	}
	return a, nil
}

func lockAttempt(ctx context.Context, tx pgx.Tx, attemptID uuid.UUID) (*attemptState, error) {
	a, err := scanAttemptState(tx.QueryRow(ctx, `SELECT `+attemptColumns+` FROM task_attempts WHERE id = $1 FOR UPDATE`, attemptID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAttemptNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock task attempt: %w", err)
	}
	return a, nil
}

// attemptLocate resolves the run and task of an attempt without locking.
type attemptLocate struct {
	WorkflowRunID     uuid.UUID
	TaskRunID         uuid.UUID
	WorkflowVersionID uuid.UUID
}

func locateAttempt(ctx context.Context, q querier, attemptID uuid.UUID) (*attemptLocate, error) {
	loc := &attemptLocate{}
	err := q.QueryRow(ctx, `
		SELECT a.workflow_run_id, a.task_run_id, r.workflow_version_id
		FROM task_attempts a JOIN workflow_runs r ON r.id = a.workflow_run_id
		WHERE a.id = $1`, attemptID).Scan(&loc.WorkflowRunID, &loc.TaskRunID, &loc.WorkflowVersionID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrAttemptNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("locate attempt: %w", err)
	}
	return loc, nil
}

// definitionForVersion loads the immutable workflow definition for a version.
func (e *Engine) definitionForVersion(ctx context.Context, versionID uuid.UUID) (*workflows.Definition, error) {
	v, err := e.wf.GetVersionByIDCached(ctx, versionID)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrRunWorkflowFailed, err)
	}
	return &v.Definition, nil
}

// workflowNameForVersion resolves the workflow name used for terminal metrics.
func (e *Engine) workflowNameForVersion(ctx context.Context, q querier, versionID uuid.UUID) string {
	var name string
	if err := q.QueryRow(ctx, `
		SELECT d.name FROM workflow_versions v JOIN workflow_definitions d ON d.id = v.workflow_definition_id
		WHERE v.id = $1`, versionID).Scan(&name); err != nil {
		return "unknown"
	}
	return name
}

func (e *Engine) observeRunTerminal(name, status string, startedAt *time.Time, completedAt time.Time) {
	if e.metrics == nil {
		return
	}
	e.metrics.WorkflowRunsTotal.WithLabelValues(name, status).Inc()
	if startedAt != nil && !completedAt.Before(*startedAt) {
		e.metrics.WorkflowDurationSeconds.WithLabelValues(name).Observe(completedAt.Sub(*startedAt).Seconds())
	}
}

func (e *Engine) observeTaskTerminal(taskType, status string, startedAt *time.Time, completedAt time.Time) {
	if e.metrics == nil {
		return
	}
	e.metrics.TaskRunsTotal.WithLabelValues(taskType, status).Inc()
	if status == TaskCompleted && startedAt != nil && !completedAt.Before(*startedAt) {
		e.metrics.TaskDurationSeconds.WithLabelValues(taskType).Observe(completedAt.Sub(*startedAt).Seconds())
	}
}

// CreateRunParams describes a new workflow run request.
type CreateRunParams struct {
	OrganizationID uuid.UUID
	WorkflowID     uuid.UUID
	Version        int // 0 selects the latest version
	Input          json.RawMessage
	ActorID        *uuid.UUID
	ScheduleID     *uuid.UUID
	CorrelationID  uuid.UUID
}

// CreateRun validates the input, resolves the requested workflow version and
// durably inserts a PENDING run with all task runs BLOCKED. No task is ever
// executed in the API process; the scheduler promotes and dispatches tasks.
func (e *Engine) legacyCreateRun(ctx context.Context, p CreateRunParams) (*RunDetail, error) {
	version, err := e.wf.GetVersion(ctx, p.OrganizationID, p.WorkflowID, p.Version)
	if err != nil {
		return nil, err
	}
	def := &version.Definition
	prepared, err := workflows.ValidateAndPrepareRunInput(def, p.Input, int(e.cfg.MaxRunInputBytes))
	if err != nil {
		return nil, err
	}
	order, err := workflows.TopologicalSort(def)
	if err != nil {
		return nil, fmt.Errorf("workflow definition is not runnable: %w", err)
	}

	runID := uuid.New()
	correlationID := p.CorrelationID
	if correlationID == uuid.Nil {
		correlationID = uuid.New()
	}

	inputJSON := []byte(prepared)
	var inputRef *storage.ObjectRef
	if e.store != nil && e.cfg.PayloadThreshold > 0 && len(inputJSON) > e.cfg.PayloadThreshold {
		ref, perr := e.store.Put(ctx, fmt.Sprintf("runs/%s/%s/input.json", p.OrganizationID, runID), inputJSON, "application/json")
		if perr != nil {
			return nil, fmt.Errorf("offload run input: %w", perr)
		}
		inputRef = &ref
		inputJSON = []byte(`{}`)
	}

	err = postgres.WithTx(ctx, e.pool, func(tx pgx.Tx) error {
		now, nerr := dbNow(ctx, tx)
		if nerr != nil {
			return nerr
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO workflow_runs (id, workflow_version_id, organization_id, schedule_id, status, input_json, input_ref,
			                           created_by, correlation_id)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
			runID, version.ID, p.OrganizationID, p.ScheduleID, RunPending, inputJSON, refJSON(inputRef), p.ActorID, correlationID); err != nil {
			return fmt.Errorf("insert workflow run: %w", err)
		}
		for _, key := range order {
			t := def.Tasks[key]
			deps := t.DependsOn
			if deps == nil {
				deps = []string{}
			}
			taskID := uuid.New()
			if _, err := tx.Exec(ctx, `
				INSERT INTO task_runs (id, workflow_run_id, organization_id, task_key, task_type, queue, status,
				                       depends_on, dependency_count, remaining_dependencies, attempt_count, max_attempts, next_run_at)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9,0,$10,$11)`,
				taskID, runID, p.OrganizationID, key, t.Type, t.Queue, TaskBlocked, deps, len(deps), t.Policy().MaxAttempts,
				now.Add(t.Delay.Std())); err != nil {
				return fmt.Errorf("insert task run %s: %w", key, err)
			}
		}
		refs := eventRefs{runID: runID, orgID: p.OrganizationID, corr: correlationID}
		if err := e.insertEvent(ctx, tx, eventRow{RunID: runID, OrgID: p.OrganizationID, Type: "workflow.run_created", Payload: map[string]any{
			"workflow_id": version.WorkflowDefinitionID, "workflow_name": def.Name, "workflow_version": def.Version, "task_count": len(def.Tasks),
		}}); err != nil {
			return err
		}
		return e.enqueueEvent(ctx, tx, refs, events.WorkflowCreated, nil, nil, map[string]any{
			"run_id": runID, "workflow_id": version.WorkflowDefinitionID, "workflow_name": def.Name, "workflow_version": def.Version,
		})
	})
	if err != nil {
		return nil, err
	}
	return e.GetRun(ctx, p.OrganizationID, runID)
}

// StartPendingRuns promotes up to limit PENDING runs to RUNNING. Root tasks
// (no dependencies) become READY. Runs are claimed with FOR UPDATE SKIP LOCKED
// so any number of schedulers can run this concurrently.
func (e *Engine) StartPendingRuns(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 50
	}
	started := 0
	for started < limit {
		didStart := false
		err := postgres.WithTx(ctx, e.pool, func(tx pgx.Tx) error {
			var runID uuid.UUID
			err := tx.QueryRow(ctx, `
				SELECT id FROM workflow_runs
				WHERE status = 'PENDING'
				ORDER BY created_at, id
				LIMIT 1
				FOR UPDATE SKIP LOCKED`).Scan(&runID)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("select pending run: %w", err)
			}
			run, err := lockRun(ctx, tx, runID)
			if err != nil {
				return err
			}
			if run.Status != RunPending {
				return nil
			}
			now, err := dbNow(ctx, tx)
			if err != nil {
				return err
			}
			def, err := e.definitionForVersion(ctx, run.WorkflowVersionID)
			if err != nil {
				return err
			}
			deadline := now.Add(def.Timeout.Std())
			if _, err := tx.Exec(ctx, `
				UPDATE workflow_runs SET status = 'RUNNING', started_at = $2, deadline_at = $3, updated_at = $2
				WHERE id = $1 AND status = 'PENDING'`, run.ID, now, deadline); err != nil {
				return fmt.Errorf("start run: %w", err)
			}
			rows, err := tx.Query(ctx, `
				UPDATE task_runs SET status = 'READY', updated_at = $2
				WHERE workflow_run_id = $1 AND status = 'BLOCKED' AND remaining_dependencies = 0
				RETURNING id, task_key`, run.ID, now)
			if err != nil {
				return fmt.Errorf("promote root tasks: %w", err)
			}
			type readyTask struct {
				id  uuid.UUID
				key string
			}
			var ready []readyTask
			for rows.Next() {
				var t readyTask
				if err := rows.Scan(&t.id, &t.key); err != nil {
					rows.Close()
					return err
				}
				ready = append(ready, t)
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
			refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}
			for _, t := range ready {
				id := t.id
				if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &id, Type: "task.ready", Payload: map[string]any{"task_key": t.key}}); err != nil {
					return err
				}
			}
			if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, Type: "workflow.started", Payload: map[string]any{
				"run_id": run.ID, "deadline_at": deadline, "initial_ready_tasks": len(ready),
			}}); err != nil {
				return err
			}
			if err := e.enqueueEvent(ctx, tx, refs, events.WorkflowStarted, nil, nil, map[string]any{
				"run_id": run.ID, "workflow_version_id": run.WorkflowVersionID, "deadline_at": deadline,
			}); err != nil {
				return err
			}
			didStart = true
			return nil
		})
		if err != nil {
			return started, err
		}
		if !didStart {
			break
		}
		started++
	}
	return started, nil
}
