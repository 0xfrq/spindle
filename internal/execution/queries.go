package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/spindle-workflow/spindle/internal/platform/postgres"
	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

const runSelectSQL = `
SELECT r.id, r.organization_id, v.workflow_definition_id, v.id, d.name, v.version, r.status,
       r.input_json, r.input_ref, r.output_json, r.output_ref, r.error_json, r.cancel_reason, r.cancel_requested_at,
       r.deadline_at, r.started_at, r.completed_at, r.schedule_id, r.correlation_id, r.created_at, r.updated_at
FROM workflow_runs r
JOIN workflow_versions v ON v.id = r.workflow_version_id
JOIN workflow_definitions d ON d.id = v.workflow_definition_id`

func scanWorkflowRun(row pgx.Row) (*WorkflowRun, error) {
	w := &WorkflowRun{}
	var inputJSON, inputRef, outputJSON, outputRef, errJSON []byte
	err := row.Scan(&w.ID, &w.OrganizationID, &w.WorkflowID, &w.WorkflowVersionID, &w.WorkflowName, &w.WorkflowVersion, &w.Status,
		&inputJSON, &inputRef, &outputJSON, &outputRef, &errJSON, &w.CancelReason, &w.CancelRequestedAt,
		&w.DeadlineAt, &w.StartedAt, &w.CompletedAt, &w.ScheduleID, &w.CorrelationID, &w.CreatedAt, &w.UpdatedAt)
	if err != nil {
		return nil, err
	}
	w.Input = rawOrNil(inputJSON)
	w.InputRef = parseRef(inputRef)
	w.Output = rawOrNil(outputJSON)
	w.OutputRef = parseRef(outputRef)
	w.Error = rawOrNil(errJSON)
	return w, nil
}

// GetRun loads the full detail of a workflow run owned by orgID: run, task
// runs with attempts, the immutable definition, and a derived task summary.
func (e *Engine) GetRun(ctx context.Context, orgID, runID uuid.UUID) (*RunDetail, error) {
	run, err := scanWorkflowRun(e.pool.QueryRow(ctx, runSelectSQL+` WHERE r.organization_id = $1 AND r.id = $2`, orgID, runID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("load workflow run: %w", err)
	}
	var defRaw []byte
	if err := e.pool.QueryRow(ctx, `SELECT definition_json FROM workflow_versions WHERE id = $1`, run.WorkflowVersionID).Scan(&defRaw); err != nil {
		return nil, fmt.Errorf("load run definition: %w", err)
	}
	def, err := workflows.UnmarshalDefinition(defRaw)
	if err != nil {
		return nil, err
	}

	rows, err := e.pool.Query(ctx, `
		SELECT id, workflow_run_id, task_key, task_type, queue, status, depends_on, dependency_count, remaining_dependencies,
		       attempt_count, max_attempts, current_attempt_id, next_run_at, started_at, completed_at, output_json, output_ref,
		       error_json, created_at, updated_at
		FROM task_runs WHERE workflow_run_id = $1 ORDER BY created_at, task_key`, run.ID)
	if err != nil {
		return nil, fmt.Errorf("load task runs: %w", err)
	}
	tasks := []TaskDetail{}
	index := map[uuid.UUID]int{}
	summary := RunSummary{}
	for rows.Next() {
		td := TaskDetail{}
		var outJSON, outRef, errJSON []byte
		if err := rows.Scan(&td.ID, &td.WorkflowRunID, &td.TaskKey, &td.TaskType, &td.Queue, &td.Status, &td.DependsOn,
			&td.DependencyCount, &td.RemainingDependencies, &td.AttemptCount, &td.MaxAttempts, &td.CurrentAttemptID, &td.NextRunAt,
			&td.StartedAt, &td.CompletedAt, &outJSON, &outRef, &errJSON, &td.CreatedAt, &td.UpdatedAt); err != nil {
			rows.Close()
			return nil, err
		}
		td.Output = rawOrNil(outJSON)
		td.OutputRef = parseRef(outRef)
		td.Error = rawOrNil(errJSON)
		if td.DependsOn == nil {
			td.DependsOn = []string{}
		}
		td.Attempts = []Attempt{}
		if tdef, ok := def.Tasks[td.TaskKey]; ok {
			td.Definition = TaskDefinition{
				Type: tdef.Type, DependsOn: nonNilStrings(tdef.DependsOn), Timeout: tdef.Timeout.String(), Queue: tdef.Queue,
			}
			td.Definition.Retry.MaxAttempts = tdef.Retry.MaxAttempts
			td.Definition.Retry.InitialDelay = tdef.Retry.InitialDelay.String()
			td.Definition.Retry.MaxDelay = tdef.Retry.MaxDelay.String()
			td.Definition.Retry.Multiplier = tdef.Retry.Multiplier
			td.Definition.Retry.Jitter = tdef.Retry.Jitter
		}
		summary.TotalTasks++
		switch td.Status {
		case TaskCompleted:
			summary.CompletedTasks++
		case TaskFailed, TaskTimedOut:
			summary.FailedTasks++
		case TaskBlocked:
			summary.BlockedTasks++
		case TaskReady, TaskRetryWait, TaskScheduled, TaskRunning:
			summary.ActiveTasks++
		}
		index[td.ID] = len(tasks)
		tasks = append(tasks, td)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	arows, err := e.pool.Query(ctx, `
		SELECT id, task_run_id, attempt_number, task_type, worker_id, status, lease_expires_at, deadline_at, started_at,
		       heartbeat_at, completed_at, cancel_requested_at, error_json, output_json, output_ref, progress,
		       jsonb_array_length(log_lines), created_at, updated_at
		FROM task_attempts WHERE workflow_run_id = $1 ORDER BY task_run_id, attempt_number`, run.ID)
	if err != nil {
		return nil, fmt.Errorf("load task attempts: %w", err)
	}
	for arows.Next() {
		var a Attempt
		var errJSON, outJSON, outRef, progress []byte
		if err := arows.Scan(&a.ID, &a.TaskRunID, &a.AttemptNumber, &a.TaskType, &a.WorkerID, &a.Status, &a.LeaseExpiresAt,
			&a.DeadlineAt, &a.StartedAt, &a.HeartbeatAt, &a.CompletedAt, &a.CancelRequestedAt, &errJSON, &outJSON, &outRef,
			&progress, &a.LogCount, &a.CreatedAt, &a.UpdatedAt); err != nil {
			arows.Close()
			return nil, err
		}
		a.Error = rawOrNil(errJSON)
		a.Output = rawOrNil(outJSON)
		a.OutputRef = parseRef(outRef)
		a.Progress = rawOrNil(progress)
		if i, ok := index[a.TaskRunID]; ok {
			tasks[i].Attempts = append(tasks[i].Attempts, a)
		}
	}
	arows.Close()
	if err := arows.Err(); err != nil {
		return nil, err
	}

	detail := &RunDetail{
		Run: *run,
		Workflow: RunWorkflow{
			ID: run.WorkflowID, Name: run.WorkflowName, Version: run.WorkflowVersion,
			Description: def.Description, Timeout: def.Timeout.String(),
		},
		Tasks:      tasks,
		Summary:    summary,
		Definition: def,
	}
	return detail, nil
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// ListRuns lists workflow runs in the organization newest first with keyset
// pagination and optional workflow/status filters.
func (e *Engine) ListRuns(ctx context.Context, orgID uuid.UUID, f RunFilter) ([]WorkflowRun, string, error) {
	limit := f.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	var (
		conds = []string{"r.organization_id = $1"}
		args  = []any{orgID}
	)
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	if f.WorkflowID != nil {
		conds = append(conds, "v.workflow_definition_id = "+addArg(*f.WorkflowID))
	}
	if f.Status != "" {
		conds = append(conds, "r.status = "+addArg(f.Status))
	}
	if f.Cursor != "" {
		t, id, err := postgres.DecodeCursor(f.Cursor)
		if err != nil {
			return nil, "", err
		}
		conds = append(conds, fmt.Sprintf("(r.created_at, r.id) < (%s, %s)", addArg(t), addArg(id)))
	}
	limitArg := addArg(limit + 1)
	q := runSelectSQL + " WHERE " + strings.Join(conds, " AND ") + " ORDER BY r.created_at DESC, r.id DESC LIMIT " + limitArg
	rows, err := e.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, "", fmt.Errorf("list workflow runs: %w", err)
	}
	defer rows.Close()
	out := []WorkflowRun{}
	for rows.Next() {
		w, err := scanWorkflowRun(rows)
		if err != nil {
			return nil, "", err
		}
		out = append(out, *w)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if len(out) > limit {
		last := out[limit-1]
		next = postgres.EncodeCursor(last.CreatedAt, last.ID)
		out = out[:limit]
	}
	return out, next, nil
}

// ListEvents returns durable execution history for a run in ascending ID
// order, starting after afterID. The caller pages by passing the last event ID.
func (e *Engine) ListEvents(ctx context.Context, orgID, runID uuid.UUID, afterID int64, limit int) ([]Event, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	var exists bool
	if err := e.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM workflow_runs WHERE id = $1 AND organization_id = $2)`, runID, orgID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check workflow run: %w", err)
	}
	if !exists {
		return nil, ErrRunNotFound
	}
	rows, err := e.pool.Query(ctx, `
		SELECT id, workflow_run_id, task_run_id, attempt_id, event_type, event_payload, occurred_at
		FROM execution_events
		WHERE workflow_run_id = $1 AND organization_id = $2 AND id > $3
		ORDER BY id ASC
		LIMIT $4`, runID, orgID, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list execution events: %w", err)
	}
	defer rows.Close()
	out := []Event{}
	for rows.Next() {
		ev := Event{}
		var payload []byte
		if err := rows.Scan(&ev.ID, &ev.RunID, &ev.TaskRunID, &ev.AttemptID, &ev.Type, &payload, &ev.OccurredAt); err != nil {
			return nil, err
		}
		ev.Payload = rawOrNil(payload)
		out = append(out, ev)
	}
	return out, rows.Err()
}

// ListLogs returns captured handler log lines grouped per attempt for a run.
func (e *Engine) ListLogs(ctx context.Context, orgID, runID uuid.UUID) ([]TaskLogs, error) {
	var exists bool
	if err := e.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM workflow_runs WHERE id = $1 AND organization_id = $2)`, runID, orgID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check workflow run: %w", err)
	}
	if !exists {
		return nil, ErrRunNotFound
	}
	rows, err := e.pool.Query(ctx, `
		SELECT a.task_run_id, t.task_key, a.id, a.attempt_number, a.log_lines
		FROM task_attempts a
		JOIN task_runs t ON t.id = a.task_run_id
		JOIN workflow_runs r ON r.id = a.workflow_run_id
		WHERE a.workflow_run_id = $1 AND r.organization_id = $2 AND jsonb_array_length(a.log_lines) > 0
		ORDER BY t.task_key, a.attempt_number`, runID, orgID)
	if err != nil {
		return nil, fmt.Errorf("list task logs: %w", err)
	}
	defer rows.Close()
	out := []TaskLogs{}
	for rows.Next() {
		var tl TaskLogs
		var raw []byte
		if err := rows.Scan(&tl.TaskRunID, &tl.TaskKey, &tl.AttemptID, &tl.AttemptNumber, &raw); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(raw, &tl.Lines)
		if tl.Lines == nil {
			tl.Lines = []LogLine{}
		}
		out = append(out, tl)
	}
	return out, rows.Err()
}

// Worker is the API-facing view of a registered worker.
type Worker struct {
	ID                 uuid.UUID       `json:"id"`
	Name               string          `json:"name"`
	Hostname           string          `json:"hostname"`
	Version            string          `json:"version"`
	SupportedTaskTypes []string        `json:"supported_task_types"`
	MaxConcurrency     int             `json:"max_concurrency"`
	Status             string          `json:"status"`
	Stale              bool            `json:"stale"`
	ActiveTasks        int             `json:"active_tasks"`
	LastHeartbeatAt    time.Time       `json:"last_heartbeat_at"`
	Metadata           json.RawMessage `json:"metadata"`
	CreatedAt          time.Time       `json:"created_at"`
	UpdatedAt          time.Time       `json:"updated_at"`
}

type workerRow struct {
	worker Worker
	raw    string
	stale  bool
}

const workerSelectSQL = `
SELECT w.id, w.name, w.hostname, w.version, w.supported_task_types, w.max_concurrency, w.status,
       w.last_heartbeat_at, w.metadata, w.created_at, w.updated_at,
       (SELECT count(*) FROM task_attempts a WHERE a.worker_id = w.id AND a.status = 'RUNNING') AS active_tasks,
       (w.last_heartbeat_at < now() - ($1::bigint * interval '1 microsecond')) AS stale
FROM workers w`

func scanWorker(row pgx.Row) (*workerRow, error) {
	wr := &workerRow{}
	var meta []byte
	err := row.Scan(&wr.worker.ID, &wr.worker.Name, &wr.worker.Hostname, &wr.worker.Version, &wr.worker.SupportedTaskTypes,
		&wr.worker.MaxConcurrency, &wr.raw, &wr.worker.LastHeartbeatAt, &meta, &wr.worker.CreatedAt, &wr.worker.UpdatedAt,
		&wr.worker.ActiveTasks, &wr.stale)
	if err != nil {
		return nil, err
	}
	wr.worker.Metadata = rawOrNil(meta)
	if wr.worker.SupportedTaskTypes == nil {
		wr.worker.SupportedTaskTypes = []string{}
	}
	wr.worker.Stale = wr.stale
	switch {
	case wr.stale:
		wr.worker.Status = "STALE"
	case wr.raw == "ONLINE":
		wr.worker.Status = "ONLINE"
	case wr.raw == "DRAINING":
		wr.worker.Status = "DRAINING"
	default:
		wr.worker.Status = "OFFLINE"
	}
	return wr, nil
}

// ListWorkers lists registered workers with liveness and active task counts.
func (e *Engine) ListWorkers(ctx context.Context) ([]Worker, error) {
	rows, err := e.pool.Query(ctx, workerSelectSQL+` ORDER BY w.created_at, w.id`, micros(e.cfg.WorkerStaleAfter))
	if err != nil {
		return nil, fmt.Errorf("list workers: %w", err)
	}
	defer rows.Close()
	out := []Worker{}
	for rows.Next() {
		wr, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, wr.worker)
	}
	return out, rows.Err()
}

// GetWorker returns one registered worker.
func (e *Engine) GetWorker(ctx context.Context, workerID uuid.UUID) (*Worker, error) {
	wr, err := scanWorker(e.pool.QueryRow(ctx, workerSelectSQL+` WHERE w.id = $2`, micros(e.cfg.WorkerStaleAfter), workerID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkerNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get worker: %w", err)
	}
	return &wr.worker, nil
}

// WorkerAttempt is one attempt executed by a worker.
type WorkerAttempt struct {
	AttemptID     uuid.UUID       `json:"attempt_id"`
	TaskRunID     uuid.UUID       `json:"task_run_id"`
	WorkflowRunID uuid.UUID       `json:"workflow_run_id"`
	WorkflowName  string          `json:"workflow_name"`
	TaskKey       string          `json:"task_key"`
	TaskType      string          `json:"task_type"`
	AttemptNumber int             `json:"attempt_number"`
	Status        string          `json:"status"`
	StartedAt     *time.Time      `json:"started_at,omitempty"`
	CompletedAt   *time.Time      `json:"completed_at,omitempty"`
	Error         json.RawMessage `json:"error,omitempty"`
}

// ListWorkerAttempts lists recent attempts assigned to a worker.
func (e *Engine) ListWorkerAttempts(ctx context.Context, workerID uuid.UUID, limit int) ([]WorkerAttempt, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var exists bool
	if err := e.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM workers WHERE id = $1)`, workerID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("check worker: %w", err)
	}
	if !exists {
		return nil, ErrWorkerNotFound
	}
	rows, err := e.pool.Query(ctx, `
		SELECT a.id, a.task_run_id, a.workflow_run_id, d.name, t.task_key, a.task_type, a.attempt_number, a.status,
		       a.started_at, a.completed_at, a.error_json
		FROM task_attempts a
		JOIN task_runs t ON t.id = a.task_run_id
		JOIN workflow_runs r ON r.id = a.workflow_run_id
		JOIN workflow_versions v ON v.id = r.workflow_version_id
		JOIN workflow_definitions d ON d.id = v.workflow_definition_id
		WHERE a.worker_id = $1
		ORDER BY a.created_at DESC, a.id
		LIMIT $2`, workerID, limit)
	if err != nil {
		return nil, fmt.Errorf("list worker attempts: %w", err)
	}
	defer rows.Close()
	out := []WorkerAttempt{}
	for rows.Next() {
		var wa WorkerAttempt
		var errJSON []byte
		if err := rows.Scan(&wa.AttemptID, &wa.TaskRunID, &wa.WorkflowRunID, &wa.WorkflowName, &wa.TaskKey, &wa.TaskType,
			&wa.AttemptNumber, &wa.Status, &wa.StartedAt, &wa.CompletedAt, &errJSON); err != nil {
			return nil, err
		}
		wa.Error = rawOrNil(errJSON)
		out = append(out, wa)
	}
	return out, rows.Err()
}

var _ = storage.ObjectRef{}
