package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// ReadyCandidate identifies a task run that appears due for dispatch.
type ReadyCandidate struct {
	TaskRunID      uuid.UUID
	WorkflowRunID  uuid.UUID
	OrganizationID uuid.UUID
}

// ClaimOutcome describes whether a candidate task was claimed for dispatch.
type ClaimOutcome struct {
	Claimed   bool
	Reason    string
	AttemptID *uuid.UUID
	TaskType  string
}

// ReadyTaskCandidates returns runnable task runs of RUNNING workflows that
// are due now, oldest first. The list is advisory: every candidate is
// re-validated and locked inside TryClaimTask.
func (e *Engine) ReadyTaskCandidates(ctx context.Context, limit int) ([]ReadyCandidate, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := e.pool.Query(ctx, `
		SELECT t.id, t.workflow_run_id, r.organization_id
		FROM task_runs t JOIN workflow_runs r ON r.id = t.workflow_run_id
		WHERE t.status IN ('READY', 'RETRY_WAIT') AND t.next_run_at <= now() AND r.status = 'RUNNING'
		ORDER BY t.next_run_at, t.created_at
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("select ready tasks: %w", err)
	}
	defer rows.Close()
	var out []ReadyCandidate
	for rows.Next() {
		var c ReadyCandidate
		if err := rows.Scan(&c.TaskRunID, &c.WorkflowRunID, &c.OrganizationID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// TryClaimTask attempts to claim one READY or due RETRY_WAIT task run. The
// claim is a single transaction that:
//
//  1. locks the workflow run (global lock order: run -> task -> attempt) and
//     re-checks that it is still RUNNING;
//  2. locks the task run with SKIP LOCKED and re-checks readiness and due time;
//  3. serializes concurrency accounting per organization and per workflow
//     definition with transaction-scoped advisory locks, then enforces both
//     limits exactly;
//  4. resolves the task input mapping from the run input and dependency outputs;
//  5. creates the next attempt (LEASED, with lease token, lease expiry and
//     absolute execution deadline), moves the task to SCHEDULED and increments
//     the retry budget counter;
//  6. records execution events and the durable dispatch intent in the
//     transactional outbox.
func (e *Engine) TryClaimTask(ctx context.Context, taskID uuid.UUID) (*ClaimOutcome, error) {
	out := &ClaimOutcome{Reason: "missing"}
	err := e.WithTx(ctx, func(tx pgx.Tx) error {
		var runID uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT workflow_run_id FROM task_runs WHERE id = $1`, taskID).Scan(&runID); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return fmt.Errorf("locate task run: %w", err)
		}
		run, err := lockRun(ctx, tx, runID)
		if err != nil {
			return err
		}
		if run.Status != RunRunning {
			out.Reason = "run_not_running"
			return nil
		}
		task, err := scanTaskState(tx.QueryRow(ctx, `SELECT `+taskColumns+` FROM task_runs WHERE id = $1 FOR UPDATE SKIP LOCKED`, taskID))
		if errors.Is(err, pgx.ErrNoRows) {
			out.Reason = "lock_busy"
			return nil
		}
		if err != nil {
			return fmt.Errorf("claim task run: %w", err)
		}
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		if task.Status != TaskReady && task.Status != TaskRetryWait {
			out.Reason = "not_ready"
			return nil
		}
		if task.NextRunAt.After(now) {
			out.Reason = "not_due"
			return nil
		}
		def, err := loadDefinition(ctx, tx, run.WorkflowVersionID)
		if err != nil {
			return err
		}
		taskDef, ok := def.Tasks[task.TaskKey]
		if !ok {
			return fmt.Errorf("task %q is not part of workflow definition version", task.TaskKey)
		}

		// Concurrency limits: lock per-organization then per workflow definition
		// so concurrent schedulers enforce the limits exactly.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "spindle:org:"+run.OrganizationID.String()); err != nil {
			return fmt.Errorf("lock organization concurrency: %w", err)
		}
		var workflowDefinitionID uuid.UUID
		if err := tx.QueryRow(ctx, `SELECT workflow_definition_id FROM workflow_versions WHERE id = $1`, run.WorkflowVersionID).Scan(&workflowDefinitionID); err != nil {
			return fmt.Errorf("resolve workflow definition: %w", err)
		}
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "spindle:wf:"+workflowDefinitionID.String()); err != nil {
			return fmt.Errorf("lock workflow concurrency: %w", err)
		}
		var orgLimit int
		if err := tx.QueryRow(ctx, `SELECT max_concurrent_tasks FROM organizations WHERE id = $1`, run.OrganizationID).Scan(&orgLimit); err != nil {
			return fmt.Errorf("read organization concurrency limit: %w", err)
		}
		var orgInFlight int
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM task_runs WHERE organization_id = $1 AND status IN ('SCHEDULED', 'RUNNING')`, run.OrganizationID).Scan(&orgInFlight); err != nil {
			return fmt.Errorf("count organization in-flight tasks: %w", err)
		}
		if orgInFlight >= orgLimit {
			out.Reason = "org_concurrency_limit"
			return nil
		}
		wfLimit := def.Concurrency.MaxRunning
		if wfLimit <= 0 {
			wfLimit = 1
		}
		var wfInFlight int
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM task_runs t
			JOIN workflow_runs r ON r.id = t.workflow_run_id
			JOIN workflow_versions v ON v.id = r.workflow_version_id
			WHERE v.workflow_definition_id = $1 AND t.status IN ('SCHEDULED', 'RUNNING')`, workflowDefinitionID).Scan(&wfInFlight); err != nil {
			return fmt.Errorf("count workflow in-flight tasks: %w", err)
		}
		if wfInFlight >= wfLimit {
			out.Reason = "workflow_concurrency_limit"
			return nil
		}

		// Resolve the task input mapping.
		resolved, rerr := e.resolveTaskInput(ctx, tx, def, run, task)
		if rerr != nil {
			// Deterministic template errors can never succeed: fail the task with
			// a synthetic failed attempt, then apply fail-fast workflow policy.
			if err := e.failTaskAtClaim(ctx, tx, run, task, taskDef, "INPUT_RESOLUTION_ERROR", rerr.Error(), now); err != nil {
				return err
			}
			out.Reason = "input_resolution_error"
			return nil
		}

		// Next attempt number is monotonic per task run across retry-run resets.
		var attemptNumber int
		if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(attempt_number), 0) + 1 FROM task_attempts WHERE task_run_id = $1`, task.ID).Scan(&attemptNumber); err != nil {
			return fmt.Errorf("next attempt number: %w", err)
		}
		timeout := taskDef.Timeout.Std()
		if timeout <= 0 {
			timeout = 5 * time.Minute
		}
		deadline := now.Add(timeout)
		leaseExpiry := now.Add(e.cfg.LeaseTTL)
		if deadline.Before(leaseExpiry) {
			leaseExpiry = deadline
		}
		attemptID := uuid.New()
		leaseToken := uuid.New()
		if _, err := tx.Exec(ctx, `
			INSERT INTO task_attempts (id, task_run_id, workflow_run_id, organization_id, attempt_number, task_type,
			                           lease_token, status, lease_expires_at, deadline_at, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, 'LEASED', $8, $9, $10, $10)`,
			attemptID, task.ID, run.ID, run.OrganizationID, attemptNumber, task.TaskType, leaseToken, leaseExpiry, deadline, now); err != nil {
			return fmt.Errorf("insert task attempt: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE task_runs SET status = 'SCHEDULED', attempt_count = attempt_count + 1, current_attempt_id = $2, updated_at = $3
			WHERE id = $1`, task.ID, attemptID, now); err != nil {
			return fmt.Errorf("mark task scheduled: %w", err)
		}

		// Build the dispatch message; large inputs are offloaded to object storage.
		dispatch := &events.DispatchMessage{
			WorkflowRunID: run.ID, TaskRunID: task.ID, AttemptID: attemptID, OrganizationID: run.OrganizationID,
			AttemptNumber: attemptNumber, TaskKey: task.TaskKey, TaskType: task.TaskType, Queue: task.Queue,
			LeaseToken: leaseToken, CorrelationID: run.CorrelationID, Deadline: deadline,
		}
		var inputRef *storage.ObjectRef
		inputJSON := []byte(resolved)
		if e.store != nil && e.cfg.PayloadThreshold > 0 && len(inputJSON) > e.cfg.PayloadThreshold {
			ref, perr := e.store.Put(ctx, fmt.Sprintf("inputs/%s/%s/%s/%s.json", run.OrganizationID, run.ID, task.ID, attemptID), inputJSON, "application/json")
			if perr != nil {
				return fmt.Errorf("store dispatch input object: %w", perr)
			}
			inputRef = &ref
			dispatch.InputRef = inputRef
		} else {
			dispatch.Input = json.RawMessage(resolved)
		}
		if err := e.enqueueDispatch(ctx, tx, now, dispatch); err != nil {
			return err
		}
		attID := attemptID
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &task.ID, AttemptID: &attID, Type: "task.scheduled", Payload: map[string]any{
			"task_key": task.TaskKey, "task_type": task.TaskType, "attempt_id": attemptID, "attempt_number": attemptNumber,
			"lease_expires_at": leaseExpiry, "deadline_at": deadline, "queue": task.Queue, "input_offloaded": inputRef != nil,
		}}); err != nil {
			return err
		}
		if e.metrics != nil {
			e.metrics.SchedulerClaimedTotal.Inc()
		}
		out.Claimed = true
		out.Reason = "claimed"
		out.AttemptID = &attemptID
		out.TaskType = task.TaskType
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ancestorTaskKeys returns every transitive dependency of taskKey in
// definition order-independent (sorted) form. Validation permits $ref entries
// to any transitive ancestor, so input resolution must load all of them, not
// only direct dependencies.
func ancestorTaskKeys(def *workflows.Definition, taskKey string) []string {
	seen := map[string]bool{}
	var walk func(key string)
	walk = func(key string) {
		t, ok := def.Tasks[key]
		if !ok {
			return
		}
		for _, dep := range t.DependsOn {
			if seen[dep] {
				continue
			}
			seen[dep] = true
			walk(dep)
		}
	}
	walk(taskKey)
	keys := make([]string, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// resolveTaskInput evaluates the task input mapping from the run input and
// the outputs of completed ancestor tasks (loading offloaded objects and
// verifying their checksums).
func (e *Engine) resolveTaskInput(ctx context.Context, q dbtx, def *workflows.Definition, run *runState, task *taskState) (json.RawMessage, error) {
	runInput, err := e.loadRunInput(ctx, run)
	if err != nil {
		return nil, err
	}
	ancestors := ancestorTaskKeys(def, task.TaskKey)
	outputs := make(map[string]json.RawMessage, len(ancestors))
	for _, dep := range ancestors {
		var status string
		var outJSON, outRef []byte
		err := q.QueryRow(ctx, `
			SELECT status, output_json, output_ref FROM task_runs WHERE workflow_run_id = $1 AND task_key = $2`,
			run.ID, dep).Scan(&status, &outJSON, &outRef)
		if err != nil {
			return nil, fmt.Errorf("load dependency %q output: %w", dep, err)
		}
		if status != TaskCompleted {
			return nil, fmt.Errorf("dependency %q is %s, not COMPLETED", dep, status)
		}
		ref := parseRef(outRef)
		switch {
		case ref != nil:
			if e.store == nil {
				return nil, fmt.Errorf("dependency %q output is an object but no storage backend is configured", dep)
			}
			data, gerr := e.store.Get(ctx, *ref)
			if gerr != nil {
				return nil, fmt.Errorf("load dependency %q output object: %w", dep, gerr)
			}
			outputs[dep] = data
		case len(outJSON) > 0:
			outputs[dep] = outJSON
		default:
			outputs[dep] = json.RawMessage("null")
		}
	}
	taskDef := def.Tasks[task.TaskKey]
	var template json.RawMessage
	if len(taskDef.Input) > 0 {
		template = taskDef.Input
	}
	return workflows.ResolveInput(template, workflows.EvalContext{Input: runInput, Tasks: outputs})
}

// failTaskAtClaim fails a task deterministically at claim time (for example an
// input mapping that references missing runtime data). A FAILED attempt row is
// still recorded so every task failure has an auditable attempt.
func (e *Engine) failTaskAtClaim(ctx context.Context, tx pgx.Tx, run *runState, task *taskState, taskDef workflows.Task, code, message string, now time.Time) error {
	failure := &Failure{Code: code, Message: message, Retryable: false, TaskKey: task.TaskKey, TaskType: task.TaskType}
	fjson := failureJSON(failure)
	var attemptNumber int
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(attempt_number), 0) + 1 FROM task_attempts WHERE task_run_id = $1`, task.ID).Scan(&attemptNumber); err != nil {
		return fmt.Errorf("next attempt number: %w", err)
	}
	attemptID := uuid.New()
	leaseToken := uuid.New()
	if _, err := tx.Exec(ctx, `
		INSERT INTO task_attempts (id, task_run_id, workflow_run_id, organization_id, attempt_number, task_type,
		                           lease_token, status, lease_expires_at, deadline_at, completed_at, error_json, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 'FAILED', $8, $8, $8, $9, $8, $8)`,
		attemptID, task.ID, run.ID, run.OrganizationID, attemptNumber, task.TaskType, leaseToken, now, fjson); err != nil {
		return fmt.Errorf("insert failed attempt: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE task_runs SET status = 'FAILED', attempt_count = attempt_count + 1, current_attempt_id = NULL, completed_at = $2,
		       error_json = $3, updated_at = $2
		WHERE id = $1`, task.ID, now, fjson); err != nil {
		return fmt.Errorf("fail task: %w", err)
	}
	att, err := lockAttempt(ctx, tx, attemptID)
	if err != nil {
		return err
	}
	task.Status = TaskFailed
	task.AttemptCount++
	task.CompletedAt = &now
	task.ErrorJSON = fjson
	attID := att.ID
	if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &task.ID, AttemptID: &attID, Type: "task.failed", Payload: map[string]any{
		"task_key": task.TaskKey, "attempt_number": attemptNumber, "failure": failure,
	}}); err != nil {
		return err
	}
	refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}
	if err := e.enqueueEvent(ctx, tx, refs, events.TaskFailed, &task.ID, &attID, map[string]any{
		"task_key": task.TaskKey, "task_type": task.TaskType, "attempt_number": attemptNumber, "will_retry": false, "failure": failure,
	}); err != nil {
		return err
	}
	e.observeTaskTerminal(task.TaskType, TaskFailed, nil, now)
	_ = taskDef
	return e.failWorkflowFast(ctx, tx, run, task, failure, att, now)
}
