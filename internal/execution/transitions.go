package execution

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

func failureJSON(f *Failure) []byte {
	if f == nil {
		f = &Failure{Code: "UNKNOWN", Message: "unknown failure"}
	}
	b, _ := json.Marshal(f)
	return b
}

func workerStr(w *uuid.UUID) string {
	if w == nil {
		return ""
	}
	return w.String()
}

func retryReason(f *Failure, attemptStatus string) string {
	switch {
	case attemptStatus == AttemptTimedOut || (f != nil && f.TimedOut):
		return "timeout"
	case attemptStatus == AttemptLeaseExpired:
		return "lease_expired"
	default:
		return "error"
	}
}

// applyFailure finalizes a failed attempt and applies retry policy, fail-fast
// workflow failure, or cancellation settlement. It runs inside the caller's
// transaction with the run, task and attempt rows already locked.
func (e *Engine) applyFailure(ctx context.Context, tx pgx.Tx, def *workflows.Definition, run *runState, task *taskState, att *attemptState, failure *Failure, attemptStatus, eventType string, now time.Time) (retryScheduled bool, nextRunAt *time.Time, err error) {
	if failure.AttemptID == "" {
		failure.AttemptID = att.ID.String()
	}
	if failure.AttemptNumber == 0 {
		failure.AttemptNumber = att.AttemptNumber
	}
	if att.WorkerID != nil && failure.WorkerID == "" {
		failure.WorkerID = att.WorkerID.String()
	}
	fjson := failureJSON(failure)
	if _, err := tx.Exec(ctx, `
		UPDATE task_attempts SET status = $2, completed_at = $3, error_json = $4, updated_at = $3
		WHERE id = $1`, att.ID, attemptStatus, now, fjson); err != nil {
		return false, nil, fmt.Errorf("finalize failed attempt: %w", err)
	}
	att.Status = attemptStatus
	att.CompletedAt = &now
	refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}

	canRetry := run.Status == RunRunning && failure.Retryable && task.AttemptCount < task.MaxAttempts
	if canRetry {
		taskDef, ok := def.Tasks[task.TaskKey]
		if !ok {
			taskDef = workflows.Task{}
			taskDef.Retry.MaxAttempts = task.MaxAttempts
			taskDef.Retry.InitialDelay = workflows.Duration(time.Second)
			taskDef.Retry.MaxDelay = workflows.Duration(time.Minute)
			taskDef.Retry.Multiplier = 2
		}
		delay := taskDef.Policy().Delay(task.AttemptCount, e)
		next := now.Add(delay)
		if _, err := tx.Exec(ctx, `
			UPDATE task_runs SET status = 'RETRY_WAIT', next_run_at = $2, current_attempt_id = NULL, error_json = $3, updated_at = $4
			WHERE id = $1`, task.ID, next, fjson, now); err != nil {
			return false, nil, fmt.Errorf("schedule retry: %w", err)
		}
		task.Status = TaskRetryWait
		task.CurrentAttemptID = nil
		task.NextRunAt = next
		attID := att.ID
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &task.ID, AttemptID: &attID, Type: "task.retry_scheduled", Payload: map[string]any{
			"task_key": task.TaskKey, "attempt_number": att.AttemptNumber, "reason": failure.Code,
			"delay_ms": delay.Milliseconds(), "next_run_at": next, "failure": failure,
		}}); err != nil {
			return false, nil, err
		}
		if err := e.enqueueEvent(ctx, tx, refs, events.TaskFailed, &task.ID, &attID, map[string]any{
			"task_key": task.TaskKey, "task_type": task.TaskType, "attempt_number": att.AttemptNumber, "will_retry": true, "failure": failure,
		}); err != nil {
			return false, nil, err
		}
		if e.metrics != nil {
			e.metrics.TaskRetryTotal.WithLabelValues(task.TaskType, retryReason(failure, attemptStatus)).Inc()
		}
		return true, &next, nil
	}

	taskStatus := TaskFailed
	if attemptStatus == AttemptTimedOut {
		taskStatus = TaskTimedOut
	}
	if run.Status == RunCancelling {
		taskStatus = TaskCancelled
	}
	if _, err := tx.Exec(ctx, `
		UPDATE task_runs SET status = $2, completed_at = $3, current_attempt_id = NULL, error_json = $4, updated_at = $3
		WHERE id = $1`, task.ID, taskStatus, now, fjson); err != nil {
		return false, nil, fmt.Errorf("finalize failed task: %w", err)
	}
	task.Status = taskStatus
	task.CurrentAttemptID = nil
	task.CompletedAt = &now
	task.ErrorJSON = fjson
	attID := att.ID
	if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &task.ID, AttemptID: &attID, Type: eventType, Payload: map[string]any{
		"task_key": task.TaskKey, "task_type": task.TaskType, "attempt_number": att.AttemptNumber, "failure": failure,
	}}); err != nil {
		return false, nil, err
	}
	if err := e.enqueueEvent(ctx, tx, refs, events.TaskFailed, &task.ID, &attID, map[string]any{
		"task_key": task.TaskKey, "task_type": task.TaskType, "attempt_number": att.AttemptNumber, "will_retry": false, "task_status": taskStatus, "failure": failure,
	}); err != nil {
		return false, nil, err
	}
	e.observeTaskTerminal(task.TaskType, taskStatus, att.StartedAt, now)

	switch {
	case run.Status == RunRunning && (taskStatus == TaskFailed || taskStatus == TaskTimedOut):
		if err := e.failWorkflowFast(ctx, tx, run, task, failure, att, now); err != nil {
			return false, nil, err
		}
	case run.Status == RunCancelling:
		if _, err := e.finalizeCancelling(ctx, tx, run, now); err != nil {
			return false, nil, err
		}
	}
	return false, nil, nil
}

// failWorkflowFast marks a RUNNING workflow FAILED after a terminal task
// failure. Tasks that have not started are CANCELLED (READY/RETRY_WAIT/
// SCHEDULED) or SKIPPED (BLOCKED). Already RUNNING attempts are allowed to
// settle: their results are recorded truthfully on the task run, but can no
// longer change the terminal workflow state or release dependents.
func (e *Engine) failWorkflowFast(ctx context.Context, tx pgx.Tx, run *runState, failedTask *taskState, failure *Failure, att *attemptState, now time.Time) error {
	wfErr := &Failure{
		Code: failure.Code, Message: failure.Message, Retryable: failure.Retryable, TimedOut: failure.TimedOut,
		TaskKey: failedTask.TaskKey, TaskType: failedTask.TaskType, AttemptID: att.ID.String(),
		AttemptNumber: att.AttemptNumber, WorkerID: workerStr(att.WorkerID),
	}
	wfErrJSON := failureJSON(wfErr)
	tag, err := tx.Exec(ctx, `
		UPDATE workflow_runs SET status = 'FAILED', completed_at = $2, error_json = $3, updated_at = $2
		WHERE id = $1 AND status = 'RUNNING'`, run.ID, now, wfErrJSON)
	if err != nil {
		return fmt.Errorf("mark workflow failed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	run.Status = RunFailed
	refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}

	// Attempts that were never accepted by a worker are cancelled.
	if _, err := tx.Exec(ctx, `
		UPDATE task_attempts SET status = 'CANCELLED', completed_at = $2, updated_at = $2,
		       error_json = '{"code":"WORKFLOW_FAILED","message":"workflow failed before this attempt was accepted"}'::jsonb
		WHERE workflow_run_id = $1 AND status = 'LEASED'`, run.ID, now); err != nil {
		return fmt.Errorf("cancel leased attempts: %w", err)
	}
	type affected struct {
		id  uuid.UUID
		key string
	}
	rows, err := tx.Query(ctx, `
		UPDATE task_runs SET status = 'CANCELLED', completed_at = $2, current_attempt_id = NULL, updated_at = $2,
		       error_json = '{"code":"WORKFLOW_FAILED","message":"workflow failed before this task started"}'::jsonb
		WHERE workflow_run_id = $1 AND status IN ('READY', 'RETRY_WAIT', 'SCHEDULED')
		RETURNING id, task_key`, run.ID, now)
	if err != nil {
		return fmt.Errorf("cancel pending tasks: %w", err)
	}
	var cancelled []affected
	for rows.Next() {
		var a affected
		if err := rows.Scan(&a.id, &a.key); err != nil {
			rows.Close()
			return err
		}
		cancelled = append(cancelled, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, a := range cancelled {
		id := a.id
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &id, Type: "task.cancelled", Payload: map[string]any{"task_key": a.key, "reason": "workflow_failed"}}); err != nil {
			return err
		}
	}
	rows, err = tx.Query(ctx, `
		UPDATE task_runs SET status = 'SKIPPED', completed_at = $2, updated_at = $2,
		       error_json = '{"code":"DEPENDENCY_FAILED","message":"a dependency failed and the workflow failed fast"}'::jsonb
		WHERE workflow_run_id = $1 AND status = 'BLOCKED'
		RETURNING id, task_key`, run.ID, now)
	if err != nil {
		return fmt.Errorf("skip blocked tasks: %w", err)
	}
	var skipped []affected
	for rows.Next() {
		var a affected
		if err := rows.Scan(&a.id, &a.key); err != nil {
			rows.Close()
			return err
		}
		skipped = append(skipped, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, a := range skipped {
		id := a.id
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &id, Type: "task.skipped", Payload: map[string]any{"task_key": a.key, "reason": "dependency_failed"}}); err != nil {
			return err
		}
	}
	attID := att.ID
	if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &failedTask.ID, AttemptID: &attID, Type: "workflow.failed", Payload: map[string]any{
		"task_key": failedTask.TaskKey, "task_type": failedTask.TaskType, "failure": wfErr,
	}}); err != nil {
		return err
	}
	if err := e.enqueueEvent(ctx, tx, refs, events.WorkflowFailed, nil, nil, map[string]any{
		"run_id": run.ID, "status": RunFailed, "failure": wfErr,
	}); err != nil {
		return err
	}
	if e.metrics != nil {
		e.metrics.WorkflowRunsTotal.WithLabelValues(e.workflowNameForVersion(ctx, tx, run.WorkflowVersionID), RunFailed).Inc()
		e.observeWorkflowDuration(ctx, tx, run, now)
	}
	return nil
}

// observeWorkflowDuration records workflow duration using the workflow name.
func (e *Engine) observeWorkflowDuration(ctx context.Context, q querier, run *runState, now time.Time) {
	if e.metrics == nil || run.StartedAt == nil || now.Before(*run.StartedAt) {
		return
	}
	e.metrics.WorkflowDurationSeconds.WithLabelValues(e.workflowNameForVersion(ctx, q, run.WorkflowVersionID)).Observe(now.Sub(*run.StartedAt).Seconds())
}

// finalizeIfAllDone completes a RUNNING workflow once every task run has
// reached a terminal state. Called after each successful task completion.
func (e *Engine) finalizeIfAllDone(ctx context.Context, tx pgx.Tx, run *runState, def *workflows.Definition, now time.Time) error {
	if run.Status != RunRunning {
		return nil
	}
	var total, remaining int
	if err := tx.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT', 'SKIPPED'))
		FROM task_runs WHERE workflow_run_id = $1`, run.ID).Scan(&total, &remaining); err != nil {
		return fmt.Errorf("count remaining tasks: %w", err)
	}
	if remaining > 0 || total == 0 {
		return nil
	}
	var completed int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM task_runs WHERE workflow_run_id = $1 AND status = 'COMPLETED'`, run.ID).Scan(&completed); err != nil {
		return fmt.Errorf("count completed tasks: %w", err)
	}
	refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}
	if completed != total {
		// Defensive: inconsistent state; fail the workflow rather than hang.
		f := &Failure{Code: "WORKFLOW_INCOMPLETE", Message: "all tasks terminated without completion"}
		tag, err := tx.Exec(ctx, `
			UPDATE workflow_runs SET status = 'FAILED', completed_at = $2, error_json = $3, updated_at = $2
			WHERE id = $1 AND status = 'RUNNING'`, run.ID, now, failureJSON(f))
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			run.Status = RunFailed
			_ = e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, Type: "workflow.failed", Payload: map[string]any{"failure": f}})
			_ = e.enqueueEvent(ctx, tx, refs, events.WorkflowFailed, nil, nil, map[string]any{"run_id": run.ID, "status": RunFailed, "failure": f})
			if e.metrics != nil {
				e.metrics.WorkflowRunsTotal.WithLabelValues(e.workflowNameForVersion(ctx, tx, run.WorkflowVersionID), RunFailed).Inc()
				e.observeWorkflowDuration(ctx, tx, run, now)
			}
		}
		return nil
	}
	output, err := composeRunOutput(ctx, tx, run.ID)
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		UPDATE workflow_runs SET status = 'COMPLETED', completed_at = $2, output_json = $3, updated_at = $2
		WHERE id = $1 AND status = 'RUNNING'`, run.ID, now, output)
	if err != nil {
		return fmt.Errorf("complete workflow: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	run.Status = RunCompleted
	if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, Type: "workflow.completed", Payload: map[string]any{
		"run_id": run.ID, "tasks_completed": completed, "output": json.RawMessage(output),
	}}); err != nil {
		return err
	}
	if err := e.enqueueEvent(ctx, tx, refs, events.WorkflowCompleted, nil, nil, map[string]any{
		"run_id": run.ID, "status": RunCompleted, "output": json.RawMessage(output),
	}); err != nil {
		return err
	}
	if e.metrics != nil {
		_ = def
		e.metrics.WorkflowRunsTotal.WithLabelValues(e.workflowNameForVersion(ctx, tx, run.WorkflowVersionID), RunCompleted).Inc()
		e.observeWorkflowDuration(ctx, tx, run, now)
	}
	return nil
}

// beginCancel transitions a PENDING or RUNNING workflow into CANCELLING,
// cancels everything that has not started executing and finalizes immediately
// when no attempt is RUNNING. reason is "user" or "timeout".
func (e *Engine) beginCancel(ctx context.Context, tx pgx.Tx, run *runState, reason string, now time.Time) error {
	if run.Status != RunPending && run.Status != RunRunning {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE workflow_runs SET status = 'CANCELLING', cancel_reason = $2, cancel_requested_at = $3, updated_at = $3
		WHERE id = $1 AND status IN ('PENDING', 'RUNNING')`, run.ID, reason, now); err != nil {
		return fmt.Errorf("mark workflow cancelling: %w", err)
	}
	run.Status = RunCancelling
	run.CancelReason = &reason
	run.CancelRequestedAt = &now
	refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}

	if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, Type: "workflow.cancellation_requested", Payload: map[string]any{
		"reason": reason, "grace_period_ms": e.cfg.CancelGracePeriod.Milliseconds(),
	}}); err != nil {
		return err
	}
	if err := e.enqueueEvent(ctx, tx, refs, events.WorkflowCancelling, nil, nil, map[string]any{"run_id": run.ID, "reason": reason}); err != nil {
		return err
	}
	// Attempts that no worker has accepted yet can be cancelled immediately.
	rows, err := tx.Query(ctx, `
		UPDATE task_attempts SET status = 'CANCELLED', completed_at = $2, updated_at = $2,
		       error_json = '{"code":"WORKFLOW_CANCELLED","message":"cancelled before a worker accepted the attempt"}'::jsonb
		WHERE workflow_run_id = $1 AND status = 'LEASED'
		RETURNING id, task_run_id`, run.ID, now)
	if err != nil {
		return fmt.Errorf("cancel leased attempts: %w", err)
	}
	type attRef struct{ id, taskID uuid.UUID }
	var cancelledAttempts []attRef
	for rows.Next() {
		var ar attRef
		if err := rows.Scan(&ar.id, &ar.taskID); err != nil {
			rows.Close()
			return err
		}
		cancelledAttempts = append(cancelledAttempts, ar)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, ar := range cancelledAttempts {
		id, tid := ar.id, ar.taskID
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &tid, AttemptID: &id, Type: "task.cancelled", Payload: map[string]any{"reason": "cancelled_before_dispatch"}}); err != nil {
			return err
		}
	}
	type affected struct {
		id  uuid.UUID
		key string
	}
	rows, err = tx.Query(ctx, `
		UPDATE task_runs SET status = 'CANCELLED', completed_at = $2, current_attempt_id = NULL, updated_at = $2,
		       error_json = '{"code":"WORKFLOW_CANCELLED","message":"workflow cancellation requested before this task started"}'::jsonb
		WHERE workflow_run_id = $1 AND status IN ('BLOCKED', 'READY', 'RETRY_WAIT', 'SCHEDULED')
		RETURNING id, task_key`, run.ID, now)
	if err != nil {
		return fmt.Errorf("cancel not-started tasks: %w", err)
	}
	var cancelled []affected
	for rows.Next() {
		var a affected
		if err := rows.Scan(&a.id, &a.key); err != nil {
			rows.Close()
			return err
		}
		cancelled = append(cancelled, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, a := range cancelled {
		id := a.id
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &id, Type: "task.cancelled", Payload: map[string]any{"task_key": a.key, "reason": reason}}); err != nil {
			return err
		}
	}
	// Flag RUNNING attempts so the command stream notifies their workers.
	if _, err := tx.Exec(ctx, `
		UPDATE task_attempts SET updated_at = $2
		WHERE workflow_run_id = $1 AND status = 'RUNNING'`, run.ID, now); err != nil {
		return fmt.Errorf("flag running attempts for cancellation: %w", err)
	}
	_, err = e.finalizeCancelling(ctx, tx, run, now)
	return err
}

// finalizeCancelling moves a CANCELLING workflow to CANCELLED (or TIMED_OUT
// when caused by the workflow deadline) once no active attempt remains, or
// once the cancellation grace period has elapsed.
func (e *Engine) finalizeCancelling(ctx context.Context, tx pgx.Tx, run *runState, now time.Time) (bool, error) {
	if run.Status != RunCancelling {
		return false, nil
	}
	if run.CancelRequestedAt != nil && !now.Before(run.CancelRequestedAt.Add(e.cfg.CancelGracePeriod)) {
		if _, err := tx.Exec(ctx, `
			UPDATE task_attempts SET status = 'CANCELLED', completed_at = $2, updated_at = $2,
			       error_json = '{"code":"CANCELLATION_GRACE_EXPIRED","message":"cancellation grace period elapsed before the worker reported a result"}'::jsonb
			WHERE workflow_run_id = $1 AND status IN ('LEASED', 'RUNNING')`, run.ID, now); err != nil {
			return false, fmt.Errorf("force cancel active attempts: %w", err)
		}
	}
	var active int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM task_attempts WHERE workflow_run_id = $1 AND status IN ('LEASED', 'RUNNING')`, run.ID).Scan(&active); err != nil {
		return false, fmt.Errorf("count active attempts: %w", err)
	}
	if active > 0 {
		return false, nil
	}
	refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}
	rows, err := tx.Query(ctx, `
		UPDATE task_runs SET status = 'CANCELLED', completed_at = $2, current_attempt_id = NULL, updated_at = $2,
		       error_json = COALESCE(error_json, '{"code":"WORKFLOW_CANCELLED","message":"workflow was cancelled"}'::jsonb)
		WHERE workflow_run_id = $1 AND status NOT IN ('COMPLETED', 'FAILED', 'TIMED_OUT', 'CANCELLED', 'SKIPPED')
		RETURNING id, task_key`, run.ID, now)
	if err != nil {
		return false, fmt.Errorf("settle remaining tasks: %w", err)
	}
	type affected struct {
		id  uuid.UUID
		key string
	}
	var settled []affected
	for rows.Next() {
		var a affected
		if err := rows.Scan(&a.id, &a.key); err != nil {
			rows.Close()
			return false, err
		}
		settled = append(settled, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, err
	}
	for _, a := range settled {
		id := a.id
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &id, Type: "task.cancelled", Payload: map[string]any{"task_key": a.key, "reason": "grace_period_elapsed"}}); err != nil {
			return false, err
		}
	}

	finalStatus := RunCancelled
	eventType := events.WorkflowCancelled
	if run.CancelReason != nil && *run.CancelReason == CancelReasonTimeout {
		finalStatus = RunTimedOut
		eventType = events.WorkflowTimedOut
	}
	timeoutErr := failureJSON(&Failure{Code: "WORKFLOW_TIMEOUT", Message: "workflow execution deadline exceeded", TimedOut: true})
	tag, err := tx.Exec(ctx, `
		UPDATE workflow_runs SET status = $2, completed_at = $3, updated_at = $3,
		       error_json = CASE WHEN $2 = 'TIMED_OUT' THEN COALESCE(error_json, $4) ELSE error_json END
		WHERE id = $1 AND status = 'CANCELLING'`, run.ID, finalStatus, now, timeoutErr)
	if err != nil {
		return false, fmt.Errorf("finalize cancelled workflow: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil
	}
	run.Status = finalStatus
	reason := ""
	if run.CancelReason != nil {
		reason = *run.CancelReason
	}
	if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, Type: eventType, Payload: map[string]any{
		"run_id": run.ID, "status": finalStatus, "reason": reason,
	}}); err != nil {
		return false, err
	}
	if err := e.enqueueEvent(ctx, tx, refs, eventType, nil, nil, map[string]any{"run_id": run.ID, "status": finalStatus, "reason": reason}); err != nil {
		return false, err
	}
	if e.metrics != nil {
		e.metrics.WorkflowRunsTotal.WithLabelValues(e.workflowNameForVersion(ctx, tx, run.WorkflowVersionID), finalStatus).Inc()
		e.observeWorkflowDuration(ctx, tx, run, now)
	}
	return true, nil
}
