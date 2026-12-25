package execution

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/spindle-workflow/spindle/internal/workflows"
)

// RequestCancel requests cancellation of a PENDING or RUNNING workflow run.
// The transition to CANCELLING is durable and idempotent: tasks that have not
// started are settled immediately, running attempts are asked to stop and the
// run is finalized once they settle or the grace period elapses. Requesting
// cancellation of an already CANCELLING run returns the current state.
func (e *Engine) RequestCancel(ctx context.Context, orgID, runID uuid.UUID) (*RunDetail, error) {
	err := e.WithTx(ctx, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, runID)
		if err != nil {
			return err
		}
		if run.OrganizationID != orgID {
			return ErrRunNotFound
		}
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		switch run.Status {
		case RunPending, RunRunning:
			return e.beginCancel(ctx, tx, run, CancelReasonUser, now)
		case RunCancelling:
			// Idempotent: make sure the finalize decision is re-evaluated in case
			// the grace period elapsed or attempts already settled.
			_, err := e.finalizeCancelling(ctx, tx, run, now)
			return err
		default:
			return fmt.Errorf("%w: status is %s", ErrRunNotCancellable, run.Status)
		}
	})
	if err != nil {
		return nil, err
	}
	return e.GetRun(ctx, orgID, runID)
}

// RetryRun starts a new execution attempt of a FAILED or TIMED_OUT workflow
// run. Completed tasks keep their recorded output; every other task is reset
// to BLOCKED, its retry budget is restored and tasks whose dependencies are
// all COMPLETED become READY again. Prior attempt rows and events are kept as
// an immutable audit history (attempt numbers stay monotonic).
func (e *Engine) RetryRun(ctx context.Context, orgID, runID uuid.UUID) (*RunDetail, error) {
	err := e.WithTx(ctx, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, runID)
		if err != nil {
			return err
		}
		if run.OrganizationID != orgID {
			return ErrRunNotFound
		}
		if run.Status != RunFailed && run.Status != RunTimedOut {
			return fmt.Errorf("%w: status is %s", ErrRunNotRetryable, run.Status)
		}
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		def, err := loadDefinition(ctx, tx, run.WorkflowVersionID)
		if err != nil {
			return err
		}
		if _, err := workflows.TopologicalSort(def); err != nil {
			return fmt.Errorf("workflow definition is not runnable: %w", err)
		}
		// Snapshot which tasks are still completed before resetting the rest.
		completed := map[string]bool{}
		rows, err := tx.Query(ctx, `SELECT task_key FROM task_runs WHERE workflow_run_id = $1 AND status = 'COMPLETED'`, run.ID)
		if err != nil {
			return fmt.Errorf("list completed tasks: %w", err)
		}
		for rows.Next() {
			var key string
			if err := rows.Scan(&key); err != nil {
				rows.Close()
				return err
			}
			completed[key] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}

		// Reset every non-completed task. Any stale LEASED/RUNNING attempts of
		// this run (defensive: a terminal run should have none) are cancelled.
		if _, err := tx.Exec(ctx, `
			UPDATE task_attempts SET status = 'CANCELLED', completed_at = $2, updated_at = $2,
			       error_json = '{"code":"WORKFLOW_RETRIED","message":"run was retried before this attempt settled"}'::jsonb
			WHERE workflow_run_id = $1 AND status IN ('LEASED', 'RUNNING')`, run.ID, now); err != nil {
			return fmt.Errorf("cancel stale attempts: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE task_runs SET status = 'BLOCKED', completed_at = NULL, current_attempt_id = NULL, error_json = NULL,
			       attempt_count = 0, started_at = NULL, next_run_at = $2, updated_at = $2
			WHERE workflow_run_id = $1 AND status <> 'COMPLETED'`, run.ID, now); err != nil {
			return fmt.Errorf("reset unfinished tasks: %w", err)
		}
		// Recompute remaining dependencies from the completed set.
		for key, t := range def.Tasks {
			if completed[key] {
				continue
			}
			remaining := 0
			for _, dep := range t.DependsOn {
				if !completed[dep] {
					remaining++
				}
			}
			status := TaskBlocked
			if remaining == 0 {
				status = TaskReady
			}
			if _, err := tx.Exec(ctx, `
				UPDATE task_runs SET status = $2, remaining_dependencies = $3, updated_at = $4
				WHERE workflow_run_id = $1 AND task_key = $5`, run.ID, status, remaining, now, key); err != nil {
				return fmt.Errorf("reset task %q: %w", key, err)
			}
		}

		newDeadline := now.Add(def.Timeout.Std())
		if _, err := tx.Exec(ctx, `
			UPDATE workflow_runs
			SET status = 'RUNNING', completed_at = NULL, error_json = NULL, output_json = NULL, output_ref = NULL,
			    cancel_reason = NULL, cancel_requested_at = NULL, started_at = $2, deadline_at = $3, updated_at = $2
			WHERE id = $1 AND status IN ('FAILED', 'TIMED_OUT')`, run.ID, now, newDeadline); err != nil {
			return fmt.Errorf("reset workflow run: %w", err)
		}
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, Type: "workflow.retried", Payload: map[string]any{
			"run_id": run.ID, "deadline_at": newDeadline,
		}}); err != nil {
			return err
		}
		refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}
		if err := e.enqueueEvent(ctx, tx, refs, "workflow.retried", nil, nil, map[string]any{
			"run_id": run.ID, "deadline_at": newDeadline,
		}); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return e.GetRun(ctx, orgID, runID)
}

var _ = errors.Is
