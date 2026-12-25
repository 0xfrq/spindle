package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// ResultRequest is one task result reported by a worker over gRPC.
type ResultRequest struct {
	AttemptID  uuid.UUID
	TaskRunID  uuid.UUID
	LeaseToken uuid.UUID
	WorkerID   uuid.UUID
	Outcome    string // SUCCEEDED | FAILED
	Output     json.RawMessage
	Failure    *Failure
	Logs       []LogLine
}

// ResultResponse tells a worker how its result was handled.
type ResultResponse struct {
	Accepted        bool       `json:"accepted"`
	AlreadyRecorded bool       `json:"already_recorded"`
	Rejected        bool       `json:"rejected"`
	Reason          string     `json:"reason,omitempty"`
	AttemptStatus   string     `json:"attempt_status"`
	TaskStatus      string     `json:"task_status"`
	WorkflowStatus  string     `json:"workflow_status"`
	RetryScheduled  bool       `json:"retry_scheduled"`
	NextRunAt       *time.Time `json:"next_run_at,omitempty"`
}

// ReportResult records the authoritative outcome of a task attempt with lease
// fencing. Only the current active attempt, identified by its lease token and
// worker assignment, may report. A result arriving after the attempt deadline
// is converted into an authoritative timeout. Duplicate submissions of an
// already recorded outcome are acknowledged idempotently.
func (e *Engine) ReportResult(ctx context.Context, req ResultRequest) (*ResultResponse, error) {
	if req.Outcome != OutcomeSucceeded && req.Outcome != OutcomeFailed {
		return nil, fmt.Errorf("%w: outcome must be %s or %s", ErrInvalidResult, OutcomeSucceeded, OutcomeFailed)
	}
	loc, err := locateAttempt(ctx, e.pool, req.AttemptID)
	if err != nil {
		return nil, err
	}
	if loc.TaskRunID != req.TaskRunID {
		return nil, ErrAttemptNotFound
	}
	def, err := e.definitionForVersion(ctx, loc.WorkflowVersionID)
	if err != nil {
		return nil, err
	}

	var resp *ResultResponse
	err = e.WithTx(ctx, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, loc.WorkflowRunID)
		if err != nil {
			return err
		}
		task, err := lockTask(ctx, tx, loc.TaskRunID)
		if err != nil {
			return err
		}
		att, err := lockAttempt(ctx, tx, req.AttemptID)
		if err != nil {
			return err
		}
		if att.LeaseToken != req.LeaseToken {
			return ErrStaleLease
		}
		if IsTerminalAttemptStatus(att.Status) {
			if att.WorkerID != nil && *att.WorkerID == req.WorkerID {
				if (att.Status == AttemptSucceeded && req.Outcome == OutcomeSucceeded) ||
					((att.Status == AttemptFailed || att.Status == AttemptTimedOut) && req.Outcome == OutcomeFailed) {
					resp = &ResultResponse{AlreadyRecorded: true, AttemptStatus: att.Status, TaskStatus: task.Status, WorkflowStatus: run.Status}
					return nil
				}
			}
			resp = &ResultResponse{Rejected: true, Reason: "attempt_already_finalized", AttemptStatus: att.Status, TaskStatus: task.Status, WorkflowStatus: run.Status}
			return nil
		}
		if att.WorkerID == nil || *att.WorkerID != req.WorkerID {
			return ErrStaleLease
		}
		if task.CurrentAttemptID == nil || *task.CurrentAttemptID != att.ID {
			resp = &ResultResponse{Rejected: true, Reason: "attempt_superseded", AttemptStatus: att.Status, TaskStatus: task.Status, WorkflowStatus: run.Status}
			return nil
		}
		if !IsActiveAttempt(att.Status) {
			resp = &ResultResponse{Rejected: true, Reason: "attempt_not_active", AttemptStatus: att.Status, TaskStatus: task.Status, WorkflowStatus: run.Status}
			return nil
		}
		if len(req.Logs) > 0 {
			logs := TruncateLogs(req.Logs, e.cfg.MaxLogLines)
			if _, err := tx.Exec(ctx, `UPDATE task_attempts SET log_lines = $2, updated_at = now() WHERE id = $1`, att.ID, marshalJSON(logs)); err != nil {
				return fmt.Errorf("store attempt logs: %w", err)
			}
		}
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}

		// Authoritative deadline enforcement: a result that arrives after the
		// attempt deadline becomes a timeout regardless of the reported outcome.
		if !now.Before(att.DeadlineAt) {
			failure := &Failure{
				Code: "TASK_TIMEOUT", Message: "task execution deadline exceeded before the result was recorded",
				Retryable: true, TimedOut: true,
			}
			if e.metrics != nil {
				e.metrics.TaskTimeoutsTotal.Inc()
			}
			retry, next, ferr := e.applyFailure(ctx, tx, def, run, task, att, failure, AttemptTimedOut, "task.timed_out", now)
			if ferr != nil {
				return ferr
			}
			resp = &ResultResponse{
				Rejected: true, Reason: "deadline_exceeded", AttemptStatus: att.Status, TaskStatus: task.Status, WorkflowStatus: run.Status,
				RetryScheduled: retry, NextRunAt: next,
			}
			return nil
		}

		if req.Outcome == OutcomeFailed {
			failure := req.Failure
			if failure == nil {
				failure = &Failure{Code: "TASK_FAILED", Message: "task handler reported failure", Retryable: false}
			}
			if failure.Code == "" {
				failure.Code = "TASK_FAILED"
			}
			if failure.Message == "" {
				failure.Message = "task handler reported failure"
			}
			retry, next, ferr := e.applyFailure(ctx, tx, def, run, task, att, failure, AttemptFailed, "task.failed", now)
			if ferr != nil {
				return ferr
			}
			resp = &ResultResponse{
				Accepted: true, AttemptStatus: att.Status, TaskStatus: task.Status, WorkflowStatus: run.Status,
				RetryScheduled: retry, NextRunAt: next,
			}
			return nil
		}

		// Successful outcome.
		output := req.Output
		if len(output) == 0 {
			output = json.RawMessage("null")
		}
		var outRef *storage.ObjectRef
		outJSON := []byte(output)
		if e.store != nil && e.cfg.PayloadThreshold > 0 && len(outJSON) > e.cfg.PayloadThreshold {
			ref, perr := e.store.Put(ctx, fmt.Sprintf("outputs/%s/%s/%s/%s.json", run.OrganizationID, run.ID, task.ID, att.ID), outJSON, "application/json")
			if perr != nil {
				return fmt.Errorf("store task output object: %w", perr)
			}
			outRef = &ref
			outJSON = nil
		}
		if _, err := tx.Exec(ctx, `
			UPDATE task_attempts SET status = 'SUCCEEDED', completed_at = $2, output_json = $3, output_ref = $4, error_json = NULL, updated_at = $2
			WHERE id = $1`, att.ID, now, outJSON, refJSON(outRef)); err != nil {
			return fmt.Errorf("record attempt success: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE task_runs SET status = 'COMPLETED', completed_at = $2, output_json = $3, output_ref = $4, error_json = NULL,
			       current_attempt_id = NULL, updated_at = $2
			WHERE id = $1`, task.ID, now, outJSON, refJSON(outRef)); err != nil {
			return fmt.Errorf("record task completion: %w", err)
		}
		task.Status = TaskCompleted
		task.OutputJSON = outJSON
		task.OutputRef = outRef
		task.ErrorJSON = nil
		task.CompletedAt = &now
		task.CurrentAttemptID = nil
		att.Status = AttemptSucceeded
		durationMs := int64(0)
		if att.StartedAt != nil && !now.Before(*att.StartedAt) {
			durationMs = now.Sub(*att.StartedAt).Milliseconds()
		}
		attID := att.ID
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &task.ID, AttemptID: &attID, Type: "task.completed", Payload: map[string]any{
			"task_key": task.TaskKey, "attempt_number": att.AttemptNumber, "duration_ms": durationMs, "output_bytes": len(outJSON),
		}}); err != nil {
			return err
		}
		refs := eventRefs{runID: run.ID, orgID: run.OrganizationID, corr: run.CorrelationID}
		if err := e.enqueueEvent(ctx, tx, refs, events.TaskCompleted, &task.ID, &attID, map[string]any{
			"task_key": task.TaskKey, "task_type": task.TaskType, "attempt_number": att.AttemptNumber, "duration_ms": durationMs,
		}); err != nil {
			return err
		}
		e.observeTaskTerminal(task.TaskType, TaskCompleted, att.StartedAt, now)

		switch run.Status {
		case RunRunning:
			if err := e.releaseDependents(ctx, tx, def, run, task, now); err != nil {
				return err
			}
			if err := e.finalizeIfAllDone(ctx, tx, run, def, now); err != nil {
				return err
			}
		case RunCancelling:
			if _, err := e.finalizeCancelling(ctx, tx, run, now); err != nil {
				return err
			}
		}
		resp = &ResultResponse{Accepted: true, AttemptStatus: AttemptSucceeded, TaskStatus: TaskCompleted, WorkflowStatus: run.Status}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// releaseDependents decrements remaining_dependencies for direct dependents of
// a completed task. The counter is guarded by remaining_dependencies > 0 so it
// can never go negative, and duplicate completions are impossible because a
// task run becomes COMPLETED exactly once.
func (e *Engine) releaseDependents(ctx context.Context, tx pgx.Tx, def *workflows.Definition, run *runState, completed *taskState, now time.Time) error {
	rows, err := tx.Query(ctx, `
		UPDATE task_runs SET remaining_dependencies = remaining_dependencies - 1, updated_at = $3
		WHERE workflow_run_id = $1 AND status = 'BLOCKED' AND remaining_dependencies > 0 AND $2 = ANY(depends_on)
		RETURNING id, task_key, remaining_dependencies`, run.ID, completed.TaskKey, now)
	if err != nil {
		return fmt.Errorf("decrement dependencies: %w", err)
	}
	type depUpdate struct {
		id        uuid.UUID
		key       string
		remaining int
	}
	var updates []depUpdate
	for rows.Next() {
		var du depUpdate
		if err := rows.Scan(&du.id, &du.key, &du.remaining); err != nil {
			rows.Close()
			return err
		}
		updates = append(updates, du)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, du := range updates {
		if du.remaining != 0 {
			continue
		}
		delay := time.Duration(0)
		if t, ok := def.Tasks[du.key]; ok {
			delay = t.Delay.Std()
		}
		var readyID uuid.UUID
		err := tx.QueryRow(ctx, `
			UPDATE task_runs SET status = 'READY', next_run_at = $2, updated_at = $3
			WHERE id = $1 AND status = 'BLOCKED' AND remaining_dependencies = 0
			RETURNING id`, du.id, now.Add(delay), now).Scan(&readyID)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			return fmt.Errorf("mark task ready: %w", err)
		}
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &readyID, Type: "task.ready", Payload: map[string]any{
			"task_key": du.key, "triggered_by": completed.TaskKey,
		}}); err != nil {
			return err
		}
	}
	return nil
}

// AcceptRequest asks the control plane to let a worker start an attempt.
type AcceptRequest struct {
	AttemptID  uuid.UUID
	TaskRunID  uuid.UUID
	LeaseToken uuid.UUID
	WorkerID   uuid.UUID
}

// AcceptResponse describes the outcome of accepting a task attempt.
type AcceptResponse struct {
	AlreadyAccepted bool      `json:"already_accepted"`
	TaskKey         string    `json:"task_key"`
	TaskType        string    `json:"task_type"`
	WorkflowRunID   uuid.UUID `json:"workflow_run_id"`
	AttemptNumber   int       `json:"attempt_number"`
	Deadline        time.Time `json:"deadline"`
	LeaseExpiresAt  time.Time `json:"lease_expires_at"`
}

// AcceptTask transitions a LEASED attempt to RUNNING and assigns it to the
// accepting worker. The first worker to win this transition executes the
// attempt; other workers holding a copy of the dispatch message observe
// ErrAttemptNotLeased / ErrStaleLease and drop their copy.
func (e *Engine) AcceptTask(ctx context.Context, req AcceptRequest) (*AcceptResponse, error) {
	loc, err := locateAttempt(ctx, e.pool, req.AttemptID)
	if err != nil {
		return nil, err
	}
	if loc.TaskRunID != req.TaskRunID {
		return nil, ErrAttemptNotFound
	}
	var resp *AcceptResponse
	err = e.WithTx(ctx, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, loc.WorkflowRunID)
		if err != nil {
			return err
		}
		task, err := lockTask(ctx, tx, loc.TaskRunID)
		if err != nil {
			return err
		}
		att, err := lockAttempt(ctx, tx, req.AttemptID)
		if err != nil {
			return err
		}
		if att.LeaseToken != req.LeaseToken {
			return ErrStaleLease
		}
		if att.Status == AttemptRunning && att.WorkerID != nil && *att.WorkerID == req.WorkerID {
			resp = &AcceptResponse{AlreadyAccepted: true, TaskKey: task.TaskKey, TaskType: task.TaskType, WorkflowRunID: run.ID,
				AttemptNumber: att.AttemptNumber, Deadline: att.DeadlineAt, LeaseExpiresAt: att.LeaseExpiresAt}
			return nil
		}
		if att.Status != AttemptLeased {
			return ErrAttemptNotLeased
		}
		if run.Status != RunRunning {
			return ErrRunNotRunning
		}
		if task.CurrentAttemptID == nil || *task.CurrentAttemptID != att.ID {
			return ErrStaleLease
		}
		var workerStatus string
		err = tx.QueryRow(ctx, `SELECT status FROM workers WHERE id = $1`, req.WorkerID).Scan(&workerStatus)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && workerStatus != "ONLINE") {
			return ErrWorkerNotRegistered
		}
		if err != nil {
			return fmt.Errorf("check worker: %w", err)
		}
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		if !now.Before(att.DeadlineAt) {
			// Deadline already passed: expire the attempt now instead of letting
			// a worker begin doomed work.
			def, derr := loadDefinition(ctx, tx, run.WorkflowVersionID)
			if derr != nil {
				return derr
			}
			failure := &Failure{Code: "TASK_TIMEOUT", Message: "task execution deadline exceeded before a worker accepted it", Retryable: true, TimedOut: true}
			if e.metrics != nil {
				e.metrics.TaskTimeoutsTotal.Inc()
			}
			if _, _, ferr := e.applyFailure(ctx, tx, def, run, task, att, failure, AttemptTimedOut, "task.timed_out", now); ferr != nil {
				return ferr
			}
			return ErrAttemptNotActive
		}
		leaseExpiry := now.Add(e.cfg.LeaseTTL)
		if att.DeadlineAt.Before(leaseExpiry) {
			leaseExpiry = att.DeadlineAt
		}
		if _, err := tx.Exec(ctx, `
			UPDATE task_attempts SET status = 'RUNNING', worker_id = $2, started_at = $3, heartbeat_at = $3,
			       lease_expires_at = $4, updated_at = $3
			WHERE id = $1`, att.ID, req.WorkerID, now, leaseExpiry); err != nil {
			return fmt.Errorf("accept attempt: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE task_runs SET status = 'RUNNING', started_at = COALESCE(started_at, $2), updated_at = $2 WHERE id = $1`, task.ID, now); err != nil {
			return fmt.Errorf("mark task running: %w", err)
		}
		attID := att.ID
		if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, TaskRunID: &task.ID, AttemptID: &attID, Type: "task.running", Payload: map[string]any{
			"task_key": task.TaskKey, "attempt_number": att.AttemptNumber, "worker_id": req.WorkerID,
		}}); err != nil {
			return err
		}
		resp = &AcceptResponse{TaskKey: task.TaskKey, TaskType: task.TaskType, WorkflowRunID: run.ID, AttemptNumber: att.AttemptNumber,
			Deadline: att.DeadlineAt, LeaseExpiresAt: leaseExpiry}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// LeaseRef identifies one active lease held by a worker.
type LeaseRef struct {
	AttemptID  uuid.UUID
	LeaseToken uuid.UUID
}

// LeaseDirective instructs a worker to stop working on an attempt.
type LeaseDirective struct {
	AttemptID uuid.UUID `json:"attempt_id"`
	Reason    string    `json:"reason"`
}

// HeartbeatResult is the response to a worker heartbeat.
type HeartbeatResult struct {
	WorkerID        uuid.UUID        `json:"worker_id"`
	Status          string           `json:"status"`
	Renewed         int              `json:"renewed"`
	Cancel          []LeaseDirective `json:"cancel"`
	ServerTime      time.Time        `json:"server_time"`
	LeaseTTLSeconds int              `json:"lease_ttl_seconds"`
}

// Heartbeat updates worker liveness and renews the leases of its running
// attempts. A lease is renewed only while both the attempt and its workflow
// run are RUNNING and the attempt deadline has not passed. Any lease that
// cannot be renewed is returned as a cancellation directive with a reason so
// the worker stops executing it promptly.
func (e *Engine) Heartbeat(ctx context.Context, workerID uuid.UUID, leases []LeaseRef) (*HeartbeatResult, error) {
	res := &HeartbeatResult{WorkerID: workerID, Cancel: []LeaseDirective{}}
	err := e.WithTx(ctx, func(tx pgx.Tx) error {
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		res.ServerTime = now
		res.LeaseTTLSeconds = int(e.cfg.LeaseTTL.Seconds())
		var status string
		err = tx.QueryRow(ctx, `
			UPDATE workers SET last_heartbeat_at = $2, updated_at = $2
			WHERE id = $1 AND status IN ('ONLINE','DRAINING')
			RETURNING status`, workerID, now).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrWorkerNotRegistered
		}
		if err != nil {
			return fmt.Errorf("update worker heartbeat: %w", err)
		}
		res.Status = status
		leaseExpiry := now.Add(e.cfg.LeaseTTL)
		for _, lease := range leases {
			tag, err := tx.Exec(ctx, `
				UPDATE task_attempts a SET heartbeat_at = $4,
				       lease_expires_at = LEAST($5, a.deadline_at), updated_at = $4
				FROM workflow_runs r
				WHERE a.id = $1 AND a.lease_token = $2 AND a.worker_id = $3 AND a.status = 'RUNNING'
				  AND r.id = a.workflow_run_id AND r.status = 'RUNNING' AND a.deadline_at > $4`,
				lease.AttemptID, lease.LeaseToken, workerID, now, leaseExpiry)
			if err != nil {
				return fmt.Errorf("renew lease: %w", err)
			}
			if tag.RowsAffected() == 1 {
				res.Renewed++
				continue
			}
			reason, cerr := classifyLeaseFailure(ctx, tx, lease.AttemptID, lease.LeaseToken, now)
			if cerr != nil {
				return cerr
			}
			res.Cancel = append(res.Cancel, LeaseDirective{AttemptID: lease.AttemptID, Reason: reason})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return res, nil
}

func classifyLeaseFailure(ctx context.Context, q querier, attemptID, leaseToken uuid.UUID, now time.Time) (string, error) {
	var aStatus, rStatus string
	var deadlinePassed bool
	err := q.QueryRow(ctx, `
		SELECT a.status, r.status, (a.deadline_at <= $3)
		FROM task_attempts a JOIN workflow_runs r ON r.id = a.workflow_run_id
		WHERE a.id = $1 AND a.lease_token = $2`, attemptID, leaseToken, now).Scan(&aStatus, &rStatus, &deadlinePassed)
	if errors.Is(err, pgx.ErrNoRows) {
		return "unknown_attempt", nil
	}
	if err != nil {
		return "", fmt.Errorf("classify lease failure: %w", err)
	}
	switch {
	case rStatus == RunCancelling:
		return "cancelled", nil
	case IsTerminalRun(rStatus):
		return "workflow_terminated", nil
	case aStatus == AttemptCancelled:
		return "cancelled", nil
	case aStatus == AttemptTimedOut || deadlinePassed:
		return "deadline_exceeded", nil
	case aStatus == AttemptLeaseExpired:
		return "lease_expired", nil
	case aStatus == AttemptSucceeded || aStatus == AttemptFailed:
		return "already_finished", nil
	default:
		return "lease_lost", nil
	}
}

// ReportProgress stores the latest progress document of a running attempt and
// appends a task.progress history event.
func (e *Engine) ReportProgress(ctx context.Context, attemptID, leaseToken, workerID uuid.UUID, message string, progress json.RawMessage) error {
	if len(progress) == 0 {
		progress = json.RawMessage("null")
	}
	return e.WithTx(ctx, func(tx pgx.Tx) error {
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		var runID, taskID, orgID uuid.UUID
		leaseExpiry := now.Add(e.cfg.LeaseTTL)
		err = tx.QueryRow(ctx, `
			UPDATE task_attempts a SET progress = $4, heartbeat_at = $5, lease_expires_at = LEAST($6, a.deadline_at), updated_at = $5
			FROM workflow_runs r
			WHERE a.id = $1 AND a.lease_token = $2 AND a.worker_id = $3 AND a.status = 'RUNNING'
			  AND r.id = a.workflow_run_id AND r.status = 'RUNNING' AND a.deadline_at > $5
			RETURNING a.workflow_run_id, a.task_run_id, a.organization_id`,
			attemptID, leaseToken, workerID, progress, now, leaseExpiry).Scan(&runID, &taskID, &orgID)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrStaleLease
		}
		if err != nil {
			return fmt.Errorf("record progress: %w", err)
		}
		attID := attemptID
		return e.insertEvent(ctx, tx, eventRow{RunID: runID, OrgID: orgID, TaskRunID: &taskID, AttemptID: &attID, Type: "task.progress", Payload: map[string]any{
			"message": message, "progress": json.RawMessage(progress),
		}})
	})
}

// CancelNotification is a cancellation command awaiting delivery to a worker.
type CancelNotification struct {
	AttemptID     uuid.UUID
	TaskRunID     uuid.UUID
	WorkflowRunID uuid.UUID
	WorkerID      uuid.UUID
	Reason        string
}

// PendingCancelNotifications claims and returns running attempts whose workflow
// is CANCELLING and whose worker has not been notified yet. Concurrent API
// replicas are safe because rows are claimed with FOR UPDATE SKIP LOCKED.
func (e *Engine) PendingCancelNotifications(ctx context.Context, limit int) ([]CancelNotification, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := e.pool.Query(ctx, `
		WITH due AS (
			SELECT a.id, a.task_run_id, a.workflow_run_id, a.worker_id, COALESCE(r.cancel_reason, 'user') AS reason
			FROM task_attempts a JOIN workflow_runs r ON r.id = a.workflow_run_id
			WHERE a.status = 'RUNNING' AND a.worker_id IS NOT NULL AND a.cancel_requested_at IS NULL AND r.status = 'CANCELLING'
			ORDER BY a.id
			LIMIT $1
			FOR UPDATE OF a SKIP LOCKED
		)
		UPDATE task_attempts a SET cancel_requested_at = now(), updated_at = now()
		FROM due WHERE a.id = due.id
		RETURNING due.id, due.task_run_id, due.workflow_run_id, due.worker_id, due.reason`, limit)
	if err != nil {
		return nil, fmt.Errorf("claim cancel notifications: %w", err)
	}
	defer rows.Close()
	out := []CancelNotification{}
	for rows.Next() {
		var n CancelNotification
		if err := rows.Scan(&n.AttemptID, &n.TaskRunID, &n.WorkflowRunID, &n.WorkerID, &n.Reason); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

// ExpireAttempts finds attempts whose lease expired or whose execution
// deadline passed and applies the timeout / lease-expiry policy.
func (e *Engine) ExpireAttempts(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := e.pool.Query(ctx, `
		SELECT id FROM task_attempts
		WHERE status IN ('LEASED','RUNNING') AND (deadline_at <= now() OR lease_expires_at <= now())
		ORDER BY deadline_at
		LIMIT $1`, limit)
	if err != nil {
		return 0, fmt.Errorf("find expired attempts: %w", err)
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	expired := 0
	for _, id := range ids {
		ok, err := e.expireAttempt(ctx, id)
		if err != nil {
			return expired, err
		}
		if ok {
			expired++
		}
	}
	return expired, nil
}

func (e *Engine) expireAttempt(ctx context.Context, attemptID uuid.UUID) (bool, error) {
	loc, err := locateAttempt(ctx, e.pool, attemptID)
	if err != nil {
		if errors.Is(err, ErrAttemptNotFound) {
			return false, nil
		}
		return false, err
	}
	def, err := e.definitionForVersion(ctx, loc.WorkflowVersionID)
	if err != nil {
		return false, err
	}
	expired := false
	err = e.WithTx(ctx, func(tx pgx.Tx) error {
		run, err := lockRun(ctx, tx, loc.WorkflowRunID)
		if err != nil {
			return err
		}
		task, err := lockTask(ctx, tx, loc.TaskRunID)
		if err != nil {
			return err
		}
		att, err := lockAttempt(ctx, tx, attemptID)
		if err != nil {
			return err
		}
		if !IsActiveAttempt(att.Status) {
			return nil
		}
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		timedOut := !now.Before(att.DeadlineAt)
		leaseExpired := !now.Before(att.LeaseExpiresAt)
		if !timedOut && !leaseExpired {
			return nil
		}
		var (
			failure       *Failure
			attemptStatus string
			eventType     string
		)
		if timedOut {
			failure = &Failure{
				Code: "TASK_TIMEOUT", Message: "task execution deadline exceeded; attempt terminated by the reconciler",
				Retryable: true, TimedOut: true,
			}
			attemptStatus = AttemptTimedOut
			eventType = "task.timed_out"
			if e.metrics != nil {
				e.metrics.TaskTimeoutsTotal.Inc()
			}
		} else {
			failure = &Failure{
				Code: "LEASE_EXPIRED", Message: "worker lease expired before the attempt reported a result",
				Retryable: true,
			}
			attemptStatus = AttemptLeaseExpired
			eventType = "task.lease_expired"
			if e.metrics != nil {
				e.metrics.LeaseExpirationsTotal.Inc()
			}
		}
		if _, _, err := e.applyFailure(ctx, tx, def, run, task, att, failure, attemptStatus, eventType, now); err != nil {
			return err
		}
		expired = true
		return nil
	})
	return expired, err
}

// FinalizeCancelling finalizes CANCELLING runs that have no active attempts or
// whose cancellation grace period elapsed.
func (e *Engine) FinalizeCancelling(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := e.pool.Query(ctx, `
		SELECT r.id FROM workflow_runs r
		WHERE r.status = 'CANCELLING' AND (
			NOT EXISTS (SELECT 1 FROM task_attempts a WHERE a.workflow_run_id = r.id AND a.status IN ('LEASED','RUNNING'))
			OR (r.cancel_requested_at IS NOT NULL AND r.cancel_requested_at + ($1::bigint * interval '1 microsecond') <= now())
		)
		ORDER BY r.cancel_requested_at NULLS FIRST
		LIMIT $2`, micros(e.cfg.CancelGracePeriod), limit)
	if err != nil {
		return 0, fmt.Errorf("find finalizable cancellations: %w", err)
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	finalized := 0
	for _, runID := range ids {
		ok := false
		err := e.WithTx(ctx, func(tx pgx.Tx) error {
			run, err := lockRun(ctx, tx, runID)
			if err != nil {
				return err
			}
			if run.Status != RunCancelling {
				return nil
			}
			now, err := dbNow(ctx, tx)
			if err != nil {
				return err
			}
			ok, err = e.finalizeCancelling(ctx, tx, run, now)
			return err
		})
		if err != nil {
			return finalized, err
		}
		if ok {
			finalized++
		}
	}
	return finalized, nil
}

// ExpireWorkflowDeadlines moves PENDING/RUNNING runs whose workflow timeout
// elapsed into cancellation with reason timeout; finalization records them as
// TIMED_OUT.
func (e *Engine) ExpireWorkflowDeadlines(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := e.pool.Query(ctx, `
		SELECT id FROM workflow_runs
		WHERE status IN ('PENDING','RUNNING') AND deadline_at IS NOT NULL AND deadline_at <= now()
		ORDER BY deadline_at
		LIMIT $1`, limit)
	if err != nil {
		return 0, fmt.Errorf("find timed-out runs: %w", err)
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	expired := 0
	for _, runID := range ids {
		changed := false
		err := e.WithTx(ctx, func(tx pgx.Tx) error {
			run, err := lockRun(ctx, tx, runID)
			if err != nil {
				return err
			}
			if run.Status != RunPending && run.Status != RunRunning {
				return nil
			}
			if run.DeadlineAt == nil {
				return nil
			}
			now, err := dbNow(ctx, tx)
			if err != nil {
				return err
			}
			if now.Before(*run.DeadlineAt) {
				return nil
			}
			if err := e.beginCancel(ctx, tx, run, CancelReasonTimeout, now); err != nil {
				return err
			}
			changed = true
			return nil
		})
		if err != nil {
			return expired, err
		}
		if changed {
			expired++
		}
	}
	return expired, nil
}

// RepairTerminalRuns settles task runs left non-terminal on a terminal
// workflow run. Transactions keep state consistent, so this is a defensive
// safety net for states introduced by operator intervention or bugs.
func (e *Engine) RepairTerminalRuns(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := e.pool.Query(ctx, `
		SELECT r.id FROM workflow_runs r
		WHERE r.status IN ('COMPLETED','FAILED','CANCELLED','TIMED_OUT')
		  AND EXISTS (SELECT 1 FROM task_runs t WHERE t.workflow_run_id = r.id AND t.status IN ('BLOCKED','READY','RETRY_WAIT','SCHEDULED'))
		  AND NOT EXISTS (SELECT 1 FROM task_attempts a WHERE a.workflow_run_id = r.id AND a.status IN ('LEASED','RUNNING'))
		LIMIT $1`, limit)
	if err != nil {
		return 0, fmt.Errorf("find repairable runs: %w", err)
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	repaired := 0
	for _, runID := range ids {
		changed := false
		err := e.WithTx(ctx, func(tx pgx.Tx) error {
			run, err := lockRun(ctx, tx, runID)
			if err != nil {
				return err
			}
			if !IsTerminalRun(run.Status) {
				return nil
			}
			now, err := dbNow(ctx, tx)
			if err != nil {
				return err
			}
			cancelErr := failureJSON(&Failure{Code: "WORKFLOW_FAILED", Message: "task cancelled while repairing a terminal workflow run"})
			tag, err := tx.Exec(ctx, `
				UPDATE task_runs SET status = 'CANCELLED', completed_at = $2, current_attempt_id = NULL,
				       error_json = COALESCE(error_json, $3), updated_at = $2
				WHERE workflow_run_id = $1 AND status IN ('READY','RETRY_WAIT','SCHEDULED')`, run.ID, now, cancelErr)
			if err != nil {
				return err
			}
			n := tag.RowsAffected()
			if run.Status == RunFailed {
				skipErr := failureJSON(&Failure{Code: "DEPENDENCY_FAILED", Message: "task skipped while repairing a failed workflow run"})
				tag, err = tx.Exec(ctx, `
					UPDATE task_runs SET status = 'SKIPPED', completed_at = $2, error_json = COALESCE(error_json, $3), updated_at = $2
					WHERE workflow_run_id = $1 AND status = 'BLOCKED'`, run.ID, now, skipErr)
			} else {
				tag, err = tx.Exec(ctx, `
					UPDATE task_runs SET status = 'CANCELLED', completed_at = $2, error_json = COALESCE(error_json, $3), updated_at = $2
					WHERE workflow_run_id = $1 AND status = 'BLOCKED'`, run.ID, now, cancelErr)
			}
			if err != nil {
				return err
			}
			n += tag.RowsAffected()
			if n == 0 {
				return nil
			}
			if err := e.insertEvent(ctx, tx, eventRow{RunID: run.ID, OrgID: run.OrganizationID, Type: "run.repaired", Payload: map[string]any{
				"workflow_status": run.Status, "settled_tasks": n,
			}}); err != nil {
				return err
			}
			changed = true
			return nil
		})
		if err != nil {
			return repaired, err
		}
		if changed {
			repaired++
		}
	}
	return repaired, nil
}
