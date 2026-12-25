package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	_ "time/tzdata" // embed the IANA timezone database for portable timezone support

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/robfig/cron/v3"

	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// Schedule is a cron-triggered workflow launcher.
type Schedule struct {
	ID                uuid.UUID       `json:"id"`
	OrganizationID    uuid.UUID       `json:"organization_id"`
	WorkflowID        uuid.UUID       `json:"workflow_id"`
	WorkflowVersionID uuid.UUID       `json:"workflow_version_id"`
	WorkflowName      string          `json:"workflow_name"`
	WorkflowVersion   int             `json:"workflow_version"`
	Name              string          `json:"name"`
	Cron              string          `json:"cron"`
	Timezone          string          `json:"timezone"`
	Input             json.RawMessage `json:"input"`
	Enabled           bool            `json:"enabled"`
	NextRunAt         time.Time       `json:"next_run_at"`
	LastRunAt         *time.Time      `json:"last_run_at,omitempty"`
	LastWorkflowRunID *uuid.UUID      `json:"last_workflow_run_id,omitempty"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
}

// NextRun computes the next activation time of a 5-field cron expression in a
// timezone, strictly after from. Returned times are UTC.
func NextRun(expression, timezone string, from time.Time) (time.Time, error) {
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return time.Time{}, fmt.Errorf("schedule_expression must not be empty")
	}
	sched, err := cron.ParseStandard(expression)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid cron expression %q: %w", expression, err)
	}
	if timezone == "" {
		timezone = "UTC"
	}
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid timezone %q: %w", timezone, err)
	}
	return sched.Next(from.In(loc)).UTC(), nil
}

func validateCronAndTimezone(expr, tz string) error {
	_, err := NextRun(expr, tz, time.Now())
	return err
}

func normalizeTimezone(tz string) string {
	if strings.TrimSpace(tz) == "" {
		return "UTC"
	}
	return strings.TrimSpace(tz)
}

// CreateScheduleParams describes a new schedule.
type CreateScheduleParams struct {
	OrganizationID uuid.UUID
	WorkflowID     uuid.UUID
	Version        int // 0 = latest
	Name           string
	Cron           string
	Timezone       string
	Input          json.RawMessage
	Enabled        bool
	ActorID        *uuid.UUID
}

// CreateSchedule validates and stores a cron schedule pinned to an immutable
// workflow version.
func (e *Engine) CreateSchedule(ctx context.Context, p CreateScheduleParams) (*Schedule, error) {
	version, err := e.wf.GetVersion(ctx, p.OrganizationID, p.WorkflowID, p.Version)
	if err != nil {
		return nil, err
	}
	tz := normalizeTimezone(p.Timezone)
	if err := validateCronAndTimezone(p.Cron, tz); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidSchedule, err)
	}
	prepared, err := workflows.ValidateAndPrepareRunInput(&version.Definition, p.Input, int(e.cfg.MaxRunInputBytes))
	if err != nil {
		return nil, err
	}
	if len(p.Name) > 120 {
		return nil, fmt.Errorf("%w: name must be at most 120 characters", ErrInvalidSchedule)
	}
	id := uuid.New()
	nextRun, _ := NextRun(p.Cron, tz, time.Now().UTC())
	err = e.WithTx(ctx, func(tx pgx.Tx) error {
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		if !p.Enabled {
			nextRun = now
		} else {
			nextRun, _ = NextRun(p.Cron, tz, now)
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO scheduled_workflows (id, organization_id, workflow_definition_id, workflow_version_id, name,
			                                 schedule_expression, timezone, input_json, next_run_at, enabled, created_by, created_at, updated_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$12)`,
			id, p.OrganizationID, version.WorkflowDefinitionID, version.ID, strings.TrimSpace(p.Name),
			strings.TrimSpace(p.Cron), tz, prepared, nextRun, p.Enabled, p.ActorID, now)
		if err != nil {
			return fmt.Errorf("insert schedule: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return e.GetSchedule(ctx, p.OrganizationID, id)
}

const scheduleSelect = `
SELECT s.id, s.organization_id, s.workflow_definition_id, s.workflow_version_id, d.name, v.version, s.name,
       s.schedule_expression, s.timezone, s.input_json, s.enabled, s.next_run_at, s.last_run_at, s.last_workflow_run_id,
       s.created_at, s.updated_at
FROM scheduled_workflows s
JOIN workflow_definitions d ON d.id = s.workflow_definition_id
JOIN workflow_versions v ON v.id = s.workflow_version_id`

func scanSchedule(row pgx.Row) (*Schedule, error) {
	s := &Schedule{}
	var input []byte
	if err := row.Scan(&s.ID, &s.OrganizationID, &s.WorkflowID, &s.WorkflowVersionID, &s.WorkflowName, &s.WorkflowVersion, &s.Name,
		&s.Cron, &s.Timezone, &input, &s.Enabled, &s.NextRunAt, &s.LastRunAt, &s.LastWorkflowRunID, &s.CreatedAt, &s.UpdatedAt); err != nil {
		return nil, err
	}
	s.Input = rawOrNil(input)
	return s, nil
}

// GetSchedule returns one schedule in the organization.
func (e *Engine) GetSchedule(ctx context.Context, orgID, id uuid.UUID) (*Schedule, error) {
	s, err := scanSchedule(e.pool.QueryRow(ctx, scheduleSelect+` WHERE s.organization_id = $1 AND s.id = $2`, orgID, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrScheduleNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get schedule: %w", err)
	}
	return s, nil
}

// ListSchedules returns the organization's schedules newest first.
func (e *Engine) ListSchedules(ctx context.Context, orgID uuid.UUID, limit int) ([]Schedule, error) {
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := e.pool.Query(ctx, scheduleSelect+` WHERE s.organization_id = $1 ORDER BY s.created_at DESC, s.id DESC LIMIT $2`, orgID, limit)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	defer rows.Close()
	out := []Schedule{}
	for rows.Next() {
		s, err := scanSchedule(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *s)
	}
	return out, rows.Err()
}

// UpdateScheduleParams holds optional schedule updates.
type UpdateScheduleParams struct {
	Name     *string
	Cron     *string
	Timezone *string
	Input    json.RawMessage
	Enabled  *bool
}

// UpdateSchedule patches a schedule and recomputes its next activation time
// when the cron expression, timezone or enabled flag changes.
func (e *Engine) UpdateSchedule(ctx context.Context, orgID, id uuid.UUID, p UpdateScheduleParams) (*Schedule, error) {
	err := e.WithTx(ctx, func(tx pgx.Tx) error {
		now, err := dbNow(ctx, tx)
		if err != nil {
			return err
		}
		s, err := scanSchedule(tx.QueryRow(ctx, scheduleSelect+` WHERE s.organization_id = $1 AND s.id = $2 FOR UPDATE OF s`, orgID, id))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrScheduleNotFound
		}
		if err != nil {
			return fmt.Errorf("lock schedule: %w", err)
		}
		name, expr, tz, enabled := s.Name, s.Cron, s.Timezone, s.Enabled
		input := []byte(s.Input)
		if p.Name != nil {
			name = strings.TrimSpace(*p.Name)
			if len(name) > 120 {
				return fmt.Errorf("%w: name must be at most 120 characters", ErrInvalidSchedule)
			}
		}
		recompute := false
		if p.Cron != nil {
			expr = strings.TrimSpace(*p.Cron)
			recompute = true
		}
		if p.Timezone != nil {
			tz = normalizeTimezone(*p.Timezone)
			recompute = true
		}
		if p.Enabled != nil && *p.Enabled != enabled {
			enabled = *p.Enabled
			recompute = true
		}
		if p.Input != nil {
			var verDef []byte
			if err := tx.QueryRow(ctx, `SELECT definition_json FROM workflow_versions WHERE id = $1`, s.WorkflowVersionID).Scan(&verDef); err != nil {
				return fmt.Errorf("load schedule workflow version: %w", err)
			}
			def, derr := workflows.UnmarshalDefinition(verDef)
			if derr != nil {
				return derr
			}
			prepared, verr := workflows.ValidateAndPrepareRunInput(def, p.Input, int(e.cfg.MaxRunInputBytes))
			if verr != nil {
				return verr
			}
			input = prepared
		}
		nextRun := s.NextRunAt
		if recompute {
			if cerr := validateCronAndTimezone(expr, tz); cerr != nil {
				return fmt.Errorf("%w: %v", ErrInvalidSchedule, cerr)
			}
			if enabled {
				nextRun, _ = NextRun(expr, tz, now)
			} else {
				nextRun = now
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE scheduled_workflows SET name = $2, schedule_expression = $3, timezone = $4, input_json = $5,
			       enabled = $6, next_run_at = $7, updated_at = $8
			WHERE organization_id = $1 AND id = $9`,
			orgID, name, expr, tz, input, enabled, nextRun, now, id); err != nil {
			return fmt.Errorf("update schedule: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return e.GetSchedule(ctx, orgID, id)
}

// DeleteSchedule removes a schedule. Existing runs created by it are kept
// (workflow_runs.schedule_id becomes NULL).
func (e *Engine) DeleteSchedule(ctx context.Context, orgID, id uuid.UUID) error {
	tag, err := e.pool.Exec(ctx, `DELETE FROM scheduled_workflows WHERE organization_id = $1 AND id = $2`, orgID, id)
	if err != nil {
		return fmt.Errorf("delete schedule: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrScheduleNotFound
	}
	return nil
}

// ClaimDueSchedules triggers due schedules: for each due schedule, in one
// transaction, it claims the schedule row, creates and starts a workflow run
// (PENDING then immediately RUNNING with root tasks READY), advances
// next_run_at and records the trigger. Returns the number of runs created.
func (e *Engine) ClaimDueSchedules(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		limit = 20
	}
	triggered := 0
	for triggered < limit {
		didOne := false
		err := e.WithTx(ctx, func(tx pgx.Tx) error {
			var schedID uuid.UUID
			err := tx.QueryRow(ctx, `
				SELECT id FROM scheduled_workflows
				WHERE enabled AND next_run_at <= now()
				ORDER BY next_run_at, id
				LIMIT 1
				FOR UPDATE SKIP LOCKED`).Scan(&schedID)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("select due schedule: %w", err)
			}
			s, err := scanSchedule(tx.QueryRow(ctx, scheduleSelect+` WHERE s.id = $1 FOR UPDATE OF s`, schedID))
			if err != nil {
				return fmt.Errorf("lock due schedule: %w", err)
			}
			now, err := dbNow(ctx, tx)
			if err != nil {
				return err
			}
			if !s.Enabled || s.NextRunAt.After(now) {
				return nil
			}
			next, err := NextRun(s.Cron, s.Timezone, now)
			if err != nil {
				return fmt.Errorf("compute next schedule run: %w", err)
			}
			var verDef []byte
			if err := tx.QueryRow(ctx, `
				SELECT definition_json FROM workflow_versions WHERE id = $1`, s.WorkflowVersionID).Scan(&verDef); err != nil {
				return fmt.Errorf("load scheduled workflow version: %w", err)
			}
			def, err := workflows.UnmarshalDefinition(verDef)
			if err != nil {
				return err
			}
			order, err := workflows.TopologicalSort(def)
			if err != nil {
				return err
			}
			runID := uuid.New()
			correlationID := uuid.New()
			if _, err := tx.Exec(ctx, `
				INSERT INTO workflow_runs (id, workflow_version_id, organization_id, schedule_id, status, input_json,
				                           created_by, correlation_id, started_at, deadline_at, created_at, updated_at)
				VALUES ($1,$2,$3,$4,'RUNNING',$5,$6,$7,$8,$9,$8,$8)`,
				runID, s.WorkflowVersionID, s.OrganizationID, s.ID, []byte(s.Input), nil, correlationID,
				now, now.Add(def.Timeout.Std())); err != nil {
				return fmt.Errorf("insert scheduled workflow run: %w", err)
			}
			for _, key := range order {
				t := def.Tasks[key]
				deps := t.DependsOn
				if deps == nil {
					deps = []string{}
				}
				status := TaskBlocked
				nextRun := now.Add(t.Delay.Std())
				if len(deps) == 0 {
					status = TaskReady
				}
				if _, err := tx.Exec(ctx, `
					INSERT INTO task_runs (id, workflow_run_id, organization_id, task_key, task_type, queue, status, depends_on,
					                       dependency_count, remaining_dependencies, attempt_count, max_attempts, next_run_at, created_at, updated_at)
					VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$9,0,$10,$11,$12,$12)`,
					uuid.New(), runID, s.OrganizationID, key, t.Type, t.Queue, status, deps, len(deps), t.Policy().MaxAttempts, nextRun, now); err != nil {
					return fmt.Errorf("insert scheduled task run %q: %w", key, err)
				}
			}
			if _, err := tx.Exec(ctx, `
				UPDATE scheduled_workflows SET next_run_at = $2, last_run_at = $3, last_workflow_run_id = $4, updated_at = $3
				WHERE id = $1`, s.ID, next, now, runID); err != nil {
				return fmt.Errorf("advance schedule: %w", err)
			}
			if err := e.insertEvent(ctx, tx, eventRow{RunID: runID, OrgID: s.OrganizationID, Type: "workflow.run_created", Payload: map[string]any{
				"workflow_id": s.WorkflowID, "workflow_name": s.WorkflowName, "workflow_version": s.WorkflowVersion,
				"task_count": len(def.Tasks), "schedule_id": s.ID,
			}}); err != nil {
				return err
			}
			if err := e.insertEvent(ctx, tx, eventRow{RunID: runID, OrgID: s.OrganizationID, Type: "schedule.triggered", Payload: map[string]any{
				"schedule_id": s.ID, "schedule_name": s.Name, "cron": s.Cron, "timezone": s.Timezone, "next_run_at": next,
			}}); err != nil {
				return err
			}
			if err := e.insertEvent(ctx, tx, eventRow{RunID: runID, OrgID: s.OrganizationID, Type: "workflow.started", Payload: map[string]any{
				"schedule_id": s.ID, "deadline_at": now.Add(def.Timeout.Std()),
			}}); err != nil {
				return err
			}
			refs := eventRefs{runID: runID, orgID: s.OrganizationID, corr: correlationID}
			if err := e.enqueueEvent(ctx, tx, refs, events.WorkflowCreated, nil, nil, map[string]any{
				"run_id": runID, "workflow_id": s.WorkflowID, "workflow_name": s.WorkflowName, "workflow_version": s.WorkflowVersion, "schedule_id": s.ID,
			}); err != nil {
				return err
			}
			if err := e.enqueueEvent(ctx, tx, refs, events.WorkflowStarted, nil, nil, map[string]any{
				"run_id": runID, "schedule_id": s.ID, "deadline_at": now.Add(def.Timeout.Std()),
			}); err != nil {
				return err
			}
			didOne = true
			return nil
		})
		if err != nil {
			return triggered, err
		}
		if !didOne {
			break
		}
		triggered++
	}
	return triggered, nil
}
