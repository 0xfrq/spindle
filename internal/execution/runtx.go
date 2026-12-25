package execution

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// CreateRun validates the run input, resolves the requested workflow version
// and durably inserts a PENDING run with all task runs BLOCKED in its own
// transaction. No task executes in the caller's process: the scheduler
// promotes and dispatches tasks afterwards.
func (e *Engine) CreateRun(ctx context.Context, p CreateRunParams) (*RunDetail, error) {
	var runID uuid.UUID
	err := e.WithTx(ctx, func(tx pgx.Tx) error {
		id, err := e.CreateRunInTx(ctx, tx, p)
		if err != nil {
			return err
		}
		runID = id
		return nil
	})
	if err != nil {
		return nil, err
	}
	return e.GetRun(ctx, p.OrganizationID, runID)
}

// CreateRunInTx is CreateRun inside a caller-provided transaction. The
// scheduler uses it to create scheduled runs and advance the schedule's
// next_run_at atomically, so a schedule firing happens exactly once per slot.
func (e *Engine) CreateRunInTx(ctx context.Context, tx pgx.Tx, p CreateRunParams) (uuid.UUID, error) {
	version, err := e.wf.GetVersion(ctx, p.OrganizationID, p.WorkflowID, p.Version)
	if err != nil {
		return uuid.Nil, err
	}
	def := &version.Definition
	prepared, err := workflows.ValidateAndPrepareRunInput(def, p.Input, int(e.cfg.MaxRunInputBytes))
	if err != nil {
		return uuid.Nil, err
	}
	order, err := workflows.TopologicalSort(def)
	if err != nil {
		return uuid.Nil, fmt.Errorf("workflow definition is not runnable: %w", err)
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
			return uuid.Nil, fmt.Errorf("store run input object: %w", perr)
		}
		inputRef = &ref
		inputJSON = []byte("{}")
	}
	now, err := dbNow(ctx, tx)
	if err != nil {
		return uuid.Nil, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO workflow_runs (id, workflow_version_id, organization_id, schedule_id, status, input_json, input_ref,
		                           created_by, correlation_id, created_at, updated_at)
		VALUES ($1, $2, $3, $4, 'PENDING', $5, $6, $7, $8, $9, $9)`,
		runID, version.ID, p.OrganizationID, p.ScheduleID, inputJSON, refJSON(inputRef), p.ActorID, correlationID, now); err != nil {
		return uuid.Nil, fmt.Errorf("insert workflow run: %w", err)
	}
	for _, key := range order {
		t := def.Tasks[key]
		deps := t.DependsOn
		if deps == nil {
			deps = []string{}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO task_runs (id, workflow_run_id, organization_id, task_key, task_type, queue, status, depends_on,
			                       dependency_count, remaining_dependencies, attempt_count, max_attempts, next_run_at, created_at, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, 'BLOCKED', $7, $8, $8, 0, $9, $10, $11, $11)`,
			uuid.New(), runID, p.OrganizationID, key, t.Type, t.Queue, deps, len(deps), t.Policy().MaxAttempts,
			now.Add(t.Delay.Std()), now); err != nil {
			return uuid.Nil, fmt.Errorf("insert task run %q: %w", key, err)
		}
	}
	if err := e.insertEvent(ctx, tx, eventRow{RunID: runID, OrgID: p.OrganizationID, Type: "workflow.run_created", Payload: map[string]any{
		"workflow_id": version.WorkflowDefinitionID, "workflow_name": def.Name, "workflow_version": def.Version,
		"task_count": len(def.Tasks), "schedule_id": p.ScheduleID,
	}}); err != nil {
		return uuid.Nil, err
	}
	refs := eventRefs{runID: runID, orgID: p.OrganizationID, corr: correlationID}
	if err := e.enqueueEvent(ctx, tx, refs, events.WorkflowCreated, nil, nil, map[string]any{
		"run_id": runID, "workflow_id": version.WorkflowDefinitionID, "workflow_name": def.Name,
		"workflow_version": def.Version, "schedule_id": p.ScheduleID,
	}); err != nil {
		return uuid.Nil, err
	}
	return runID, nil
}

var _ = json.RawMessage{}
