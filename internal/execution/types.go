// Package execution implements Spindle's durable execution engine: workflow
// runs, task runs, attempts, leases, retries, cancellation and completion.
// Every state transition is a single PostgreSQL transaction that also writes
// execution events and transactional outbox rows.
package execution

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"

	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// Workflow run states.
const (
	RunPending    = "PENDING"
	RunRunning    = "RUNNING"
	RunCompleted  = "COMPLETED"
	RunFailed     = "FAILED"
	RunCancelling = "CANCELLING"
	RunCancelled  = "CANCELLED"
	RunTimedOut   = "TIMED_OUT"
)

// Task run states.
const (
	TaskBlocked   = "BLOCKED"
	TaskReady     = "READY"
	TaskScheduled = "SCHEDULED" // claimed, attempt reserved, dispatch pending/awaiting worker acceptance
	TaskRunning   = "RUNNING"
	TaskRetryWait = "RETRY_WAIT"
	TaskCompleted = "COMPLETED"
	TaskFailed    = "FAILED"
	TaskCancelled = "CANCELLED"
	TaskTimedOut  = "TIMED_OUT"
	TaskSkipped   = "SKIPPED"
)

// Task attempt states. CREATED is accepted by the schema for forward
// compatibility, but attempts are persisted directly as LEASED because attempt
// creation and lease reservation happen in one atomic transition.
const (
	AttemptCreated      = "CREATED"
	AttemptLeased       = "LEASED"
	AttemptRunning      = "RUNNING"
	AttemptSucceeded    = "SUCCEEDED"
	AttemptFailed       = "FAILED"
	AttemptTimedOut     = "TIMED_OUT"
	AttemptLeaseExpired = "LEASE_EXPIRED"
	AttemptCancelled    = "CANCELLED"
)

// Cancellation reasons stored on workflow_runs.cancel_reason.
const (
	CancelReasonUser    = "user"
	CancelReasonTimeout = "timeout"
)

var runTransitions = map[string]map[string]bool{
	RunPending:    {RunRunning: true, RunCancelling: true},
	RunRunning:    {RunCompleted: true, RunFailed: true, RunCancelling: true},
	RunCancelling: {RunCancelled: true, RunTimedOut: true},
	RunFailed:     {RunRunning: true}, // explicit retry-run recovery
	RunTimedOut:   {RunRunning: true}, // explicit retry-run recovery
}

var taskTransitions = map[string]map[string]bool{
	TaskBlocked:   {TaskReady: true, TaskCancelled: true, TaskSkipped: true, TaskBlocked: true},
	TaskReady:     {TaskScheduled: true, TaskCancelled: true},
	TaskScheduled: {TaskRunning: true, TaskCancelled: true, TaskFailed: true, TaskReady: true},
	TaskRunning:   {TaskCompleted: true, TaskFailed: true, TaskTimedOut: true, TaskRetryWait: true, TaskCancelled: true},
	TaskRetryWait: {TaskScheduled: true, TaskCancelled: true, TaskRunning: true},
	// Explicit retry-run recovery can reset terminal tasks.
	TaskFailed:    {TaskReady: true},
	TaskTimedOut:  {TaskReady: true},
	TaskCancelled: {TaskBlocked: true, TaskReady: true},
	TaskSkipped:   {TaskBlocked: true},
}

var attemptTransitions = map[string]map[string]bool{
	AttemptCreated:      {AttemptLeased: true},
	AttemptLeased:       {AttemptRunning: true, AttemptCancelled: true, AttemptTimedOut: true, AttemptLeaseExpired: true, AttemptLeased: true},
	AttemptRunning:      {AttemptSucceeded: true, AttemptFailed: true, AttemptTimedOut: true, AttemptLeaseExpired: true, AttemptCancelled: true},
	AttemptTimedOut:     {AttemptFailed: true}, // reconciler finalizes a timed-out running attempt as failed when reporting? not used; kept closed
	AttemptSucceeded:    {},
	AttemptFailed:       {},
	AttemptLeaseExpired: {},
	AttemptCancelled:    {},
}

// CanTransitionRun reports whether a workflow run transition is legal.
func CanTransitionRun(from, to string) bool { return runTransitions[from][to] }

// CanTransitionTask reports whether a task run transition is legal.
func CanTransitionTask(from, to string) bool { return taskTransitions[from][to] }

// CanTransitionAttempt reports whether an attempt transition is legal.
func CanTransitionAttempt(from, to string) bool { return attemptTransitions[from][to] }

// IsTerminalRun reports whether the run status is terminal.
func IsTerminalRun(status string) bool {
	switch status {
	case RunCompleted, RunFailed, RunCancelled, RunTimedOut:
		return true
	}
	return false
}

// IsTerminalTask reports whether the task status is terminal.
func IsTerminalTask(status string) bool {
	switch status {
	case TaskCompleted, TaskFailed, TaskCancelled, TaskTimedOut, TaskSkipped:
		return true
	}
	return false
}

// IsTerminalAttemptStatus reports whether an attempt status is terminal.
func IsTerminalAttemptStatus(status string) bool {
	switch status {
	case AttemptSucceeded, AttemptFailed, AttemptTimedOut, AttemptLeaseExpired, AttemptCancelled:
		return true
	}
	return false
}

// Worker-reported outcome values.
const (
	OutcomeSucceeded = "SUCCEEDED"
	OutcomeFailed    = "FAILED"
)

// Canonical failure codes.
const (
	CodeTaskFailed       = "TASK_FAILED"
	CodeTaskTimeout      = "TASK_TIMEOUT"
	CodeLeaseExpired     = "LEASE_EXPIRED"
	CodeInputResolution  = "INPUT_RESOLUTION_ERROR"
	CodeRetryExhausted   = "RETRY_BUDGET_EXHAUSTED"
	CodeWorkflowFailed   = "WORKFLOW_FAILED"
	CodeDependencyFailed = "DEPENDENCY_FAILED"
)

func micros(d time.Duration) int64 { return d.Microseconds() }

// IsActiveAttempt reports whether an attempt still owns a lease.
func IsActiveAttempt(status string) bool {
	return status == AttemptLeased || status == AttemptRunning
}

// RunFilter filters workflow run listings.
type RunFilter struct {
	WorkflowID *uuid.UUID
	Status     string
	Limit      int
	Cursor     string
}

// Failure is the structured error recorded on attempts, tasks and runs.
type Failure struct {
	Code          string `json:"code"`
	Message       string `json:"message"`
	Retryable     bool   `json:"retryable,omitempty"`
	TimedOut      bool   `json:"timed_out,omitempty"`
	TaskKey       string `json:"task_key,omitempty"`
	TaskType      string `json:"task_type,omitempty"`
	AttemptID     string `json:"attempt_id,omitempty"`
	AttemptNumber int    `json:"attempt_number,omitempty"`
	WorkerID      string `json:"worker_id,omitempty"`
}

// LogLine is one structured log line captured during an attempt.
type LogLine struct {
	Timestamp time.Time `json:"ts"`
	Level     string    `json:"level"`
	Message   string    `json:"message"`
}

// WorkflowRun is the API-facing view of a workflow run.
type WorkflowRun struct {
	ID                uuid.UUID          `json:"id"`
	OrganizationID    uuid.UUID          `json:"organization_id"`
	WorkflowID        uuid.UUID          `json:"workflow_id"`
	WorkflowVersionID uuid.UUID          `json:"workflow_version_id"`
	WorkflowName      string             `json:"workflow_name"`
	WorkflowVersion   int                `json:"workflow_version"`
	Status            string             `json:"status"`
	Input             json.RawMessage    `json:"input"`
	InputRef          *storage.ObjectRef `json:"input_ref,omitempty"`
	Output            json.RawMessage    `json:"output,omitempty"`
	OutputRef         *storage.ObjectRef `json:"output_ref,omitempty"`
	Error             json.RawMessage    `json:"error,omitempty"`
	CancelReason      *string            `json:"cancel_reason,omitempty"`
	CancelRequestedAt *time.Time         `json:"cancel_requested_at,omitempty"`
	DeadlineAt        *time.Time         `json:"deadline_at,omitempty"`
	StartedAt         *time.Time         `json:"started_at,omitempty"`
	CompletedAt       *time.Time         `json:"completed_at,omitempty"`
	ScheduleID        *uuid.UUID         `json:"schedule_id,omitempty"`
	CorrelationID     uuid.UUID          `json:"correlation_id"`
	CreatedAt         time.Time          `json:"created_at"`
	UpdatedAt         time.Time          `json:"updated_at"`
}

// TaskRun is the API-facing view of a task run.
type TaskRun struct {
	ID                    uuid.UUID          `json:"id"`
	WorkflowRunID         uuid.UUID          `json:"workflow_run_id"`
	TaskKey               string             `json:"task_key"`
	TaskType              string             `json:"task_type"`
	Queue                 string             `json:"queue"`
	Status                string             `json:"status"`
	DependsOn             []string           `json:"depends_on"`
	DependencyCount       int                `json:"dependency_count"`
	RemainingDependencies int                `json:"remaining_dependencies"`
	AttemptCount          int                `json:"attempt_count"`
	MaxAttempts           int                `json:"max_attempts"`
	CurrentAttemptID      *uuid.UUID         `json:"current_attempt_id,omitempty"`
	NextRunAt             time.Time          `json:"next_run_at"`
	StartedAt             *time.Time         `json:"started_at,omitempty"`
	CompletedAt           *time.Time         `json:"completed_at,omitempty"`
	Output                json.RawMessage    `json:"output,omitempty"`
	OutputRef             *storage.ObjectRef `json:"output_ref,omitempty"`
	Error                 json.RawMessage    `json:"error,omitempty"`
	CreatedAt             time.Time          `json:"created_at"`
	UpdatedAt             time.Time          `json:"updated_at"`
}

// Attempt is the API-facing view of a task attempt.
type Attempt struct {
	ID                uuid.UUID          `json:"id"`
	TaskRunID         uuid.UUID          `json:"task_run_id"`
	AttemptNumber     int                `json:"attempt_number"`
	TaskType          string             `json:"task_type"`
	WorkerID          *uuid.UUID         `json:"worker_id,omitempty"`
	Status            string             `json:"status"`
	LeaseExpiresAt    time.Time          `json:"lease_expires_at"`
	DeadlineAt        time.Time          `json:"deadline_at"`
	StartedAt         *time.Time         `json:"started_at,omitempty"`
	HeartbeatAt       *time.Time         `json:"heartbeat_at,omitempty"`
	CompletedAt       *time.Time         `json:"completed_at,omitempty"`
	CancelRequestedAt *time.Time         `json:"cancel_requested_at,omitempty"`
	Error             json.RawMessage    `json:"error,omitempty"`
	Output            json.RawMessage    `json:"output,omitempty"`
	OutputRef         *storage.ObjectRef `json:"output_ref,omitempty"`
	Progress          json.RawMessage    `json:"progress,omitempty"`
	LogCount          int                `json:"log_count"`
	CreatedAt         time.Time          `json:"created_at"`
	UpdatedAt         time.Time          `json:"updated_at"`
}

// TaskDetail bundles a task run with its latest available definition and attempts.
type TaskDetail struct {
	TaskRun
	Definition TaskDefinition `json:"definition"`
	Attempts   []Attempt      `json:"attempts"`
}

// TaskDefinition is the subset of the workflow definition relevant to the UI.
type TaskDefinition struct {
	Type      string   `json:"type"`
	DependsOn []string `json:"depends_on"`
	Timeout   string   `json:"timeout"`
	Retry     struct {
		MaxAttempts  int     `json:"max_attempts"`
		InitialDelay string  `json:"initial_delay"`
		MaxDelay     string  `json:"max_delay"`
		Multiplier   float64 `json:"multiplier"`
		Jitter       bool    `json:"jitter"`
	} `json:"retry"`
	Queue string `json:"queue"`
}

// RunDetail is the full view of one workflow run.
type RunDetail struct {
	Run        WorkflowRun           `json:"run"`
	Workflow   RunWorkflow           `json:"workflow"`
	Tasks      []TaskDetail          `json:"tasks"`
	Summary    RunSummary            `json:"summary"`
	Definition *workflows.Definition `json:"definition,omitempty"`
}

// RunWorkflow identifies the workflow and version a run executes.
type RunWorkflow struct {
	ID          uuid.UUID `json:"id"`
	Name        string    `json:"name"`
	Version     int       `json:"version"`
	Description string    `json:"description"`
	Timeout     string    `json:"timeout"`
}

// RunSummary holds derived task counters for dashboards.
type RunSummary struct {
	TotalTasks     int `json:"total_tasks"`
	CompletedTasks int `json:"completed_tasks"`
	FailedTasks    int `json:"failed_tasks"`
	ActiveTasks    int `json:"active_tasks"`
	BlockedTasks   int `json:"blocked_tasks"`
}

// Event is one durable execution history entry.
type Event struct {
	ID         int64           `json:"id"`
	RunID      uuid.UUID       `json:"workflow_run_id"`
	TaskRunID  *uuid.UUID      `json:"task_run_id,omitempty"`
	AttemptID  *uuid.UUID      `json:"attempt_id,omitempty"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	OccurredAt time.Time       `json:"occurred_at"`
}

// TaskLogs groups captured worker log lines for one attempt.
type TaskLogs struct {
	TaskRunID     uuid.UUID `json:"task_run_id"`
	TaskKey       string    `json:"task_key"`
	AttemptID     uuid.UUID `json:"attempt_id"`
	AttemptNumber int       `json:"attempt_number"`
	Lines         []LogLine `json:"lines"`
}
