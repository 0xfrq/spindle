// Package events defines the versioned message envelope published through the
// transactional outbox and the canonical event type names.
package events

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/spindle-workflow/spindle/internal/platform/storage"
)

// Event types produced by the execution engine.
const (
	WorkflowCreated    = "workflow.created"
	WorkflowStarted    = "workflow.started"
	WorkflowCompleted  = "workflow.completed"
	WorkflowFailed     = "workflow.failed"
	WorkflowCancelling = "workflow.cancelling"
	WorkflowCancelled  = "workflow.cancelled"
	WorkflowTimedOut   = "workflow.timed_out"
	WorkflowRetried    = "workflow.retried"
	TaskDispatched     = "task.dispatched"
	TaskCompleted      = "task.completed"
	TaskFailed         = "task.failed"
	TaskDeadLettered   = "task.deadlettered"
)

// EnvelopeVersion is the current wire envelope version.
const EnvelopeVersion = 1

// Envelope is the versioned message frame used on every JetStream subject.
type Envelope struct {
	Version        int             `json:"version"`
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	OccurredAt     time.Time       `json:"occurred_at"`
	OrganizationID *uuid.UUID      `json:"organization_id,omitempty"`
	WorkflowRunID  *uuid.UUID      `json:"workflow_run_id,omitempty"`
	TaskRunID      *uuid.UUID      `json:"task_run_id,omitempty"`
	AttemptID      *uuid.UUID      `json:"attempt_id,omitempty"`
	CorrelationID  *uuid.UUID      `json:"correlation_id,omitempty"`
	Data           json.RawMessage `json:"data,omitempty"`
}

// DispatchMessage is the payload of a task dispatch event. It contains
// everything a worker needs to accept and execute one attempt.
type DispatchMessage struct {
	Version        int                `json:"version"`
	MessageID      string             `json:"message_id"`
	WorkflowRunID  uuid.UUID          `json:"workflow_run_id"`
	TaskRunID      uuid.UUID          `json:"task_run_id"`
	AttemptID      uuid.UUID          `json:"attempt_id"`
	OrganizationID uuid.UUID          `json:"organization_id"`
	AttemptNumber  int                `json:"attempt_number"`
	TaskKey        string             `json:"task_key"`
	TaskType       string             `json:"task_type"`
	Queue          string             `json:"queue"`
	LeaseToken     uuid.UUID          `json:"lease_token"`
	CorrelationID  uuid.UUID          `json:"correlation_id"`
	Deadline       time.Time          `json:"deadline"`
	CreatedAt      time.Time          `json:"created_at"`
	Input          json.RawMessage    `json:"input,omitempty"`
	InputRef       *storage.ObjectRef `json:"input_ref,omitempty"`
}

// Subject builds the NATS subject for an event type under the given prefix.
func Subject(prefix, eventType string) string {
	switch {
	case strings.HasPrefix(eventType, "workflow."):
		return prefix + ".workflows." + strings.TrimPrefix(eventType, "workflow.")
	case strings.HasPrefix(eventType, "task."):
		return prefix + ".tasks." + strings.TrimPrefix(eventType, "task.")
	default:
		return prefix + ".events." + eventType
	}
}

// TaskReadySubject builds the dispatch subject for a task type.
func TaskReadySubject(prefix, taskType string) string {
	return prefix + ".tasks.ready." + taskType
}
