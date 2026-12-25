package api

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/spindle-workflow/spindle/internal/execution"
)

var validRunStatuses = map[string]bool{
	execution.RunPending: true, execution.RunRunning: true, execution.RunCompleted: true, execution.RunFailed: true,
	execution.RunCancelling: true, execution.RunCancelled: true, execution.RunTimedOut: true,
}

type createRunRequest struct {
	Version       int             `json:"version"`
	WorkflowID    *uuid.UUID      `json:"workflow_id"`
	WorkflowName  string          `json:"workflow_name"`
	Input         json.RawMessage `json:"input"`
	CorrelationID *uuid.UUID      `json:"correlation_id"`
}

func normalizeRunInput(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return json.RawMessage(`{}`), nil
	}
	if !json.Valid([]byte(trimmed)) {
		return nil, badRequest("input must be valid JSON")
	}
	return json.RawMessage(trimmed), nil
}

func (s *Server) startRun(w http.ResponseWriter, r *http.Request, req createRunRequest, workflowID uuid.UUID) {
	input, err := normalizeRunInput(req.Input)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	params := execution.CreateRunParams{
		OrganizationID: s.orgID(r), WorkflowID: workflowID, Version: req.Version, Input: input, ActorID: s.actorID(r),
	}
	if req.CorrelationID != nil {
		params.CorrelationID = *req.CorrelationID
	}
	detail, err := s.engine.CreateRun(r.Context(), params)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.recordAudit(r, "run.created", "workflow_run", detail.Run.ID.String(), map[string]any{
		"workflow_id": detail.Run.WorkflowID, "workflow_name": detail.Run.WorkflowName, "workflow_version": detail.Run.WorkflowVersion,
	})
	writeJSON(w, http.StatusCreated, detail)
}

func (s *Server) handleCreateRun(w http.ResponseWriter, r *http.Request) {
	workflowID, err := pathUUID(r, "workflowID", "invalid_workflow_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	var req createRunRequest
	if r.ContentLength == 0 {
		req = createRunRequest{}
	} else if err := decodeJSON(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	// Scope check: workflow must belong to the caller's organization.
	if _, err := s.workflowForOrg(r, workflowID); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.startRun(w, r, req, workflowID)
}

func (s *Server) handleCreateRunGeneric(w http.ResponseWriter, r *http.Request) {
	var req createRunRequest
	if err := decodeJSON(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	orgID := s.orgID(r)
	var workflowID uuid.UUID
	switch {
	case req.WorkflowID != nil && *req.WorkflowID != uuid.Nil:
		wf, err := s.workflows.GetWorkflow(r.Context(), orgID, *req.WorkflowID)
		if err != nil {
			s.writeMappedError(w, r, err)
			return
		}
		workflowID = wf.ID
	case strings.TrimSpace(req.WorkflowName) != "":
		wf, err := s.workflows.GetWorkflowByName(r.Context(), orgID, strings.TrimSpace(req.WorkflowName))
		if err != nil {
			s.writeMappedError(w, r, err)
			return
		}
		workflowID = wf.ID
	default:
		s.writeMappedError(w, r, badRequest("workflow_id or workflow_name is required"))
		return
	}
	s.startRun(w, r, req, workflowID)
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request) {
	runID, err := pathUUID(r, "runID", "invalid_run_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	detail, err := s.engine.GetRun(r.Context(), s.orgID(r), runID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := execution.RunFilter{Status: strings.TrimSpace(q.Get("status")), Cursor: strings.TrimSpace(q.Get("cursor"))}
	if filter.Status != "" && !validRunStatuses[filter.Status] {
		s.writeMappedError(w, r, badRequest("unknown status filter "+filter.Status))
		return
	}
	if raw := strings.TrimSpace(q.Get("workflow_id")); raw != "" {
		id, err := uuid.Parse(raw)
		if err != nil {
			s.writeMappedError(w, r, badRequest("workflow_id must be a UUID"))
			return
		}
		filter.WorkflowID = &id
	}
	limit, err := queryInt(r, "limit", 20, 1, 100)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	filter.Limit = limit
	items, next, err := s.engine.ListRuns(r.Context(), s.orgID(r), filter)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "next_cursor": next})
}

func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request) {
	runID, err := pathUUID(r, "runID", "invalid_run_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	detail, err := s.engine.RequestCancel(r.Context(), s.orgID(r), runID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.recordAudit(r, "run.cancel_requested", "workflow_run", runID.String(), map[string]any{"status": detail.Run.Status})
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleRetryRun(w http.ResponseWriter, r *http.Request) {
	runID, err := pathUUID(r, "runID", "invalid_run_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	detail, err := s.engine.RetryRun(r.Context(), s.orgID(r), runID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.recordAudit(r, "run.retried", "workflow_run", runID.String(), map[string]any{"status": detail.Run.Status})
	writeJSON(w, http.StatusOK, detail)
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request) {
	runID, err := pathUUID(r, "runID", "invalid_run_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	var after int64
	if raw := strings.TrimSpace(r.URL.Query().Get("after")); raw != "" {
		after, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || after < 0 {
			s.writeMappedError(w, r, badRequest("after must be a non-negative integer"))
			return
		}
	}
	limit, err := queryInt(r, "limit", 100, 1, 500)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	events, err := s.engine.ListEvents(r.Context(), s.orgID(r), runID, after, limit)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	nextAfter := after
	if len(events) > 0 {
		nextAfter = events[len(events)-1].ID
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": events, "next_after": nextAfter})
}

func (s *Server) handleListLogs(w http.ResponseWriter, r *http.Request) {
	runID, err := pathUUID(r, "runID", "invalid_run_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	logs, err := s.engine.ListLogs(r.Context(), s.orgID(r), runID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": logs})
}

// sseEvent is the JSON payload pushed over Server-Sent Events.
type sseEvent struct {
	ID            int64           `json:"id,omitempty"`
	Type          string          `json:"type"`
	WorkflowRunID uuid.UUID       `json:"workflow_run_id,omitempty"`
	TaskRunID     *uuid.UUID      `json:"task_run_id,omitempty"`
	AttemptID     *uuid.UUID      `json:"attempt_id,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	OccurredAt    *time.Time      `json:"occurred_at,omitempty"`
	Status        string          `json:"status,omitempty"`
}

func writeSSE(w io.Writer, id int64, data []byte) error {
	if id > 0 {
		if _, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", id, data); err != nil {
			return err
		}
		return nil
	}
	_, err := fmt.Fprintf(w, "data: %s\n\n", data)
	return err
}

// handleStreamRun streams durable execution events for a run using SSE. It
// backfills from after/Last-Event-ID, tails new events, emits a stream.end
// control event once the run is terminal and all events were flushed, and
// closes cleanly when the client disconnects.
func (s *Server) handleStreamRun(w http.ResponseWriter, r *http.Request) {
	runID, err := pathUUID(r, "runID", "invalid_run_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	orgID := s.orgID(r)
	ctx := r.Context()
	if _, err := s.engine.GetRun(ctx, orgID, runID); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		s.writeMappedError(w, r, &apiErr{status: http.StatusInternalServerError, code: "streaming_unsupported", message: "streaming is not supported by this connection"})
		return
	}
	var after int64
	if raw := strings.TrimSpace(r.Header.Get("Last-Event-ID")); raw != "" {
		after, _ = strconv.ParseInt(raw, 10, 64)
	} else if raw := strings.TrimSpace(r.URL.Query().Get("after")); raw != "" {
		after, _ = strconv.ParseInt(raw, 10, 64)
	}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache, no-transform")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	drain := func() (int, error) {
		total := 0
		for {
			events, err := s.engine.ListEvents(ctx, orgID, runID, after, 200)
			if err != nil {
				return total, err
			}
			for _, ev := range events {
				after = ev.ID
				ts := ev.OccurredAt
				data, merr := json.Marshal(sseEvent{
					ID: ev.ID, Type: ev.Type, WorkflowRunID: ev.RunID, TaskRunID: ev.TaskRunID,
					AttemptID: ev.AttemptID, Payload: ev.Payload, OccurredAt: &ts,
				})
				if merr != nil {
					continue
				}
				if werr := writeSSE(w, ev.ID, data); werr != nil {
					return total, werr
				}
				total++
			}
			if len(events) < 200 {
				return total, nil
			}
		}
	}

	for {
		sent, err := drain()
		if err != nil {
			return
		}
		if sent > 0 {
			flusher.Flush()
		}
		detail, err := s.engine.GetRun(ctx, orgID, runID)
		if err == nil && execution.IsTerminalRun(detail.Run.Status) {
			// Flush any events committed between the drain and the status read.
			if more, _ := drain(); more > 0 {
				flusher.Flush()
			}
			end, _ := json.Marshal(sseEvent{Type: "stream.end", WorkflowRunID: runID, Status: detail.Run.Status})
			_ = writeSSE(w, 0, end)
			flusher.Flush()
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
		case <-heartbeat.C:
			if _, err := io.WriteString(w, ": heartbeat\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}
