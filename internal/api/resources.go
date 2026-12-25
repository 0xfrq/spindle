package api

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/spindle-workflow/spindle/internal/execution"
)

func (s *Server) handleListWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.engine.ListWorkers(r.Context())
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": workers})
}

func (s *Server) handleGetWorker(w http.ResponseWriter, r *http.Request) {
	workerID, err := pathUUID(r, "workerID", "invalid_worker_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	worker, err := s.engine.GetWorker(r.Context(), workerID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, worker)
}

func (s *Server) handleListWorkerAttempts(w http.ResponseWriter, r *http.Request) {
	workerID, err := pathUUID(r, "workerID", "invalid_worker_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	if _, err := s.engine.GetWorker(r.Context(), workerID); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	limit, err := queryInt(r, "limit", 50, 1, 200)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	attempts, err := s.engine.ListWorkerAttempts(r.Context(), workerID, limit)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": attempts})
}

type createScheduleRequest struct {
	WorkflowID   *uuid.UUID      `json:"workflow_id"`
	WorkflowName string          `json:"workflow_name"`
	Version      int             `json:"version"`
	Name         string          `json:"name"`
	Cron         string          `json:"cron"`
	Timezone     string          `json:"timezone"`
	Input        json.RawMessage `json:"input"`
	Enabled      *bool           `json:"enabled"`
}

func (s *Server) handleCreateSchedule(w http.ResponseWriter, r *http.Request) {
	var req createScheduleRequest
	if err := decodeJSON(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	orgID := s.orgID(r)
	var workflowID uuid.UUID
	switch {
	case req.WorkflowID != nil && *req.WorkflowID != uuid.Nil:
		workflowID = *req.WorkflowID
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
	if _, err := s.workflowForOrg(r, workflowID); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	input, err := normalizeRunInput(req.Input)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	if strings.TrimSpace(req.Cron) == "" {
		s.writeMappedError(w, r, invalidInput("cron is required"))
		return
	}
	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	sched, err := s.engine.CreateSchedule(r.Context(), execution.CreateScheduleParams{
		OrganizationID: orgID, WorkflowID: workflowID, Version: req.Version, Name: req.Name,
		Cron: req.Cron, Timezone: req.Timezone, Input: input, Enabled: enabled, ActorID: s.actorID(r),
	})
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.recordAudit(r, "schedule.created", "schedule", sched.ID.String(), map[string]any{
		"workflow_id": workflowID, "cron": sched.Cron, "timezone": sched.Timezone, "enabled": sched.Enabled,
	})
	writeJSON(w, http.StatusCreated, sched)
}

func (s *Server) handleListSchedules(w http.ResponseWriter, r *http.Request) {
	limit, err := queryInt(r, "limit", 100, 1, 200)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	items, err := s.engine.ListSchedules(r.Context(), s.orgID(r), limit)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleGetSchedule(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "scheduleID", "invalid_schedule_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	sched, err := s.engine.GetSchedule(r.Context(), s.orgID(r), id)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sched)
}

type updateScheduleRequest struct {
	Name     *string          `json:"name"`
	Cron     *string          `json:"cron"`
	Timezone *string          `json:"timezone"`
	Input    *json.RawMessage `json:"input"`
	Enabled  *bool            `json:"enabled"`
}

func (s *Server) handleUpdateSchedule(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "scheduleID", "invalid_schedule_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	var req updateScheduleRequest
	if err := decodeJSON(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	params := execution.UpdateScheduleParams{Name: req.Name, Cron: req.Cron, Timezone: req.Timezone, Enabled: req.Enabled}
	if req.Input != nil {
		trimmed := strings.TrimSpace(string(*req.Input))
		if trimmed == "" || trimmed == "null" {
			params.Input = json.RawMessage(`{}`)
		} else if !json.Valid([]byte(trimmed)) {
			s.writeMappedError(w, r, badRequest("input must be valid JSON"))
			return
		} else {
			params.Input = json.RawMessage(trimmed)
		}
	}
	sched, err := s.engine.UpdateSchedule(r.Context(), s.orgID(r), id, params)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.recordAudit(r, "schedule.updated", "schedule", id.String(), map[string]any{
		"cron": sched.Cron, "timezone": sched.Timezone, "enabled": sched.Enabled,
	})
	writeJSON(w, http.StatusOK, sched)
}

func (s *Server) handleDeleteSchedule(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "scheduleID", "invalid_schedule_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	if err := s.engine.DeleteSchedule(r.Context(), s.orgID(r), id); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.recordAudit(r, "schedule.deleted", "schedule", id.String(), nil)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	ov, err := s.engine.GetOverview(r.Context(), s.orgID(r))
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, ov)
}

func (s *Server) handleMetricsOverview(w http.ResponseWriter, r *http.Request) {
	hours, err := queryInt(r, "window_hours", 24, 1, 168)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	mo, err := s.engine.GetMetricsOverview(r.Context(), s.orgID(r), hours, s.cfg.Scheduler.WorkerStaleAfter)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, mo)
}

func (s *Server) handleListAuditLogs(w http.ResponseWriter, r *http.Request) {
	if s.audit == nil {
		writeJSON(w, http.StatusOK, map[string]any{"items": []any{}})
		return
	}
	limit, err := queryInt(r, "limit", 50, 1, 200)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	items, err := s.audit.List(r.Context(), s.orgID(r), limit)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}
