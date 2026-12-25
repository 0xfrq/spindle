package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/spindle-workflow/spindle/internal/workflows"
)

func pathUUID(r *http.Request, name, code string) (uuid.UUID, error) {
	raw := chi.URLParam(r, name)
	id, err := uuid.Parse(strings.TrimSpace(raw))
	if err != nil {
		return uuid.Nil, &apiErr{status: http.StatusBadRequest, code: code, message: "invalid identifier " + raw}
	}
	return id, nil
}

func queryInt(r *http.Request, name string, def, min, max int) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get(name))
	if raw == "" {
		return def, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 0, badRequest("query parameter " + name + " must be an integer")
	}
	if n < min {
		n = min
	}
	if n > max {
		n = max
	}
	return n, nil
}

// readDefinitionBody extracts the workflow YAML/JSON from a request. Clients
// may POST raw YAML (Content-Type application/yaml or text/yaml), raw JSON, or
// a JSON envelope {"definition": "<yaml>" | {...}}.
func (s *Server) readDefinitionBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, badRequest("request body is required")
	}
	limit := s.cfg.Security.MaxWorkflowBytes
	if limit <= 0 {
		limit = 512 << 10
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, err
		}
		return nil, badRequest("could not read request body")
	}
	if int64(len(data)) > limit {
		return nil, &apiErr{status: http.StatusRequestEntityTooLarge, code: "workflow_too_large", message: "workflow definition exceeds the configured size limit"}
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, badRequest("workflow definition is required")
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if ct != "" && strings.HasPrefix(ct, "application/json") {
		var envelope map[string]json.RawMessage
		if err := json.Unmarshal(data, &envelope); err != nil {
			return nil, badRequest("invalid JSON body: " + err.Error())
		}
		raw, ok := envelope["definition"]
		if !ok {
			return data, nil
		}
		trimmed := bytes.TrimSpace(raw)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			return nil, badRequest("definition is required")
		}
		if trimmed[0] == '"' {
			var def string
			if err := json.Unmarshal(trimmed, &def); err != nil {
				return nil, badRequest("definition must be a string or object")
			}
			return []byte(def), nil
		}
		return trimmed, nil
	}
	return data, nil
}

func (s *Server) handleCreateWorkflow(w http.ResponseWriter, r *http.Request) {
	raw, err := s.readDefinitionBody(r)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	wf, ver, err := s.workflows.CreateWorkflow(r.Context(), s.orgID(r), actorOrNil(s.actorID(r)), raw)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.recordAudit(r, "workflow.created", "workflow", wf.ID.String(), map[string]any{
		"name": wf.Name, "version": ver.Version, "checksum": ver.Checksum,
	})
	writeJSON(w, http.StatusCreated, map[string]any{"workflow": wf, "version": ver})
}

func actorOrNil(id *uuid.UUID) uuid.UUID {
	if id == nil {
		return uuid.Nil
	}
	return *id
}

func (s *Server) handleCreateVersion(w http.ResponseWriter, r *http.Request) {
	workflowID, err := pathUUID(r, "workflowID", "invalid_workflow_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	raw, err := s.readDefinitionBody(r)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	ver, err := s.workflows.AddVersion(r.Context(), s.orgID(r), workflowID, actorOrNil(s.actorID(r)), raw)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.recordAudit(r, "workflow.version_created", "workflow", workflowID.String(), map[string]any{
		"version": ver.Version, "checksum": ver.Checksum,
	})
	writeJSON(w, http.StatusCreated, map[string]any{"version": ver})
}

func (s *Server) handleListWorkflows(w http.ResponseWriter, r *http.Request) {
	limit, err := queryInt(r, "limit", 20, 1, 100)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	items, next, err := s.workflows.ListWorkflows(r.Context(), s.orgID(r), limit, strings.TrimSpace(r.URL.Query().Get("cursor")))
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "next_cursor": next})
}

func (s *Server) handleGetWorkflow(w http.ResponseWriter, r *http.Request) {
	workflowID, err := pathUUID(r, "workflowID", "invalid_workflow_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	wf, err := s.workflows.GetWorkflow(r.Context(), s.orgID(r), workflowID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, wf)
}

func (s *Server) handleListVersions(w http.ResponseWriter, r *http.Request) {
	workflowID, err := pathUUID(r, "workflowID", "invalid_workflow_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	versions, err := s.workflows.ListVersions(r.Context(), s.orgID(r), workflowID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": versions})
}

func (s *Server) handleGetVersion(w http.ResponseWriter, r *http.Request) {
	workflowID, err := pathUUID(r, "workflowID", "invalid_workflow_id")
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	orgID := s.orgID(r)
	param := strings.TrimSpace(chi.URLParam(r, "version"))
	versionNum := 0
	if param != "latest" {
		n, perr := strconv.Atoi(param)
		if perr != nil || n < 1 {
			s.writeMappedError(w, r, badRequest("version must be a positive integer or 'latest'"))
			return
		}
		versionNum = n
	}
	// Resolve the workflow first so version 0/latest is scoped to the caller's org.
	wf, err := s.workflows.GetWorkflow(r.Context(), orgID, workflowID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	if versionNum == 0 {
		versionNum = wf.LatestVersion
	}
	ver, err := s.workflows.GetVersion(r.Context(), orgID, workflowID, versionNum)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, ver)
}

// workflowExists is a small helper used by handlers that need the workflow row.
func (s *Server) workflowForOrg(r *http.Request, workflowID uuid.UUID) (*workflows.Workflow, error) {
	wf, err := s.workflows.GetWorkflow(r.Context(), s.orgID(r), workflowID)
	if err != nil {
		return nil, err
	}
	return wf, nil
}
