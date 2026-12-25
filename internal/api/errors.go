// Package api implements Spindle's HTTP control-plane API: authentication,
// tenant-scoped REST resources, SSE streaming, rate limiting, idempotency and
// observability endpoints.
package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/identity"
	"github.com/spindle-workflow/spindle/internal/workflows"
)

// errorBody is the JSON error envelope returned for every non-2xx API reply.
type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Issues  []workflows.Issue `json:"issues,omitempty"`
	Extra   map[string]any    `json:"-"`
}

// writeJSON writes a JSON response with the given status.
func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	if v == nil {
		return
	}
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

// writeError writes a structured error envelope.
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, errorBody{Error: errorDetail{Code: code, Message: message}})
}

func writeErrorWithIssues(w http.ResponseWriter, status int, code, message string, issues []workflows.Issue) {
	writeJSON(w, status, errorBody{Error: errorDetail{Code: code, Message: message, Issues: issues}})
}

// errorResponse is used by handlers that translate domain errors themselves.
type apiErr struct {
	status  int
	code    string
	message string
	issues  []workflows.Issue
}

func (e *apiErr) Error() string { return e.message }

func badRequest(msg string) *apiErr {
	return &apiErr{status: http.StatusBadRequest, code: "bad_request", message: msg}
}
func notFound(code, msg string) *apiErr {
	return &apiErr{status: http.StatusNotFound, code: code, message: msg}
}
func conflict(code, msg string) *apiErr {
	return &apiErr{status: http.StatusConflict, code: code, message: msg}
}
func forbidden(msg string) *apiErr {
	return &apiErr{status: http.StatusForbidden, code: "forbidden", message: msg}
}
func invalidInput(msg string) *apiErr {
	return &apiErr{status: http.StatusUnprocessableEntity, code: "validation_failed", message: msg}
}

// writeMappedError converts any error into the HTTP error envelope. Domain
// errors get precise status codes; unexpected errors are logged with their
// details and returned as a generic 500 so internals never leak.
func (s *Server) writeMappedError(w http.ResponseWriter, r *http.Request, err error) {
	var ae *apiErr
	if errors.As(err, &ae) {
		if len(ae.issues) > 0 {
			writeErrorWithIssues(w, ae.status, ae.code, ae.message, ae.issues)
			return
		}
		writeError(w, ae.status, ae.code, ae.message)
		return
	}
	var verr *workflows.ValidationError
	if errors.As(err, &verr) {
		writeErrorWithIssues(w, http.StatusUnprocessableEntity, "validation_failed", "workflow definition or input is invalid", verr.Issues)
		return
	}
	switch {
	case errors.Is(err, workflows.ErrNotFound), errors.Is(err, execution.ErrVersionNotFound),
		errors.Is(err, execution.ErrRunNotFound), errors.Is(err, execution.ErrTaskNotFound),
		errors.Is(err, execution.ErrWorkerNotFound), errors.Is(err, execution.ErrWorkflowNotFound),
		errors.Is(err, execution.ErrScheduleNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
		return
	case errors.Is(err, workflows.ErrNameExists):
		writeError(w, http.StatusConflict, "workflow_name_exists", err.Error())
		return
	case errors.Is(err, workflows.ErrVersionExists), errors.Is(err, workflows.ErrVersionNotMonotonic):
		writeError(w, http.StatusConflict, "workflow_version_exists", err.Error())
		return
	case errors.Is(err, execution.ErrRunNotCancellable):
		writeError(w, http.StatusConflict, "run_not_cancellable", err.Error())
		return
	case errors.Is(err, execution.ErrRunNotRetryable):
		writeError(w, http.StatusConflict, "run_not_retryable", err.Error())
		return
	case errors.Is(err, execution.ErrInvalidSchedule):
		writeError(w, http.StatusUnprocessableEntity, "invalid_schedule", err.Error())
		return
	case errors.Is(err, identity.ErrEmailExists):
		writeError(w, http.StatusConflict, "email_exists", err.Error())
		return
	case errors.Is(err, identity.ErrInvalidCredentials):
		writeError(w, http.StatusUnauthorized, "invalid_credentials", "invalid email or password")
		return
	case errors.Is(err, identity.ErrInvalidRefresh):
		writeError(w, http.StatusUnauthorized, "invalid_refresh_token", "refresh token is invalid or expired")
		return
	case errors.Is(err, identity.ErrRefreshReused):
		writeError(w, http.StatusUnauthorized, "refresh_token_reused", "refresh token reuse detected; all sessions in this family were revoked")
		return
	case errors.Is(err, identity.ErrNotMember):
		writeError(w, http.StatusForbidden, "not_a_member", "you are not a member of this organization")
		return
	case errors.Is(err, identity.ErrInvalidInput):
		writeError(w, http.StatusUnprocessableEntity, "validation_failed", err.Error())
		return
	}
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds the configured size limit")
		return
	}
	s.logger.Error("unhandled api error", "error", err, "method", r.Method, "path", r.URL.Path, "request_id", requestIDFrom(r.Context()))
	writeError(w, http.StatusInternalServerError, "internal_error", "an unexpected error occurred")
}

// logError is a small helper for non-fatal background errors inside handlers.
func (s *Server) logError(msg string, args ...any) {
	if s.logger != nil {
		s.logger.Error(msg, args...)
	} else {
		slog.Default().Error(msg, args...)
	}
}
