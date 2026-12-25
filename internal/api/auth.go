package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"

	"github.com/spindle-workflow/spindle/internal/audit"
	"github.com/spindle-workflow/spindle/internal/identity"
)

// decodeJSON decodes a JSON request body into dst, mapping malformed input to
// a 400 and oversized bodies to the MaxBytesError handled by writeMappedError.
func decodeJSON(r *http.Request, dst any) error {
	if r.Body == nil {
		return badRequest("request body is required")
	}
	if ct := r.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(strings.ToLower(ct), "application/json") {
		return &apiErr{status: http.StatusUnsupportedMediaType, code: "unsupported_media_type", message: "Content-Type must be application/json"}
	}
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return err
		}
		if errors.Is(err, io.EOF) {
			return badRequest("request body is required")
		}
		return badRequest("invalid JSON body: " + err.Error())
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return badRequest("request body must contain a single JSON value")
	}
	return nil
}

func (s *Server) checkCookieCSRF(r *http.Request) bool {
	c, err := r.Cookie(cookieCSRF)
	if err != nil || c.Value == "" {
		return false
	}
	h := r.Header.Get(headerCSRF)
	return h != "" && subtle.ConstantTimeCompare([]byte(c.Value), []byte(h)) == 1
}

func (s *Server) actorID(r *http.Request) *uuid.UUID {
	if p := principalFrom(r.Context()); p != nil {
		id := p.UserID
		return &id
	}
	return nil
}

func (s *Server) orgID(r *http.Request) uuid.UUID {
	if p := principalFrom(r.Context()); p != nil {
		return p.OrgID
	}
	return uuid.Nil
}

func idOrNil(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

type registerRequest struct {
	Email            string `json:"email"`
	Password         string `json:"password"`
	OrganizationName string `json:"organization_name"`
}

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req registerRequest
	if err := decodeJSON(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	sess, err := s.identity.Register(r.Context(), req.Email, req.Password, req.OrganizationName)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.setAuthCookies(w, sess.AccessToken, sess.RefreshToken, sess.ExpiresAt, sess.RefreshExpiresAt)
	if s.audit != nil {
		s.audit.Record(r.Context(), audit.Entry{
			OrganizationID: &sess.Organization.ID, ActorID: &sess.User.ID,
			Action: "auth.register", ResourceType: "user", ResourceID: sess.User.ID.String(),
			Metadata: map[string]any{"email": sess.User.Email, "organization_slug": sess.Organization.Slug}, IP: clientIP(r),
		})
	}
	writeJSON(w, http.StatusCreated, sess)
}

type loginRequest struct {
	Email          string     `json:"email"`
	Password       string     `json:"password"`
	OrganizationID *uuid.UUID `json:"organization_id"`
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var req loginRequest
	if err := decodeJSON(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	orgID := uuid.Nil
	if req.OrganizationID != nil {
		orgID = *req.OrganizationID
	}
	sess, err := s.identity.Login(r.Context(), req.Email, req.Password, orgID)
	if err != nil {
		if s.audit != nil && errors.Is(err, identity.ErrInvalidCredentials) {
			s.audit.Record(r.Context(), audit.Entry{
				Action: "auth.login_failed", ResourceType: "user",
				Metadata: map[string]any{"email": strings.ToLower(strings.TrimSpace(req.Email))}, IP: clientIP(r),
			})
		}
		s.writeMappedError(w, r, err)
		return
	}
	s.setAuthCookies(w, sess.AccessToken, sess.RefreshToken, sess.ExpiresAt, sess.RefreshExpiresAt)
	if s.audit != nil {
		s.audit.Record(r.Context(), audit.Entry{
			OrganizationID: &sess.Organization.ID, ActorID: &sess.User.ID,
			Action: "auth.login", ResourceType: "user", ResourceID: sess.User.ID.String(), IP: clientIP(r),
		})
	}
	writeJSON(w, http.StatusOK, sess)
}

type refreshRequest struct {
	RefreshToken string `json:"refresh_token"`
}

func (s *Server) handleRefresh(w http.ResponseWriter, r *http.Request) {
	var req refreshRequest
	// A refresh with a cookie body may legitimately be empty; ignore EOF.
	if r.Body != nil {
		if err := decodeJSON(r, &req); err != nil {
			var ae *apiErr
			if !errors.As(err, &ae) || ae.code != "bad_request" {
				s.writeMappedError(w, r, err)
				return
			}
		}
	}
	token := strings.TrimSpace(req.RefreshToken)
	fromCookie := false
	if token == "" {
		if c, err := r.Cookie(cookieRefresh); err == nil && c.Value != "" {
			token = c.Value
			fromCookie = true
		}
	}
	if fromCookie && !s.checkCookieCSRF(r) {
		writeError(w, http.StatusForbidden, "csrf_failed", "missing or invalid CSRF token")
		return
	}
	sess, err := s.identity.Refresh(r.Context(), token)
	if err != nil {
		if errors.Is(err, identity.ErrRefreshReused) && s.audit != nil {
			s.audit.Record(r.Context(), audit.Entry{Action: "auth.refresh_reuse", ResourceType: "session", IP: clientIP(r)})
		}
		s.clearAuthCookies(w)
		s.writeMappedError(w, r, err)
		return
	}
	s.setAuthCookies(w, sess.AccessToken, sess.RefreshToken, sess.ExpiresAt, sess.RefreshExpiresAt)
	writeJSON(w, http.StatusOK, sess)
}

func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	var req refreshRequest
	if r.Body != nil {
		_ = decodeJSON(r, &req)
	}
	token := strings.TrimSpace(req.RefreshToken)
	fromCookie := false
	if token == "" {
		if c, err := r.Cookie(cookieRefresh); err == nil && c.Value != "" {
			token = c.Value
			fromCookie = true
		}
	}
	if fromCookie && !s.checkCookieCSRF(r) {
		writeError(w, http.StatusForbidden, "csrf_failed", "missing or invalid CSRF token")
		return
	}
	if token != "" {
		if err := s.identity.Logout(r.Context(), token); err != nil {
			s.writeMappedError(w, r, err)
			return
		}
	}
	s.clearAuthCookies(w)
	w.WriteHeader(http.StatusNoContent)
}

type meResponse struct {
	UserID       uuid.UUID               `json:"user_id"`
	Email        string                  `json:"email"`
	Organization *identity.Organization  `json:"organization"`
	Role         string                  `json:"role"`
	Memberships  []identity.Organization `json:"memberships"`
}

func (s *Server) handleMe(w http.ResponseWriter, r *http.Request) {
	p := principalFrom(r.Context())
	orgs, err := s.identity.Memberships(r.Context(), p.UserID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	var current *identity.Organization
	for i := range orgs {
		if orgs[i].ID == p.OrgID {
			o := orgs[i]
			current = &o
			break
		}
	}
	if current == nil {
		writeError(w, http.StatusForbidden, "not_a_member", "you are no longer a member of this organization")
		return
	}
	writeJSON(w, http.StatusOK, meResponse{
		UserID: p.UserID, Email: p.Email, Organization: current, Role: p.Role, Memberships: orgs,
	})
}

func (s *Server) handleListOrganizations(w http.ResponseWriter, r *http.Request) {
	p := principalFrom(r.Context())
	orgs, err := s.identity.Memberships(r.Context(), p.UserID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": orgs})
}

type createOrganizationRequest struct {
	Name string `json:"name"`
}

func (s *Server) handleCreateOrganization(w http.ResponseWriter, r *http.Request) {
	p := principalFrom(r.Context())
	var req createOrganizationRequest
	if err := decodeJSON(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	sess, err := s.identity.CreateOrganization(r.Context(), p.UserID, req.Name)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.setAuthCookies(w, sess.AccessToken, sess.RefreshToken, sess.ExpiresAt, sess.RefreshExpiresAt)
	if s.audit != nil {
		s.audit.Record(r.Context(), audit.Entry{
			OrganizationID: &sess.Organization.ID, ActorID: &sess.User.ID,
			Action: "organization.created", ResourceType: "organization", ResourceID: sess.Organization.ID.String(),
			Metadata: map[string]any{"name": sess.Organization.Name}, IP: clientIP(r),
		})
	}
	writeJSON(w, http.StatusCreated, sess)
}

type switchOrgRequest struct {
	OrganizationID uuid.UUID `json:"organization_id"`
}

func (s *Server) handleSwitchOrg(w http.ResponseWriter, r *http.Request) {
	p := principalFrom(r.Context())
	var req switchOrgRequest
	if err := decodeJSON(r, &req); err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	if req.OrganizationID == uuid.Nil {
		s.writeMappedError(w, r, badRequest("organization_id is required"))
		return
	}
	// If the caller presented a CSRF cookie (console), require the header.
	if _, err := r.Cookie(cookieCSRF); err == nil && !s.checkCookieCSRF(r) {
		writeError(w, http.StatusForbidden, "csrf_failed", "missing or invalid CSRF token")
		return
	}
	sess, err := s.identity.SwitchOrganization(r.Context(), p.UserID, req.OrganizationID)
	if err != nil {
		s.writeMappedError(w, r, err)
		return
	}
	s.setAuthCookies(w, sess.AccessToken, sess.RefreshToken, sess.ExpiresAt, sess.RefreshExpiresAt)
	writeJSON(w, http.StatusOK, sess)
}

// audit records an audited action for the current request actor and org.
func (s *Server) recordAudit(r *http.Request, action, resourceType, resourceID string, metadata map[string]any) {
	if s.audit == nil {
		return
	}
	org := s.orgID(r)
	s.audit.Record(r.Context(), audit.Entry{
		OrganizationID: idOrNil(org), ActorID: s.actorID(r), Action: action, ResourceType: resourceType,
		ResourceID: resourceID, Metadata: metadata, IP: clientIP(r),
	})
}
