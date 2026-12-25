// Package identity implements user registration, login, rotating refresh
// sessions and organization membership for Spindle.
package identity

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/mail"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/platform/security"
)

// Domain errors returned by the identity service.
var (
	ErrInvalidCredentials = errors.New("invalid email or password")
	ErrEmailExists        = errors.New("an account with this email already exists")
	ErrInvalidInput       = errors.New("invalid input")
	ErrNotMember          = errors.New("user is not a member of this organization")
	ErrInvalidRefresh     = errors.New("refresh token is invalid or expired")
	ErrRefreshReused      = errors.New("refresh token reuse detected")
)

// User is a public user record.
type User struct {
	ID        uuid.UUID `json:"id"`
	Email     string    `json:"email"`
	CreatedAt time.Time `json:"created_at"`
}

// Organization is the tenant boundary.
type Organization struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Slug      string    `json:"slug"`
	MaxTasks  int       `json:"max_concurrent_tasks"`
	CreatedAt time.Time `json:"created_at"`
	Role      string    `json:"role,omitempty"`
}

// Session is the result of register, login or refresh.
type Session struct {
	User             User         `json:"user"`
	Organization     Organization `json:"organization"`
	AccessToken      string       `json:"access_token"`
	TokenType        string       `json:"token_type"`
	ExpiresAt        time.Time    `json:"expires_at"`
	RefreshToken     string       `json:"refresh_token,omitempty"`
	RefreshExpiresAt time.Time    `json:"refresh_expires_at,omitempty"`
}

// Service provides authentication and membership operations.
type Service struct {
	pool   *pgxpool.Pool
	tokens *security.TokenManager
	cfg    config.AuthConfig
	argon  security.Argon2Params
	now    func() time.Time
}

// NewService builds the identity service.
func NewService(pool *pgxpool.Pool, tokens *security.TokenManager, cfg config.AuthConfig) *Service {
	return &Service{pool: pool, tokens: tokens, cfg: cfg, argon: security.DefaultArgon2Params, now: time.Now}
}

// WithArgon2Params overrides password hashing parameters (tests use cheaper ones).
func (s *Service) WithArgon2Params(p security.Argon2Params) *Service {
	s.argon = p
	return s
}

func normalizeEmail(email string) (string, error) {
	email = strings.ToLower(strings.TrimSpace(email))
	if len(email) < 3 || len(email) > 254 {
		return "", fmt.Errorf("%w: email address is invalid", ErrInvalidInput)
	}
	if _, err := mail.ParseAddress(email); err != nil {
		return "", fmt.Errorf("%w: email address is invalid", ErrInvalidInput)
	}
	return email, nil
}

func validatePassword(password string) error {
	if len(password) < 8 {
		return fmt.Errorf("%w: password must be at least 8 characters", ErrInvalidInput)
	}
	if len(password) > 256 {
		return fmt.Errorf("%w: password must be at most 256 characters", ErrInvalidInput)
	}
	return nil
}

func slugify(name string) string {
	var b strings.Builder
	prevDash := false
	for _, r := range strings.ToLower(strings.TrimSpace(name)) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			prevDash = false
		case !prevDash && b.Len() > 0:
			b.WriteByte('-')
			prevDash = true
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		out = "org"
	}
	if len(out) > 40 {
		out = strings.Trim(out[:40], "-")
	}
	return out
}

func randomSuffix(n int) string {
	b := make([]byte, (n+1)/2)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)[:n]
}

// Register creates a user, a personal organization where the user is owner,
// and returns a new session.
func (s *Service) Register(ctx context.Context, email, password, orgName string) (*Session, error) {
	email, err := normalizeEmail(email)
	if err != nil {
		return nil, err
	}
	if err := validatePassword(password); err != nil {
		return nil, err
	}
	orgName = strings.TrimSpace(orgName)
	if orgName == "" {
		orgName = strings.SplitN(email, "@", 2)[0] + "'s organization"
	}
	if len(orgName) > 120 {
		return nil, fmt.Errorf("%w: organization name must be at most 120 characters", ErrInvalidInput)
	}
	hash, err := security.HashPasswordWithParams(password, s.argon)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}
	userID := uuid.New()
	orgID := uuid.New()
	slug := slugify(orgName) + "-" + randomSuffix(6)

	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO users (id, email, password_hash) VALUES ($1, $2, $3)`, userID, email, hash); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return ErrEmailExists
			}
			return fmt.Errorf("insert user: %w", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO organizations (id, name, slug) VALUES ($1, $2, $3)`, orgID, orgName, slug); err != nil {
			return fmt.Errorf("insert organization: %w", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO organization_members (organization_id, user_id, role) VALUES ($1, $2, 'owner')`, orgID, userID); err != nil {
			return fmt.Errorf("insert membership: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return s.issueSession(ctx, userID, orgID, email, "owner")
}

// Login verifies credentials and issues a session. When orgID is uuid.Nil the
// user's first membership is selected.
func (s *Service) Login(ctx context.Context, email, password string, orgID uuid.UUID) (*Session, error) {
	email, err := normalizeEmail(email)
	if err != nil {
		return nil, ErrInvalidCredentials
	}
	var userID uuid.UUID
	var hash string
	err = s.pool.QueryRow(ctx, `SELECT id, password_hash FROM users WHERE lower(email) = lower($1)`, email).Scan(&userID, &hash)
	if errors.Is(err, pgx.ErrNoRows) {
		// Perform a dummy verification so login timing does not reveal account existence.
		_, _ = security.VerifyPassword(password, "$argon2id$v=19$m=65536,t=3,p=2$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
		return nil, ErrInvalidCredentials
	}
	if err != nil {
		return nil, fmt.Errorf("load user: %w", err)
	}
	ok, verr := security.VerifyPassword(password, hash)
	if verr != nil || !ok {
		return nil, ErrInvalidCredentials
	}
	var role string
	if orgID == uuid.Nil {
		err = s.pool.QueryRow(ctx, `SELECT organization_id, role FROM organization_members WHERE user_id = $1 ORDER BY created_at, organization_id LIMIT 1`, userID).Scan(&orgID, &role)
	} else {
		err = s.pool.QueryRow(ctx, `SELECT role FROM organization_members WHERE user_id = $1 AND organization_id = $2`, userID, orgID).Scan(&role)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		if orgID != uuid.Nil {
			return nil, ErrNotMember
		}
		return nil, ErrNotMember
	}
	if err != nil {
		return nil, fmt.Errorf("load membership: %w", err)
	}
	return s.issueSession(ctx, userID, orgID, email, role)
}

// Refresh rotates a refresh token: the presented token is revoked, a new token
// in the same family is issued, and the access token is renewed. Reuse of an
// already revoked token revokes the entire family.
func (s *Service) Refresh(ctx context.Context, rawToken string) (*Session, error) {
	if strings.TrimSpace(rawToken) == "" {
		return nil, ErrInvalidRefresh
	}
	hash := security.HashOpaqueToken(rawToken)
	now := s.now().UTC()

	var tokenID, userID, orgID, familyID uuid.UUID
	var expiresAt time.Time
	var revokedAt *time.Time
	var replacedBy *uuid.UUID
	var email, role string
	reused := false
	err := s.inTx(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			SELECT rt.id, rt.user_id, rt.organization_id, rt.family_id, rt.expires_at, rt.revoked_at, rt.replaced_by, u.email
			FROM refresh_tokens rt JOIN users u ON u.id = rt.user_id
			WHERE rt.token_hash = $1 FOR UPDATE OF rt`, hash).Scan(&tokenID, &userID, &orgID, &familyID, &expiresAt, &revokedAt, &replacedBy, &email)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrInvalidRefresh
		}
		if err != nil {
			return fmt.Errorf("load refresh token: %w", err)
		}
		if revokedAt != nil {
			// A token that was rotated out (replaced_by is set) and is presented
			// again signals theft: revoke every live token in this family. A
			// token revoked without a successor (logout or an earlier family
			// revocation) is simply invalid.
			if replacedBy == nil {
				return ErrInvalidRefresh
			}
			reused = true
			if _, err := tx.Exec(ctx, `UPDATE refresh_tokens SET revoked_at = $2 WHERE family_id = $1 AND revoked_at IS NULL`, familyID, now); err != nil {
				return fmt.Errorf("revoke token family: %w", err)
			}
			return nil
		}
		if !now.Before(expiresAt) {
			return ErrInvalidRefresh
		}
		err = tx.QueryRow(ctx, `SELECT role FROM organization_members WHERE organization_id = $1 AND user_id = $2`, orgID, userID).Scan(&role)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotMember
		}
		if err != nil {
			return fmt.Errorf("load membership: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if reused {
		return nil, ErrRefreshReused
	}
	// Rotate: revoke the presented token, create its successor.
	newRaw, newHash, err := security.GenerateOpaqueToken()
	if err != nil {
		return nil, err
	}
	newID := uuid.New()
	refreshExpiry := now.Add(s.cfg.RefreshTokenTTL)
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO refresh_tokens (id, user_id, organization_id, family_id, token_hash, expires_at)
			VALUES ($1, $2, $3, $4, $5, $6)`, newID, userID, orgID, familyID, newHash, refreshExpiry); err != nil {
			return fmt.Errorf("insert rotated refresh token: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE refresh_tokens SET revoked_at = $2, replaced_by = $3 WHERE id = $1`, tokenID, now, newID); err != nil {
			return fmt.Errorf("revoke refresh token: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	access, accessExp, err := s.tokens.IssueAccessToken(userID, orgID, role, email)
	if err != nil {
		return nil, err
	}
	org, err := s.getOrganization(ctx, orgID)
	if err != nil {
		return nil, err
	}
	org.Role = role
	return &Session{
		User: User{ID: userID, Email: email}, Organization: *org,
		AccessToken: access, TokenType: "Bearer", ExpiresAt: accessExp,
		RefreshToken: newRaw, RefreshExpiresAt: refreshExpiry,
	}, nil
}

// Logout revokes the refresh token family the presented token belongs to.
func (s *Service) Logout(ctx context.Context, rawToken string) error {
	if strings.TrimSpace(rawToken) == "" {
		return nil
	}
	hash := security.HashOpaqueToken(rawToken)
	_, err := s.pool.Exec(ctx, `
		UPDATE refresh_tokens SET revoked_at = now()
		WHERE revoked_at IS NULL AND family_id = (SELECT family_id FROM refresh_tokens WHERE token_hash = $1)`, hash)
	if err != nil {
		return fmt.Errorf("logout: %w", err)
	}
	return nil
}

// Memberships lists organizations the user belongs to.
func (s *Service) Memberships(ctx context.Context, userID uuid.UUID) ([]Organization, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT o.id, o.name, o.slug, o.max_concurrent_tasks, o.created_at, m.role
		FROM organization_members m JOIN organizations o ON o.id = m.organization_id
		WHERE m.user_id = $1 ORDER BY o.created_at, o.id`, userID)
	if err != nil {
		return nil, fmt.Errorf("list memberships: %w", err)
	}
	defer rows.Close()
	out := []Organization{}
	for rows.Next() {
		var o Organization
		if err := rows.Scan(&o.ID, &o.Name, &o.Slug, &o.MaxTasks, &o.CreatedAt, &o.Role); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

func (s *Service) getOrganization(ctx context.Context, orgID uuid.UUID) (*Organization, error) {
	o := &Organization{}
	err := s.pool.QueryRow(ctx, `SELECT id, name, slug, max_concurrent_tasks, created_at FROM organizations WHERE id = $1`, orgID).Scan(&o.ID, &o.Name, &o.Slug, &o.MaxTasks, &o.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotMember
	}
	if err != nil {
		return nil, fmt.Errorf("load organization: %w", err)
	}
	return o, nil
}

func (s *Service) issueSession(ctx context.Context, userID, orgID uuid.UUID, email, role string) (*Session, error) {
	access, accessExp, err := s.tokens.IssueAccessToken(userID, orgID, role, email)
	if err != nil {
		return nil, err
	}
	raw, hash, err := security.GenerateOpaqueToken()
	if err != nil {
		return nil, err
	}
	now := s.now().UTC()
	refreshExpiry := now.Add(s.cfg.RefreshTokenTTL)
	if _, err := s.pool.Exec(ctx, `
		INSERT INTO refresh_tokens (id, user_id, organization_id, family_id, token_hash, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6)`, uuid.New(), userID, orgID, uuid.New(), hash, refreshExpiry); err != nil {
		return nil, fmt.Errorf("store refresh token: %w", err)
	}
	org, err := s.getOrganization(ctx, orgID)
	if err != nil {
		return nil, err
	}
	org.Role = role
	var createdAt time.Time
	_ = s.pool.QueryRow(ctx, `SELECT created_at FROM users WHERE id = $1`, userID).Scan(&createdAt)
	return &Session{
		User: User{ID: userID, Email: email, CreatedAt: createdAt}, Organization: *org,
		AccessToken: access, TokenType: "Bearer", ExpiresAt: accessExp,
		RefreshToken: raw, RefreshExpiresAt: refreshExpiry,
	}, nil
}

func (s *Service) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
