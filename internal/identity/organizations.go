package identity

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// CreateOrganization creates a new organization owned by userID and returns a
// fresh session scoped to it. The user's existing sessions stay valid.
func (s *Service) CreateOrganization(ctx context.Context, userID uuid.UUID, name string) (*Session, error) {
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, fmt.Errorf("%w: organization name is required", ErrInvalidInput)
	}
	if len(name) > 120 {
		return nil, fmt.Errorf("%w: organization name must be at most 120 characters", ErrInvalidInput)
	}
	var email string
	err := s.pool.QueryRow(ctx, `SELECT email FROM users WHERE id = $1`, userID).Scan(&email)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotMember
	}
	if err != nil {
		return nil, fmt.Errorf("load user: %w", err)
	}
	orgID := uuid.New()
	orgName := name
	slug := slugify(name) + "-" + randomSuffix(6)
	err = s.inTx(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO organizations (id, name, slug) VALUES ($1, $2, $3)`, orgID, orgName, slug); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return fmt.Errorf("%w: organization slug already exists, try another name", ErrInvalidInput)
			}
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

// SwitchOrganization issues a new session for an organization the user already
// belongs to.
func (s *Service) SwitchOrganization(ctx context.Context, userID, orgID uuid.UUID) (*Session, error) {
	var email, role string
	err := s.pool.QueryRow(ctx, `
		SELECT u.email, m.role
		FROM organization_members m JOIN users u ON u.id = m.user_id
		WHERE m.user_id = $1 AND m.organization_id = $2`, userID, orgID).Scan(&email, &role)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotMember
	}
	if err != nil {
		return nil, fmt.Errorf("load membership: %w", err)
	}
	return s.issueSession(ctx, userID, orgID, email, role)
}
