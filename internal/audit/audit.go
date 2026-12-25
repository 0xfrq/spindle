// Package audit records security-relevant control-plane actions in the
// append-only audit_logs table. Audit writes are best effort: a failure to
// record an audit entry is logged loudly but never rolls back the action it
// describes, because the action has already been authorized and committed.
package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Entry describes one audited action.
type Entry struct {
	OrganizationID *uuid.UUID
	ActorID        *uuid.UUID
	Action         string
	ResourceType   string
	ResourceID     string
	Metadata       map[string]any
	IP             string
}

// Log is one stored audit row.
type Log struct {
	ID             int64           `json:"id"`
	OrganizationID *uuid.UUID      `json:"organization_id,omitempty"`
	ActorID        *uuid.UUID      `json:"actor_id,omitempty"`
	Action         string          `json:"action"`
	ResourceType   string          `json:"resource_type"`
	ResourceID     string          `json:"resource_id"`
	Metadata       json.RawMessage `json:"metadata"`
	IP             string          `json:"ip"`
	CreatedAt      time.Time       `json:"created_at"`
}

// Writer persists audit entries.
type Writer struct {
	pool   *pgxpool.Pool
	logger *slog.Logger
}

// NewWriter builds an audit writer.
func NewWriter(pool *pgxpool.Pool, logger *slog.Logger) *Writer {
	if logger == nil {
		logger = slog.Default()
	}
	return &Writer{pool: pool, logger: logger}
}

// Write inserts an audit entry. Errors are returned to the caller so tests and
// callers that care can assert on them; the API uses Record instead.
func (w *Writer) Write(ctx context.Context, e Entry) error {
	if w == nil || w.pool == nil {
		return nil
	}
	meta := e.Metadata
	if meta == nil {
		meta = map[string]any{}
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("marshal audit metadata: %w", err)
	}
	_, err = w.pool.Exec(ctx, `
		INSERT INTO audit_logs (organization_id, actor_id, action, resource_type, resource_id, metadata, ip)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		e.OrganizationID, e.ActorID, e.Action, e.ResourceType, e.ResourceID, raw, e.IP)
	if err != nil {
		return fmt.Errorf("insert audit log: %w", err)
	}
	return nil
}

// Record writes an audit entry and logs any failure instead of returning it.
func (w *Writer) Record(ctx context.Context, e Entry) {
	if err := w.Write(ctx, e); err != nil {
		w.logger.Error("audit write failed", "action", e.Action, "resource_type", e.ResourceType, "error", err)
	}
}

// List returns the most recent audit entries for an organization, newest first.
func (w *Writer) List(ctx context.Context, orgID uuid.UUID, limit int) ([]Log, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := w.pool.Query(ctx, `
		SELECT id, organization_id, actor_id, action, resource_type, COALESCE(resource_id, ''), metadata, ip, created_at
		FROM audit_logs
		WHERE organization_id = $1
		ORDER BY created_at DESC, id DESC
		LIMIT $2`, orgID, limit)
	if err != nil {
		return nil, fmt.Errorf("list audit logs: %w", err)
	}
	defer rows.Close()
	out := []Log{}
	for rows.Next() {
		var l Log
		var meta []byte
		if err := rows.Scan(&l.ID, &l.OrganizationID, &l.ActorID, &l.Action, &l.ResourceType, &l.ResourceID, &meta, &l.IP, &l.CreatedAt); err != nil {
			return nil, err
		}
		if meta != nil {
			l.Metadata = json.RawMessage(meta)
		} else {
			l.Metadata = json.RawMessage(`{}`)
		}
		out = append(out, l)
	}
	return out, rows.Err()
}
