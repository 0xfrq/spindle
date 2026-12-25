package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/spindle-workflow/spindle/internal/platform/postgres"
)

var (
	// ErrNotFound is returned when a workflow or version does not exist in the
	// caller's organization.
	ErrNotFound = errors.New("workflow not found")
	// ErrNameExists is returned when a workflow name is already registered.
	ErrNameExists = errors.New("a workflow with this name already exists in the organization")
	// ErrVersionExists is returned when the version number is already taken.
	ErrVersionExists = errors.New("this workflow version already exists")
	// ErrVersionNotMonotonic is returned when versions are not increasing.
	ErrVersionNotMonotonic = errors.New("workflow version must be greater than the latest existing version")
)

// Workflow is a workflow definition summary with usage statistics.
type Workflow struct {
	ID              uuid.UUID  `json:"id"`
	OrganizationID  uuid.UUID  `json:"organization_id"`
	Name            string     `json:"name"`
	Description     string     `json:"description"`
	LatestVersion   int        `json:"latest_version"`
	LatestVersionID uuid.UUID  `json:"latest_version_id"`
	VersionCount    int        `json:"version_count"`
	TotalRuns       int64      `json:"total_runs"`
	CompletedRuns   int64      `json:"completed_runs"`
	FailedRuns      int64      `json:"failed_runs"`
	LastRunAt       *time.Time `json:"last_run_at"`
	LastRunStatus   *string    `json:"last_run_status"`
	CreatedAt       time.Time  `json:"created_at"`
	UpdatedAt       time.Time  `json:"updated_at"`
}

// Version is one immutable revision of a workflow definition.
type Version struct {
	ID                   uuid.UUID  `json:"id"`
	WorkflowDefinitionID uuid.UUID  `json:"workflow_id"`
	OrganizationID       uuid.UUID  `json:"organization_id"`
	WorkflowName         string     `json:"workflow_name"`
	Version              int        `json:"version"`
	Definition           Definition `json:"definition"`
	Checksum             string     `json:"checksum"`
	CreatedAt            time.Time  `json:"created_at"`
}

// VersionSummary is version metadata without the full definition.
type VersionSummary struct {
	ID        uuid.UUID `json:"id"`
	Version   int       `json:"version"`
	Checksum  string    `json:"checksum"`
	CreatedAt time.Time `json:"created_at"`
}

// MetaCache caches frequently read workflow metadata. A nil cache disables it.
type MetaCache interface {
	Get(ctx context.Context, key string) ([]byte, bool)
	Set(ctx context.Context, key string, value []byte)
	Delete(ctx context.Context, keys ...string)
}

// Service provides workflow definition operations.
type Service struct {
	pool     *pgxpool.Pool
	defaults Defaults
	cache    MetaCache
}

// NewService creates the workflow service. Defaults are applied to omitted
// definition fields during normalization.
func NewService(pool *pgxpool.Pool, defaults Defaults, cache MetaCache) *Service {
	if defaults.TaskQueue == "" {
		defaults.TaskQueue = "default"
	}
	if defaults.MaxAttempts <= 0 {
		defaults.MaxAttempts = 1
	}
	return &Service{pool: pool, defaults: defaults, cache: cache}
}

// SetCache attaches a metadata cache after construction.
func (s *Service) SetCache(c MetaCache) { s.cache = c }

// Defaults returns the normalization defaults (used when auto-creating a
// version for schedules and CLI helpers).
func (s *Service) Defaults() Defaults { return s.defaults }

func cacheKey(orgID, workflowID uuid.UUID) string {
	return "workflow:" + orgID.String() + ":" + workflowID.String()
}

const workflowSelect = `
SELECT d.id, d.organization_id, d.name, d.description, d.created_at, d.updated_at,
       lv.id, lv.version,
       (SELECT count(*) FROM workflow_versions v WHERE v.workflow_definition_id = d.id),
       (SELECT count(*) FROM workflow_runs r JOIN workflow_versions v ON v.id = r.workflow_version_id WHERE v.workflow_definition_id = d.id),
       (SELECT count(*) FROM workflow_runs r JOIN workflow_versions v ON v.id = r.workflow_version_id WHERE v.workflow_definition_id = d.id AND r.status = 'COMPLETED'),
       (SELECT count(*) FROM workflow_runs r JOIN workflow_versions v ON v.id = r.workflow_version_id WHERE v.workflow_definition_id = d.id AND r.status IN ('FAILED','TIMED_OUT')),
       (SELECT max(r.created_at) FROM workflow_runs r JOIN workflow_versions v ON v.id = r.workflow_version_id WHERE v.workflow_definition_id = d.id),
       (SELECT r.status FROM workflow_runs r JOIN workflow_versions v ON v.id = r.workflow_version_id WHERE v.workflow_definition_id = d.id ORDER BY r.created_at DESC, r.id DESC LIMIT 1)
FROM workflow_definitions d
JOIN LATERAL (
    SELECT v.id, v.version
    FROM workflow_versions v
    WHERE v.workflow_definition_id = d.id
    ORDER BY v.version DESC
    LIMIT 1
) lv ON TRUE`

func scanWorkflow(row pgx.Row) (*Workflow, error) {
	w := &Workflow{}
	err := row.Scan(&w.ID, &w.OrganizationID, &w.Name, &w.Description, &w.CreatedAt, &w.UpdatedAt,
		&w.LatestVersionID, &w.LatestVersion, &w.VersionCount, &w.TotalRuns, &w.CompletedRuns,
		&w.FailedRuns, &w.LastRunAt, &w.LastRunStatus)
	if err != nil {
		return nil, err
	}
	return w, nil
}

// CreateWorkflow registers a new workflow definition together with its first
// version. Definitions are immutable; later changes go through AddVersion.
func (s *Service) CreateWorkflow(ctx context.Context, orgID, actorID uuid.UUID, raw []byte) (*Workflow, *Version, error) {
	def, canonical, checksum, err := Prepare(raw, s.defaults)
	if err != nil {
		return nil, nil, err
	}
	workflowID := uuid.New()
	versionID := uuid.New()
	var createdAt time.Time
	var actor any
	if actorID != uuid.Nil {
		actor = actorID
	}
	err = postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx,
			`INSERT INTO workflow_definitions (id, organization_id, name, description, created_by) VALUES ($1,$2,$3,$4,$5)`,
			workflowID, orgID, def.Name, def.Description, actor); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return ErrNameExists
			}
			return fmt.Errorf("insert workflow definition: %w", err)
		}
		if err := tx.QueryRow(ctx,
			`INSERT INTO workflow_versions (id, workflow_definition_id, version, definition_json, checksum, created_by)
			 VALUES ($1,$2,$3,$4,$5,$6) RETURNING created_at`,
			versionID, workflowID, def.Version, canonical, checksum, actor).Scan(&createdAt); err != nil {
			return fmt.Errorf("insert workflow version: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	wf, err := s.GetWorkflow(ctx, orgID, workflowID)
	if err != nil {
		return nil, nil, err
	}
	ver := &Version{
		ID: versionID, WorkflowDefinitionID: workflowID, OrganizationID: orgID, WorkflowName: def.Name,
		Version: def.Version, Definition: *def, Checksum: checksum, CreatedAt: createdAt,
	}
	return wf, ver, nil
}

// AddVersion registers a new immutable version of an existing workflow.
func (s *Service) AddVersion(ctx context.Context, orgID, workflowID, actorID uuid.UUID, raw []byte) (*Version, error) {
	def, canonical, checksum, err := Prepare(raw, s.defaults)
	if err != nil {
		return nil, err
	}
	versionID := uuid.New()
	var createdAt time.Time
	var actor any
	if actorID != uuid.Nil {
		actor = actorID
	}
	err = postgres.WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		var name string
		err := tx.QueryRow(ctx,
			`SELECT name FROM workflow_definitions WHERE id=$1 AND organization_id=$2 FOR UPDATE`,
			workflowID, orgID).Scan(&name)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("lock workflow definition: %w", err)
		}
		if def.Name != name {
			return &ValidationError{Issues: []Issue{{Field: "name", Message: fmt.Sprintf("must match the existing workflow name %q", name)}}}
		}
		var maxVersion int
		if err := tx.QueryRow(ctx,
			`SELECT COALESCE(MAX(version), 0) FROM workflow_versions WHERE workflow_definition_id=$1`,
			workflowID).Scan(&maxVersion); err != nil {
			return fmt.Errorf("read latest version: %w", err)
		}
		if def.Version <= maxVersion {
			var exists bool
			if err := tx.QueryRow(ctx,
				`SELECT EXISTS(SELECT 1 FROM workflow_versions WHERE workflow_definition_id=$1 AND version=$2)`,
				workflowID, def.Version).Scan(&exists); err != nil {
				return fmt.Errorf("check version existence: %w", err)
			}
			if exists {
				return ErrVersionExists
			}
			return ErrVersionNotMonotonic
		}
		if err := tx.QueryRow(ctx,
			`INSERT INTO workflow_versions (id, workflow_definition_id, version, definition_json, checksum, created_by)
			 VALUES ($1,$2,$3,$4,$5,$6) RETURNING created_at`,
			versionID, workflowID, def.Version, canonical, checksum, actor).Scan(&createdAt); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return ErrVersionExists
			}
			return fmt.Errorf("insert workflow version: %w", err)
		}
		if _, err := tx.Exec(ctx,
			`UPDATE workflow_definitions SET description=$2, updated_at=now() WHERE id=$1`,
			workflowID, def.Description); err != nil {
			return fmt.Errorf("update workflow definition: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if s.cache != nil {
		s.cache.Delete(ctx, cacheKey(orgID, workflowID))
	}
	return &Version{
		ID: versionID, WorkflowDefinitionID: workflowID, OrganizationID: orgID, WorkflowName: def.Name,
		Version: def.Version, Definition: *def, Checksum: checksum, CreatedAt: createdAt,
	}, nil
}

// GetWorkflow returns a workflow summary in the organization.
func (s *Service) GetWorkflow(ctx context.Context, orgID, workflowID uuid.UUID) (*Workflow, error) {
	row := s.pool.QueryRow(ctx, workflowSelect+` WHERE d.organization_id=$1 AND d.id=$2`, orgID, workflowID)
	w, err := scanWorkflow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	return w, nil
}

// GetWorkflowByName looks up a workflow by its unique name in the organization.
func (s *Service) GetWorkflowByName(ctx context.Context, orgID uuid.UUID, name string) (*Workflow, error) {
	row := s.pool.QueryRow(ctx, workflowSelect+` WHERE d.organization_id=$1 AND d.name=$2`, orgID, name)
	w, err := scanWorkflow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow by name: %w", err)
	}
	return w, nil
}

const versionSelect = `
SELECT v.id, v.workflow_definition_id, d.organization_id, d.name, v.version, v.definition_json, v.checksum, v.created_at
FROM workflow_versions v JOIN workflow_definitions d ON d.id = v.workflow_definition_id`

func scanVersion(row pgx.Row) (*Version, error) {
	v := &Version{}
	var raw []byte
	if err := row.Scan(&v.ID, &v.WorkflowDefinitionID, &v.OrganizationID, &v.WorkflowName, &v.Version, &raw, &v.Checksum, &v.CreatedAt); err != nil {
		return nil, err
	}
	def, err := UnmarshalDefinition(raw)
	if err != nil {
		return nil, err
	}
	v.Definition = *def
	return v, nil
}

// GetVersion returns a specific version (version=0 means latest) of a workflow
// in the caller's organization.
func (s *Service) GetVersion(ctx context.Context, orgID, workflowID uuid.UUID, version int) (*Version, error) {
	var (
		row pgx.Row
	)
	if version <= 0 {
		row = s.pool.QueryRow(ctx, versionSelect+` WHERE d.organization_id=$1 AND d.id=$2 ORDER BY v.version DESC LIMIT 1`, orgID, workflowID)
	} else {
		row = s.pool.QueryRow(ctx, versionSelect+` WHERE d.organization_id=$1 AND d.id=$2 AND v.version=$3`, orgID, workflowID, version)
	}
	v, err := scanVersion(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow version: %w", err)
	}
	return v, nil
}

// GetVersionByID loads a version by its primary key for trusted internal
// components (scheduler, execution engine). Organization scoping is the
// caller's responsibility for API-facing paths.
func (s *Service) GetVersionByID(ctx context.Context, versionID uuid.UUID) (*Version, error) {
	row := s.pool.QueryRow(ctx, versionSelect+` WHERE v.id=$1`, versionID)
	v, err := scanVersion(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow version by id: %w", err)
	}
	return v, nil
}

func (s *Service) GetVersionByIDCached(ctx context.Context, versionID uuid.UUID) (*Version, error) {
	key := "wfv:" + versionID.String()
	if s.cache != nil {
		if raw, ok := s.cache.Get(ctx, key); ok {
			v := &Version{}
			if json.Unmarshal(raw, v) == nil {
				return v, nil
			}
		}
	}
	v, err := s.GetVersionByID(ctx, versionID)
	if err != nil {
		return nil, err
	}
	if s.cache != nil {
		if raw, err := json.Marshal(v); err == nil {
			s.cache.Set(ctx, key, raw)
		}
	}
	return v, nil
}

// ListVersions returns the version summaries of a workflow newest first.
func (s *Service) ListVersions(ctx context.Context, orgID, workflowID uuid.UUID) ([]VersionSummary, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT v.id, v.version, v.checksum, v.created_at
		FROM workflow_versions v JOIN workflow_definitions d ON d.id = v.workflow_definition_id
		WHERE d.organization_id=$1 AND d.id=$2
		ORDER BY v.version DESC`, orgID, workflowID)
	if err != nil {
		return nil, fmt.Errorf("list workflow versions: %w", err)
	}
	defer rows.Close()
	out := []VersionSummary{}
	for rows.Next() {
		var v VersionSummary
		if err := rows.Scan(&v.ID, &v.Version, &v.Checksum, &v.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// ListWorkflows lists workflows in the organization newest first using opaque
// keyset pagination. The returned next cursor is empty on the last page.
func (s *Service) ListWorkflows(ctx context.Context, orgID uuid.UUID, limit int, cursor string) ([]Workflow, string, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	var (
		rows pgx.Rows
		err  error
	)
	if cursor == "" {
		rows, err = s.pool.Query(ctx, workflowSelect+` WHERE d.organization_id=$1 ORDER BY d.created_at DESC, d.id DESC LIMIT $2`, orgID, limit+1)
	} else {
		t, id, cerr := postgres.DecodeCursor(cursor)
		if cerr != nil {
			return nil, "", cerr
		}
		rows, err = s.pool.Query(ctx, workflowSelect+` WHERE d.organization_id=$1 AND (d.created_at, d.id) < ($2, $3) ORDER BY d.created_at DESC, d.id DESC LIMIT $4`, orgID, t, id, limit+1)
	}
	if err != nil {
		return nil, "", fmt.Errorf("list workflows: %w", err)
	}
	defer rows.Close()
	out := []Workflow{}
	for rows.Next() {
		w, err := scanWorkflow(rows)
		if err != nil {
			return nil, "", err
		}
		out = append(out, *w)
	}
	if err := rows.Err(); err != nil {
		return nil, "", err
	}
	next := ""
	if len(out) > limit {
		last := out[limit-1]
		next = postgres.EncodeCursor(last.CreatedAt, last.ID)
		out = out[:limit]
	}
	return out, next, nil
}

// IsValidationError reports whether err is a *ValidationError and returns it.
func IsValidationError(err error) (*ValidationError, bool) {
	var ve *ValidationError
	if errors.As(err, &ve) {
		return ve, true
	}
	return nil, false
}

// NormalizeTaskType is a helper used by the worker CLI to validate configured
// task type filters against the same grammar as workflow definitions.
func NormalizeTaskType(t string) string { return strings.TrimSpace(t) }
