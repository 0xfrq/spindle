// Package storage provides object storage adapters for large workflow inputs
// and task outputs. PostgreSQL stores only small metadata references; payload
// bytes live in a filesystem directory (development) or an S3-compatible
// bucket (production, MinIO locally).
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

var (
	// ErrNotFound is returned when an object does not exist.
	ErrNotFound = errors.New("object not found")
	// ErrChecksumMismatch is returned when retrieved bytes do not match the
	// checksum recorded in the object reference.
	ErrChecksumMismatch = errors.New("object checksum mismatch")
	// ErrInvalidKey is returned for object keys that could escape the storage root.
	ErrInvalidKey = errors.New("invalid object key")
)

// ObjectRef is the durable reference persisted alongside workflow state.
type ObjectRef struct {
	Backend     string    `json:"backend"`
	Bucket      string    `json:"bucket,omitempty"`
	Key         string    `json:"key"`
	SHA256      string    `json:"sha256"`
	Size        int64     `json:"size"`
	ContentType string    `json:"content_type"`
	CreatedAt   time.Time `json:"created_at"`
}

// Store is the minimal object storage contract used by Spindle.
type Store interface {
	Put(ctx context.Context, key string, data []byte, contentType string) (ObjectRef, error)
	Get(ctx context.Context, ref ObjectRef) ([]byte, error)
	Delete(ctx context.Context, ref ObjectRef) error
	Backend() string
	Bucket() string
}

// ValidateKey rejects keys that could escape the storage namespace.
func ValidateKey(key string) error {
	if key == "" || len(key) > 512 {
		return ErrInvalidKey
	}
	if strings.HasPrefix(key, "/") || strings.Contains(key, "\\") || strings.Contains(key, "..") || strings.Contains(key, ":") {
		return ErrInvalidKey
	}
	for _, r := range key {
		if r < 0x20 || r == 0x7f {
			return ErrInvalidKey
		}
	}
	return nil
}

// Checksum returns the hex SHA-256 of data.
func Checksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// VerifyObject checks the size and SHA-256 of retrieved data against ref.
func VerifyObject(ref ObjectRef, data []byte) error {
	if ref.Size != 0 && int64(len(data)) != ref.Size {
		return fmt.Errorf("%w: expected %d bytes, got %d", ErrChecksumMismatch, ref.Size, len(data))
	}
	if ref.SHA256 != "" && Checksum(data) != ref.SHA256 {
		return fmt.Errorf("%w: sha256 differs from reference", ErrChecksumMismatch)
	}
	return nil
}

func recordOp(m *observability.Metrics, op string, err error) {
	if m == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	m.StorageOperationsTotal.WithLabelValues(op, result).Inc()
}

// New builds the configured store. Backend "none" returns (nil, nil), which
// disables payload offloading (all payloads stay inline).
func New(ctx context.Context, cfg config.StorageConfig, m *observability.Metrics) (Store, error) {
	switch cfg.Backend {
	case "none":
		return nil, nil
	case "fs":
		return NewFS(cfg.FSPath, m)
	case "s3":
		return NewS3(ctx, cfg.S3, m)
	default:
		return nil, fmt.Errorf("unsupported storage backend %q", cfg.Backend)
	}
}
