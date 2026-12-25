package storage

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

// FS stores objects as files below a root directory. It is intended for local
// development and tests.
type FS struct {
	root    string
	metrics *observability.Metrics
}

// NewFS creates the root directory if needed.
func NewFS(root string, m *observability.Metrics) (*FS, error) {
	if root == "" {
		return nil, fmt.Errorf("filesystem storage root is empty")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("resolve storage root: %w", err)
	}
	if err := os.MkdirAll(abs, 0o750); err != nil {
		return nil, fmt.Errorf("create storage root: %w", err)
	}
	return &FS{root: abs, metrics: m}, nil
}

// Backend implements Store.
func (f *FS) Backend() string { return "fs" }

// Bucket implements Store (empty for filesystem).
func (f *FS) Bucket() string { return "" }

func (f *FS) path(key string) (string, error) {
	if err := ValidateKey(key); err != nil {
		return "", err
	}
	full := filepath.Join(f.root, filepath.FromSlash(key))
	rel, err := filepath.Rel(f.root, full)
	if err != nil || rel == ".." || len(rel) >= 3 && rel[:3] == ".."+string(filepath.Separator) {
		return "", ErrInvalidKey
	}
	return full, nil
}

// Put writes data atomically (temp file + rename) and returns its reference.
func (f *FS) Put(_ context.Context, key string, data []byte, contentType string) (ref ObjectRef, err error) {
	defer func() { recordOp(f.metrics, "put", err) }()
	full, err := f.path(key)
	if err != nil {
		return ObjectRef{}, err
	}
	if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
		return ObjectRef{}, fmt.Errorf("create object directory: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(full), ".tmp-*")
	if err != nil {
		return ObjectRef{}, fmt.Errorf("create temp object: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return ObjectRef{}, fmt.Errorf("write object: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return ObjectRef{}, fmt.Errorf("sync object: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return ObjectRef{}, fmt.Errorf("close object: %w", err)
	}
	if err := os.Rename(tmpName, full); err != nil {
		return ObjectRef{}, fmt.Errorf("commit object: %w", err)
	}
	return ObjectRef{Backend: "fs", Key: key, SHA256: Checksum(data), Size: int64(len(data)), ContentType: contentType, CreatedAt: time.Now().UTC()}, nil
}

// Get reads an object and verifies its checksum against the reference.
func (f *FS) Get(_ context.Context, ref ObjectRef) (data []byte, err error) {
	defer func() { recordOp(f.metrics, "get", err) }()
	full, err := f.path(ref.Key)
	if err != nil {
		return nil, err
	}
	data, err = os.ReadFile(full)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("read object: %w", err)
	}
	if err := VerifyObject(ref, data); err != nil {
		return nil, err
	}
	return data, nil
}

// Delete removes an object; a missing object is not an error.
func (f *FS) Delete(_ context.Context, ref ObjectRef) (err error) {
	defer func() { recordOp(f.metrics, "delete", err) }()
	full, err := f.path(ref.Key)
	if err != nil {
		return err
	}
	if err := os.Remove(full); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("delete object: %w", err)
	}
	return nil
}
