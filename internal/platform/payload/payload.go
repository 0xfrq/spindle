// Package payload implements the inline-vs-object decision for workflow
// inputs, task inputs and task outputs. Payloads at or below the configured
// threshold stay inline in PostgreSQL JSONB; larger payloads are written to
// object storage and replaced by a checksummed reference.
package payload

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/spindle-workflow/spindle/internal/platform/storage"
)

// ErrTooLargeWithoutStore is returned when a payload exceeds the threshold but
// no object store is configured.
var ErrTooLargeWithoutStore = errors.New("payload exceeds the inline threshold and no object storage backend is configured")

// Encode stores data inline or offloads it to object storage. Either inline is
// non-nil or ref is non-nil (never both, never neither).
func Encode(ctx context.Context, store storage.Store, threshold int, key string, data []byte, contentType string) (inline json.RawMessage, ref *storage.ObjectRef, err error) {
	if threshold <= 0 || len(data) <= threshold || store == nil {
		if store == nil && threshold > 0 && len(data) > threshold {
			return nil, nil, ErrTooLargeWithoutStore
		}
		return json.RawMessage(data), nil, nil
	}
	objRef, err := store.Put(ctx, key, data, contentType)
	if err != nil {
		return nil, nil, fmt.Errorf("store payload object: %w", err)
	}
	return nil, &objRef, nil
}

// Decode returns the payload bytes from whichever representation is set.
func Decode(ctx context.Context, store storage.Store, inline json.RawMessage, ref *storage.ObjectRef) ([]byte, error) {
	if ref != nil {
		if store == nil {
			return nil, errors.New("payload is stored as an object but no object storage backend is configured")
		}
		data, err := store.Get(ctx, *ref)
		if err != nil {
			return nil, fmt.Errorf("load payload object: %w", err)
		}
		return data, nil
	}
	if len(inline) == 0 {
		return []byte("{}"), nil
	}
	return inline, nil
}

// randHex returns n random hex characters for unique object keys.
func randHex(n int) string {
	b := make([]byte, (n+1)/2)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)[:n]
}

// NewAttemptKey builds a unique, collision-resistant object key for one
// attempt's payload.
func NewAttemptKey(kind, orgID, runID, taskRunID, attemptID string) string {
	return fmt.Sprintf("%s/%s/%s/%s/%s/%s.json", kind, orgID, runID, taskRunID, attemptID, randHex(8))
}
