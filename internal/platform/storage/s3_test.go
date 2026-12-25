package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

// fakeS3 is a minimal path-style S3-compatible HTTP stub used to exercise the
// AWS SDK v2 wiring without external infrastructure. It implements the three
// operations the adapter uses (PutObject, GetObject, DeleteObject) and records
// the request path, Authorization header, content type and object metadata.
type fakeS3 struct {
	mu       sync.Mutex
	bucket   string
	objects  map[string]fakeObject
	requests []fakeRequest
}

type fakeObject struct {
	data        []byte
	contentType string
	metadata    map[string]string
}

type fakeRequest struct {
	method        string
	path          string
	authorization string
	contentType   string
	metadataSHA   string
}

func newFakeS3(bucket string) *fakeS3 {
	return &fakeS3{bucket: bucket, objects: map[string]fakeObject{}}
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	prefix := "/" + f.bucket + "/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.NotFound(w, r)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, prefix)

	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, fakeRequest{
		method:        r.Method,
		path:          r.URL.Path,
		authorization: r.Header.Get("Authorization"),
		contentType:   r.Header.Get("Content-Type"),
		metadataSHA:   r.Header.Get("X-Amz-Meta-Sha256"),
	})
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		meta := map[string]string{}
		for name, values := range r.Header {
			lower := strings.ToLower(name)
			if strings.HasPrefix(lower, "x-amz-meta-") {
				meta[strings.TrimPrefix(lower, "x-amz-meta-")] = strings.Join(values, ",")
			}
		}
		f.objects[key] = fakeObject{data: data, contentType: r.Header.Get("Content-Type"), metadata: meta}
		w.Header().Set("ETag", `"`+Checksum(data)[:32]+`"`)
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		obj, ok := f.objects[key]
		if !ok {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message><Key>%s</Key><RequestId>req-1</RequestId><HostId>host-1</HostId></Error>`, key)
			return
		}
		w.Header().Set("Content-Type", obj.contentType)
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj.data)
	case http.MethodDelete:
		delete(f.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (f *fakeS3) snapshotRequests() []fakeRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeRequest(nil), f.requests...)
}

func (f *fakeS3) mutate(key string, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	obj := f.objects[key]
	obj.data = data
	f.objects[key] = obj
}

func (f *fakeS3) object(key string) (fakeObject, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, ok := f.objects[key]
	return obj, ok
}

func newS3ForStub(t *testing.T, endpoint string) *S3 {
	t.Helper()
	store, err := NewS3(context.Background(), config.S3Config{
		Endpoint:       endpoint,
		Region:         "us-east-1",
		Bucket:         "spindle",
		AccessKey:      "test-access-key",
		SecretKey:      "test-secret-key",
		ForcePathStyle: true,
		Timeout:        5 * time.Second,
	}, observability.NewMetrics("s3test"))
	if err != nil {
		t.Fatalf("NewS3: %v", err)
	}
	return store
}

func TestS3AdapterAgainstS3CompatibleStub(t *testing.T) {
	stub := newFakeS3("spindle")
	srv := httptest.NewServer(stub)
	defer srv.Close()

	ctx := context.Background()
	store := newS3ForStub(t, srv.URL)
	if store.Backend() != "s3" || store.Bucket() != "spindle" {
		t.Fatalf("backend=%q bucket=%q", store.Backend(), store.Bucket())
	}

	key := "outputs/org-1/run-1/task-1/attempt-1.json"
	data := bytes.Repeat([]byte("spindle-s3-payload-"), 400) // > 64 KiB would not matter here; exercise multi-KiB body
	ref, err := store.Put(ctx, key, data, "application/json")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	wantSum := Checksum(data)
	if ref.Backend != "s3" || ref.Bucket != "spindle" || ref.Key != key || ref.SHA256 != wantSum || ref.Size != int64(len(data)) || ref.ContentType != "application/json" {
		t.Fatalf("unexpected object ref: %+v", ref)
	}
	if ref.CreatedAt.IsZero() {
		t.Error("CreatedAt not set")
	}

	obj, ok := stub.object(key)
	if !ok {
		t.Fatal("object not stored by stub")
	}
	if !bytes.Equal(obj.data, data) {
		t.Fatalf("stored body differs: %d bytes vs %d", len(obj.data), len(data))
	}
	if obj.contentType != "application/json" || obj.metadata["sha256"] != wantSum {
		t.Fatalf("contentType=%q metadata=%v", obj.contentType, obj.metadata)
	}

	reqs := stub.snapshotRequests()
	if len(reqs) != 1 || reqs[0].method != http.MethodPut || reqs[0].path != "/spindle/"+key {
		t.Fatalf("unexpected requests: %+v", reqs)
	}
	if !strings.HasPrefix(reqs[0].authorization, "AWS4-HMAC-SHA256 Credential=test-access-key/") {
		t.Errorf("expected SigV4 request signed with the static access key, got %q", reqs[0].authorization)
	}

	got, err := store.Get(ctx, ref)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatal("Get returned different bytes")
	}

	// Checksum verification: tampering with the stored object must be detected.
	stub.mutate(key, append([]byte("x"), data[1:]...))
	if _, err := store.Get(ctx, ref); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("Get tampered object error = %v, want ErrChecksumMismatch", err)
	}

	// Delete is idempotent and a deleted object surfaces as ErrNotFound.
	if err := store.Delete(ctx, ref); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, ok := stub.object(key); ok {
		t.Fatal("object still present after Delete")
	}
	if err := store.Delete(ctx, ref); err != nil {
		t.Fatalf("second Delete: %v", err)
	}
	if _, err := store.Get(ctx, ref); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get missing object error = %v, want ErrNotFound", err)
	}

	// Invalid keys are rejected before any HTTP request is made.
	before := len(stub.snapshotRequests())
	if _, err := store.Put(ctx, "../escape.json", []byte("x"), "text/plain"); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("Put invalid key error = %v, want ErrInvalidKey", err)
	}
	if _, err := store.Get(ctx, ObjectRef{Key: "/absolute"}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("Get invalid key error = %v, want ErrInvalidKey", err)
	}
	if err := store.Delete(ctx, ObjectRef{Key: `a\b`}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("Delete invalid key error = %v, want ErrInvalidKey", err)
	}
	if after := len(stub.snapshotRequests()); after != before {
		t.Fatalf("invalid keys triggered %d HTTP requests", after-before)
	}
}

func TestStorageFactoryBuildsS3Backend(t *testing.T) {
	srv := httptest.NewServer(newFakeS3("spindle"))
	defer srv.Close()

	store, err := New(context.Background(), config.StorageConfig{
		Backend: "s3",
		S3: config.S3Config{
			Endpoint: srv.URL, Region: "us-east-1", Bucket: "spindle",
			AccessKey: "test-access-key", SecretKey: "test-secret-key", ForcePathStyle: true,
		},
	}, nil)
	if err != nil {
		t.Fatalf("New(s3): %v", err)
	}
	if store == nil || store.Backend() != "s3" {
		t.Fatalf("factory returned %v", store)
	}
	ref, err := store.Put(context.Background(), "runs/org/run/input.json", []byte(`{"a":1}`), "application/json")
	if err != nil {
		t.Fatalf("Put via factory store: %v", err)
	}
	if _, err := store.Get(context.Background(), ref); err != nil {
		t.Fatalf("Get via factory store: %v", err)
	}

	if _, err := NewS3(context.Background(), config.S3Config{Region: "us-east-1"}, nil); err == nil {
		t.Error("NewS3 without bucket should fail")
	}
	if _, err := New(context.Background(), config.StorageConfig{Backend: "bogus"}, nil); err == nil {
		t.Error("New with unknown backend should fail")
	}
}
