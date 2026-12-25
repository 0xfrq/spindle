// Package observability provides structured logging and Prometheus metrics
// shared by every Spindle binary.
package observability

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
)

type ctxKey int

const (
	ctxKeyRequestID ctxKey = iota + 1
	ctxKeyCorrelationID
	ctxKeyWorkflowRunID
	ctxKeyTaskRunID
	ctxKeyAttemptID
)

// NewLogger builds a slog.Logger writing JSON (production) or text (local).
func NewLogger(service, level, format string, w io.Writer) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	opts := &slog.HandlerOptions{Level: parseLevel(level)}
	var h slog.Handler
	if strings.EqualFold(format, "text") {
		h = slog.NewTextHandler(w, opts)
	} else {
		h = slog.NewJSONHandler(w, opts)
	}
	return slog.New(h).With("service", service)
}

func parseLevel(level string) slog.Level {
	switch strings.ToLower(level) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// WithRequestID stores the HTTP/gRPC request identifier in the context.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKeyRequestID, id)
}

// WithCorrelationID stores a workflow correlation identifier in the context.
func WithCorrelationID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKeyCorrelationID, id)
}

// WithExecutionIdentity stores workflow/task/attempt identifiers for logs.
func WithExecutionIdentity(ctx context.Context, workflowRunID, taskRunID, attemptID string) context.Context {
	ctx = context.WithValue(ctx, ctxKeyWorkflowRunID, workflowRunID)
	ctx = context.WithValue(ctx, ctxKeyTaskRunID, taskRunID)
	ctx = context.WithValue(ctx, ctxKeyAttemptID, attemptID)
	return ctx
}

// RequestIDFrom returns the request identifier stored in ctx, if any.
func RequestIDFrom(ctx context.Context) string {
	return stringFrom(ctx, ctxKeyRequestID)
}

// CorrelationIDFrom returns the correlation identifier stored in ctx, if any.
func CorrelationIDFrom(ctx context.Context) string {
	return stringFrom(ctx, ctxKeyCorrelationID)
}

func stringFrom(ctx context.Context, key ctxKey) string {
	if ctx == nil {
		return ""
	}
	if v, ok := ctx.Value(key).(string); ok {
		return v
	}
	return ""
}

// ContextAttrs returns structured log attributes derived from ctx.
func ContextAttrs(ctx context.Context) []any {
	if ctx == nil {
		return nil
	}
	var attrs []any
	for _, kv := range []struct {
		name string
		key  ctxKey
	}{
		{"request_id", ctxKeyRequestID},
		{"correlation_id", ctxKeyCorrelationID},
		{"workflow_run_id", ctxKeyWorkflowRunID},
		{"task_run_id", ctxKeyTaskRunID},
		{"attempt_id", ctxKeyAttemptID},
	} {
		if v := stringFrom(ctx, kv.key); v != "" {
			attrs = append(attrs, kv.name, v)
		}
	}
	return attrs
}

// WithContext returns a logger enriched with identifiers carried by ctx.
func WithContext(ctx context.Context, base *slog.Logger) *slog.Logger {
	if attrs := ContextAttrs(ctx); len(attrs) > 0 {
		return base.With(attrs...)
	}
	return base
}
