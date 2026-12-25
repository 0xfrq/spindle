// Package sdk is the contract between Spindle and trusted Go task handlers.
// Workers execute trusted code registered in-process; Spindle does not accept
// arbitrary user-submitted executable code.
package sdk

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

var taskTypePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,31}(\.[a-z0-9][a-z0-9_-]{0,31}){0,7}$`)

// Handler executes one task attempt.
//
// input is the resolved JSON document produced by the task's input mapping.
// The returned bytes must be valid JSON (use nil/json.RawMessage("null") for
// no output). Returning an error fails the attempt; wrap it with Permanent or
// Retryable to control whether Spindle retries it. Unknown (plain) errors are
// treated as permanent by default: retry only transient or explicitly
// retryable failures.
//
// Handlers can be invoked more than once for the same logical task (at-least-
// once execution after lease expiry, timeouts or worker crashes). Externally
// visible side effects must be made idempotent using tc.IdempotencyKey.
type Handler interface {
	Execute(ctx context.Context, tc *TaskContext, input []byte) ([]byte, error)
}

// HandlerFunc adapts a function to the Handler interface.
type HandlerFunc func(ctx context.Context, tc *TaskContext, input []byte) ([]byte, error)

// Execute implements Handler.
func (f HandlerFunc) Execute(ctx context.Context, tc *TaskContext, input []byte) ([]byte, error) {
	return f(ctx, tc, input)
}

// Error is a structured, worker-classified task failure.
type Error struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

func (e *Error) Error() string {
	if e.Message != "" {
		return e.Code + ": " + e.Message
	}
	return e.Code
}

// Permanent marks an error as non-retryable. The task run fails immediately
// and the fail-fast workflow policy applies.
func Permanent(code, message string) error {
	return &Error{Code: normalizeCode(code, "TASK_PERMANENT"), Message: message, Retryable: false}
}

// Retryable marks an error as transient so the retry policy applies.
func Retryable(code, message string) error {
	return &Error{Code: normalizeCode(code, "TASK_RETRYABLE"), Message: message, Retryable: true}
}

// Errorf builds a classified error from a format string.
func Errorf(code string, retryable bool, format string, args ...any) error {
	return &Error{Code: normalizeCode(code, "TASK_ERROR"), Message: fmt.Sprintf(format, args...), Retryable: retryable}
}

func normalizeCode(code, fallback string) string {
	code = strings.ToUpper(strings.TrimSpace(code))
	if code == "" {
		code = fallback
	}
	if len(code) > 64 {
		code = code[:64]
	}
	return code
}

// Classify maps an arbitrary handler error to (code, message, retryable,
// timedOut). Context deadline errors become retryable TASK_TIMEOUT failures;
// context cancellation becomes permanent TASK_CANCELLED failures; unknown
// errors are non-retryable TASK_FAILED failures.
func Classify(err error, ctx context.Context) (code, message string, retryable, timedOut bool) {
	if err == nil {
		return "", "", false, false
	}
	var se *Error
	if errors.As(err, &se) {
		code, message, retryable = normalizeCode(se.Code, "TASK_ERROR"), se.Message, se.Retryable
		if message == "" {
			message = err.Error()
		}
		return code, message, retryable, false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "TASK_TIMEOUT", "task handler exceeded its execution deadline", true, true
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return "TASK_CANCELLED", "task execution was cancelled", false, false
	}
	return "TASK_FAILED", err.Error(), false, false
}

// PanicError converts a recovered panic value into a permanent failure error.
func PanicError(recovered any) error {
	return Permanent("TASK_PANIC", fmt.Sprintf("task handler panicked: %v", recovered))
}

// Registry maps task types to handlers.
type Registry struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewRegistry creates an empty handler registry.
func NewRegistry() *Registry {
	return &Registry{handlers: map[string]Handler{}}
}

// Register binds a task type to a handler. The task type must follow the
// grammar used for NATS dispatch subjects.
func (r *Registry) Register(taskType string, h Handler) error {
	if !taskTypePattern.MatchString(taskType) {
		return fmt.Errorf("invalid task type %q: use lowercase dot-separated tokens such as payment.validate", taskType)
	}
	if h == nil {
		return errors.New("handler must not be nil")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.handlers[taskType]; exists {
		return fmt.Errorf("handler for task type %q is already registered", taskType)
	}
	r.handlers[taskType] = h
	return nil
}

// MustRegister is Register that panics on error (use at process start-up).
func (r *Registry) MustRegister(taskType string, h Handler) {
	if err := r.Register(taskType, h); err != nil {
		panic(err)
	}
}

// RegisterFunc registers a function handler.
func (r *Registry) RegisterFunc(taskType string, fn HandlerFunc) error {
	return r.Register(taskType, fn)
}

// Handler returns the handler for a task type.
func (r *Registry) Handler(taskType string) (Handler, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	h, ok := r.handlers[taskType]
	return h, ok
}

// TaskTypes returns the registered task types in sorted order.
func (r *Registry) TaskTypes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.handlers))
	for t := range r.handlers {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

// LogEntry is one captured handler log line.
type LogEntry struct {
	Timestamp time.Time
	Level     string
	Message   string
}

const maxCapturedLogs = 500

// TaskContext carries execution identity, idempotency keys and helpers into a
// handler.
type TaskContext struct {
	WorkflowRunID  string
	TaskRunID      string
	TaskKey        string
	TaskType       string
	AttemptID      string
	AttemptNumber  int
	WorkerID       string
	OrganizationID string
	Queue          string
	// IdempotencyKey is stable across every retry and re-execution of this
	// logical task: "<workflow_run_id>/<task_key>". Handlers MUST use it (or
	// derive their own stable key from it) to make external side effects
	// idempotent.
	IdempotencyKey string
	// AttemptKey identifies this specific attempt:
	// "<workflow_run_id>/<task_key>/<attempt_number>".
	AttemptKey string
	// Deadline is the authoritative execution deadline of the attempt.
	Deadline time.Time

	logs     []LogEntry
	logMu    sync.Mutex
	progress func(ctx context.Context, message string, data []byte) error
	logger   *slog.Logger
}

// NewTaskContext builds a TaskContext (used by the worker runtime).
func NewTaskContext(workflowRunID, taskRunID, taskKey, taskType, attemptID string, attemptNumber int, workerID, orgID, queue string, deadline time.Time, progress func(ctx context.Context, message string, data []byte) error) *TaskContext {
	tc := &TaskContext{
		WorkflowRunID: workflowRunID, TaskRunID: taskRunID, TaskKey: taskKey, TaskType: taskType,
		AttemptID: attemptID, AttemptNumber: attemptNumber, WorkerID: workerID, OrganizationID: orgID, Queue: queue,
		IdempotencyKey: workflowRunID + "/" + taskKey,
		AttemptKey:     fmt.Sprintf("%s/%s/%d", workflowRunID, taskKey, attemptNumber),
		Deadline:       deadline, progress: progress,
	}
	tc.logger = slog.New(&captureHandler{tc: tc})
	return tc
}

// Log records a structured log line. Lines are shipped with the task result
// and visible through the API, CLI and console.
func (tc *TaskContext) Log(level, message string, args ...any) {
	msg := message
	if len(args) > 0 {
		msg = fmt.Sprintf("%s %s", message, formatArgs(args))
	}
	tc.appendLog(level, msg)
}

func (tc *TaskContext) appendLog(level, msg string) {
	if len(msg) > 2048 {
		msg = msg[:2048] + "...(truncated)"
	}
	tc.logMu.Lock()
	defer tc.logMu.Unlock()
	tc.logs = append(tc.logs, LogEntry{Timestamp: time.Now().UTC(), Level: level, Message: msg})
	if len(tc.logs) > maxCapturedLogs {
		tc.logs = tc.logs[len(tc.logs)-maxCapturedLogs:]
	}
}

// Logger returns a slog.Logger that records into the attempt's captured logs.
func (tc *TaskContext) Logger() *slog.Logger { return tc.logger }

// Progress reports progress to the control plane (best effort). It also
// refreshes the attempt lease.
func (tc *TaskContext) Progress(ctx context.Context, message string, data any) error {
	if tc.progress == nil {
		return nil
	}
	var raw []byte
	if data != nil {
		switch v := data.(type) {
		case []byte:
			raw = v
		case string:
			raw = []byte(v)
		default:
			b, err := jsonMarshal(v)
			if err != nil {
				return fmt.Errorf("encode progress: %w", err)
			}
			raw = b
		}
	}
	return tc.progress(ctx, message, raw)
}

// Logs returns a copy of the captured log lines.
func (tc *TaskContext) Logs() []LogEntry {
	tc.logMu.Lock()
	defer tc.logMu.Unlock()
	out := make([]LogEntry, len(tc.logs))
	copy(out, tc.logs)
	return out
}

func formatArgs(args []any) string {
	var b strings.Builder
	for i := 0; i+1 < len(args); i += 2 {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%v=%v", args[i], args[i+1])
	}
	if len(args)%2 == 1 {
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "%v", args[len(args)-1])
	}
	return b.String()
}

type captureHandler struct{ tc *TaskContext }

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Message)
	r.Attrs(func(a slog.Attr) bool {
		b.WriteByte(' ')
		b.WriteString(a.Key)
		b.WriteByte('=')
		b.WriteString(a.Value.String())
		return true
	})
	level := "INFO"
	switch {
	case r.Level >= slog.LevelError:
		level = "ERROR"
	case r.Level >= slog.LevelWarn:
		level = "WARN"
	case r.Level < slog.LevelInfo:
		level = "DEBUG"
	}
	h.tc.appendLog(level, b.String())
	return nil
}
func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *captureHandler) WithGroup(string) slog.Handler      { return h }
