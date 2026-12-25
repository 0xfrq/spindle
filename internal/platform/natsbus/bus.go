// Package natsbus wraps NATS JetStream. JetStream is the durable transport for
// task dispatch and lifecycle events; it is never the source of truth for
// execution state. Every message carries a stable message ID so duplicate
// publication is de-duplicated by the broker and by attempt fencing.
package natsbus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

// Bus owns the NATS connection and the two JetStream streams.
type Bus struct {
	nc      *nats.Conn
	js      jetstream.JetStream
	prefix  string
	cfg     config.NATSConfig
	logger  *slog.Logger
	metrics *observability.Metrics
}

// ValidateTaskType enforces the task type grammar: lower-case dot-separated
// tokens safe to embed in a NATS subject. Wildcards are rejected.
func ValidateTaskType(taskType string) error {
	if len(taskType) == 0 || len(taskType) > 100 {
		return fmt.Errorf("task type must be 1-100 characters")
	}
	segments := strings.Split(taskType, ".")
	if len(segments) > 8 {
		return fmt.Errorf("task type %q has too many segments", taskType)
	}
	for _, seg := range segments {
		if len(seg) == 0 || len(seg) > 32 {
			return fmt.Errorf("task type %q has a segment with invalid length", taskType)
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			ok := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-'
			if i == 0 {
				ok = (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
			}
			if !ok {
				return fmt.Errorf("task type %q contains invalid character %q", taskType, c)
			}
		}
	}
	return nil
}

// Connect dials NATS, retrying until ConnectTimeout or ctx expiry. Once
// connected the client reconnects indefinitely.
func Connect(ctx context.Context, cfg config.NATSConfig, logger *slog.Logger, metrics *observability.Metrics) (*Bus, error) {
	opts := []nats.Option{
		nats.Name("spindle"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(cfg.ReconnectWait),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil {
				logger.Warn("nats disconnected", "error", err)
			}
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			logger.Info("nats reconnected", "url", c.ConnectedUrl())
		}),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			logger.Warn("nats async error", "error", err)
		}),
	}
	deadline := time.Now().Add(cfg.ConnectTimeout)
	for {
		nc, err := nats.Connect(cfg.URL, opts...)
		if err == nil {
			js, jerr := jetstream.New(nc)
			if jerr != nil {
				nc.Close()
				return nil, fmt.Errorf("create jetstream context: %w", jerr)
			}
			return &Bus{nc: nc, js: js, prefix: cfg.Prefix, cfg: cfg, logger: logger, metrics: metrics}, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("connect to nats %s: %w", cfg.URL, err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
	}
}

// Close drains and closes the connection.
func (b *Bus) Close() {
	if b != nil && b.nc != nil {
		_ = b.nc.Drain()
	}
}

// Connected reports whether NATS is currently connected.
func (b *Bus) Connected() bool { return b != nil && b.nc != nil && b.nc.IsConnected() }

// TasksStream is the JetStream stream that stores durable task dispatch messages.
func (b *Bus) TasksStream() string { return strings.ToUpper(b.prefix) + "_TASKS" }

// EventsStream is the JetStream stream that stores lifecycle event fan-out.
func (b *Bus) EventsStream() string { return strings.ToUpper(b.prefix) + "_EVENTS" }

// TaskReadySubject is the dispatch subject for a task type.
func (b *Bus) TaskReadySubject(taskType string) string {
	return b.prefix + ".tasks.ready." + taskType
}

// SubjectForType maps a canonical event type to a versioned subject:
//
//	workflow.started -> <prefix>.workflows.started
//	task.completed   -> <prefix>.tasks.completed
//	outbox.published -> <prefix>.events.outbox.published
func (b *Bus) SubjectForType(eventType string) string {
	switch {
	case strings.HasPrefix(eventType, "workflow."):
		return b.prefix + ".workflows." + strings.TrimPrefix(eventType, "workflow.")
	case strings.HasPrefix(eventType, "task."):
		return b.prefix + ".tasks." + strings.TrimPrefix(eventType, "task.")
	default:
		return b.prefix + ".events." + eventType
	}
}

// EnsureStreams creates or updates both streams idempotently.
func (b *Bus) EnsureStreams(ctx context.Context) error {
	_, err := b.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:        b.TasksStream(),
		Description: "Durable task dispatch (at-least-once).",
		Subjects:    []string{b.prefix + ".tasks.ready.>"},
		Retention:   jetstream.LimitsPolicy,
		Storage:     jetstream.FileStorage,
		Discard:     jetstream.DiscardOld,
		MaxAge:      b.cfg.StreamMaxAge,
		Duplicates:  2 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("ensure tasks stream: %w", err)
	}
	_, err = b.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:        b.EventsStream(),
		Description: "Workflow and task lifecycle events from the transactional outbox.",
		Subjects: []string{
			b.prefix + ".workflows.>",
			b.prefix + ".tasks.completed",
			b.prefix + ".tasks.failed",
			b.prefix + ".tasks.deadlettered",
		},
		Retention:  jetstream.LimitsPolicy,
		Storage:    jetstream.FileStorage,
		Discard:    jetstream.DiscardOld,
		MaxAge:     b.cfg.StreamMaxAge,
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("ensure events stream: %w", err)
	}
	return nil
}

// Publish synchronously publishes to JetStream with a stable message ID used
// for broker-side duplicate detection.
func (b *Bus) Publish(ctx context.Context, subject string, payload []byte, msgID string) error {
	pubCtx, cancel := context.WithTimeout(ctx, b.cfg.PublishTimeout)
	defer cancel()
	var opts []jetstream.PublishOpt
	if msgID != "" {
		opts = append(opts, jetstream.WithMsgID(msgID))
	}
	if _, err := b.js.Publish(pubCtx, subject, payload, opts...); err != nil {
		return fmt.Errorf("publish %s: %w", subject, err)
	}
	return nil
}

// WorkerConsumerName is the durable consumer name for a worker.
func (b *Bus) WorkerConsumerName(workerID string) string {
	return "w_" + workerID
}

// NewWorkerConsumer creates the per-worker durable pull consumer filtered to
// the task types the worker supports. Every capable worker therefore receives
// a copy of each dispatch; the authoritative lease accept in PostgreSQL picks
// exactly one winner and all other deliveries are acknowledged and ignored.
func (b *Bus) NewWorkerConsumer(ctx context.Context, workerID string, taskTypes []string) (jetstream.Consumer, error) {
	filters := make([]string, 0, len(taskTypes))
	for _, t := range taskTypes {
		if err := ValidateTaskType(t); err != nil {
			return nil, err
		}
		filters = append(filters, b.TaskReadySubject(t))
	}
	if len(filters) == 0 {
		return nil, errors.New("worker consumer requires at least one task type")
	}
	inactive := b.cfg.InactiveThreshold
	cfg := jetstream.ConsumerConfig{
		Durable:           b.WorkerConsumerName(workerID),
		Description:       "Spindle task dispatch for worker " + workerID,
		AckPolicy:         jetstream.AckExplicitPolicy,
		AckWait:           b.cfg.AckWait,
		MaxDeliver:        b.cfg.MaxDeliver,
		MaxAckPending:     b.cfg.MaxAckPending,
		FilterSubjects:    filters,
		DeliverPolicy:     jetstream.DeliverNewPolicy,
		ReplayPolicy:      jetstream.ReplayInstantPolicy,
		InactiveThreshold: inactive,
	}
	cons, err := b.js.CreateOrUpdateConsumer(ctx, b.TasksStream(), cfg)
	if err != nil {
		return nil, fmt.Errorf("create worker consumer: %w", err)
	}
	return cons, nil
}

// DeleteWorkerConsumer removes a worker consumer on graceful shutdown.
func (b *Bus) DeleteWorkerConsumer(ctx context.Context, workerID string) error {
	if err := b.js.DeleteConsumer(ctx, b.TasksStream(), b.WorkerConsumerName(workerID)); err != nil {
		if errors.Is(err, jetstream.ErrConsumerNotFound) {
			return nil
		}
		return fmt.Errorf("delete worker consumer: %w", err)
	}
	return nil
}

// JetStream exposes the underlying JetStream handle (used by tests and tools).
func (b *Bus) JetStream() jetstream.JetStream { return b.js }

// Conn exposes the underlying NATS connection.
func (b *Bus) Conn() *nats.Conn { return b.nc }
