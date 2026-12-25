// Package scheduler runs Spindle's durable scheduling loops: starting pending
// runs, claiming and dispatching ready tasks, publishing the transactional
// outbox, reconciling leases/deadlines/cancellations and firing schedules.
// Every loop is safe to run concurrently in many scheduler replicas because
// coordination happens in PostgreSQL through row locks and SKIP LOCKED.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/platform/natsbus"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

// Scheduler owns all background loops of the spindle-scheduler process.
type Scheduler struct {
	eng     *execution.Engine
	bus     *natsbus.Bus
	metrics *observability.Metrics
	logger  *slog.Logger
	cfg     config.SchedulerConfig
}

// New constructs a scheduler.
func New(eng *execution.Engine, bus *natsbus.Bus, metrics *observability.Metrics, logger *slog.Logger, cfg config.SchedulerConfig) *Scheduler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{eng: eng, bus: bus, metrics: metrics, logger: logger, cfg: cfg}
}

type loop struct {
	name     string
	interval time.Duration
	fn       func(context.Context) error
}

// Run blocks until ctx is cancelled, executing every loop on its own
// goroutine. Transient loop errors are logged and retried on the next tick;
// they never terminate the scheduler.
func (s *Scheduler) Run(ctx context.Context) {
	loops := []loop{
		{"start_pending", s.cfg.PollInterval, s.StartPendingOnce},
		{"dispatch", s.cfg.PollInterval, s.DispatchOnce},
		{"reconcile", s.cfg.ReconcileInterval, s.ReconcileOnce},
		{"schedules", s.cfg.ScheduleInterval, s.SchedulesOnce},
		{"outbox", s.cfg.OutboxPollInterval, s.OutboxOnce},
	}
	var wg sync.WaitGroup
	for _, lp := range loops {
		wg.Add(1)
		go func(lp loop) {
			defer wg.Done()
			s.runLoop(ctx, lp)
		}(lp)
	}
	wg.Wait()
}

func (s *Scheduler) runLoop(ctx context.Context, lp loop) {
	runOnce := func() {
		start := time.Now()
		err := lp.fn(ctx)
		elapsed := time.Since(start)
		if s.metrics != nil {
			s.metrics.SchedulerIterationsTotal.WithLabelValues(lp.name).Inc()
			s.metrics.SchedulerIterationDurationSeconds.WithLabelValues(lp.name).Observe(elapsed.Seconds())
		}
		if err != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
			s.logger.Warn("scheduler loop iteration failed", "loop", lp.name, "error", err, "duration_ms", elapsed.Milliseconds())
		}
	}
	runOnce()
	ticker := time.NewTicker(lp.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}

// StartPendingOnce promotes PENDING workflow runs to RUNNING.
func (s *Scheduler) StartPendingOnce(ctx context.Context) error {
	n, err := s.eng.StartPendingRuns(ctx, s.cfg.BatchSize)
	if err != nil {
		return err
	}
	if n > 0 {
		s.logger.Info("started pending workflow runs", "count", n)
	}
	return nil
}

// DispatchOnce claims up to BatchSize ready tasks and commits their dispatch
// intents to the outbox. Candidates are overscanned so fairness limits on the
// first candidates do not stall unrelated organizations.
func (s *Scheduler) DispatchOnce(ctx context.Context) error {
	overscan := s.cfg.BatchSize * 4
	if overscan > 2000 {
		overscan = 2000
	}
	cands, err := s.eng.ReadyTaskCandidates(ctx, overscan)
	if err != nil {
		return err
	}
	claimed := 0
	skipped := map[string]int{}
	for _, c := range cands {
		if claimed >= s.cfg.BatchSize {
			break
		}
		out, err := s.eng.TryClaimTask(ctx, c.TaskRunID)
		if err != nil {
			s.logger.Warn("task claim failed", "task_run_id", c.TaskRunID, "error", err)
			continue
		}
		if out.Claimed {
			claimed++
		} else {
			skipped[out.Reason]++
		}
	}
	if claimed > 0 {
		s.logger.Debug("claimed tasks for dispatch", "claimed", claimed, "skipped", skipped)
	}
	return nil
}

// ReconcileOnce runs all recovery steps in order: expired attempts (lease or
// deadline), cancellation finalization, workflow deadlines and terminal-run
// repair.
func (s *Scheduler) ReconcileOnce(ctx context.Context) error {
	var errs []error
	if n, err := s.eng.ExpireAttempts(ctx, s.cfg.BatchSize); err != nil {
		errs = append(errs, fmt.Errorf("expire attempts: %w", err))
	} else if n > 0 {
		s.logger.Info("expired task attempts", "count", n)
	}
	if n, err := s.eng.ExpireWorkflowDeadlines(ctx, s.cfg.BatchSize); err != nil {
		errs = append(errs, fmt.Errorf("expire workflow deadlines: %w", err))
	} else if n > 0 {
		s.logger.Info("workflow deadlines elapsed; cancellation requested", "count", n)
	}
	if n, err := s.eng.FinalizeCancelling(ctx, s.cfg.BatchSize); err != nil {
		errs = append(errs, fmt.Errorf("finalize cancellations: %w", err))
	} else if n > 0 {
		s.logger.Info("finalized cancelled or timed-out workflow runs", "count", n)
	}
	if n, err := s.eng.RepairTerminalRuns(ctx, 10); err != nil {
		errs = append(errs, fmt.Errorf("repair terminal runs: %w", err))
	} else if n > 0 {
		s.logger.Warn("repaired terminal workflow runs left with unsettled tasks", "count", n)
	}
	return errors.Join(errs...)
}

// SchedulesOnce fires due cron schedules.
func (s *Scheduler) SchedulesOnce(ctx context.Context) error {
	n, err := s.eng.ClaimDueSchedules(ctx, 20)
	if err != nil {
		return err
	}
	if n > 0 {
		s.logger.Info("fired due schedules", "count", n)
	}
	return nil
}

// OutboxOnce publishes pending outbox events to JetStream in batches. Events
// that fail to publish stay pending (with attempts and last_error recorded)
// and are retried on the next iteration; events published before a failed
// commit are re-published idempotently with the same Nats-Msg-Id.
func (s *Scheduler) OutboxOnce(ctx context.Context) error {
	if s.bus == nil {
		return nil
	}
	if !s.bus.Connected() {
		return errors.New("nats is not connected; outbox events stay pending")
	}
	total := 0
	for i := 0; i < 20; i++ {
		published, more, err := s.publishOutboxBatch(ctx, s.cfg.OutboxBatchSize)
		total += published
		if err != nil {
			s.refreshPendingGauge(ctx)
			return err
		}
		if !more {
			break
		}
	}
	s.refreshPendingGauge(ctx)
	if total > 0 {
		s.logger.Debug("published outbox events", "count", total)
	}
	return nil
}

func (s *Scheduler) refreshPendingGauge(ctx context.Context) {
	if s.metrics == nil {
		return
	}
	var pending int64
	if err := s.eng.Pool().QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&pending); err == nil {
		s.metrics.OutboxPendingEvents.Set(float64(pending))
	}
	var ready int64
	if err := s.eng.Pool().QueryRow(ctx, `
		SELECT count(*) FROM task_runs t JOIN workflow_runs r ON r.id = t.workflow_run_id
		WHERE t.status IN ('READY','RETRY_WAIT') AND t.next_run_at <= now() AND r.status = 'RUNNING'`).Scan(&ready); err == nil {
		s.metrics.SchedulerReadyTasks.Set(float64(ready))
	}
}

func (s *Scheduler) publishOutboxBatch(ctx context.Context, batch int) (published int, more bool, err error) {
	type event struct {
		id      uuid.UUID
		subject string
		payload []byte
	}
	var events []event
	var failID uuid.UUID
	var failErr error

	txErr := s.eng.WithTx(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT id, subject, payload FROM outbox_events
			WHERE published_at IS NULL
			ORDER BY created_at, id
			LIMIT $1
			FOR UPDATE SKIP LOCKED`, batch)
		if err != nil {
			return fmt.Errorf("select pending outbox events: %w", err)
		}
		for rows.Next() {
			var e event
			if err := rows.Scan(&e.id, &e.subject, &e.payload); err != nil {
				rows.Close()
				return err
			}
			events = append(events, e)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		for _, e := range events {
			if perr := s.bus.Publish(ctx, e.subject, e.payload, e.id.String()); perr != nil {
				failID = e.id
				failErr = perr
				break
			}
			if _, err := tx.Exec(ctx, `
				UPDATE outbox_events SET published_at = now(), attempts = attempts + 1, last_error = NULL WHERE id = $1`, e.id); err != nil {
				return fmt.Errorf("mark outbox event published: %w", err)
			}
			published++
		}
		if failID != uuid.Nil {
			if _, err := tx.Exec(ctx, `
				UPDATE outbox_events SET attempts = attempts + 1, last_error = $2 WHERE id = $1`, failID, failErr.Error()); err != nil {
				return fmt.Errorf("record outbox publish failure: %w", err)
			}
		}
		return nil
	})
	if s.metrics != nil {
		if published > 0 {
			s.metrics.OutboxPublishedTotal.WithLabelValues("ok").Add(float64(published))
		}
		if failErr != nil {
			s.metrics.OutboxPublishedTotal.WithLabelValues("error").Inc()
		}
	}
	if txErr != nil {
		return published, false, txErr
	}
	if failErr != nil {
		return published, false, fmt.Errorf("publish outbox event %s: %w", failID, failErr)
	}
	return published, len(events) == batch, nil
}
