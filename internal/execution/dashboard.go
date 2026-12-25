package execution

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Overview is the dashboard summary for one organization.
type Overview struct {
	WorkflowsTotal   int64         `json:"workflows_total"`
	Workflows24h     int64         `json:"workflows_created_24h"`
	ActiveRuns       int64         `json:"active_runs"`
	Runs24h          int64         `json:"runs_24h"`
	CompletedRuns24h int64         `json:"completed_runs_24h"`
	FailedRuns24h    int64         `json:"failed_runs_24h"`
	SuccessRate24h   *float64      `json:"success_rate_24h"`
	Workers          WorkerSummary `json:"workers"`
	Queue            QueueSummary  `json:"queue"`
	SchedulesEnabled int64         `json:"schedules_enabled"`
	RecentRuns       []WorkflowRun `json:"recent_runs"`
}

// WorkerSummary aggregates worker availability.
type WorkerSummary struct {
	Total       int `json:"total"`
	Online      int `json:"online"`
	Stale       int `json:"stale"`
	Draining    int `json:"draining"`
	Offline     int `json:"offline"`
	Capacity    int `json:"capacity"`
	ActiveTasks int `json:"active_tasks"`
}

// QueueSummary describes backlog and in-flight work.
type QueueSummary struct {
	ReadyTasks         int64    `json:"ready_tasks"`
	DueTasks           int64    `json:"due_tasks"`
	InFlightTasks      int64    `json:"in_flight_tasks"`
	PendingOutbox      int64    `json:"pending_outbox"`
	OldestReadyAgeSecs *float64 `json:"oldest_ready_age_seconds"`
}

// GetOverview computes the organization overview from authoritative tables.
func (e *Engine) GetOverview(ctx context.Context, orgID uuid.UUID) (*Overview, error) {
	ov := &Overview{RecentRuns: []WorkflowRun{}}

	if err := e.pool.QueryRow(ctx, `
		SELECT count(*), count(*) FILTER (WHERE created_at >= now() - interval '24 hours')
		FROM workflow_definitions WHERE organization_id = $1`, orgID).Scan(&ov.WorkflowsTotal, &ov.Workflows24h); err != nil {
		return nil, fmt.Errorf("overview: workflow counts: %w", err)
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE status IN ('PENDING','RUNNING','CANCELLING')),
		       count(*) FILTER (WHERE created_at >= now() - interval '24 hours'),
		       count(*) FILTER (WHERE status = 'COMPLETED' AND completed_at >= now() - interval '24 hours'),
		       count(*) FILTER (WHERE status IN ('FAILED','TIMED_OUT') AND completed_at >= now() - interval '24 hours'),
		       (count(*) FILTER (WHERE status = 'COMPLETED' AND completed_at >= now() - interval '24 hours'))::float8
		         / NULLIF(count(*) FILTER (WHERE status IN ('COMPLETED','FAILED','TIMED_OUT','CANCELLED') AND completed_at >= now() - interval '24 hours'), 0)
		FROM workflow_runs WHERE organization_id = $1`, orgID).Scan(
		&ov.ActiveRuns, &ov.Runs24h, &ov.CompletedRuns24h, &ov.FailedRuns24h, &ov.SuccessRate24h); err != nil {
		return nil, fmt.Errorf("overview: run counts: %w", err)
	}
	workers, err := e.ListWorkers(ctx)
	if err != nil {
		return nil, err
	}
	for _, w := range workers {
		ov.Workers.Total++
		switch w.Status {
		case "ONLINE":
			ov.Workers.Online++
			ov.Workers.Capacity += w.MaxConcurrency
		case "STALE":
			ov.Workers.Stale++
		case "DRAINING":
			ov.Workers.Draining++
		default:
			ov.Workers.Offline++
		}
		ov.Workers.ActiveTasks += w.ActiveTasks
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT count(*),
		       count(*) FILTER (WHERE t.next_run_at <= now()),
		       count(*) FILTER (WHERE t.status IN ('SCHEDULED','RUNNING')),
		       EXTRACT(EPOCH FROM (now() - min(t.next_run_at)))
		FROM task_runs t JOIN workflow_runs r ON r.id = t.workflow_run_id
		WHERE r.organization_id = $1 AND r.status = 'RUNNING' AND t.status IN ('READY','RETRY_WAIT')`, orgID).Scan(
		&ov.Queue.ReadyTasks, &ov.Queue.DueTasks, &ov.Queue.InFlightTasks, &ov.Queue.OldestReadyAgeSecs); err != nil {
		return nil, fmt.Errorf("overview: queue health: %w", err)
	}
	if ov.Queue.OldestReadyAgeSecs != nil && *ov.Queue.OldestReadyAgeSecs < 0 {
		zero := 0.0
		ov.Queue.OldestReadyAgeSecs = &zero
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM outbox_events WHERE organization_id = $1 AND published_at IS NULL),
		       (SELECT count(*) FROM scheduled_workflows WHERE organization_id = $1 AND enabled)`, orgID).Scan(
		&ov.Queue.PendingOutbox, &ov.SchedulesEnabled); err != nil {
		return nil, fmt.Errorf("overview: outbox and schedules: %w", err)
	}
	recent, _, err := e.ListRuns(ctx, orgID, RunFilter{Limit: 8})
	if err != nil {
		return nil, err
	}
	ov.RecentRuns = recent
	return ov, nil
}

// MetricsBucket is one hourly point of operational metrics.
type MetricsBucket struct {
	Bucket         time.Time `json:"bucket"`
	RunsStarted    int64     `json:"runs_started"`
	RunsCompleted  int64     `json:"runs_completed"`
	RunsFailed     int64     `json:"runs_failed"`
	TasksCompleted int64     `json:"tasks_completed"`
	TasksFailed    int64     `json:"tasks_failed"`
	TasksTimedOut  int64     `json:"tasks_timed_out"`
	Retries        int64     `json:"retries"`
}

// LatencyStats summarises run completion latency in milliseconds.
type LatencyStats struct {
	P50Ms  *float64 `json:"p50_ms"`
	P95Ms  *float64 `json:"p95_ms"`
	P99Ms  *float64 `json:"p99_ms"`
	Sample int64    `json:"sample"`
}

// MetricsOverview is the time-series operational summary for the metrics page.
type MetricsOverview struct {
	WindowHours       int             `json:"window_hours"`
	Buckets           []MetricsBucket `json:"buckets"`
	Latency           LatencyStats    `json:"latency"`
	WorkerUtilization *float64        `json:"worker_utilization"`
	WorkerCapacity    int64           `json:"worker_capacity"`
	ActiveAttempts    int64           `json:"active_attempts"`
	RetryRate         *float64        `json:"retry_rate"`
}

// GetMetricsOverview returns hourly buckets and latency percentiles for the
// last windowHours (1..168) computed entirely from PostgreSQL.
func (e *Engine) GetMetricsOverview(ctx context.Context, orgID uuid.UUID, windowHours int, staleAfter time.Duration) (*MetricsOverview, error) {
	if windowHours < 1 || windowHours > 168 {
		windowHours = 24
	}
	out := &MetricsOverview{WindowHours: windowHours, Buckets: []MetricsBucket{}}
	rows, err := e.pool.Query(ctx, `
		WITH buckets AS (
			SELECT generate_series(
				date_trunc('hour', now()) - ($1::int - 1) * interval '1 hour',
				date_trunc('hour', now()),
				interval '1 hour') AS bucket
		)
		SELECT b.bucket,
		  (SELECT count(*) FROM workflow_runs r WHERE r.organization_id = $2 AND r.created_at >= b.bucket AND r.created_at < b.bucket + interval '1 hour'),
		  (SELECT count(*) FROM workflow_runs r WHERE r.organization_id = $2 AND r.status = 'COMPLETED' AND r.completed_at >= b.bucket AND r.completed_at < b.bucket + interval '1 hour'),
		  (SELECT count(*) FROM workflow_runs r WHERE r.organization_id = $2 AND r.status IN ('FAILED','TIMED_OUT') AND r.completed_at >= b.bucket AND r.completed_at < b.bucket + interval '1 hour'),
		  (SELECT count(*) FROM task_attempts a WHERE a.organization_id = $2 AND a.status = 'SUCCEEDED' AND a.completed_at >= b.bucket AND a.completed_at < b.bucket + interval '1 hour'),
		  (SELECT count(*) FROM task_attempts a WHERE a.organization_id = $2 AND a.status = 'FAILED' AND a.completed_at >= b.bucket AND a.completed_at < b.bucket + interval '1 hour'),
		  (SELECT count(*) FROM task_attempts a WHERE a.organization_id = $2 AND a.status = 'TIMED_OUT' AND a.completed_at >= b.bucket AND a.completed_at < b.bucket + interval '1 hour'),
		  (SELECT count(*) FROM execution_events ev WHERE ev.organization_id = $2 AND ev.event_type = 'task.retry_scheduled' AND ev.occurred_at >= b.bucket AND ev.occurred_at < b.bucket + interval '1 hour')
		FROM buckets b ORDER BY b.bucket`, windowHours, orgID)
	if err != nil {
		return nil, fmt.Errorf("metrics series: %w", err)
	}
	for rows.Next() {
		var mb MetricsBucket
		if err := rows.Scan(&mb.Bucket, &mb.RunsStarted, &mb.RunsCompleted, &mb.RunsFailed, &mb.TasksCompleted,
			&mb.TasksFailed, &mb.TasksTimedOut, &mb.Retries); err != nil {
			rows.Close()
			return nil, err
		}
		mb.Bucket = mb.Bucket.UTC()
		out.Buckets = append(out.Buckets, mb)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	windowStart := time.Now().UTC().Add(-time.Duration(windowHours) * time.Hour)
	if err := e.pool.QueryRow(ctx, `
		SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (completed_at - started_at)) * 1000),
		       percentile_cont(0.95) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (completed_at - started_at)) * 1000),
		       percentile_cont(0.99) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (completed_at - started_at)) * 1000),
		       count(*)
		FROM workflow_runs
		WHERE organization_id = $1 AND status = 'COMPLETED' AND started_at IS NOT NULL AND completed_at >= $2`,
		orgID, windowStart).Scan(&out.Latency.P50Ms, &out.Latency.P95Ms, &out.Latency.P99Ms, &out.Latency.Sample); err != nil {
		return nil, fmt.Errorf("metrics latency: %w", err)
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(w.max_concurrency), 0)
		FROM workers w WHERE w.status = 'ONLINE' AND w.last_heartbeat_at >= now() - ($1::bigint * interval '1 microsecond')`,
		micros(staleAfter)).Scan(&out.WorkerCapacity); err != nil {
		return nil, fmt.Errorf("metrics worker capacity: %w", err)
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT count(*) FROM task_attempts a JOIN workflow_runs r ON r.id = a.workflow_run_id
		WHERE r.organization_id = $1 AND a.status = 'RUNNING'`, orgID).Scan(&out.ActiveAttempts); err != nil {
		return nil, fmt.Errorf("metrics active attempts: %w", err)
	}
	if out.WorkerCapacity > 0 {
		u := float64(out.ActiveAttempts) / float64(out.WorkerCapacity) * 100
		out.WorkerUtilization = &u
	}
	var attempts, retries int64
	if err := e.pool.QueryRow(ctx, `
		SELECT count(*) FROM task_attempts a WHERE a.organization_id = $1 AND a.completed_at >= $2`, orgID, windowStart).Scan(&attempts); err != nil {
		return nil, fmt.Errorf("metrics attempts: %w", err)
	}
	if err := e.pool.QueryRow(ctx, `
		SELECT count(*) FROM execution_events ev WHERE ev.organization_id = $1 AND ev.event_type = 'task.retry_scheduled' AND ev.occurred_at >= $2`, orgID, windowStart).Scan(&retries); err != nil {
		return nil, fmt.Errorf("metrics retries: %w", err)
	}
	if attempts > 0 {
		r := float64(retries) / float64(attempts) * 100
		out.RetryRate = &r
	}
	return out, nil
}
