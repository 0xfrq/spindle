package observability

import (
	"runtime"
	"runtime/debug"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics holds every Prometheus instrument used by Spindle. Each process
// builds its own Metrics backed by a private registry so that tests can run
// several instances side by side. Labels never contain workflow, task, run or
// attempt identifiers; the only bounded identity labels are workflow names,
// task types, HTTP routes and gRPC methods.
type Metrics struct {
	Registry *prometheus.Registry

	BuildInfo *prometheus.GaugeVec

	WorkflowRunsTotal       *prometheus.CounterVec
	WorkflowDurationSeconds *prometheus.HistogramVec

	TaskRunsTotal       *prometheus.CounterVec
	TaskDurationSeconds *prometheus.HistogramVec
	TaskRetryTotal      *prometheus.CounterVec

	WorkerRegisteredTotal        prometheus.Counter
	WorkerActiveTasks            *prometheus.GaugeVec
	WorkerHeartbeatFailuresTotal prometheus.Counter

	SchedulerIterationsTotal          *prometheus.CounterVec
	SchedulerIterationDurationSeconds *prometheus.HistogramVec
	SchedulerReadyTasks               prometheus.Gauge
	SchedulerClaimedTotal             prometheus.Counter

	QueueDispatchTotal     *prometheus.CounterVec
	QueueRedeliveryTotal   prometheus.Counter
	QueueDeadLetteredTotal prometheus.Counter

	LeaseExpirationsTotal prometheus.Counter
	TaskTimeoutsTotal     prometheus.Counter
	OutboxPendingEvents   prometheus.Gauge
	OutboxPublishedTotal  *prometheus.CounterVec

	HTTPRequestsTotal          *prometheus.CounterVec
	HTTPRequestDurationSeconds *prometheus.HistogramVec

	GRPCRequestsTotal          *prometheus.CounterVec
	GRPCRequestDurationSeconds *prometheus.HistogramVec

	RedisFailuresTotal     prometheus.Counter
	StorageOperationsTotal *prometheus.CounterVec
}

// NewMetrics registers all instruments on a fresh registry.
func NewMetrics(version string) *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{Registry: reg}

	m.BuildInfo = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "spindle_build_info",
		Help: "Build information for the running Spindle binary.",
	}, []string{"version", "go_version"})

	m.WorkflowRunsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_workflow_runs_total",
		Help: "Total number of workflow runs reaching a terminal state, by workflow name and final status.",
	}, []string{"workflow", "status"})

	m.WorkflowDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "spindle_workflow_duration_seconds",
		Help:    "Duration of workflow runs from start to terminal state.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600},
	}, []string{"workflow"})

	m.TaskRunsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_task_runs_total",
		Help: "Total number of task run state outcomes by task type and outcome (completed, failed, timed_out, cancelled, skipped, retry_scheduled, lease_expired).",
	}, []string{"task_type", "status"})

	m.TaskDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "spindle_task_duration_seconds",
		Help:    "Duration of individual task attempts from worker acceptance to result.",
		Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600, 1800, 3600},
	}, []string{"task_type"})

	m.TaskRetryTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_task_retry_total",
		Help: "Total number of retries scheduled by failure reason (error, timeout, lease_expired).",
	}, []string{"task_type", "reason"})

	m.WorkerRegisteredTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "spindle_worker_registered_total",
		Help: "Total number of worker registrations accepted by the control plane.",
	})
	m.WorkerActiveTasks = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "spindle_worker_active_tasks",
		Help: "Number of task attempts currently executing inside this worker process.",
	}, []string{"worker_id"})
	m.WorkerHeartbeatFailuresTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "spindle_worker_heartbeat_failures_total",
		Help: "Total number of failed worker heartbeat or command-stream attempts.",
	})

	m.SchedulerIterationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_scheduler_iterations_total",
		Help: "Total number of scheduler loop iterations by loop name.",
	}, []string{"loop"})
	m.SchedulerIterationDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "spindle_scheduler_iteration_duration_seconds",
		Help:    "Duration of scheduler loop iterations by loop name.",
		Buckets: []float64{0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"loop"})
	m.SchedulerReadyTasks = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "spindle_scheduler_ready_tasks",
		Help: "Number of tasks currently runnable (READY or due RETRY_WAIT) in the database.",
	})
	m.SchedulerClaimedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "spindle_scheduler_claimed_total",
		Help: "Total number of task attempts created by this scheduler process.",
	})

	m.QueueDispatchTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_queue_dispatch_total",
		Help: "Task dispatch handling outcomes observed by workers (accepted, duplicate, rejected, redelivered, nak, dropped).",
	}, []string{"result"})
	m.QueueRedeliveryTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "spindle_queue_redelivery_total",
		Help: "Total number of task dispatch messages delivered more than once.",
	})
	m.QueueDeadLetteredTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "spindle_queue_dead_lettered_total",
		Help: "Total number of dispatch messages terminated after exceeding the maximum delivery count.",
	})

	m.LeaseExpirationsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "spindle_lease_expirations_total",
		Help: "Total number of task attempts expired because their lease was not renewed in time.",
	})
	m.TaskTimeoutsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "spindle_task_timeouts_total",
		Help: "Total number of task attempts that exceeded their execution deadline.",
	})
	m.OutboxPendingEvents = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "spindle_outbox_pending_events",
		Help: "Number of committed outbox events not yet published to JetStream.",
	})
	m.OutboxPublishedTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_outbox_published_total",
		Help: "Outbox publish outcomes by result.",
	}, []string{"result"})

	m.HTTPRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_http_requests_total",
		Help: "Total HTTP requests by method, route pattern and status code.",
	}, []string{"method", "route", "status"})
	m.HTTPRequestDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "spindle_http_request_duration_seconds",
		Help:    "HTTP request latency by method and route pattern.",
		Buckets: []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"method", "route"})

	m.GRPCRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_grpc_requests_total",
		Help: "Total gRPC requests by full method and status code.",
	}, []string{"method", "code"})
	m.GRPCRequestDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "spindle_grpc_request_duration_seconds",
		Help:    "gRPC request latency by full method.",
		Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	}, []string{"method"})

	m.RedisFailuresTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "spindle_redis_failures_total",
		Help: "Total number of Redis operations that failed and triggered documented fallback behavior.",
	})
	m.StorageOperationsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spindle_storage_operations_total",
		Help: "Object storage operations by operation and result.",
	}, []string{"operation", "result"})

	reg.MustRegister(
		m.BuildInfo,
		m.WorkflowRunsTotal, m.WorkflowDurationSeconds,
		m.TaskRunsTotal, m.TaskDurationSeconds, m.TaskRetryTotal,
		m.WorkerRegisteredTotal, m.WorkerActiveTasks, m.WorkerHeartbeatFailuresTotal,
		m.SchedulerIterationsTotal, m.SchedulerIterationDurationSeconds, m.SchedulerReadyTasks, m.SchedulerClaimedTotal,
		m.QueueDispatchTotal, m.QueueRedeliveryTotal, m.QueueDeadLetteredTotal,
		m.LeaseExpirationsTotal, m.TaskTimeoutsTotal, m.OutboxPendingEvents, m.OutboxPublishedTotal,
		m.HTTPRequestsTotal, m.HTTPRequestDurationSeconds,
		m.GRPCRequestsTotal, m.GRPCRequestDurationSeconds,
		m.RedisFailuresTotal, m.StorageOperationsTotal,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	m.BuildInfo.WithLabelValues(version, runtime.Version()).Set(1)
	return m
}

// Version returns the build version stamped into the binary via -ldflags, or
// the VCS revision when building from a checkout.
func Version() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" && len(s.Value) >= 7 {
				return s.Value[:7]
			}
		}
		if info.Main.Version != "" && info.Main.Version != "(devel)" {
			return info.Main.Version
		}
	}
	return "dev"
}
