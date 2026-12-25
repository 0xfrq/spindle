// Package workers implements worker registration, the WorkerControl gRPC
// service and the distributed worker runtime.
package workers

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	spindlev1 "github.com/spindle-workflow/spindle/gen/proto/spindle/v1"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/platform/natsbus"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
)

const (
	maxTaskTypesPerWorker = 64
	maxHeartbeatLeases    = 5000
	maxResultLogs         = 1000
	maxResultOutputBytes  = 4 << 20
)

// ServerConfig carries the timings and credentials returned to workers.
type ServerConfig struct {
	WorkerToken       string
	HeartbeatInterval time.Duration
	LeaseTTL          time.Duration
}

type subscriber struct {
	ch chan *spindlev1.WorkerCommand
}

// Server implements spindle.v1.WorkerControl.
type Server struct {
	spindlev1.UnimplementedWorkerControlServer
	pool    *pgxpool.Pool
	eng     *execution.Engine
	cfg     ServerConfig
	metrics *observability.Metrics
	logger  *slog.Logger

	hubMu sync.Mutex
	subs  map[uuid.UUID]map[*subscriber]struct{}
}

// NewServer constructs the worker control server.
func NewServer(pool *pgxpool.Pool, eng *execution.Engine, cfg ServerConfig, metrics *observability.Metrics, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{pool: pool, eng: eng, cfg: cfg, metrics: metrics, logger: logger, subs: map[uuid.UUID]map[*subscriber]struct{}{}}
}

// AuthUnaryInterceptor enforces the shared worker bearer token on unary RPCs.
func (s *Server) AuthUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := s.authenticate(ctx); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

// AuthStreamInterceptor enforces the shared worker bearer token on streams.
func (s *Server) AuthStreamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	if err := s.authenticate(ss.Context()); err != nil {
		return err
	}
	return handler(srv, ss)
}

func (s *Server) authenticate(ctx context.Context) error {
	if s.cfg.WorkerToken == "" {
		return status.Error(codes.Unauthenticated, "worker authentication is not configured")
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing credentials metadata")
	}
	values := md.Get("authorization")
	if len(values) == 0 {
		return status.Error(codes.Unauthenticated, "missing authorization metadata")
	}
	const prefix = "Bearer "
	raw := values[0]
	if !strings.HasPrefix(raw, prefix) {
		return status.Error(codes.Unauthenticated, "authorization must use the Bearer scheme")
	}
	got := sha256.Sum256([]byte(strings.TrimPrefix(raw, prefix)))
	want := sha256.Sum256([]byte(s.cfg.WorkerToken))
	if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
		return status.Error(codes.Unauthenticated, "invalid worker credentials")
	}
	return nil
}

// UnaryMetricsInterceptor records gRPC latency, status codes and panics.
func UnaryMetricsInterceptor(m *observability.Metrics, logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		defer func() {
			if p := recover(); p != nil {
				logger.Error("grpc handler panic", "method", info.FullMethod, "panic", fmt.Sprint(p))
				err = status.Error(codes.Internal, "internal error")
			}
			code := status.Code(err).String()
			if m != nil {
				m.GRPCRequestsTotal.WithLabelValues(info.FullMethod, code).Inc()
				m.GRPCRequestDurationSeconds.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
			}
		}()
		return handler(ctx, req)
	}
}

// StreamMetricsInterceptor records stream RPC outcomes.
func StreamMetricsInterceptor(m *observability.Metrics, logger *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		start := time.Now()
		defer func() {
			if p := recover(); p != nil {
				logger.Error("grpc stream panic", "method", info.FullMethod, "panic", fmt.Sprint(p))
				err = status.Error(codes.Internal, "internal error")
			}
			code := status.Code(err).String()
			if m != nil {
				m.GRPCRequestsTotal.WithLabelValues(info.FullMethod, code).Inc()
				m.GRPCRequestDurationSeconds.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
			}
		}()
		return handler(srv, ss)
	}
}

func mapEngineError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, execution.ErrAttemptNotFound):
		return status.Error(codes.NotFound, "attempt not found")
	case errors.Is(err, execution.ErrStaleLease):
		return status.Error(codes.FailedPrecondition, "stale_lease: attempt is no longer the authoritative execution")
	case errors.Is(err, execution.ErrAttemptNotLeased):
		return status.Error(codes.FailedPrecondition, "attempt_not_leased: attempt was already accepted, cancelled or expired")
	case errors.Is(err, execution.ErrRunNotRunning):
		return status.Error(codes.FailedPrecondition, "run_not_running: workflow run is not accepting work")
	case errors.Is(err, execution.ErrAttemptNotActive):
		return status.Error(codes.FailedPrecondition, "attempt_not_active: attempt is no longer active")
	case errors.Is(err, execution.ErrWorkerNotRegistered):
		return status.Error(codes.FailedPrecondition, "worker_not_registered: register the worker before accepting work")
	case errors.Is(err, execution.ErrWorkerNotFound):
		return status.Error(codes.NotFound, "worker not found")
	case errors.Is(err, execution.ErrInvalidResult):
		return status.Error(codes.InvalidArgument, err.Error())
	default:
		return status.Error(codes.Internal, "internal error")
	}
}

func parseUUIDField(value, field string) (uuid.UUID, error) {
	id, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil {
		return uuid.Nil, status.Errorf(codes.InvalidArgument, "%s must be a UUID", field)
	}
	return id, nil
}

// RegisterWorker upserts worker capabilities and marks the worker ONLINE.
func (s *Server) RegisterWorker(ctx context.Context, req *spindlev1.RegisterWorkerRequest) (*spindlev1.RegisterWorkerResponse, error) {
	var workerID uuid.UUID
	if strings.TrimSpace(req.GetWorkerId()) == "" {
		workerID = uuid.New()
	} else {
		id, err := parseUUIDField(req.GetWorkerId(), "worker_id")
		if err != nil {
			return nil, err
		}
		workerID = id
	}
	name := strings.TrimSpace(req.GetName())
	if name == "" {
		name = "worker-" + workerID.String()[:8]
	}
	if len(name) > 128 {
		return nil, status.Error(codes.InvalidArgument, "name must be at most 128 characters")
	}
	hostname := strings.TrimSpace(req.GetHostname())
	if len(hostname) > 255 {
		hostname = hostname[:255]
	}
	version := strings.TrimSpace(req.GetVersion())
	if len(version) > 64 {
		version = version[:64]
	}
	if req.GetMaxConcurrency() < 1 || req.GetMaxConcurrency() > 10000 {
		return nil, status.Error(codes.InvalidArgument, "max_concurrency must be between 1 and 10000")
	}
	if len(req.GetSupportedTaskTypes()) == 0 || len(req.GetSupportedTaskTypes()) > maxTaskTypesPerWorker {
		return nil, status.Errorf(codes.InvalidArgument, "supported_task_types must contain 1..%d task types", maxTaskTypesPerWorker)
	}
	seen := map[string]bool{}
	taskTypes := make([]string, 0, len(req.GetSupportedTaskTypes()))
	for _, t := range req.GetSupportedTaskTypes() {
		t = strings.TrimSpace(t)
		if err := natsbus.ValidateTaskType(t); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "invalid supported task type: %v", err)
		}
		if !seen[t] {
			seen[t] = true
			taskTypes = append(taskTypes, t)
		}
	}
	if len(req.GetMetadata()) > 32 {
		return nil, status.Error(codes.InvalidArgument, "metadata may contain at most 32 entries")
	}
	metaJSON, _ := json.Marshal(req.GetMetadata())
	if len(metaJSON) > 4096 {
		return nil, status.Error(codes.InvalidArgument, "metadata is too large")
	}

	_, err := s.pool.Exec(ctx, `
		INSERT INTO workers (id, name, hostname, version, supported_task_types, max_concurrency, status, metadata, last_heartbeat_at)
		VALUES ($1, $2, $3, $4, $5, $6, 'ONLINE', $7, now())
		ON CONFLICT (id) DO UPDATE SET
			name = EXCLUDED.name, hostname = EXCLUDED.hostname, version = EXCLUDED.version,
			supported_task_types = EXCLUDED.supported_task_types, max_concurrency = EXCLUDED.max_concurrency,
			status = 'ONLINE', metadata = EXCLUDED.metadata, last_heartbeat_at = now(), updated_at = now()`,
		workerID, name, hostname, version, taskTypes, req.GetMaxConcurrency(), metaJSON)
	if err != nil {
		s.logger.Error("worker registration failed", "worker_id", workerID, "error", err)
		return nil, status.Error(codes.Internal, "worker registration failed")
	}
	if s.metrics != nil {
		s.metrics.WorkerRegisteredTotal.Inc()
	}
	s.logger.Info("worker registered", "worker_id", workerID, "name", name, "task_types", taskTypes, "max_concurrency", req.GetMaxConcurrency())
	return &spindlev1.RegisterWorkerResponse{
		WorkerId:            workerID.String(),
		HeartbeatIntervalMs: int32(s.cfg.HeartbeatInterval.Milliseconds()),
		LeaseTtlMs:          int32(s.cfg.LeaseTTL.Milliseconds()),
	}, nil
}

// DeregisterWorker marks a worker OFFLINE during graceful shutdown.
func (s *Server) DeregisterWorker(ctx context.Context, req *spindlev1.DeregisterWorkerRequest) (*spindlev1.DeregisterWorkerResponse, error) {
	workerID, err := parseUUIDField(req.GetWorkerId(), "worker_id")
	if err != nil {
		return nil, err
	}
	if _, err := s.pool.Exec(ctx, `UPDATE workers SET status = 'OFFLINE', updated_at = now() WHERE id = $1`, workerID); err != nil {
		return nil, status.Error(codes.Internal, "deregistration failed")
	}
	return &spindlev1.DeregisterWorkerResponse{}, nil
}

// Heartbeat renews worker liveness and active leases.
func (s *Server) Heartbeat(ctx context.Context, req *spindlev1.HeartbeatRequest) (*spindlev1.HeartbeatResponse, error) {
	workerID, err := parseUUIDField(req.GetWorkerId(), "worker_id")
	if err != nil {
		return nil, err
	}
	if len(req.GetLeases()) > maxHeartbeatLeases {
		return nil, status.Error(codes.InvalidArgument, "too many leases in one heartbeat")
	}
	leases := make([]execution.LeaseRef, 0, len(req.GetLeases()))
	for _, l := range req.GetLeases() {
		attemptID, aerr := parseUUIDField(l.GetAttemptId(), "leases.attempt_id")
		if aerr != nil {
			return nil, aerr
		}
		token, terr := parseUUIDField(l.GetLeaseToken(), "leases.lease_token")
		if terr != nil {
			return nil, terr
		}
		leases = append(leases, execution.LeaseRef{AttemptID: attemptID, LeaseToken: token})
	}
	res, err := s.eng.Heartbeat(ctx, workerID, leases)
	if err != nil {
		if errors.Is(err, execution.ErrWorkerNotRegistered) {
			return nil, status.Error(codes.FailedPrecondition, "worker_not_registered: register the worker again")
		}
		s.logger.Warn("heartbeat failed", "worker_id", workerID, "error", err)
		return nil, status.Error(codes.Internal, "heartbeat failed")
	}
	out := &spindlev1.HeartbeatResponse{
		ServerTimeUnixMs: res.ServerTime.UnixMilli(),
		LeaseTtlMs:       int32(s.cfg.LeaseTTL.Milliseconds()),
		Status:           res.Status,
	}
	for _, c := range res.Cancel {
		out.Cancel = append(out.Cancel, &spindlev1.LeaseDirective{AttemptId: c.AttemptID.String(), Reason: c.Reason})
	}
	return out, nil
}

// AcceptTask fences an attempt to the calling worker.
func (s *Server) AcceptTask(ctx context.Context, req *spindlev1.AcceptTaskRequest) (*spindlev1.AcceptTaskResponse, error) {
	attemptID, err := parseUUIDField(req.GetAttemptId(), "attempt_id")
	if err != nil {
		return nil, err
	}
	taskRunID, err := parseUUIDField(req.GetTaskRunId(), "task_run_id")
	if err != nil {
		return nil, err
	}
	leaseToken, err := parseUUIDField(req.GetLeaseToken(), "lease_token")
	if err != nil {
		return nil, err
	}
	workerID, err := parseUUIDField(req.GetWorkerId(), "worker_id")
	if err != nil {
		return nil, err
	}
	res, err := s.eng.AcceptTask(ctx, execution.AcceptRequest{AttemptID: attemptID, TaskRunID: taskRunID, LeaseToken: leaseToken, WorkerID: workerID})
	if err != nil {
		return nil, mapEngineError(err)
	}
	return &spindlev1.AcceptTaskResponse{
		AlreadyAccepted:      res.AlreadyAccepted,
		TaskKey:              res.TaskKey,
		TaskType:             res.TaskType,
		WorkflowRunId:        res.WorkflowRunID.String(),
		AttemptNumber:        int32(res.AttemptNumber),
		DeadlineUnixMs:       res.Deadline.UnixMilli(),
		LeaseExpiresAtUnixMs: res.LeaseExpiresAt.UnixMilli(),
	}, nil
}

// ReportTaskResult records the authoritative outcome of an attempt.
func (s *Server) ReportTaskResult(ctx context.Context, req *spindlev1.ReportTaskResultRequest) (*spindlev1.ReportTaskResultResponse, error) {
	attemptID, err := parseUUIDField(req.GetAttemptId(), "attempt_id")
	if err != nil {
		return nil, err
	}
	taskRunID, err := parseUUIDField(req.GetTaskRunId(), "task_run_id")
	if err != nil {
		return nil, err
	}
	leaseToken, err := parseUUIDField(req.GetLeaseToken(), "lease_token")
	if err != nil {
		return nil, err
	}
	workerID, err := parseUUIDField(req.GetWorkerId(), "worker_id")
	if err != nil {
		return nil, err
	}
	outcome := strings.ToUpper(strings.TrimSpace(req.GetOutcome()))
	if outcome != execution.OutcomeSucceeded && outcome != execution.OutcomeFailed {
		return nil, status.Error(codes.InvalidArgument, "outcome must be SUCCEEDED or FAILED")
	}
	output := req.GetOutputJson()
	if len(output) > maxResultOutputBytes {
		return nil, status.Error(codes.InvalidArgument, "output_json is too large")
	}
	if len(output) > 0 && !json.Valid(output) {
		return nil, status.Error(codes.InvalidArgument, "output_json must be valid JSON")
	}
	var failure *execution.Failure
	if f := req.GetFailure(); f != nil {
		failure = &execution.Failure{Code: f.GetCode(), Message: f.GetMessage(), Retryable: f.GetRetryable()}
	}
	if len(req.GetLogs()) > maxResultLogs {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d log lines are accepted", maxResultLogs)
	}
	logs := make([]execution.LogLine, 0, len(req.GetLogs()))
	for _, l := range req.GetLogs() {
		msg := l.GetMessage()
		if len(msg) > 4096 {
			msg = msg[:4096]
		}
		ts := time.UnixMilli(l.GetTimestampUnixMs()).UTC()
		if l.GetTimestampUnixMs() <= 0 {
			ts = time.Now().UTC()
		}
		logs = append(logs, execution.LogLine{Timestamp: ts, Level: l.GetLevel(), Message: msg})
	}
	res, err := s.eng.ReportResult(ctx, execution.ResultRequest{
		AttemptID: attemptID, TaskRunID: taskRunID, LeaseToken: leaseToken, WorkerID: workerID,
		Outcome: outcome, Output: json.RawMessage(output), Failure: failure, Logs: logs,
	})
	if err != nil {
		if !errors.Is(err, execution.ErrStaleLease) && !errors.Is(err, execution.ErrAttemptNotFound) && !errors.Is(err, execution.ErrInvalidResult) {
			s.logger.Warn("report task result failed", "attempt_id", attemptID, "error", err)
		}
		return nil, mapEngineError(err)
	}
	resp := &spindlev1.ReportTaskResultResponse{
		Accepted: res.Accepted, AlreadyRecorded: res.AlreadyRecorded, Rejected: res.Rejected, Reason: res.Reason,
		AttemptStatus: res.AttemptStatus, TaskStatus: res.TaskStatus, WorkflowStatus: res.WorkflowStatus,
		RetryScheduled: res.RetryScheduled,
	}
	if res.NextRunAt != nil {
		resp.NextRunAtUnixMs = res.NextRunAt.UnixMilli()
	}
	return resp, nil
}

// ReportTaskProgress stores progress of a running attempt.
func (s *Server) ReportTaskProgress(ctx context.Context, req *spindlev1.ReportTaskProgressRequest) (*spindlev1.ReportTaskProgressResponse, error) {
	attemptID, err := parseUUIDField(req.GetAttemptId(), "attempt_id")
	if err != nil {
		return nil, err
	}
	leaseToken, err := parseUUIDField(req.GetLeaseToken(), "lease_token")
	if err != nil {
		return nil, err
	}
	workerID, err := parseUUIDField(req.GetWorkerId(), "worker_id")
	if err != nil {
		return nil, err
	}
	progress := req.GetProgressJson()
	if len(progress) > 64<<10 {
		return nil, status.Error(codes.InvalidArgument, "progress_json is too large")
	}
	if len(progress) > 0 && !json.Valid(progress) {
		return nil, status.Error(codes.InvalidArgument, "progress_json must be valid JSON")
	}
	msg := req.GetMessage()
	if len(msg) > 1024 {
		msg = msg[:1024]
	}
	if err := s.eng.ReportProgress(ctx, attemptID, leaseToken, workerID, msg, json.RawMessage(progress)); err != nil {
		return nil, mapEngineError(err)
	}
	return &spindlev1.ReportTaskProgressResponse{}, nil
}

// StreamCommands pushes cancellation commands to a connected worker.
func (s *Server) StreamCommands(req *spindlev1.StreamCommandsRequest, stream grpc.ServerStreamingServer[spindlev1.WorkerCommand]) error {
	workerID, err := parseUUIDField(req.GetWorkerId(), "worker_id")
	if err != nil {
		return err
	}
	ctx := stream.Context()
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM workers WHERE id = $1)`, workerID).Scan(&exists); err != nil {
		return status.Error(codes.Internal, "worker lookup failed")
	}
	if !exists {
		return status.Error(codes.FailedPrecondition, "worker_not_registered: register before streaming commands")
	}
	sub := &subscriber{ch: make(chan *spindlev1.WorkerCommand, 64)}
	s.hubMu.Lock()
	if s.subs[workerID] == nil {
		s.subs[workerID] = map[*subscriber]struct{}{}
	}
	s.subs[workerID][sub] = struct{}{}
	s.hubMu.Unlock()
	defer func() {
		s.hubMu.Lock()
		delete(s.subs[workerID], sub)
		if len(s.subs[workerID]) == 0 {
			delete(s.subs, workerID)
		}
		s.hubMu.Unlock()
	}()
	for {
		select {
		case <-ctx.Done():
			return nil
		case cmd := <-sub.ch:
			if cmd == nil {
				return nil
			}
			if err := stream.Send(cmd); err != nil {
				return err
			}
		}
	}
}

// NotifyCancel pushes a cancellation command to every open command stream of
// the worker. Delivery is best effort: the worker heartbeat also returns
// cancellation directives, so a dropped stream command is still delivered.
func (s *Server) NotifyCancel(n execution.CancelNotification) bool {
	cmd := &spindlev1.WorkerCommand{
		Type: "CANCEL_TASK", AttemptId: n.AttemptID.String(), TaskRunId: n.TaskRunID.String(),
		WorkflowRunId: n.WorkflowRunID.String(), Reason: n.Reason,
	}
	s.hubMu.Lock()
	defer s.hubMu.Unlock()
	delivered := false
	for sub := range s.subs[n.WorkerID] {
		select {
		case sub.ch <- cmd:
			delivered = true
		default: // buffer full; heartbeat path will deliver
		}
	}
	return delivered
}

// RunCancelNotifier periodically claims pending cancellation notifications
// from the database and pushes them to connected workers. It runs inside the
// API process until ctx is cancelled.
func (s *Server) RunCancelNotifier(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			notes, err := s.eng.PendingCancelNotifications(ctx, 100)
			if err != nil {
				if ctx.Err() == nil {
					s.logger.Warn("cancel notification poll failed", "error", err)
				}
				continue
			}
			for _, n := range notes {
				s.NotifyCancel(n)
			}
		}
	}
}

var _ = pgx.ErrNoRows

// Register binds this server to a gRPC service registrar.
func (s *Server) Register(reg grpc.ServiceRegistrar) {
	spindlev1.RegisterWorkerControlServer(reg, s)
}
