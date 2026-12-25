package workers

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	spindlev1 "github.com/spindle-workflow/spindle/gen/proto/spindle/v1"
	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/platform/natsbus"
	"github.com/spindle-workflow/spindle/internal/platform/observability"
	"github.com/spindle-workflow/spindle/internal/platform/security"
	"github.com/spindle-workflow/spindle/internal/platform/storage"
	"github.com/spindle-workflow/spindle/pkg/sdk"
)

// RuntimeConfig carries worker process tuning that is independent from the
// shared environment configuration.
type RuntimeConfig struct {
	WorkerID             uuid.UUID
	Name                 string
	Hostname             string
	Version              string
	Concurrency          int
	DrainTimeout         time.Duration
	ResultSubmitAttempts int
}

const maxGRPCMessageBytes = 8 << 20

type runningTask struct {
	mu         sync.Mutex
	cancel     context.CancelFunc
	reason     string
	leaseToken uuid.UUID
}

func (rt *runningTask) stop(reason string) {
	rt.mu.Lock()
	if rt.reason == "" {
		rt.reason = reason
	}
	cancel := rt.cancel
	rt.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (rt *runningTask) cancelReason() string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.reason
}

type pendingResult struct {
	attemptID  string
	taskRunID  uuid.UUID
	leaseToken uuid.UUID
	outcome    string
	output     []byte
	failure    *spindlev1.TaskFailure
	logs       []*spindlev1.TaskLogLine
}

// Runtime is one distributed worker process: it registers with the control
// plane, consumes dispatch messages for its task types, executes handlers
// with bounded concurrency, renews leases, reports results and shuts down
// gracefully.
type Runtime struct {
	cfg      config.Config
	rcfg     RuntimeConfig
	registry *sdk.Registry
	logger   *slog.Logger
	metrics  *observability.Metrics

	workerID  uuid.UUID
	taskTypes []string
	conn      *grpc.ClientConn
	client    spindlev1.WorkerControlClient
	bus       *natsbus.Bus
	consumer  jetstream.Consumer
	store     storage.Store
	sem       chan struct{}
	heartbeat time.Duration

	inFlight   sync.Map // attempt id -> *runningTask
	pending    sync.Map // attempt id -> *pendingResult
	taskWG     sync.WaitGroup
	registered chan struct{}
	regOnce    sync.Once
}

// NewRuntime connects the NATS/JetStream transport and builds the gRPC worker
// client. Registration happens in Run so transient control-plane outages are
// retried.
func NewRuntime(ctx context.Context, cfg config.Config, rcfg RuntimeConfig, registry *sdk.Registry, logger *slog.Logger, metrics *observability.Metrics) (*Runtime, error) {
	if registry == nil {
		return nil, errors.New("handler registry is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	all := registry.TaskTypes()
	if len(all) == 0 {
		return nil, errors.New("no task handlers are registered")
	}
	types := all
	if len(cfg.Worker.TaskTypes) > 0 {
		want := map[string]bool{}
		for _, t := range cfg.Worker.TaskTypes {
			want[t] = true
		}
		types = nil
		for _, t := range all {
			if want[t] {
				types = append(types, t)
			}
		}
		if len(types) == 0 {
			return nil, fmt.Errorf("SPINDLE_WORKER_TASK_TYPES %v does not match any registered handler %v", cfg.Worker.TaskTypes, all)
		}
	}
	workerID := rcfg.WorkerID
	if workerID == uuid.Nil {
		workerID = uuid.New()
	}
	hostname, _ := os.Hostname()
	if rcfg.Hostname == "" {
		rcfg.Hostname = hostname
	}
	if rcfg.Name == "" {
		rcfg.Name = rcfg.Hostname
	}
	if rcfg.Version == "" {
		rcfg.Version = observability.Version()
	}
	if rcfg.Concurrency <= 0 {
		rcfg.Concurrency = cfg.Worker.Concurrency
	}
	if rcfg.ResultSubmitAttempts <= 0 {
		rcfg.ResultSubmitAttempts = cfg.Worker.ResultSubmitAttempts
	}
	if rcfg.DrainTimeout <= 0 {
		rcfg.DrainTimeout = cfg.Worker.DrainTimeout
	}

	dialOpts, err := workerDialOptions(cfg)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(cfg.Worker.GRPCAddr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("create worker grpc client: %w", err)
	}

	store, err := storage.New(ctx, cfg.Storage, metrics)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("init worker storage: %w", err)
	}
	bus, err := natsbus.Connect(ctx, cfg.NATS, logger, metrics)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &Runtime{
		cfg: cfg, rcfg: rcfg, registry: registry, logger: logger, metrics: metrics,
		workerID: workerID, taskTypes: types, conn: conn, client: spindlev1.NewWorkerControlClient(conn),
		bus: bus, store: store, sem: make(chan struct{}, rcfg.Concurrency),
		heartbeat: cfg.Scheduler.LeaseHeartbeatInterval, registered: make(chan struct{}),
	}, nil
}

// Registered returns a channel that is closed once the worker has successfully
// registered with the control plane.
func (r *Runtime) Registered() <-chan struct{} { return r.registered }

// WorkerID returns the stable id of this worker process.
func (r *Runtime) WorkerID() uuid.UUID { return r.workerID }

// TaskTypes returns the task types this worker advertises.
func (r *Runtime) TaskTypes() []string { return r.taskTypes }

func workerDialOptions(cfg config.Config) ([]grpc.DialOption, error) {
	opts := []grpc.DialOption{
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxGRPCMessageBytes), grpc.MaxCallSendMsgSize(maxGRPCMessageBytes)),
		grpc.WithUnaryInterceptor(workerAuthUnary(cfg.Security.WorkerToken)),
		grpc.WithStreamInterceptor(workerAuthStream(cfg.Security.WorkerToken)),
	}
	if cfg.Security.GRPCInsecure {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
		return opts, nil
	}
	var tlsCfg *tls.Config
	var err error
	serverName := hostOnly(cfg.Worker.GRPCAddr)
	tlsCfg, err = security.ClientTLSConfig(cfg.Security.GRPCTLSCAFile, cfg.Security.GRPCTLSCertFile, cfg.Security.GRPCTLSKeyFile, serverName)
	if err != nil {
		return nil, fmt.Errorf("configure worker TLS: %w", err)
	}
	opts = append(opts, grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)))
	return opts, nil
}

func hostOnly(addr string) string {
	for i := len(addr) - 1; i >= 0; i-- {
		if addr[i] == ':' {
			return addr[:i]
		}
	}
	return addr
}

func outgoingAuth(token string) context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
}

func workerAuthUnary(token string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func workerAuthStream(token string) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
		return streamer(ctx, desc, cc, method, opts...)
	}
}

// Run registers the worker and blocks until ctx is cancelled, then drains
// in-flight tasks up to DrainTimeout and deregisters.
func (r *Runtime) Run(ctx context.Context) error {
	// Create the durable consumer BEFORE registering the worker as ONLINE so
	// no dispatch published for this worker can land in the stream before its
	// consumer exists. DeliverNew consumers only see messages published after
	// creation; attempts that outlive a crashed worker are re-dispatched by the
	// reconciler after their lease expires.
	consCtx, cancelCons := context.WithTimeout(context.Background(), 10*time.Second)
	consumer, err := r.bus.NewWorkerConsumer(consCtx, r.workerID.String(), r.taskTypes)
	cancelCons()
	if err != nil {
		return fmt.Errorf("create worker consumer: %w", err)
	}
	r.consumer = consumer
	if err := r.registerWithRetry(ctx); err != nil {
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
		_ = r.bus.DeleteWorkerConsumer(cleanupCtx, r.workerID.String())
		cancelCleanup()
		r.bus.Close()
		_ = r.conn.Close()
		return fmt.Errorf("register worker: %w", err)
	}

	loopCtx, cancelLoops := context.WithCancel(context.Background())
	var bg sync.WaitGroup
	bg.Add(2)
	go func() { defer bg.Done(); r.heartbeatLoop(loopCtx) }()
	go func() { defer bg.Done(); r.commandLoop(loopCtx) }()

	r.dispatchLoop(ctx)
	cancelLoops()

	// Graceful drain: stop accepting work, wait for running tasks.
	done := make(chan struct{})
	go func() { r.taskWG.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(r.rcfg.DrainTimeout):
		r.logger.Warn("worker drain timeout elapsed; cancelling remaining tasks", "timeout", r.rcfg.DrainTimeout.String())
		r.cancelAll("worker_shutdown")
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	}
	bg.Wait()

	cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelCleanup()
	_, _ = r.client.DeregisterWorker(cleanupCtx, &spindlev1.DeregisterWorkerRequest{WorkerId: r.workerID.String()})
	_ = r.bus.DeleteWorkerConsumer(cleanupCtx, r.workerID.String())
	r.bus.Close()
	_ = r.conn.Close()
	return nil
}

func (r *Runtime) registerWithRetry(ctx context.Context) error {
	backoff := 300 * time.Millisecond
	for {
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		resp, err := r.client.RegisterWorker(callCtx, &spindlev1.RegisterWorkerRequest{
			WorkerId: r.workerID.String(), Name: r.rcfg.Name, Hostname: r.rcfg.Hostname, Version: r.rcfg.Version,
			SupportedTaskTypes: r.taskTypes, MaxConcurrency: int32(r.rcfg.Concurrency),
			Metadata: map[string]string{"pid": fmt.Sprintf("%d", os.Getpid())},
		})
		cancel()
		if err == nil {
			if resp.HeartbeatIntervalMs > 0 {
				r.heartbeat = time.Duration(resp.HeartbeatIntervalMs) * time.Millisecond
			}
			r.logger.Info("worker registered", "worker_id", r.workerID.String(), "name", r.rcfg.Name, "task_types", r.taskTypes, "concurrency", r.rcfg.Concurrency)
			r.regOnce.Do(func() { close(r.registered) })
			return nil
		}
		if status.Code(err) == codes.Unauthenticated || status.Code(err) == codes.InvalidArgument {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.logger.Warn("worker registration failed; retrying", "error", err, "retry_in", backoff.String())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

func (r *Runtime) dispatchLoop(ctx context.Context) {
	prefetch := r.rcfg.Concurrency
	if prefetch < 1 {
		prefetch = 1
	}
	if prefetch > 500 {
		prefetch = 500
	}
	for {
		if ctx.Err() != nil {
			return
		}
		batch, err := r.consumer.Fetch(prefetch, jetstream.FetchMaxWait(1200*time.Millisecond))
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			r.logger.Debug("dispatch fetch failed", "error", err)
			time.Sleep(150 * time.Millisecond)
			continue
		}
		for msg := range batch.Messages() {
			r.handleMessage(ctx, msg)
		}
		if berr := batch.Error(); berr != nil && ctx.Err() == nil && !errors.Is(berr, context.DeadlineExceeded) {
			r.logger.Debug("dispatch batch ended with error", "error", berr)
		}
	}
}

func (r *Runtime) handleMessage(ctx context.Context, msg jetstream.Msg) {
	var dm events.DispatchMessage
	if err := json.Unmarshal(msg.Data(), &dm); err != nil {
		r.logger.Warn("terminating malformed dispatch message", "error", err)
		r.count("malformed")
		_ = msg.Term()
		return
	}
	attemptKey := dm.AttemptID.String()
	numDelivered := 1
	if meta, err := msg.Metadata(); err == nil && meta != nil {
		numDelivered = int(meta.NumDelivered)
		if numDelivered > 1 {
			if r.metrics != nil {
				r.metrics.QueueRedeliveryTotal.Inc()
			}
			r.count("redelivered")
		}
	}
	// A result that could not be submitted previously is re-submitted without
	// executing the handler again.
	if v, ok := r.pending.Load(attemptKey); ok {
		r.submitResult(msg, numDelivered, &dm, v.(*pendingResult))
		return
	}
	// Another goroutine of this worker is already executing the attempt.
	if _, ok := r.inFlight.Load(attemptKey); ok {
		r.count("duplicate")
		_ = msg.NakWithDelay(time.Second)
		return
	}
	select {
	case r.sem <- struct{}{}:
	case <-ctx.Done():
		_ = msg.Nak()
		return
	}
	r.taskWG.Add(1)
	go func() {
		defer r.taskWG.Done()
		defer func() { <-r.sem }()
		r.runTask(ctx, msg, &dm, numDelivered)
	}()
}

func (r *Runtime) count(result string) {
	if r.metrics != nil {
		r.metrics.QueueDispatchTotal.WithLabelValues(result).Inc()
	}
}

func (r *Runtime) runTask(workerCtx context.Context, msg jetstream.Msg, dm *events.DispatchMessage, numDelivered int) {
	key := dm.AttemptID.String()
	acceptCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	resp, err := r.client.AcceptTask(acceptCtx, &spindlev1.AcceptTaskRequest{
		AttemptId: key, TaskRunId: dm.TaskRunID.String(), LeaseToken: dm.LeaseToken.String(), WorkerId: r.workerID.String(),
	})
	cancel()
	if err != nil {
		st, _ := status.FromError(err)
		switch st.Code() {
		case codes.FailedPrecondition, codes.NotFound, codes.InvalidArgument, codes.PermissionDenied:
			if st.Code() == codes.FailedPrecondition && len(st.Message()) >= len("worker_not_registered") && st.Message()[:len("worker_not_registered")] == "worker_not_registered" {
				// Re-register in the background and let the message redeliver.
				go func() {
					rctx, rc := context.WithTimeout(context.Background(), 10*time.Second)
					defer rc()
					_ = r.registerWithRetry(rctx)
				}()
				r.nakOrDeadLetter(msg, numDelivered, time.Second)
				return
			}
			// Fenced out: another worker owns the attempt or it was cancelled,
			// timed out or already settled. Drop this copy.
			r.count("rejected")
			_ = msg.Ack()
			return
		default:
			r.nakOrDeadLetter(msg, numDelivered, time.Second)
			return
		}
	}
	if resp.GetAlreadyAccepted() {
		// Same worker id re-delivering an attempt it already runs. The owning
		// goroutine reports the result; do not execute twice.
		r.count("duplicate")
		_ = msg.Ack()
		return
	}
	if workerCtx.Err() != nil {
		// Shutting down between accept and execute: do not start new work.
		_ = msg.Nak()
		return
	}

	deadline := time.UnixMilli(resp.GetDeadlineUnixMs())
	if resp.GetDeadlineUnixMs() == 0 {
		deadline = dm.Deadline
	}
	taskCtx, cancelTask := context.WithDeadline(context.Background(), deadline)
	rt := &runningTask{cancel: cancelTask, leaseToken: dm.LeaseToken}
	r.inFlight.Store(key, rt)
	r.activeInc()
	defer func() {
		r.inFlight.Delete(key)
		cancelTask()
		r.activeDec()
	}()

	// Keep the JetStream delivery alive while the handler runs long.
	stopKeepalive := make(chan struct{})
	keepaliveDone := make(chan struct{})
	ackWait := r.cfg.NATS.AckWait
	interval := ackWait / 3
	if interval < 300*time.Millisecond {
		interval = 300 * time.Millisecond
	}
	if interval > 10*time.Second {
		interval = 10 * time.Second
	}
	go func() {
		defer close(keepaliveDone)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stopKeepalive:
				return
			case <-t.C:
				_ = msg.InProgress()
			}
		}
	}()
	stopKeepaliveFn := func() {
		close(stopKeepalive)
		<-keepaliveDone
	}

	res := &pendingResult{attemptID: key, taskRunID: dm.TaskRunID, leaseToken: dm.LeaseToken}
	output, captured, execErr := r.executeHandler(taskCtx, dm, resp, rt)
	res.logs = captured
	switch {
	case execErr == nil:
		if output == nil {
			output = []byte("null")
		}
		res.outcome = "SUCCEEDED"
		res.output = output
	default:
		res.outcome = "FAILED"
		code, message, retryable, _ := sdk.Classify(execErr, taskCtx)
		if reason := rt.cancelReason(); reason != "" && isCancellationError(execErr, taskCtx) {
			code, message, retryable = "TASK_CANCELLED", "task execution cancelled ("+reason+")", false
		}
		if len(message) > 1024 {
			message = message[:1024]
		}
		res.failure = &spindlev1.TaskFailure{Code: code, Message: message, Retryable: retryable}
	}
	_ = workerCtx
	stopKeepaliveFn()
	r.pending.Store(key, res)
	r.submitResult(msg, numDelivered, dm, res)
}

func isCancellationError(err error, taskCtx context.Context) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(taskCtx.Err(), context.Canceled) {
		return true
	}
	var se *sdk.Error
	if errors.As(err, &se) && se.Code == "TASK_CANCELLED" {
		return true
	}
	return false
}

func (r *Runtime) executeHandler(taskCtx context.Context, dm *events.DispatchMessage, resp *spindlev1.AcceptTaskResponse, rt *runningTask) (output []byte, logs []*spindlev1.TaskLogLine, execErr error) {
	handler, ok := r.registry.Handler(dm.TaskType)
	if !ok {
		return nil, nil, sdk.Permanent("UNSUPPORTED_TASK_TYPE", fmt.Sprintf("worker %s has no handler for task type %q", r.workerID, dm.TaskType))
	}
	// Resolve the input document.
	var input []byte
	switch {
	case dm.InputRef != nil:
		if r.store == nil {
			return nil, nil, sdk.Permanent("STORAGE_NOT_CONFIGURED", "task input is an object but the worker has no storage backend")
		}
		loadCtx, cancel := context.WithTimeout(taskCtx, 20*time.Second)
		data, err := r.store.Get(loadCtx, *dm.InputRef)
		cancel()
		if err != nil {
			return nil, nil, sdk.Retryable("INPUT_LOAD_FAILED", "failed to load task input object: "+err.Error())
		}
		input = data
	case len(dm.Input) > 0:
		input = dm.Input
	default:
		input = []byte("{}")
	}
	report := func(ctx context.Context, message string, data []byte) error {
		callCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := r.client.ReportTaskProgress(callCtx, &spindlev1.ReportTaskProgressRequest{
			AttemptId: dm.AttemptID.String(), LeaseToken: dm.LeaseToken.String(), WorkerId: r.workerID.String(),
			Message: message, ProgressJson: data,
		})
		return err
	}
	queue := dm.Queue
	if queue == "" {
		queue = "default"
	}
	tc := sdk.NewTaskContext(dm.WorkflowRunID.String(), dm.TaskRunID.String(), dm.TaskKey, dm.TaskType, dm.AttemptID.String(),
		int(resp.GetAttemptNumber()), r.workerID.String(), dm.OrganizationID.String(), queue, time.UnixMilli(resp.GetDeadlineUnixMs()), report)

	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() {
			if p := recover(); p != nil {
				r.logger.Error("task handler panicked", "task_key", dm.TaskKey, "attempt_id", dm.AttemptID, "panic", fmt.Sprint(p))
				execErr = sdk.Permanent("TASK_PANIC", fmt.Sprintf("handler panicked: %v", p))
			}
		}()
		output, execErr = handler.Execute(taskCtx, tc, input)
	}()
	<-done
	for _, l := range tc.Logs() {
		logs = append(logs, &spindlev1.TaskLogLine{TimestampUnixMs: l.Timestamp.UnixMilli(), Level: l.Level, Message: l.Message})
	}
	return output, logs, execErr
}

func (r *Runtime) submitResult(msg jetstream.Msg, numDelivered int, dm *events.DispatchMessage, res *pendingResult) {
	attempts := r.rcfg.ResultSubmitAttempts
	if attempts < 1 {
		attempts = 1
	}
	var lastErr error
	for i := 0; i < attempts; i++ {
		req := &spindlev1.ReportTaskResultRequest{
			AttemptId: res.attemptID, TaskRunId: res.taskRunID.String(), LeaseToken: res.leaseToken.String(),
			WorkerId: r.workerID.String(), Outcome: res.outcome, OutputJson: res.output, Failure: res.failure, Logs: res.logs,
		}
		callCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		resp, err := r.client.ReportTaskResult(callCtx, req)
		cancel()
		if err == nil {
			r.pending.Delete(res.attemptID)
			switch {
			case resp.GetAlreadyRecorded():
				r.count("duplicate")
			case resp.GetRejected():
				r.count("rejected")
			default:
				r.count("accepted")
			}
			_ = msg.Ack()
			return
		}
		lastErr = err
		switch status.Code(err) {
		case codes.FailedPrecondition, codes.NotFound, codes.InvalidArgument, codes.Unauthenticated, codes.PermissionDenied:
			// The authoritative state already moved on (stale lease, timeout or
			// cancellation). Retrying the submission cannot change that.
			r.pending.Delete(res.attemptID)
			r.count("rejected")
			r.logger.Warn("task result rejected by control plane", "attempt_id", res.attemptID, "error", err)
			_ = msg.Ack()
			return
		}
		// Transient failure: keep the result and retry the submission only.
		time.Sleep(time.Duration(150*(i+1)) * time.Millisecond)
	}
	r.logger.Warn("task result submission failed after retries", "attempt_id", res.attemptID, "error", lastErr, "deliveries", numDelivered)
	if numDelivered >= r.cfg.NATS.MaxDeliver {
		// Poison / permanently unreachable control plane: stop redelivery. The
		// attempt's lease expires and the reconciler retries the task.
		r.pending.Delete(res.attemptID)
		if r.metrics != nil {
			r.metrics.QueueDeadLetteredTotal.Inc()
		}
		r.count("dead_lettered")
		_ = msg.TermWithReason("result submission failed after maximum deliveries")
		return
	}
	r.count("nak")
	_ = msg.NakWithDelay(time.Second)
}

func (r *Runtime) nakOrDeadLetter(msg jetstream.Msg, numDelivered int, delay time.Duration) {
	if numDelivered >= r.cfg.NATS.MaxDeliver {
		if r.metrics != nil {
			r.metrics.QueueDeadLetteredTotal.Inc()
		}
		r.count("dead_lettered")
		_ = msg.TermWithReason("dispatch could not be accepted after maximum deliveries")
		return
	}
	r.count("nak")
	_ = msg.NakWithDelay(delay)
}

func (r *Runtime) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(r.heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.sendHeartbeat(ctx)
		}
	}
}

func (r *Runtime) sendHeartbeat(ctx context.Context) {
	var leases []*spindlev1.LeaseRef
	// Only attempts that have been accepted (have an in-flight entry) carry
	// leases; the lease token lives in the dispatch message and is stored on
	// the runningTask at accept time.
	r.inFlight.Range(func(key, value any) bool {
		rt := value.(*runningTask)
		if rt.leaseToken != uuid.Nil {
			leases = append(leases, &spindlev1.LeaseRef{AttemptId: key.(string), LeaseToken: rt.leaseToken.String()})
		}
		return true
	})
	callCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	resp, err := r.client.Heartbeat(callCtx, &spindlev1.HeartbeatRequest{WorkerId: r.workerID.String(), Leases: leases})
	cancel()
	if err != nil {
		if r.metrics != nil {
			r.metrics.WorkerHeartbeatFailuresTotal.Inc()
		}
		st, _ := status.FromError(err)
		if st.Code() == codes.FailedPrecondition || st.Code() == codes.NotFound || st.Code() == codes.Unauthenticated {
			r.logger.Warn("heartbeat rejected; re-registering", "error", err)
			go func() {
				rctx, rc := context.WithTimeout(context.Background(), 15*time.Second)
				defer rc()
				_ = r.registerWithRetry(rctx)
			}()
		} else if ctx.Err() == nil {
			r.logger.Debug("heartbeat failed", "error", err)
		}
		return
	}
	for _, d := range resp.GetCancel() {
		if rt, ok := r.inFlight.Load(d.GetAttemptId()); ok {
			rt.(*runningTask).stop(d.GetReason())
		}
	}
}

func (r *Runtime) commandLoop(ctx context.Context) {
	backoff := 300 * time.Millisecond
	for {
		if ctx.Err() != nil {
			return
		}
		streamCtx, cancel := context.WithCancel(ctx)
		stream, err := r.client.StreamCommands(streamCtx, &spindlev1.StreamCommandsRequest{WorkerId: r.workerID.String()})
		if err != nil {
			cancel()
			if r.metrics != nil {
				r.metrics.WorkerHeartbeatFailuresTotal.Inc()
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			continue
		}
		backoff = 300 * time.Millisecond
		for {
			cmd, rerr := stream.Recv()
			if rerr != nil {
				cancel()
				if ctx.Err() != nil {
					return
				}
				if errors.Is(rerr, io.EOF) || status.Code(rerr) == codes.NotFound || status.Code(rerr) == codes.Unavailable {
					r.logger.Debug("worker command stream closed; reconnecting", "error", rerr)
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
				break
			}
			if cmd.GetType() == "CANCEL_TASK" {
				if rt, ok := r.inFlight.Load(cmd.GetAttemptId()); ok {
					rt.(*runningTask).stop(cmd.GetReason())
				}
			}
		}
	}
}

func (r *Runtime) cancelAll(reason string) {
	r.inFlight.Range(func(key, value any) bool {
		value.(*runningTask).stop(reason)
		return true
	})
}

func (r *Runtime) activeInc() {
	if r.metrics != nil {
		r.metrics.WorkerActiveTasks.WithLabelValues(r.workerID.String()).Inc()
	}
}

func (r *Runtime) activeDec() {
	if r.metrics != nil {
		r.metrics.WorkerActiveTasks.WithLabelValues(r.workerID.String()).Dec()
	}
}
