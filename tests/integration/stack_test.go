package integration

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/scheduler"
	"github.com/spindle-workflow/spindle/internal/workers"
	"github.com/spindle-workflow/spindle/tests/testutil"
)

// workerStack runs the real scheduler loops, the WorkerControl gRPC server and
// at least one real worker runtime against the test environment.
type workerStack struct {
	env        *testutil.Env
	grpcAddr   string
	workerDone chan error
	cancel     context.CancelFunc
	grpcSrv    *grpc.Server
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError + 10}))
}

// startStack launches scheduler + gRPC worker server + n worker runtimes.
func startStack(t *testing.T, env *testutil.Env, workersCount, concurrency int) *workerStack {
	t.Helper()
	return startStackWith(t, env, workersCount, concurrency, nil, nil)
}

// startStackWith is startStack with optional server TLS credentials and a hook
// to adjust each worker runtime's configuration (for example TLS settings).
func startStackWith(t *testing.T, env *testutil.Env, workersCount, concurrency int, serverTLS *tls.Config, tuneWorker func(*config.Config)) *workerStack {
	t.Helper()
	logger := discardLogger()
	wserver := workers.NewServer(env.Pool, env.Engine, workers.ServerConfig{
		WorkerToken:       config.DevWorkerToken,
		HeartbeatInterval: env.Cfg.Scheduler.LeaseHeartbeatInterval,
		LeaseTTL:          env.Cfg.Scheduler.LeaseTTL,
	}, env.Metrics, logger)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen grpc: %v", err)
	}
	grpcOpts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(workers.UnaryMetricsInterceptor(env.Metrics, logger), wserver.AuthUnaryInterceptor),
		grpc.ChainStreamInterceptor(workers.StreamMetricsInterceptor(env.Metrics, logger), wserver.AuthStreamInterceptor),
	}
	if serverTLS != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(credentials.NewTLS(serverTLS)))
	}
	grpcSrv := grpc.NewServer(grpcOpts...)
	wserver.Register(grpcSrv)
	go func() { _ = grpcSrv.Serve(lis) }()

	ctx, cancel := context.WithCancel(context.Background())
	stack := &workerStack{env: env, grpcAddr: lis.Addr().String(), workerDone: make(chan error, workersCount), cancel: cancel, grpcSrv: grpcSrv}

	go wserver.RunCancelNotifier(ctx, env.Cfg.Scheduler.CancelNotifyInterval)
	sched := scheduler.New(env.Engine, env.Bus, env.Metrics, logger, env.Cfg.Scheduler)
	go sched.Run(ctx)

	for i := 0; i < workersCount; i++ {
		wcfg := *env.Cfg
		wcfg.Worker.GRPCAddr = lis.Addr().String()
		wcfg.Worker.Concurrency = concurrency
		wcfg.Worker.DemoHandlers = true
		wcfg.Worker.TaskTypes = nil
		wcfg.Security.WorkerToken = config.DevWorkerToken
		wcfg.Security.GRPCInsecure = true
		if tuneWorker != nil {
			tuneWorker(&wcfg)
		}
		rt, rerr := workers.NewRuntime(ctx, wcfg, workers.RuntimeConfig{
			Name: "test-worker", Version: "test", Concurrency: concurrency,
			DrainTimeout: 5 * time.Second, ResultSubmitAttempts: 3,
		}, workers.NewRegistry(true), logger, env.Metrics)
		if rerr != nil {
			cancel()
			grpcSrv.Stop()
			t.Fatalf("new worker runtime: %v", rerr)
		}
		go func(rt *workers.Runtime) { stack.workerDone <- rt.Run(ctx) }(rt)
		select {
		case <-rt.Registered():
		case <-time.After(15 * time.Second):
			cancel()
			grpcSrv.Stop()
			t.Fatalf("worker did not register in time")
		}
	}

	t.Cleanup(func() {
		cancel()
		deadline := time.Now().Add(12 * time.Second)
		for i := 0; i < workersCount; i++ {
			select {
			case <-stack.workerDone:
			case <-time.After(time.Until(deadline)):
			}
		}
		grpcSrv.Stop()
	})
	return stack
}

// waitRunStatus polls GetRun until the predicate matches or timeout elapses.
func waitRunStatus(t *testing.T, env *testutil.Env, orgID, runID uuid.UUID, timeout time.Duration, pred func(*execution.RunDetail) bool) *execution.RunDetail {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		rd, err := env.Engine.GetRun(context.Background(), orgID, runID)
		if err != nil {
			t.Fatalf("GetRun: %v", err)
		}
		if pred(rd) {
			return rd
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for run %s; last status=%s tasks=%s", runID, rd.Run.Status, taskStatusSummary(rd))
		}
		time.Sleep(40 * time.Millisecond)
	}
}

func taskStatusSummary(rd *execution.RunDetail) string {
	parts := make([]string, 0, len(rd.Tasks))
	for _, td := range rd.Tasks {
		parts = append(parts, td.TaskKey+"="+td.Status)
	}
	return strings.Join(parts, ",")
}

func taskByKey(t *testing.T, rd *execution.RunDetail, key string) execution.TaskDetail {
	t.Helper()
	for _, td := range rd.Tasks {
		if td.TaskKey == key {
			return td
		}
	}
	t.Fatalf("task %q not found in run", key)
	return execution.TaskDetail{}
}

const workerOrderYAML = `
name: worker-order
version: 1
description: Order workflow executed by real workers
timeout: 60s
parameters:
  - name: order_id
    type: string
    required: true
  - name: amount
    type: number
    required: true
  - name: email
    type: string
    required: true
tasks:
  validate-payment:
    type: payment.validate
    timeout: 15s
    retries: 2
    input:
      order_id: {$ref: "input.order_id"}
      amount: {$ref: "input.amount"}
      customer_email: {$ref: "input.email"}
  reserve-inventory:
    type: inventory.reserve
    timeout: 15s
    depends_on: [validate-payment]
    input:
      order_id: {$ref: "input.order_id"}
      items:
        - sku: SKU-1
          quantity: 2
  generate-invoice:
    type: invoice.generate
    timeout: 15s
    depends_on: [validate-payment]
    input:
      order_id: {$ref: "input.order_id"}
      amount: {$ref: "input.amount"}
      currency: USD
      tax_rate: 0.1
  send-confirmation:
    type: notification.send
    timeout: 15s
    depends_on: [reserve-inventory, generate-invoice]
    input:
      channel: email
      to: {$ref: "input.email"}
      template: order-confirmed
      data:
        invoice: {$ref: "tasks.generate-invoice.output"}
        reservation: {$ref: "tasks.reserve-inventory.output"}
`

func TestWorkerStackExecutesOrderWorkflow(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	stack := startStack(t, env, 1, 4)
	_ = stack
	orgID := env.CreateOrg(t, "Acme", 50)
	wf, _, err := env.RegisterWorkflow(t, orgID, workerOrderYAML)
	if err != nil {
		t.Fatalf("register workflow: %v", err)
	}
	rd, err := env.Engine.CreateRun(context.Background(), execution.CreateRunParams{
		OrganizationID: orgID, WorkflowID: wf.ID,
		Input: json.RawMessage(`{"order_id":"ord-1001","amount":42.5,"email":"buyer@example.com"}`),
	})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	final := waitRunStatus(t, env, orgID, rd.Run.ID, 25*time.Second, func(d *execution.RunDetail) bool {
		return execution.IsTerminalRun(d.Run.Status)
	})
	if final.Run.Status != execution.RunCompleted {
		t.Fatalf("expected COMPLETED, got %s; tasks=%s; error=%s", final.Run.Status, taskStatusSummary(final), string(final.Run.Error))
	}
	if final.Run.StartedAt == nil || final.Run.CompletedAt == nil {
		t.Fatalf("run timestamps not set: %+v", final.Run)
	}
	for _, key := range []string{"validate-payment", "reserve-inventory", "generate-invoice", "send-confirmation"} {
		td := taskByKey(t, final, key)
		if td.Status != execution.TaskCompleted {
			t.Errorf("task %s status = %s, want COMPLETED", key, td.Status)
		}
		if td.AttemptCount != 1 || len(td.Attempts) != 1 {
			t.Errorf("task %s attempt_count=%d attempts=%d, want 1", key, td.AttemptCount, len(td.Attempts))
		}
		att := td.Attempts[0]
		if att.Status != execution.AttemptSucceeded {
			t.Errorf("task %s attempt status = %s, want SUCCEEDED", key, att.Status)
		}
		if att.WorkerID == nil {
			t.Errorf("task %s attempt has no worker id", key)
		}
		if att.StartedAt == nil || att.CompletedAt == nil || att.HeartbeatAt == nil {
			t.Errorf("task %s attempt timestamps incomplete", key)
		}
		if att.LogCount == 0 {
			t.Errorf("task %s attempt captured no logs", key)
		}
		if len(td.Output) == 0 {
			t.Errorf("task %s has no output", key)
		}
	}
	var out map[string]json.RawMessage
	if err := json.Unmarshal(final.Run.Output, &out); err != nil {
		t.Fatalf("decode run output: %v (%s)", err, string(final.Run.Output))
	}
	var invoice, reservation map[string]any
	if err := json.Unmarshal(out["generate-invoice"], &invoice); err != nil {
		t.Fatalf("decode invoice output: %v", err)
	}
	if invoice["total"] != 46.75 {
		t.Errorf("invoice total = %v, want 46.75", invoice["total"])
	}
	if invoice["currency"] != "USD" {
		t.Errorf("invoice currency = %v, want USD", invoice["currency"])
	}
	if err := json.Unmarshal(out["reserve-inventory"], &reservation); err != nil {
		t.Fatalf("decode reservation output: %v", err)
	}
	if reservation["status"] != "reserved" {
		t.Errorf("reservation status = %v, want reserved", reservation["status"])
	}

	events, err := env.Engine.ListEvents(context.Background(), orgID, rd.Run.ID, 0, 500)
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	seen := map[string]int{}
	for _, ev := range events {
		seen[ev.Type]++
	}
	for _, want := range []string{"workflow.run_created", "workflow.started", "task.running", "task.completed", "workflow.completed"} {
		if seen[want] == 0 {
			t.Errorf("expected event type %s in run history; got %v", want, seen)
		}
	}
	logs, err := env.Engine.ListLogs(context.Background(), orgID, rd.Run.ID)
	if err != nil {
		t.Fatalf("ListLogs: %v", err)
	}
	if len(logs) != 4 {
		t.Errorf("expected logs for 4 tasks, got %d", len(logs))
	}
	for _, tl := range logs {
		if len(tl.Lines) == 0 {
			t.Errorf("task %s has empty log lines", tl.TaskKey)
		}
	}

	// The worker must be registered and online via the gRPC control plane.
	workersList, err := env.Engine.ListWorkers(context.Background())
	if err != nil {
		t.Fatalf("ListWorkers: %v", err)
	}
	if len(workersList) != 1 || workersList[0].Status != "ONLINE" {
		t.Fatalf("expected 1 ONLINE worker, got %+v", workersList)
	}
	if workersList[0].ActiveTasks != 0 {
		t.Errorf("worker should have no active tasks after completion, got %d", workersList[0].ActiveTasks)
	}
}

const workerFlakyYAML = `
name: worker-flaky
version: 1
timeout: 40s
tasks:
  flaky:
    type: core.flaky
    timeout: 10s
    retry:
      max_attempts: 3
      initial_delay: 60ms
      max_delay: 200ms
      multiplier: 2
    input:
      fail_times: 2
`

func TestWorkerStackRetriesFlakyTask(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	startStack(t, env, 1, 2)
	orgID := env.CreateOrg(t, "Acme", 50)
	wf, _, err := env.RegisterWorkflow(t, orgID, workerFlakyYAML)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	rd, err := env.Engine.CreateRun(context.Background(), execution.CreateRunParams{OrganizationID: orgID, WorkflowID: wf.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	final := waitRunStatus(t, env, orgID, rd.Run.ID, 25*time.Second, func(d *execution.RunDetail) bool {
		return execution.IsTerminalRun(d.Run.Status)
	})
	if final.Run.Status != execution.RunCompleted {
		t.Fatalf("expected COMPLETED, got %s; error=%s", final.Run.Status, string(final.Run.Error))
	}
	td := taskByKey(t, final, "flaky")
	if td.AttemptCount != 3 || len(td.Attempts) != 3 {
		t.Fatalf("expected 3 attempts, got count=%d len=%d", td.AttemptCount, len(td.Attempts))
	}
	// Attempts are returned in attempt order (#1..#3).
	for i, a := range td.Attempts {
		wantNum := i + 1
		if a.AttemptNumber != wantNum {
			t.Errorf("attempt at index %d is #%d, want #%d", i, a.AttemptNumber, wantNum)
		}
		if i < 2 {
			if a.Status != execution.AttemptFailed {
				t.Errorf("attempt #%d status = %s, want FAILED", a.AttemptNumber, a.Status)
			}
			if a.Error == nil || !strings.Contains(string(a.Error), "TRANSIENT_FAILURE") {
				t.Errorf("attempt #%d missing TRANSIENT_FAILURE error: %s", a.AttemptNumber, string(a.Error))
			}
		} else if a.Status != execution.AttemptSucceeded {
			t.Errorf("attempt #%d status = %s, want SUCCEEDED", a.AttemptNumber, a.Status)
		}
	}
	var out map[string]any
	if err := json.Unmarshal(td.Output, &out); err != nil {
		t.Fatalf("decode output: %v", err)
	}
	if out["attempt"] != float64(3) {
		t.Errorf("final output attempt = %v, want 3", out["attempt"])
	}
	events, _ := env.Engine.ListEvents(context.Background(), orgID, rd.Run.ID, 0, 500)
	retries := 0
	for _, ev := range events {
		if ev.Type == "task.retry_scheduled" {
			retries++
		}
	}
	if retries != 2 {
		t.Errorf("expected 2 task.retry_scheduled events, got %d", retries)
	}
}

const workerFailFastYAML = `
name: worker-failfast
version: 1
timeout: 40s
tasks:
  ok:
    type: core.echo
    input: {hello: world}
  boom:
    type: core.fail
    depends_on: [ok]
    input:
      message: "card declined"
      code: PAYMENT_DECLINED
  after:
    type: core.echo
    depends_on: [boom]
`

func TestWorkerStackPermanentFailureAndRetryRun(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	startStack(t, env, 1, 2)
	orgID := env.CreateOrg(t, "Acme", 50)
	wf, _, err := env.RegisterWorkflow(t, orgID, workerFailFastYAML)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	rd, err := env.Engine.CreateRun(context.Background(), execution.CreateRunParams{OrganizationID: orgID, WorkflowID: wf.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	final := waitRunStatus(t, env, orgID, rd.Run.ID, 20*time.Second, func(d *execution.RunDetail) bool {
		return execution.IsTerminalRun(d.Run.Status)
	})
	if final.Run.Status != execution.RunFailed {
		t.Fatalf("expected FAILED, got %s", final.Run.Status)
	}
	if taskByKey(t, final, "boom").Status != execution.TaskFailed {
		t.Errorf("boom task should be FAILED")
	}
	if st := taskByKey(t, final, "after").Status; st != execution.TaskSkipped && st != execution.TaskCancelled {
		t.Errorf("after task should be SKIPPED or CANCELLED, got %s", st)
	}
	if taskByKey(t, final, "ok").Status != execution.TaskCompleted {
		t.Errorf("ok task should remain COMPLETED")
	}
	if final.Run.Error == nil || !strings.Contains(string(final.Run.Error), "PAYMENT_DECLINED") {
		t.Errorf("run error should mention PAYMENT_DECLINED, got %s", string(final.Run.Error))
	}
}

const workerCancelYAML = `
name: worker-cancel
version: 1
timeout: 60s
tasks:
  slow:
    type: core.delay
    timeout: 45s
    input: {duration_ms: 30000}
`

func TestWorkerStackCooperativeCancel(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	startStack(t, env, 1, 2)
	orgID := env.CreateOrg(t, "Acme", 50)
	wf, _, err := env.RegisterWorkflow(t, orgID, workerCancelYAML)
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	rd, err := env.Engine.CreateRun(context.Background(), execution.CreateRunParams{OrganizationID: orgID, WorkflowID: wf.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	// Wait until the task is RUNNING on the worker.
	waitRunStatus(t, env, orgID, rd.Run.ID, 15*time.Second, func(d *execution.RunDetail) bool {
		return taskByKeyQuiet(d, "slow") == execution.TaskRunning
	})
	start := time.Now()
	if _, err := env.Engine.RequestCancel(context.Background(), orgID, rd.Run.ID); err != nil {
		t.Fatalf("RequestCancel: %v", err)
	}
	final := waitRunStatus(t, env, orgID, rd.Run.ID, 15*time.Second, func(d *execution.RunDetail) bool {
		return execution.IsTerminalRun(d.Run.Status)
	})
	elapsed := time.Since(start)
	if final.Run.Status != execution.RunCancelled {
		t.Fatalf("expected CANCELLED, got %s (error=%s)", final.Run.Status, string(final.Run.Error))
	}
	if final.Run.CancelReason == nil || *final.Run.CancelReason != execution.CancelReasonUser {
		t.Errorf("cancel reason = %v, want user", final.Run.CancelReason)
	}
	// Cooperative cancellation should finish far before the 30s handler delay
	// and close to the cancel grace period.
	if elapsed > 6*time.Second {
		t.Errorf("cancellation took %s; worker did not cooperate promptly", elapsed)
	}
	td := taskByKey(t, final, "slow")
	if td.Status != execution.TaskCancelled && td.Status != execution.TaskFailed {
		t.Errorf("slow task status = %s, want CANCELLED (or FAILED)", td.Status)
	}
	// The worker must still be alive and able to run new work afterwards.
	rd2, err := env.Engine.CreateRun(context.Background(), execution.CreateRunParams{
		OrganizationID: orgID, WorkflowID: wf.ID, Version: 1, Input: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("second CreateRun: %v", err)
	}
	// Cancel the second run promptly as well to prove the worker heartbeat loop survived.
	time.Sleep(300 * time.Millisecond)
	if _, err := env.Engine.RequestCancel(context.Background(), orgID, rd2.Run.ID); err != nil {
		t.Fatalf("second RequestCancel: %v", err)
	}
	waitRunStatus(t, env, orgID, rd2.Run.ID, 15*time.Second, func(d *execution.RunDetail) bool {
		return execution.IsTerminalRun(d.Run.Status)
	})
}

func taskByKeyQuiet(rd *execution.RunDetail, key string) string {
	for _, td := range rd.Tasks {
		if td.TaskKey == key {
			return td.Status
		}
	}
	return ""
}
