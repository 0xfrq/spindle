package integration

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/spindle-workflow/spindle/internal/config"
	"github.com/spindle-workflow/spindle/internal/events"
	"github.com/spindle-workflow/spindle/internal/execution"
	"github.com/spindle-workflow/spindle/internal/scheduler"
	"github.com/spindle-workflow/spindle/tests/testutil"
)

const orderYAML = `
name: order-processing
version: 1
description: Process an order end to end
timeout: 1h
parameters:
  - name: order_id
    type: string
    required: true
  - name: region
    type: string
    default: ap-southeast
tasks:
  validate-payment:
    type: payment.validate
    timeout: 30s
    retries: 3
    input:
      order_id: {$ref: "input.order_id"}
      region: {$ref: "input.region"}
  reserve-inventory:
    type: inventory.reserve
    depends_on: [validate-payment]
    input:
      order_id: {$ref: "input.order_id"}
      payment: {$ref: "tasks.validate-payment.output"}
  generate-invoice:
    type: invoice.generate
    depends_on: [validate-payment]
  send-confirmation:
    type: notification.send
    depends_on: [reserve-inventory, generate-invoice]
    timeout: 20s
    input:
      inventory: {$ref: "tasks.reserve-inventory.output"}
      invoice: {$ref: "tasks.generate-invoice.output"}
`

const flakyYAML = `
name: flaky-flow
version: 1
timeout: 30s
tasks:
  flaky:
    type: test.flaky
    timeout: 5s
    retry:
      max_attempts: 3
      initial_delay: 30ms
      max_delay: 100ms
      multiplier: 2
`

// retryTimingYAML uses a backoff long enough to stay observable on slow CI
// runners: the first dispatch attempt must happen well inside the window.
const retryTimingYAML = `
name: retry-timing-flow
version: 1
timeout: 30s
tasks:
  flaky:
    type: test.flaky
    timeout: 5s
    retry:
      max_attempts: 3
      initial_delay: 600ms
      max_delay: 1200ms
      multiplier: 2
`

const failFastYAML = `
name: fail-fast-flow
version: 1
timeout: 30s
tasks:
  first:
    type: test.step
  boom:
    type: test.boom
    depends_on: [first]
  side:
    type: test.step
    depends_on: [first]
  after:
    type: test.step
    depends_on: [boom]
`

const workflowConcurrencyYAML = `
name: wf-concurrency-flow
version: 1
timeout: 30s
concurrency:
  max_running: 1
tasks:
  step:
    type: test.step
`

const fanoutYAML = `
name: fanout-flow
version: 1
timeout: 30s
tasks:
  a:
    type: test.step
  b:
    type: test.step
  c:
    type: test.step
    depends_on: [a, b]
`

type harness struct {
	t     *testing.T
	env   *testutil.Env
	sched *scheduler.Scheduler
	orgID uuid.UUID
}

func newHarness(t *testing.T, tune func(*config.Config)) *harness {
	t.Helper()
	env := testutil.NewEnv(t, tune)
	return &harness{t: t, env: env, sched: scheduler.New(env.Engine, env.Bus, env.Metrics, nil, env.Cfg.Scheduler), orgID: env.CreateOrg(t, "Acme", 50)}
}

func (h *harness) register(yaml string) uuid.UUID {
	h.t.Helper()
	wf, _, err := h.env.RegisterWorkflow(h.t, h.orgID, yaml)
	if err != nil {
		h.t.Fatalf("RegisterWorkflow: %v", err)
	}
	return wf.ID
}

func (h *harness) startRun(workflowID uuid.UUID, input string) uuid.UUID {
	h.t.Helper()
	ctx := context.Background()
	rd, err := h.env.Engine.CreateRun(ctx, execution.CreateRunParams{OrganizationID: h.orgID, WorkflowID: workflowID, Input: json.RawMessage(input)})
	if err != nil {
		h.t.Fatalf("CreateRun: %v", err)
	}
	if _, err := h.env.Engine.StartPendingRuns(ctx, 50); err != nil {
		h.t.Fatalf("StartPendingRuns: %v", err)
	}
	return rd.Run.ID
}

func (h *harness) run(runID uuid.UUID) *execution.RunDetail {
	h.t.Helper()
	rd, err := h.env.Engine.GetRun(context.Background(), h.orgID, runID)
	if err != nil {
		h.t.Fatalf("GetRun: %v", err)
	}
	return rd
}

func (h *harness) task(rd *execution.RunDetail, key string) execution.TaskDetail {
	h.t.Helper()
	for _, td := range rd.Tasks {
		if td.TaskKey == key {
			return td
		}
	}
	h.t.Fatalf("task %q not found in run %s", key, rd.Run.ID)
	return execution.TaskDetail{}
}

func (h *harness) dispatch() []events.DispatchMessage {
	h.t.Helper()
	ctx := context.Background()
	if err := h.sched.DispatchOnce(ctx); err != nil {
		h.t.Fatalf("DispatchOnce: %v", err)
	}
	rows, err := h.env.Pool.Query(ctx, `
		SELECT payload FROM outbox_events
		WHERE event_type = 'task.dispatched' AND published_at IS NULL
		ORDER BY created_at, id`)
	if err != nil {
		h.t.Fatalf("query pending dispatches: %v", err)
	}
	defer rows.Close()
	var out []events.DispatchMessage
	for rows.Next() {
		var payload []byte
		if err := rows.Scan(&payload); err != nil {
			h.t.Fatalf("scan dispatch payload: %v", err)
		}
		var dm events.DispatchMessage
		if err := json.Unmarshal(payload, &dm); err != nil {
			h.t.Fatalf("decode dispatch payload: %v", err)
		}
		out = append(out, dm)
	}
	if err := rows.Err(); err != nil {
		h.t.Fatalf("iterate dispatches: %v", err)
	}
	if _, err := h.env.Pool.Exec(ctx, `UPDATE outbox_events SET published_at = now() WHERE event_type = 'task.dispatched' AND published_at IS NULL`); err != nil {
		h.t.Fatalf("mark dispatch published: %v", err)
	}
	return out
}

func (h *harness) accept(workerID uuid.UUID, dm events.DispatchMessage) (*execution.AcceptResponse, error) {
	return h.env.Engine.AcceptTask(context.Background(), execution.AcceptRequest{AttemptID: dm.AttemptID, TaskRunID: dm.TaskRunID, LeaseToken: dm.LeaseToken, WorkerID: workerID})
}

func (h *harness) succeed(workerID uuid.UUID, dm events.DispatchMessage, output string) (*execution.ResultResponse, error) {
	return h.env.Engine.ReportResult(context.Background(), execution.ResultRequest{
		AttemptID: dm.AttemptID, TaskRunID: dm.TaskRunID, LeaseToken: dm.LeaseToken, WorkerID: workerID,
		Outcome: execution.OutcomeSucceeded, Output: json.RawMessage(output),
		Logs: []execution.LogLine{{Timestamp: time.Now().UTC(), Level: "INFO", Message: "handled " + dm.TaskKey}},
	})
}

func (h *harness) fail(workerID uuid.UUID, dm events.DispatchMessage, code string, retryable bool) (*execution.ResultResponse, error) {
	return h.env.Engine.ReportResult(context.Background(), execution.ResultRequest{
		AttemptID: dm.AttemptID, TaskRunID: dm.TaskRunID, LeaseToken: dm.LeaseToken, WorkerID: workerID,
		Outcome: execution.OutcomeFailed, Failure: &execution.Failure{Code: code, Message: "injected failure", Retryable: retryable},
	})
}

func TestOrderWorkflowHappyPath(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	wfID := h.register(orderYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"payment.validate", "inventory.reserve", "invoice.generate", "notification.send"}, 8)
	runID := h.startRun(wfID, "{\"order_id\":\"ord-100\"}")

	if rd := h.run(runID); rd.Run.Status != execution.RunRunning {
		t.Fatalf("run status after start = %s, want RUNNING", rd.Run.Status)
	}

	dms := h.dispatch()
	if len(dms) != 1 || dms[0].TaskKey != "validate-payment" {
		t.Fatalf("round 1 dispatch = %+v", dms)
	}
	dm := dms[0]
	var in map[string]any
	if err := json.Unmarshal(dm.Input, &in); err != nil || in["order_id"] != "ord-100" || in["region"] != "ap-southeast" {
		t.Fatalf("validate-payment input = %s (err %v)", dm.Input, err)
	}
	if _, err := h.accept(worker, dm); err != nil {
		t.Fatalf("accept: %v", err)
	}
	resp, err := h.succeed(worker, dm, "{\"paid\":true}")
	if err != nil || !resp.Accepted || resp.WorkflowStatus != execution.RunRunning {
		t.Fatalf("result round 1 = %+v err=%v", resp, err)
	}

	dms = h.dispatch()
	if len(dms) != 2 {
		t.Fatalf("round 2 dispatch count = %d, want 2", len(dms))
	}
	var reserveDM, invoiceDM events.DispatchMessage
	for _, d := range dms {
		switch d.TaskKey {
		case "reserve-inventory":
			reserveDM = d
		case "generate-invoice":
			invoiceDM = d
		default:
			t.Fatalf("unexpected task dispatched: %s", d.TaskKey)
		}
	}
	var reserveIn map[string]any
	if err := json.Unmarshal(reserveDM.Input, &reserveIn); err != nil {
		t.Fatalf("decode reserve input: %v", err)
	}
	payment, _ := reserveIn["payment"].(map[string]any)
	if payment["paid"] != true {
		t.Fatalf("reserve-inventory input missing payment output: %s", reserveDM.Input)
	}
	for _, d := range []events.DispatchMessage{reserveDM, invoiceDM} {
		if _, err := h.accept(worker, d); err != nil {
			t.Fatalf("accept %s: %v", d.TaskKey, err)
		}
	}
	resp, err = h.succeed(worker, invoiceDM, "{\"invoice_id\":\"inv-1\"}")
	if err != nil || resp.WorkflowStatus != execution.RunRunning {
		t.Fatalf("invoice result = %+v err=%v", resp, err)
	}
	resp, err = h.succeed(worker, reserveDM, "{\"reserved\":true}")
	if err != nil || resp.WorkflowStatus != execution.RunRunning {
		t.Fatalf("reserve result = %+v err=%v", resp, err)
	}

	dms = h.dispatch()
	if len(dms) != 1 || dms[0].TaskKey != "send-confirmation" {
		t.Fatalf("round 3 dispatch = %+v", dms)
	}
	var confirmIn map[string]any
	if err := json.Unmarshal(dms[0].Input, &confirmIn); err != nil {
		t.Fatalf("decode confirmation input: %v", err)
	}
	if confirmIn["inventory"] == nil || confirmIn["invoice"] == nil {
		t.Fatalf("confirmation input missing dependency outputs: %s", dms[0].Input)
	}
	if _, err := h.accept(worker, dms[0]); err != nil {
		t.Fatalf("accept confirmation: %v", err)
	}
	resp, err = h.succeed(worker, dms[0], "{\"notified\":true}")
	if err != nil || resp.WorkflowStatus != execution.RunCompleted {
		t.Fatalf("confirmation result = %+v err=%v", resp, err)
	}

	rd := h.run(runID)
	if rd.Run.Status != execution.RunCompleted || rd.Run.CompletedAt == nil {
		t.Fatalf("final run = %s completed_at=%v", rd.Run.Status, rd.Run.CompletedAt)
	}
	var out map[string]map[string]any
	if err := json.Unmarshal(rd.Run.Output, &out); err != nil {
		t.Fatalf("decode run output %s: %v", rd.Run.Output, err)
	}
	if out["validate-payment"]["paid"] != true || out["send-confirmation"]["notified"] != true {
		t.Fatalf("unexpected run output: %s", rd.Run.Output)
	}
	if rd.Summary.TotalTasks != 4 || rd.Summary.CompletedTasks != 4 {
		t.Fatalf("summary = %+v", rd.Summary)
	}
	for _, td := range rd.Tasks {
		if td.Status != execution.TaskCompleted || len(td.Attempts) != 1 || td.Attempts[0].Status != execution.AttemptSucceeded {
			t.Fatalf("task %s = %s attempts=%+v", td.TaskKey, td.Status, td.Attempts)
		}
	}
	logs, err := h.env.Engine.ListLogs(ctx, h.orgID, runID)
	if err != nil || len(logs) != 4 {
		t.Fatalf("logs = %d, err=%v", len(logs), err)
	}
	for _, l := range logs {
		if len(l.Lines) != 1 || l.Lines[0].Message == "" {
			t.Fatalf("task %s logs = %+v", l.TaskKey, l.Lines)
		}
	}
	evs, err := h.env.Engine.ListEvents(ctx, h.orgID, runID, 0, 500)
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	counts := map[string]int{}
	for _, e := range evs {
		counts[e.Type]++
	}
	if counts["workflow.started"] != 1 || counts["workflow.completed"] != 1 || counts["task.completed"] != 4 {
		t.Fatalf("event counts = %v", counts)
	}
	if err := h.sched.OutboxOnce(ctx); err != nil {
		t.Fatalf("OutboxOnce: %v", err)
	}
	var pending int
	if err := h.env.Pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&pending); err != nil || pending != 0 {
		t.Fatalf("pending outbox events = %d err=%v", pending, err)
	}
}

func TestRetryThenSuccess(t *testing.T) {
	h := newHarness(t, nil)
	wfID := h.register(retryTimingYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.flaky"}, 4)
	runID := h.startRun(wfID, "{}")

	dms := h.dispatch()
	if len(dms) != 1 || dms[0].AttemptNumber != 1 {
		t.Fatalf("first dispatch = %+v", dms)
	}
	first := dms[0]
	if _, err := h.accept(worker, first); err != nil {
		t.Fatalf("accept 1: %v", err)
	}
	resp, err := h.fail(worker, first, "TRANSIENT", true)
	if err != nil || !resp.RetryScheduled || resp.TaskStatus != execution.TaskRetryWait {
		t.Fatalf("failure result = %+v err=%v", resp, err)
	}
	if resp.NextRunAt == nil || resp.NextRunAt.Before(time.Now().Add(-2*time.Second)) || resp.NextRunAt.After(time.Now().Add(time.Minute)) {
		t.Fatalf("next_run_at should be shortly in the future, got %v", resp.NextRunAt)
	}
	if dms := h.dispatch(); len(dms) != 0 {
		t.Fatalf("task dispatched before backoff elapsed: %+v", dms)
	}
	time.Sleep(700 * time.Millisecond)
	dms = h.dispatch()
	if len(dms) != 1 || dms[0].AttemptNumber != 2 {
		t.Fatalf("second dispatch = %+v", dms)
	}
	second := dms[0]
	if second.AttemptID == first.AttemptID {
		t.Fatalf("retry reused attempt id")
	}
	if _, err := h.accept(worker, second); err != nil {
		t.Fatalf("accept 2: %v", err)
	}
	resp, err = h.succeed(worker, second, "{\"ok\":true}")
	if err != nil || resp.WorkflowStatus != execution.RunCompleted {
		t.Fatalf("success result = %+v err=%v", resp, err)
	}
	rd := h.run(runID)
	flaky := h.task(rd, "flaky")
	if flaky.Status != execution.TaskCompleted || flaky.AttemptCount != 2 || len(flaky.Attempts) != 2 {
		t.Fatalf("flaky task = %s attempts=%d rows=%d", flaky.Status, flaky.AttemptCount, len(flaky.Attempts))
	}
	if flaky.Attempts[0].Status != execution.AttemptFailed || flaky.Attempts[1].Status != execution.AttemptSucceeded {
		t.Fatalf("attempt statuses = %s, %s", flaky.Attempts[0].Status, flaky.Attempts[1].Status)
	}
}

func TestRetryExhaustionFailsRun(t *testing.T) {
	h := newHarness(t, nil)
	wfID := h.register(flakyYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.flaky"}, 4)
	runID := h.startRun(wfID, "{}")
	for i := 1; i <= 3; i++ {
		if i > 1 {
			time.Sleep(120 * time.Millisecond)
		}
		dms := h.dispatch()
		if len(dms) != 1 || dms[0].AttemptNumber != i {
			t.Fatalf("attempt %d dispatch = %+v", i, dms)
		}
		if _, err := h.accept(worker, dms[0]); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
		resp, err := h.fail(worker, dms[0], "TRANSIENT", true)
		if err != nil {
			t.Fatalf("fail %d: %v", i, err)
		}
		wantRetry := i < 3
		if resp.RetryScheduled != wantRetry {
			t.Fatalf("attempt %d retry_scheduled=%v want %v (%+v)", i, resp.RetryScheduled, wantRetry, resp)
		}
	}
	rd := h.run(runID)
	if rd.Run.Status != execution.RunFailed {
		t.Fatalf("run status = %s, want FAILED", rd.Run.Status)
	}
	flaky := h.task(rd, "flaky")
	if flaky.Status != execution.TaskFailed || flaky.AttemptCount != 3 {
		t.Fatalf("flaky = %s attempts=%d", flaky.Status, flaky.AttemptCount)
	}
	if flaky.Error == nil || !json.Valid(flaky.Error) {
		t.Fatalf("task error not recorded: %s", flaky.Error)
	}
}

func TestFailFastSkipsDependents(t *testing.T) {
	h := newHarness(t, nil)
	wfID := h.register(failFastYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.step", "test.boom"}, 8)
	runID := h.startRun(wfID, "{}")
	dms := h.dispatch()
	if len(dms) != 1 || dms[0].TaskKey != "first" {
		t.Fatalf("first dispatch = %+v", dms)
	}
	if _, err := h.accept(worker, dms[0]); err != nil {
		t.Fatalf("accept first: %v", err)
	}
	if _, err := h.succeed(worker, dms[0], "{}"); err != nil {
		t.Fatalf("succeed first: %v", err)
	}
	dms = h.dispatch()
	if len(dms) != 2 {
		t.Fatalf("expected boom and side dispatched, got %d", len(dms))
	}
	var boomDM, sideDM events.DispatchMessage
	for _, d := range dms {
		switch d.TaskKey {
		case "boom":
			boomDM = d
		case "side":
			sideDM = d
		}
	}
	if _, err := h.accept(worker, boomDM); err != nil {
		t.Fatalf("accept boom: %v", err)
	}
	if _, err := h.accept(worker, sideDM); err != nil {
		t.Fatalf("accept side: %v", err)
	}
	resp, err := h.fail(worker, boomDM, "CARD_DECLINED", false)
	if err != nil || !resp.Accepted || resp.WorkflowStatus != execution.RunFailed {
		t.Fatalf("boom failure = %+v err=%v", resp, err)
	}
	resp, err = h.succeed(worker, sideDM, "{\"side\":true}")
	if err != nil || resp.WorkflowStatus != execution.RunFailed {
		t.Fatalf("side success = %+v err=%v", resp, err)
	}
	rd := h.run(runID)
	if rd.Run.Status != execution.RunFailed {
		t.Fatalf("run status = %s", rd.Run.Status)
	}
	if boom := h.task(rd, "boom"); boom.Status != execution.TaskFailed {
		t.Fatalf("boom status = %s", boom.Status)
	}
	if side := h.task(rd, "side"); side.Status != execution.TaskCompleted {
		t.Fatalf("running side should settle truthfully as COMPLETED, got %s", side.Status)
	}
	after := h.task(rd, "after")
	if after.Status != execution.TaskSkipped && after.Status != execution.TaskCancelled {
		t.Fatalf("after status = %s, want SKIPPED or CANCELLED", after.Status)
	}
	if dms := h.dispatch(); len(dms) != 0 {
		t.Fatalf("tasks still dispatched after fail-fast: %+v", dms)
	}
}

func TestDuplicateAndStaleResults(t *testing.T) {
	h := newHarness(t, nil)
	wfID := h.register(flakyYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.flaky"}, 4)
	other := h.env.RegisterWorker(t, "w2", []string{"test.flaky"}, 4)
	runID := h.startRun(wfID, "{}")
	dms := h.dispatch()
	dm := dms[0]
	if _, err := h.accept(worker, dm); err != nil {
		t.Fatalf("accept: %v", err)
	}
	acc, err := h.accept(worker, dm)
	if err != nil || !acc.AlreadyAccepted {
		t.Fatalf("duplicate accept = %+v err=%v", acc, err)
	}
	if _, err := h.accept(other, dm); !errors.Is(err, execution.ErrAttemptNotLeased) {
		t.Fatalf("other worker accept err = %v, want ErrAttemptNotLeased", err)
	}
	bad := dm
	bad.LeaseToken = uuid.New()
	if _, err := h.succeed(worker, bad, "{}"); !errors.Is(err, execution.ErrStaleLease) {
		t.Fatalf("stale lease err = %v, want ErrStaleLease", err)
	}
	if _, err := h.succeed(other, dm, "{}"); !errors.Is(err, execution.ErrStaleLease) {
		t.Fatalf("other worker report err = %v, want ErrStaleLease", err)
	}
	first, err := h.succeed(worker, dm, "{\"value\":1}")
	if err != nil || !first.Accepted {
		t.Fatalf("first result = %+v err=%v", first, err)
	}
	dup, err := h.succeed(worker, dm, "{\"value\":1}")
	if err != nil || !dup.AlreadyRecorded || dup.Accepted {
		t.Fatalf("duplicate result = %+v err=%v", dup, err)
	}
	conflict, err := h.fail(worker, dm, "DIFFERENT", false)
	if err != nil || !conflict.Rejected {
		t.Fatalf("conflict result = %+v err=%v", conflict, err)
	}
	rd := h.run(runID)
	if rd.Run.Status != execution.RunCompleted {
		t.Fatalf("run status = %s", rd.Run.Status)
	}
	if len(h.task(rd, "flaky").Attempts) != 1 {
		t.Fatalf("duplicate result created extra attempt effects")
	}
}

func TestLeaseExpirySchedulesRetry(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	wfID := h.register(flakyYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.flaky"}, 4)
	runID := h.startRun(wfID, "{}")
	dms := h.dispatch()
	dm := dms[0]
	if _, err := h.accept(worker, dm); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if _, err := h.env.Pool.Exec(ctx, `UPDATE task_attempts SET lease_expires_at = now() - interval '1 second' WHERE id = $1`, dm.AttemptID); err != nil {
		t.Fatalf("backdate lease: %v", err)
	}
	n, err := h.env.Engine.ExpireAttempts(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("ExpireAttempts = %d, %v", n, err)
	}
	rd := h.run(runID)
	flaky := h.task(rd, "flaky")
	if flaky.Status != execution.TaskRetryWait || len(flaky.Attempts) != 1 || flaky.Attempts[0].Status != execution.AttemptLeaseExpired {
		t.Fatalf("after expiry: task=%s attempts=%+v", flaky.Status, flaky.Attempts)
	}
	lateResp, lateErr := h.succeed(worker, dm, "{\"late\":true}")
	if lateErr != nil {
		t.Fatalf("late report transport error: %v", lateErr)
	}
	if lateResp.Accepted || !lateResp.Rejected {
		t.Fatalf("late report for expired attempt should be rejected: %+v", lateResp)
	}
	time.Sleep(120 * time.Millisecond)
	dms = h.dispatch()
	if len(dms) != 1 || dms[0].AttemptNumber != 2 {
		t.Fatalf("retry dispatch = %+v", dms)
	}
	replacement := h.env.RegisterWorker(t, "w2", []string{"test.flaky"}, 4)
	if _, err := h.accept(replacement, dms[0]); err != nil {
		t.Fatalf("accept retry: %v", err)
	}
	if resp, err := h.succeed(replacement, dms[0], "{\"recovered\":true}"); err != nil || resp.WorkflowStatus != execution.RunCompleted {
		t.Fatalf("retry result = %+v err=%v", resp, err)
	}
	rd = h.run(runID)
	flaky = h.task(rd, "flaky")
	if flaky.Status != execution.TaskCompleted || len(flaky.Attempts) != 2 {
		t.Fatalf("final flaky = %s attempts=%d", flaky.Status, len(flaky.Attempts))
	}
	if flaky.Attempts[0].Status != execution.AttemptLeaseExpired || flaky.Attempts[1].Status != execution.AttemptSucceeded {
		t.Fatalf("attempt statuses = %s, %s", flaky.Attempts[0].Status, flaky.Attempts[1].Status)
	}
}

func TestTaskDeadlineConvertsResultToTimeout(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	wfID := h.register(flakyYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.flaky"}, 4)
	runID := h.startRun(wfID, "{}")
	dm := h.dispatch()[0]
	if _, err := h.accept(worker, dm); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if _, err := h.env.Pool.Exec(ctx, `UPDATE task_attempts SET deadline_at = now() - interval '1 second' WHERE id = $1`, dm.AttemptID); err != nil {
		t.Fatalf("backdate deadline: %v", err)
	}
	resp, err := h.succeed(worker, dm, "{\"too\":\"late\"}")
	if err != nil {
		t.Fatalf("late report: %v", err)
	}
	if !resp.Rejected || resp.Reason != "deadline_exceeded" || !resp.RetryScheduled {
		t.Fatalf("late result response = %+v", resp)
	}
	rd := h.run(runID)
	flaky := h.task(rd, "flaky")
	if flaky.Attempts[0].Status != execution.AttemptTimedOut {
		t.Fatalf("attempt status = %s, want TIMED_OUT", flaky.Attempts[0].Status)
	}
	if flaky.Status != execution.TaskRetryWait {
		t.Fatalf("task status = %s, want RETRY_WAIT", flaky.Status)
	}
	if len(flaky.Output) > 0 && string(flaky.Output) != "null" {
		t.Fatalf("late output recorded: %s", flaky.Output)
	}
	hb, err := h.env.Engine.Heartbeat(ctx, worker, []execution.LeaseRef{{AttemptID: dm.AttemptID, LeaseToken: dm.LeaseToken}})
	if err != nil || len(hb.Cancel) != 1 {
		t.Fatalf("heartbeat = %+v err=%v", hb, err)
	}
}

func TestCancelGraceAndFinalization(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.Scheduler.CancelGracePeriod = 120 * time.Millisecond })
	ctx := context.Background()
	wfID := h.register(flakyYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.flaky"}, 4)
	runID := h.startRun(wfID, "{}")
	dm := h.dispatch()[0]
	if _, err := h.accept(worker, dm); err != nil {
		t.Fatalf("accept: %v", err)
	}
	rd, err := h.env.Engine.RequestCancel(ctx, h.orgID, runID)
	if err != nil {
		t.Fatalf("RequestCancel: %v", err)
	}
	if rd.Run.Status != execution.RunCancelling || rd.Run.CancelReason == nil || *rd.Run.CancelReason != execution.CancelReasonUser {
		t.Fatalf("after cancel request: status=%s reason=%v", rd.Run.Status, rd.Run.CancelReason)
	}
	hb, err := h.env.Engine.Heartbeat(ctx, worker, []execution.LeaseRef{{AttemptID: dm.AttemptID, LeaseToken: dm.LeaseToken}})
	if err != nil || len(hb.Cancel) != 1 || hb.Cancel[0].AttemptID != dm.AttemptID {
		t.Fatalf("heartbeat after cancel = %+v err=%v", hb, err)
	}
	notes, err := h.env.Engine.PendingCancelNotifications(ctx, 10)
	if err != nil || len(notes) != 1 || notes[0].AttemptID != dm.AttemptID {
		t.Fatalf("cancel notifications = %+v err=%v", notes, err)
	}
	if _, err := h.env.Engine.FinalizeCancelling(ctx, 10); err != nil {
		t.Fatalf("FinalizeCancelling early: %v", err)
	}
	if cur := h.run(runID); cur.Run.Status != execution.RunCancelling {
		t.Fatalf("status before grace period = %s", cur.Run.Status)
	}
	time.Sleep(180 * time.Millisecond)
	if _, err := h.env.Engine.FinalizeCancelling(ctx, 10); err != nil {
		t.Fatalf("FinalizeCancelling: %v", err)
	}
	rd = h.run(runID)
	if rd.Run.Status != execution.RunCancelled {
		t.Fatalf("run status = %s, want CANCELLED", rd.Run.Status)
	}
	flaky := h.task(rd, "flaky")
	if flaky.Status != execution.TaskCancelled || flaky.Attempts[0].Status != execution.AttemptCancelled {
		t.Fatalf("cancelled task = %s attempt=%s", flaky.Status, flaky.Attempts[0].Status)
	}
	lateResp, lateErr := h.succeed(worker, dm, "{}")
	if lateErr != nil {
		t.Fatalf("late result after cancellation transport error: %v", lateErr)
	}
	if lateResp.Accepted || !lateResp.Rejected {
		t.Fatalf("late result after cancellation should be rejected: %+v", lateResp)
	}
}

func TestWorkflowDeadlineCancelsAsTimedOut(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.Scheduler.CancelGracePeriod = 100 * time.Millisecond })
	ctx := context.Background()
	wfID := h.register(flakyYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.flaky"}, 4)
	runID := h.startRun(wfID, "{}")
	dm := h.dispatch()[0]
	if _, err := h.accept(worker, dm); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if _, err := h.env.Pool.Exec(ctx, `UPDATE workflow_runs SET deadline_at = now() - interval '1 second' WHERE id = $1`, runID); err != nil {
		t.Fatalf("backdate workflow deadline: %v", err)
	}
	n, err := h.env.Engine.ExpireWorkflowDeadlines(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("ExpireWorkflowDeadlines = %d, %v", n, err)
	}
	rd := h.run(runID)
	if rd.Run.Status != execution.RunCancelling || rd.Run.CancelReason == nil || *rd.Run.CancelReason != execution.CancelReasonTimeout {
		t.Fatalf("status=%s reason=%v", rd.Run.Status, rd.Run.CancelReason)
	}
	time.Sleep(150 * time.Millisecond)
	if _, err := h.env.Engine.FinalizeCancelling(ctx, 10); err != nil {
		t.Fatalf("FinalizeCancelling: %v", err)
	}
	rd = h.run(runID)
	if rd.Run.Status != execution.RunTimedOut {
		t.Fatalf("run status = %s, want TIMED_OUT", rd.Run.Status)
	}
	flaky := h.task(rd, "flaky")
	if flaky.Status != execution.TaskCancelled && flaky.Status != execution.TaskTimedOut {
		t.Fatalf("task status = %s", flaky.Status)
	}
}

func TestConcurrencyLimitPreventsOverclaim(t *testing.T) {
	env := testutil.NewEnv(t, nil)
	h := &harness{t: t, env: env, sched: scheduler.New(env.Engine, env.Bus, env.Metrics, nil, env.Cfg.Scheduler), orgID: env.CreateOrg(t, "Tiny Org", 1)}
	wfID := h.register(fanoutYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.step"}, 4)
	runID := h.startRun(wfID, "{}")
	dms := h.dispatch()
	if len(dms) != 1 {
		t.Fatalf("org concurrency limit 1 dispatched %d tasks, want 1", len(dms))
	}
	other := "b"
	if dms[0].TaskKey == "b" {
		other = "a"
	}
	var otherID uuid.UUID
	if err := h.env.Pool.QueryRow(context.Background(), `SELECT id FROM task_runs WHERE workflow_run_id = $1 AND task_key = $2`, runID, other).Scan(&otherID); err != nil {
		t.Fatalf("find other task: %v", err)
	}
	out, err := h.env.Engine.TryClaimTask(context.Background(), otherID)
	if err != nil {
		t.Fatalf("TryClaimTask: %v", err)
	}
	if out.Claimed || out.Reason != "org_concurrency_limit" {
		t.Fatalf("second claim = %+v, want org_concurrency_limit", out)
	}
	if _, err := h.accept(worker, dms[0]); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if _, err := h.succeed(worker, dms[0], "{}"); err != nil {
		t.Fatalf("succeed: %v", err)
	}
	dms = h.dispatch()
	if len(dms) != 1 || dms[0].TaskKey != other {
		t.Fatalf("second dispatch = %+v, want task %s", dms, other)
	}
}

func TestWorkflowConcurrencyLimitPreventsOverclaim(t *testing.T) {
	h := newHarness(t, nil)
	wfID := h.register(workflowConcurrencyYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.step"}, 4)
	runA := h.startRun(wfID, "{}")
	runB := h.startRun(wfID, "{}")

	dms := h.dispatch()
	if len(dms) != 1 {
		t.Fatalf("workflow concurrency limit 1 dispatched %d tasks across two runs, want 1", len(dms))
	}
	first := dms[0]
	var otherRun, otherTaskID uuid.UUID
	if first.WorkflowRunID == runA {
		otherRun = runB
	} else {
		otherRun = runA
	}
	if err := h.env.Pool.QueryRow(context.Background(), `SELECT id FROM task_runs WHERE workflow_run_id = $1`, otherRun).Scan(&otherTaskID); err != nil {
		t.Fatalf("find task of the blocked run: %v", err)
	}
	out, err := h.env.Engine.TryClaimTask(context.Background(), otherTaskID)
	if err != nil {
		t.Fatalf("TryClaimTask: %v", err)
	}
	if out.Claimed || out.Reason != "workflow_concurrency_limit" {
		t.Fatalf("second claim = %+v, want workflow_concurrency_limit", out)
	}

	// Completing the in-flight task releases the workflow slot for the other run.
	if _, err := h.accept(worker, first); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if resp, err := h.succeed(worker, first, "{}"); err != nil || resp.WorkflowStatus != execution.RunCompleted {
		t.Fatalf("succeed first run = %+v err=%v", resp, err)
	}
	dms = h.dispatch()
	if len(dms) != 1 || dms[0].WorkflowRunID != otherRun || dms[0].TaskRunID != otherTaskID {
		t.Fatalf("second dispatch = %+v, want task %s of run %s", dms, otherTaskID, otherRun)
	}
	if _, err := h.accept(worker, dms[0]); err != nil {
		t.Fatalf("accept second: %v", err)
	}
	if resp, err := h.succeed(worker, dms[0], "{}"); err != nil || resp.WorkflowStatus != execution.RunCompleted {
		t.Fatalf("succeed second run = %+v err=%v", resp, err)
	}
	if h.run(otherRun).Run.Status != execution.RunCompleted {
		t.Fatalf("second run did not complete")
	}
}

func TestScheduleFiresAndAdvances(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	wfID := h.register(flakyYAML)
	sched, err := h.env.Engine.CreateSchedule(ctx, execution.CreateScheduleParams{
		OrganizationID: h.orgID, WorkflowID: wfID, Version: 1, Name: "every minute", Cron: "* * * * *", Timezone: "UTC",
		Input: json.RawMessage("{}"), Enabled: true,
	})
	if err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	if !sched.NextRunAt.After(time.Now()) {
		t.Fatalf("next_run_at not in future: %v", sched.NextRunAt)
	}
	if _, err := h.env.Pool.Exec(ctx, `UPDATE scheduled_workflows SET next_run_at = now() - interval '1 second' WHERE id = $1`, sched.ID); err != nil {
		t.Fatalf("make schedule due: %v", err)
	}
	n, err := h.env.Engine.ClaimDueSchedules(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("ClaimDueSchedules = %d, %v", n, err)
	}
	after, err := h.env.Engine.GetSchedule(ctx, h.orgID, sched.ID)
	if err != nil {
		t.Fatalf("GetSchedule: %v", err)
	}
	if after.LastWorkflowRunID == nil || !after.NextRunAt.After(time.Now()) || after.LastRunAt == nil {
		t.Fatalf("schedule not advanced: %+v", after)
	}
	n, err = h.env.Engine.ClaimDueSchedules(ctx, 10)
	if err != nil || n != 0 {
		t.Fatalf("second ClaimDueSchedules = %d, %v", n, err)
	}
	rd := h.run(*after.LastWorkflowRunID)
	if rd.Run.Status != execution.RunRunning {
		t.Fatalf("scheduled run status = %s, want RUNNING", rd.Run.Status)
	}
	if rd.Run.ScheduleID == nil || *rd.Run.ScheduleID != sched.ID {
		t.Fatalf("run schedule_id = %v", rd.Run.ScheduleID)
	}
	disabled := false
	if _, err := h.env.Engine.UpdateSchedule(ctx, h.orgID, sched.ID, execution.UpdateScheduleParams{Enabled: &disabled}); err != nil {
		t.Fatalf("disable schedule: %v", err)
	}
	if _, err := h.env.Pool.Exec(ctx, `UPDATE scheduled_workflows SET next_run_at = now() - interval '1 second' WHERE id = $1`, sched.ID); err != nil {
		t.Fatalf("make disabled schedule due: %v", err)
	}
	n, err = h.env.Engine.ClaimDueSchedules(ctx, 10)
	if err != nil || n != 0 {
		t.Fatalf("disabled schedule fired: %d, %v", n, err)
	}
}

func TestRetryRunResetsFailedTasks(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	wfID := h.register(failFastYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.step", "test.boom"}, 8)
	runID := h.startRun(wfID, "{}")
	dms := h.dispatch()
	if _, err := h.accept(worker, dms[0]); err != nil {
		t.Fatalf("accept: %v", err)
	}
	if _, err := h.succeed(worker, dms[0], "{}"); err != nil {
		t.Fatalf("succeed first: %v", err)
	}
	dms = h.dispatch()
	for _, d := range dms {
		if _, err := h.accept(worker, d); err != nil {
			t.Fatalf("accept %s: %v", d.TaskKey, err)
		}
	}
	for _, d := range dms {
		if d.TaskKey == "boom" {
			if _, err := h.fail(worker, d, "BOOM", false); err != nil {
				t.Fatalf("fail boom: %v", err)
			}
		} else {
			if _, err := h.succeed(worker, d, "{}"); err != nil {
				t.Fatalf("succeed side: %v", err)
			}
		}
	}
	rd := h.run(runID)
	if rd.Run.Status != execution.RunFailed {
		t.Fatalf("run status = %s, want FAILED", rd.Run.Status)
	}
	rr, err := h.env.Engine.RetryRun(ctx, h.orgID, runID)
	if err != nil {
		t.Fatalf("RetryRun: %v", err)
	}
	if rr.Run.Status != execution.RunRunning {
		t.Fatalf("after retry status = %s, want RUNNING", rr.Run.Status)
	}
	if first := h.task(rr, "first"); first.Status != execution.TaskCompleted {
		t.Fatalf("completed task should stay COMPLETED, got %s", first.Status)
	}
	if boom := h.task(rr, "boom"); boom.Status != execution.TaskReady {
		t.Fatalf("boom should be READY again, got %s", boom.Status)
	}
	dms = h.dispatch()
	if len(dms) != 1 || dms[0].TaskKey != "boom" || dms[0].AttemptNumber != 2 {
		t.Fatalf("post-retry dispatch = %+v", dms)
	}
}

func TestObjectStorageOffloadRoundTrip(t *testing.T) {
	h := newHarness(t, func(c *config.Config) { c.Storage.ThresholdBytes = 16 })
	ctx := context.Background()
	wfID := h.register(flakyYAML)
	worker := h.env.RegisterWorker(t, "w1", []string{"test.flaky"}, 4)
	runID := h.startRun(wfID, "{\"padding\":\"abcdefghijklmnopqrstuvwxyz\"}")
	dm := h.dispatch()[0]
	if dm.InputRef == nil {
		t.Fatalf("expected dispatch input to be offloaded (threshold 16, input %d bytes, input=%s)", len(dm.Input), dm.Input)
	}
	data, err := h.env.Store.Get(ctx, *dm.InputRef)
	if err != nil || len(data) == 0 {
		t.Fatalf("offloaded input data len=%d err=%v", len(data), err)
	}
	if _, err := h.accept(worker, dm); err != nil {
		t.Fatalf("accept: %v", err)
	}
	big := "{\"blob\":\"" + string(make([]byte, 64)) + "\"}"
	if _, err := h.succeed(worker, dm, big); err != nil {
		t.Fatalf("succeed with large output: %v", err)
	}
	rd := h.run(runID)
	if rd.Run.Status != execution.RunCompleted {
		t.Fatalf("run status = %s", rd.Run.Status)
	}
	td := h.task(rd, "flaky")
	if td.OutputRef == nil {
		t.Fatalf("expected task output to be offloaded, got inline %s", td.Output)
	}
	stored, err := h.env.Store.Get(ctx, *td.OutputRef)
	if err != nil || len(stored) != len(big) {
		t.Fatalf("stored task output len=%d want %d err=%v", len(stored), len(big), err)
	}
}
