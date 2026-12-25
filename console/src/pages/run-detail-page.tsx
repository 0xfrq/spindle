import { useEffect, useRef, useState } from "react";
import { Link, useParams } from "react-router-dom";
import { useQueryClient } from "@tanstack/react-query";
import { DagView, type DagTask } from "@/components/dag-view";
import { JsonBlock } from "@/components/json-block";
import { StatusBadge } from "@/components/status-badge";
import { EmptyState, ErrorState, LoadingBlock } from "@/components/states";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { ApiError } from "@/lib/api";
import { qk, useCancelRun, useEvents, useLogs, useRetryRun, useRun } from "@/lib/queries";
import { subscribeRunStream, type StreamEvent } from "@/lib/sse";
import type { Attempt, ExecutionEvent, RunDetail, TaskDetail } from "@/lib/types";
import { cn, formatDateTime, formatDuration, formatTime, prettyJSON, shortId } from "@/lib/utils";

const TERMINAL = ["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"];

function isTerminal(status: string) {
  return TERMINAL.includes(status);
}

function durationMs(start?: string | null, end?: string | null): number | null {
  if (!start) return null;
  const s = new Date(start).getTime();
  const e = end ? new Date(end).getTime() : Date.now();
  if (Number.isNaN(s) || Number.isNaN(e)) return null;
  return Math.max(0, e - s);
}

function FailureBox({ error, label }: { error: unknown; label?: string }) {
  if (!error) return null;
  const f = error as { code?: string; message?: string; task_key?: string; attempt_number?: number; worker_id?: string };
  if (!f.code && !f.message) {
    return <pre className="overflow-auto rounded-md border border-red-300 bg-red-50 px-3 py-2 font-mono text-xs text-red-900">{prettyJSON(error)}</pre>;
  }
  return (
    <div role="alert" className="rounded-md border border-red-300 bg-red-50 px-3 py-2 text-sm text-red-900">
      {label ? <p className="text-[11px] font-semibold uppercase tracking-wide">{label}</p> : null}
      <p className="font-mono text-xs font-semibold">{f.code}</p>
      <p className="mt-0.5 break-words">{f.message}</p>
      {f.task_key ? (
        <p className="mt-1 text-xs text-red-800">
          task {f.task_key}
          {f.attempt_number ? " · attempt " + f.attempt_number : ""}
          {f.worker_id ? " · worker " + shortId(f.worker_id) : ""}
        </p>
      ) : null}
    </div>
  );
}

function AttemptItem({ attempt }: { attempt: Attempt }) {
  const dur = durationMs(attempt.started_at, attempt.completed_at);
  return (
    <div className="rounded-md border border-border bg-paper p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-sm font-medium">
          Attempt #{attempt.attempt_number} <StatusBadge status={attempt.status} className="ml-1 align-middle" />
        </span>
        <span className="tabular text-xs text-muted-foreground">{dur !== null ? formatDuration(dur) : "-"}</span>
      </div>
      <dl className="mt-2 grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-xs">
        <dt className="text-muted-foreground">Worker</dt>
        <dd className="mono-id">{attempt.worker_id ? shortId(attempt.worker_id, 12) : "unassigned"}</dd>
        <dt className="text-muted-foreground">Started</dt>
        <dd className="tabular">{formatDateTime(attempt.started_at)}</dd>
        <dt className="text-muted-foreground">Completed</dt>
        <dd className="tabular">{formatDateTime(attempt.completed_at)}</dd>
        <dt className="text-muted-foreground">Logs</dt>
        <dd className="tabular">{attempt.log_count} lines</dd>
      </dl>
      {attempt.error ? (
        <div className="mt-2">
          <FailureBox error={attempt.error} />
        </div>
      ) : null}
      {attempt.output !== null && attempt.output !== undefined ? (
        <div className="mt-2">
          <JsonBlock label="Attempt output" value={attempt.output} maxHeight="max-h-48" defaultOpen={false} />
        </div>
      ) : null}
      {attempt.output_ref ? (
        <p className="mt-2 break-all text-xs text-muted-foreground">
          Large output stored in {attempt.output_ref.backend}: {attempt.output_ref.key} ({attempt.output_ref.size} bytes)
        </p>
      ) : null}
    </div>
  );
}

function TaskPanel({ task }: { task: TaskDetail }) {
  const attempts = task.attempts ?? [];
  return (
    <div className="space-y-4">
      <Card>
        <CardHeader>
          <div className="flex flex-wrap items-center justify-between gap-2">
            <CardTitle className="font-mono text-sm">{task.task_key}</CardTitle>
            <StatusBadge status={task.status} />
          </div>
          <p className="text-xs text-muted-foreground">{task.task_type}</p>
        </CardHeader>
        <CardContent className="space-y-3">
          <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5 text-sm">
            <dt className="text-muted-foreground">Queue</dt>
            <dd className="font-mono text-xs">{task.queue}</dd>
            <dt className="text-muted-foreground">Attempts</dt>
            <dd className="tabular text-xs">
              {task.attempt_count} of {task.max_attempts}
            </dd>
            <dt className="text-muted-foreground">Depends on</dt>
            <dd className="font-mono text-xs">{task.depends_on && task.depends_on.length > 0 ? task.depends_on.join(", ") : "none"}</dd>
            <dt className="text-muted-foreground">Next run</dt>
            <dd className="tabular text-xs">{formatDateTime(task.next_run_at)}</dd>
            <dt className="text-muted-foreground">Started</dt>
            <dd className="tabular text-xs">{formatDateTime(task.started_at)}</dd>
            <dt className="text-muted-foreground">Completed</dt>
            <dd className="tabular text-xs">{formatDateTime(task.completed_at)}</dd>
          </dl>
          {task.error ? <FailureBox error={task.error} label="Task error" /> : null}
          {task.output !== null && task.output !== undefined ? <JsonBlock label="Task output" value={task.output} maxHeight="max-h-72" /> : null}
          {task.output_ref ? (
            <p className="break-all text-xs text-muted-foreground">
              Output stored in {task.output_ref.backend}: {task.output_ref.key} ({task.output_ref.size} bytes, sha256 {task.output_ref.sha256.slice(0, 12)}...)
            </p>
          ) : null}
        </CardContent>
      </Card>

      <div>
        <h3 className="mb-2 text-sm font-semibold">Attempts</h3>
        {attempts.length === 0 ? (
          <p className="rounded-md border border-dashed border-border px-3 py-4 text-sm text-muted-foreground">This task has not been scheduled yet.</p>
        ) : (
          <div className="space-y-2">
            {attempts.map((a) => (
              <AttemptItem key={a.id} attempt={a} />
            ))}
          </div>
        )}
      </div>
    </div>
  );
}

function levelClass(level: string) {
  switch (level.toUpperCase()) {
    case "ERROR":
      return "text-red-800";
    case "WARN":
    case "WARNING":
      return "text-amber-800";
    case "DEBUG":
      return "text-muted-foreground";
    default:
      return "text-foreground";
  }
}

function RunDetailView({ rd }: { rd: RunDetail }) {
  const [selectedTask, setSelectedTask] = useState("");
  const tasks = rd.tasks ?? [];
  const preferred = tasks.find((t) => t.status === "RUNNING") ?? tasks.find((t) => t.status === "FAILED" || t.status === "TIMED_OUT") ?? tasks[0];
  const activeKey = selectedTask && tasks.some((t) => t.task_key === selectedTask) ? selectedTask : preferred?.task_key ?? "";
  const activeTask = tasks.find((t) => t.task_key === activeKey);
  const dagTasks: DagTask[] = tasks.map((t) => ({
    key: t.task_key,
    type: t.task_type,
    dependsOn: t.depends_on ?? [],
    status: t.status,
    meta: "attempts " + t.attempt_count + "/" + t.max_attempts,
  }));
  const totalAttempts = tasks.reduce((sum, t) => sum + t.attempt_count, 0);

  return (
    <>
      <div className="mb-5 grid grid-cols-2 gap-3 sm:grid-cols-3 xl:grid-cols-6">
        <div className="rounded-lg border border-border border-l-4 border-l-primary bg-card px-4 py-3">
          <p className="label-caps">Status</p>
          <div className="mt-1.5">
            <StatusBadge status={rd.run.status} />
            {rd.run.cancel_reason ? <p className="mt-1 text-xs text-muted-foreground">cancel reason: {rd.run.cancel_reason}</p> : null}
          </div>
        </div>
        <div className="rounded-lg border border-border bg-card px-4 py-3">
          <p className="label-caps">Duration</p>
          <p className="tabular mt-1 text-xl font-semibold">{formatDuration(durationMs(rd.run.started_at ?? rd.run.created_at, rd.run.completed_at))}</p>
        </div>
        <div className="rounded-lg border border-border bg-card px-4 py-3">
          <p className="label-caps">Tasks completed</p>
          <p className="tabular mt-1 text-xl font-semibold">
            {rd.summary.completed_tasks} <span className="text-base font-normal text-muted-foreground">/ {rd.summary.total_tasks}</span>
          </p>
          <p className="mt-1 text-xs text-muted-foreground">
            {rd.summary.failed_tasks} failed, {rd.summary.active_tasks} active
          </p>
        </div>
        <div className="rounded-lg border border-border bg-card px-4 py-3">
          <p className="label-caps">Attempts started</p>
          <p className="tabular mt-1 text-xl font-semibold">{totalAttempts}</p>
        </div>
        <div className="rounded-lg border border-border bg-card px-4 py-3">
          <p className="label-caps">Started</p>
          <p className="tabular mt-1 text-sm font-medium">{formatDateTime(rd.run.started_at)}</p>
          <p className="mt-1 text-xs text-muted-foreground">created {formatDateTime(rd.run.created_at)}</p>
        </div>
        <div className="rounded-lg border border-border bg-card px-4 py-3">
          <p className="label-caps">Completed</p>
          <p className="tabular mt-1 text-sm font-medium">{formatDateTime(rd.run.completed_at)}</p>
          {rd.run.deadline_at ? <p className="mt-1 text-xs text-muted-foreground">deadline {formatDateTime(rd.run.deadline_at)}</p> : null}
        </div>
      </div>

      {rd.run.error ? (
        <div className="mb-5">
          <FailureBox error={rd.run.error} label="Run error" />
        </div>
      ) : null}

      <Tabs defaultValue="tasks">
        <TabsList>
          <TabsTrigger value="tasks">Tasks and attempts</TabsTrigger>
          <TabsTrigger value="logs">Logs</TabsTrigger>
          <TabsTrigger value="events">Events</TabsTrigger>
          <TabsTrigger value="definition">Definition and I/O</TabsTrigger>
        </TabsList>

        <TabsContent value="tasks">
          <div className="grid gap-4 lg:grid-cols-[1fr_380px]">
            <div className="space-y-4">
              <DagView tasks={dagTasks} selectedKey={activeKey} onSelect={setSelectedTask} height={360} />
              <div className="grid gap-4 md:grid-cols-2">
                <JsonBlock label="Run input" value={rd.run.input} maxHeight="max-h-72" />
                <JsonBlock label="Run output" value={rd.run.output ?? null} maxHeight="max-h-72" />
              </div>
              {rd.run.input_ref ? (
                <p className="break-all text-xs text-muted-foreground">
                  Input stored in {rd.run.input_ref.backend}: {rd.run.input_ref.key} ({rd.run.input_ref.size} bytes)
                </p>
              ) : null}
              {rd.run.output_ref ? (
                <p className="break-all text-xs text-muted-foreground">
                  Output stored in {rd.run.output_ref.backend}: {rd.run.output_ref.key} ({rd.run.output_ref.size} bytes)
                </p>
              ) : null}
            </div>
            <div>{activeTask ? <TaskPanel task={activeTask} /> : <p className="text-sm text-muted-foreground">Select a task node to inspect it.</p>}</div>
          </div>
        </TabsContent>

        <TabsContent value="logs">
          <LogsTab runId={rd.run.id} status={rd.run.status} />
        </TabsContent>

        <TabsContent value="events">
          <EventsTab runId={rd.run.id} />
        </TabsContent>

        <TabsContent value="definition">
          <div className="space-y-4">
            {rd.definition ? (
              <DagView
                height={340}
                tasks={Object.entries(rd.definition.tasks).map(([key, t]) => ({ key, type: t.type, dependsOn: t.depends_on ?? [], meta: t.timeout }))}
              />
            ) : null}
            <JsonBlock label={"Workflow definition (v" + rd.workflow.version + ")"} value={rd.definition ?? null} maxHeight="max-h-[520px]" />
            <p className="text-xs text-muted-foreground">
              Run id <span className="mono-id">{rd.run.id}</span> · correlation <span className="mono-id">{rd.run.correlation_id}</span> · version id{" "}
              <span className="mono-id">{rd.run.workflow_version_id}</span>
            </p>
          </div>
        </TabsContent>
      </Tabs>
    </>
  );
}

function LogsTab({ runId, status }: { runId: string; status: string }) {
  const logs = useLogs(runId);
  if (logs.isPending) return <LoadingBlock label="Loading logs" />;
  if (logs.isError) return <ErrorState error={logs.error} onRetry={() => logs.refetch()} />;
  const items = logs.data?.items ?? [];
  if (items.length === 0) {
    return (
      <EmptyState title="No logs captured yet">
        {isTerminal(status) ? "No task attempts logged output for this run." : "Logs appear when a task attempt finishes and reports its result."}
      </EmptyState>
    );
  }
  return (
    <div className="space-y-4">
      {items.map((group) => (
        <div key={group.attempt_id} className="overflow-hidden rounded-lg border border-border bg-paper">
          <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border bg-card px-3 py-2">
            <span className="font-mono text-sm font-semibold">{group.task_key}</span>
            <span className="text-xs text-muted-foreground">attempt #{group.attempt_number}</span>
          </div>
          <div className="overflow-x-auto px-3 py-2">
            {group.lines.map((line, idx) => (
              <div key={idx} className="flex min-w-0 gap-3 whitespace-pre-wrap break-words py-0.5 font-mono text-xs leading-relaxed">
                <span className="tabular shrink-0 text-muted-foreground">{formatTime(line.ts)}</span>
                <span className={cn("w-10 shrink-0 font-semibold", levelClass(line.level))}>{line.level}</span>
                <span className="min-w-0">{line.message}</span>
              </div>
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}

function EventsTab({ runId }: { runId: string }) {
  const events = useEvents(runId);
  if (events.isPending) return <LoadingBlock label="Loading events" />;
  if (events.isError) return <ErrorState error={events.error} onRetry={() => events.refetch()} />;
  const items = events.data?.items ?? [];
  if (items.length === 0) return <EmptyState title="No events recorded yet" />;
  return (
    <ol className="relative ml-1 space-y-3 border-l border-border pl-5">
      {items.map((ev) => (
        <EventRow key={ev.id} ev={ev} />
      ))}
    </ol>
  );
}

function EventRow({ ev }: { ev: ExecutionEvent }) {
  const payload = ev.payload ?? {};
  const compact = JSON.stringify(payload);
  return (
    <li className="relative">
      <span className="absolute -left-[25px] top-1.5 size-2 rounded-full bg-primary" aria-hidden="true" />
      <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
        <span className="tabular text-xs text-muted-foreground" title={formatDateTime(ev.occurred_at)}>
          {formatTime(ev.occurred_at)}
        </span>
        <span className="font-mono text-xs font-semibold">{ev.type}</span>
        <span className="mono-id">#{ev.id}</span>
        {ev.task_run_id ? <span className="mono-id">task {shortId(ev.task_run_id)}</span> : null}
        {ev.attempt_id ? <span className="mono-id">attempt {shortId(ev.attempt_id)}</span> : null}
      </div>
      {compact && compact !== "{}" ? (
        <p className="mt-0.5 break-all font-mono text-[11px] leading-relaxed text-muted-foreground" title={compact}>
          {compact.length > 220 ? compact.slice(0, 217) + "..." : compact}
        </p>
      ) : null}
    </li>
  );
}

export function RunDetailPage() {
  const { runId = "" } = useParams<{ runId: string }>();
  const qc = useQueryClient();
  const runQuery = useRun(runId);
  const eventsQuery = useEvents(runId);
  const cancelRun = useCancelRun(runId);
  const retryRun = useRetryRun(runId);
  const [confirmCancel, setConfirmCancel] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);
  const [streamMode, setStreamMode] = useState<"idle" | "live" | "reconnecting">("idle");

  const runStatus = runQuery.data?.run.status;
  const terminal = runStatus ? isTerminal(runStatus) : false;
  const eventsLoaded = eventsQuery.isSuccess;
  const eventsRef = useRef(0);
  eventsRef.current = eventsQuery.data?.next_after ?? 0;

  // Follow the SSE stream while the run is live and refetch run/logs on events;
  // polling remains the fallback when the stream cannot connect.
  useEffect(() => {
    if (!runId || terminal || !eventsLoaded) return;
    setStreamMode("live");
    const refreshRun = () => {
      void qc.invalidateQueries({ queryKey: qk.run(runId) });
      void qc.invalidateQueries({ queryKey: ["runs"] });
    };
    const close = subscribeRunStream(runId, eventsRef.current, {
      onEvent: (ev: StreamEvent) => {
        if (ev.id) {
          const id = ev.id;
          qc.setQueryData(qk.events(runId), (old: { items: ExecutionEvent[]; next_after: number } | undefined) => {
            if (!old) return old;
            if (old.items.some((e) => e.id === id)) return old;
            const item: ExecutionEvent = {
              id,
              workflow_run_id: ev.workflow_run_id ?? runId,
              task_run_id: ev.task_run_id ?? null,
              attempt_id: ev.attempt_id ?? null,
              type: ev.type,
              payload: ev.payload ?? {},
              occurred_at: ev.occurred_at ?? new Date().toISOString(),
            };
            return { items: [...old.items, item], next_after: Math.max(old.next_after, id) };
          });
        }
        if (ev.type.startsWith("task.") || ev.type.startsWith("workflow.")) {
          refreshRun();
        }
        if (["task.completed", "task.failed", "task.timed_out", "task.cancelled", "task.retry_scheduled"].includes(ev.type)) {
          void qc.invalidateQueries({ queryKey: qk.logs(runId) });
        }
      },
      onEnd: () => {
        setStreamMode("idle");
        void qc.invalidateQueries({ queryKey: qk.run(runId) });
        void qc.invalidateQueries({ queryKey: qk.events(runId) });
        void qc.invalidateQueries({ queryKey: qk.logs(runId) });
        void qc.invalidateQueries({ queryKey: ["runs"] });
      },
      onError: () => {
        setStreamMode("reconnecting");
      },
    });
    return () => {
      close();
      setStreamMode("idle");
    };
  }, [runId, terminal, eventsLoaded, qc]);

  // A fast run can turn terminal between SSE polls; refetch the final events and logs.
  useEffect(() => {
    if (!runId || !terminal) return;
    void qc.invalidateQueries({ queryKey: qk.events(runId) });
    void qc.invalidateQueries({ queryKey: qk.logs(runId) });
  }, [runId, terminal, qc]);

  const refreshAll = () => {
    void runQuery.refetch();
    void eventsQuery.refetch();
    void qc.invalidateQueries({ queryKey: qk.logs(runId) });
  };

  const onCancel = () => {
    setActionError(null);
    cancelRun.mutate(undefined, {
      onSuccess: () => {
        setConfirmCancel(false);
        void qc.invalidateQueries({ queryKey: qk.events(runId) });
      },
      onError: (err) => setActionError(err instanceof ApiError ? err.message : err instanceof Error ? err.message : "Could not cancel run"),
    });
  };

  const onRetry = () => {
    setActionError(null);
    retryRun.mutate(undefined, {
      onSuccess: () => {
        void qc.invalidateQueries({ queryKey: qk.events(runId) });
      },
      onError: (err) => setActionError(err instanceof ApiError ? err.message : err instanceof Error ? err.message : "Could not retry run"),
    });
  };

  if (runQuery.isPending) return <LoadingBlock label="Loading run" />;
  if (runQuery.isError) {
    return (
      <div>
        <div className="mb-4">
          <Button variant="outline" size="sm" asChild>
            <Link to="/runs">Back to runs</Link>
          </Button>
        </div>
        <ErrorState title="Run unavailable" error={runQuery.error} onRetry={() => runQuery.refetch()} />
      </div>
    );
  }

  const rd = runQuery.data;
  const canCancel = rd.run.status === "PENDING" || rd.run.status === "RUNNING";
  const canRetry = rd.run.status === "FAILED" || rd.run.status === "TIMED_OUT";

  return (
    <div>
      <div className="mb-2">
        <Link to="/runs" className="inline-flex min-h-11 items-center text-sm text-muted-foreground underline-offset-2 hover:text-foreground hover:underline sm:min-h-0">
          Runs
        </Link>
        <span className="mx-1.5 text-muted-foreground" aria-hidden="true">
          /
        </span>
        <span className="mono-id">{rd.run.id}</span>
      </div>

      <div className="mb-5 flex flex-col gap-3 sm:flex-row sm:items-end sm:justify-between">
        <div className="min-w-0">
          <h1 className="text-xl font-semibold tracking-tight sm:text-2xl">
            <Link to={"/workflows/" + rd.workflow.id} className="inline-flex min-h-11 items-center underline-offset-4 hover:underline sm:min-h-0">
              {rd.run.workflow_name}
            </Link>{" "}
            <span className="text-base font-normal text-muted-foreground">v{rd.run.workflow_version}</span>
          </h1>
          <p className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
            <span>
              {streamMode === "live" ? "Live updates connected" : terminal ? "Run finished" : streamMode === "reconnecting" ? "Stream reconnecting, polling as fallback" : "Connecting stream"}
            </span>
            {rd.run.schedule_id ? <span>Triggered by schedule {shortId(rd.run.schedule_id)}</span> : null}
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button variant="outline" size="sm" onClick={refreshAll}>
            Refresh
          </Button>
          {canRetry ? (
            <Button size="sm" onClick={onRetry} disabled={retryRun.isPending}>
              {retryRun.isPending ? "Retrying..." : "Retry failed tasks"}
            </Button>
          ) : null}
          {canCancel && !confirmCancel ? (
            <Button variant="destructive" size="sm" onClick={() => setConfirmCancel(true)}>
              Cancel run
            </Button>
          ) : null}
          {canCancel && confirmCancel ? (
            <>
              <Button variant="destructive" size="sm" onClick={onCancel} disabled={cancelRun.isPending}>
                {cancelRun.isPending ? "Cancelling..." : "Confirm cancel"}
              </Button>
              <Button variant="outline" size="sm" onClick={() => setConfirmCancel(false)} disabled={cancelRun.isPending}>
                Keep running
              </Button>
            </>
          ) : null}
        </div>
      </div>

      {actionError ? (
        <div role="alert" className="mb-4 rounded-md border border-red-300 bg-red-50 px-3 py-2 text-sm text-red-900">
          {actionError}
        </div>
      ) : null}

      <RunDetailView key={rd.run.id} rd={rd} />
    </div>
  );
}
