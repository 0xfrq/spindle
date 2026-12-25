import { Link, useParams } from "react-router-dom";
import { PageHeader } from "@/components/page-header";
import { StatusBadge } from "@/components/status-badge";
import { EmptyState, ErrorState, LoadingBlock, SkeletonRows } from "@/components/states";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { useWorker, useWorkerAttempts, useWorkers } from "@/lib/queries";
import { formatDateTime, shortId, timeAgo } from "@/lib/utils";

function WorkerDetail({ workerId }: { workerId: string }) {
  const worker = useWorker(workerId);
  const attempts = useWorkerAttempts(workerId);

  if (worker.isPending) return <LoadingBlock label="Loading worker" />;
  if (worker.isError) return <ErrorState title="Worker unavailable" error={worker.error} onRetry={() => worker.refetch()} />;
  const w = worker.data;

  return (
    <div className="space-y-4">
      <div>
        <Link to="/workers" className="inline-flex min-h-11 items-center text-sm text-muted-foreground underline-offset-2 hover:text-foreground hover:underline sm:min-h-0">
          Workers
        </Link>
        <span className="mx-1.5 text-muted-foreground" aria-hidden="true">
          /
        </span>
        <span className="font-mono text-sm">{w.name}</span>
      </div>

      <PageHeader
        title={w.name}
        description={"Worker " + w.id}
        actions={
          <ButtonLikeLink />
        }
      />

      <div className="grid gap-4 lg:grid-cols-[380px_1fr]">
        <Card>
          <CardHeader>
            <div className="flex items-center justify-between gap-2">
              <CardTitle>Registration</CardTitle>
              <StatusBadge status={w.status} />
            </div>
          </CardHeader>
          <CardContent className="space-y-2">
            <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5 text-sm">
              <dt className="text-muted-foreground">Hostname</dt>
              <dd className="font-mono text-xs">{w.hostname || "-"}</dd>
              <dt className="text-muted-foreground">Version</dt>
              <dd className="font-mono text-xs">{w.version || "-"}</dd>
              <dt className="text-muted-foreground">Active tasks</dt>
              <dd className="tabular text-xs">
                {w.active_tasks} / {w.max_concurrency}
              </dd>
              <dt className="text-muted-foreground">Last heartbeat</dt>
              <dd className="tabular text-xs" title={formatDateTime(w.last_heartbeat_at)}>
                {timeAgo(w.last_heartbeat_at)} ({formatDateTime(w.last_heartbeat_at)})
              </dd>
              <dt className="text-muted-foreground">Registered</dt>
              <dd className="tabular text-xs">{formatDateTime(w.created_at)}</dd>
              <dt className="text-muted-foreground">Stale</dt>
              <dd className="text-xs">{w.stale ? "Yes, heartbeat is older than the stale threshold" : "No"}</dd>
            </dl>
            <div className="pt-2">
              <p className="label-caps mb-1.5">Supported task types</p>
              <div className="flex flex-wrap gap-1.5">
                {w.supported_task_types.map((t) => (
                  <span key={t} className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[11px]">
                    {t}
                  </span>
                ))}
              </div>
            </div>
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Recent attempts</CardTitle>
            <p className="text-sm text-muted-foreground">The fifty newest task attempts assigned to this worker.</p>
          </CardHeader>
          <CardContent>
            {attempts.isPending ? <LoadingBlock label="Loading attempts" /> : null}
            {attempts.isError ? <ErrorState error={attempts.error} onRetry={() => attempts.refetch()} /> : null}
            {attempts.data && attempts.data.items.length === 0 ? <EmptyState title="No attempts yet">This worker has not accepted any task attempts.</EmptyState> : null}
            {attempts.data && attempts.data.items.length > 0 ? (
              <div className="-mx-5 overflow-x-auto px-5">
                <table className="w-full min-w-[680px] text-left text-sm">
                  <thead>
                    <tr className="border-b border-border text-xs text-muted-foreground">
                      <th className="py-2 pr-3 font-medium">Attempt</th>
                      <th className="py-2 pr-3 font-medium">Task</th>
                      <th className="py-2 pr-3 font-medium">Status</th>
                      <th className="py-2 pr-3 font-medium">#</th>
                      <th className="py-2 pr-3 font-medium">Run</th>
                      <th className="py-2 pr-3 font-medium">Started</th>
                      <th className="py-2 font-medium">Completed</th>
                    </tr>
                  </thead>
                  <tbody>
                    {attempts.data.items.map((a) => (
                      <tr key={a.attempt_id} className="border-b border-border/70 last:border-0">
                        <td className="mono-id py-2 pr-3" title={a.attempt_id}>
                          {shortId(a.attempt_id)}
                        </td>
                        <td className="py-2 pr-3">
                          <span className="font-medium">{a.workflow_name}</span>
                          <span className="block text-xs text-muted-foreground">{a.task_key} ({a.task_type})</span>
                        </td>
                        <td className="py-2 pr-3">
                          <StatusBadge status={a.status} />
                        </td>
                        <td className="tabular py-2 pr-3 text-xs">{a.attempt_number}</td>
                        <td className="py-2 pr-3">
                          <Link to={"/runs/" + a.workflow_run_id} className="mono-id inline-flex min-h-11 items-center text-primary underline-offset-2 hover:underline sm:min-h-0">
                            {shortId(a.workflow_run_id)}
                          </Link>
                        </td>
                        <td className="tabular py-2 pr-3 text-xs text-muted-foreground">{formatDateTime(a.started_at)}</td>
                        <td className="tabular py-2 text-xs text-muted-foreground">{formatDateTime(a.completed_at)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : null}
          </CardContent>
        </Card>
      </div>
    </div>
  );
}

function ButtonLikeLink() {
  return (
    <Link to="/workers" className="inline-flex h-11 items-center rounded-md border border-input bg-card px-4 text-sm font-medium hover:bg-muted sm:h-9">
      All workers
    </Link>
  );
}

export function WorkersPage() {
  const { workerId } = useParams<{ workerId?: string }>();
  const workers = useWorkers();

  if (workerId) return <WorkerDetail workerId={workerId} />;

  return (
    <div>
      <PageHeader
        title="Workers"
        description="Workers register over gRPC with a shared token, advertise task types and renew task leases through heartbeats. Lists refresh every five seconds."
      />

      {workers.isError ? <ErrorState error={workers.error} onRetry={() => workers.refetch()} /> : null}
      {workers.isPending ? <SkeletonRows rows={4} /> : null}

      {workers.data ? (
        workers.data.items.length === 0 ? (
          <EmptyState title="No workers registered">
            Start a worker with the gRPC address of the API and the shared worker token, for example: spindle-worker with
            SPINDLE_WORKER_GRPC_ADDR pointing at the API.
          </EmptyState>
        ) : (
          <div className="overflow-hidden rounded-lg border border-border bg-card">
            <div className="overflow-x-auto">
              <table className="w-full min-w-[860px] text-left text-sm">
                <thead>
                  <tr className="border-b border-border text-xs text-muted-foreground">
                    <th className="px-4 py-2.5 font-medium">Worker</th>
                    <th className="px-4 py-2.5 font-medium">Status</th>
                    <th className="px-4 py-2.5 font-medium">Active / capacity</th>
                    <th className="px-4 py-2.5 font-medium">Task types</th>
                    <th className="px-4 py-2.5 font-medium">Last heartbeat</th>
                    <th className="px-4 py-2.5 font-medium">Version</th>
                  </tr>
                </thead>
                <tbody>
                  {workers.data.items.map((w) => (
                    <tr key={w.id} className="border-b border-border/70 last:border-0 hover:bg-muted/40">
                      <td className="px-4 py-2.5">
                        <Link to={"/workers/" + w.id} className="inline-flex min-h-11 items-center font-medium text-primary underline-offset-2 hover:underline sm:min-h-0">
                          {w.name}
                        </Link>
                        <p className="mono-id mt-0.5" title={w.id}>
                          {shortId(w.id, 12)} · {w.hostname}
                        </p>
                      </td>
                      <td className="px-4 py-2.5">
                        <StatusBadge status={w.status} />
                      </td>
                      <td className="tabular px-4 py-2.5">
                        {w.active_tasks} / {w.max_concurrency}
                      </td>
                      <td className="px-4 py-2.5">
                        <div className="flex max-w-xs flex-wrap gap-1">
                          {w.supported_task_types.slice(0, 4).map((t) => (
                            <span key={t} className="rounded border border-border bg-muted px-1.5 py-0.5 font-mono text-[11px]">
                              {t}
                            </span>
                          ))}
                          {w.supported_task_types.length > 4 ? (
                            <span className="text-[11px] text-muted-foreground">+{w.supported_task_types.length - 4} more</span>
                          ) : null}
                        </div>
                      </td>
                      <td className="tabular px-4 py-2.5 text-xs text-muted-foreground" title={formatDateTime(w.last_heartbeat_at)}>
                        {timeAgo(w.last_heartbeat_at)}
                      </td>
                      <td className="px-4 py-2.5 font-mono text-xs text-muted-foreground">{w.version}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        )
      ) : null}
    </div>
  );
}
