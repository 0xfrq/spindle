import { Link } from "react-router-dom";
import { PageHeader } from "@/components/page-header";
import { StatusBadge } from "@/components/status-badge";
import { EmptyState, ErrorState, SkeletonRows } from "@/components/states";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { useMe, useOverview } from "@/lib/queries";
import { formatDateTime, formatPercent, formatTime, shortId, timeAgo } from "@/lib/utils";

function Stat({ label, value, hint, emphasis = false }: { label: string; value: string; hint?: string; emphasis?: boolean }) {
  return (
    <div className={"rounded-lg border border-border bg-card " + (emphasis ? "border-l-4 border-l-primary px-5 py-4" : "px-4 py-3")}>
      <p className="label-caps">{label}</p>
      <p className={"tabular mt-1 font-semibold leading-none " + (emphasis ? "text-3xl" : "text-2xl")}>{value}</p>
      {hint ? <p className="mt-1.5 text-xs text-muted-foreground">{hint}</p> : null}
    </div>
  );
}

export function OverviewPage() {
  const me = useMe();
  const overview = useOverview();

  return (
    <div>
      <PageHeader
        title="Overview"
        description={me.data ? "Live state of runs, workers and queues in " + me.data.organization.name + "." : "Live state of runs, workers and queues."}
        actions={
          <>
            <Button variant="outline" asChild>
              <Link to="/workflows">Workflows</Link>
            </Button>
            <Button asChild>
              <Link to="/runs">All runs</Link>
            </Button>
          </>
        }
      />

      {overview.isError ? <ErrorState error={overview.error} onRetry={() => overview.refetch()} /> : null}
      {overview.isPending ? <SkeletonRows rows={6} /> : null}

      {overview.data ? (
        <div className="space-y-6">
          <div className="space-y-3">
            <div className="grid gap-3 sm:grid-cols-2">
              <Stat emphasis label="Active runs" value={String(overview.data.active_runs)} hint={overview.data.runs_24h + " runs in the last 24h"} />
              <Stat
                emphasis
                label="Workers online"
                value={overview.data.workers.online + " / " + overview.data.workers.total}
                hint={overview.data.workers.active_tasks + " active of " + overview.data.workers.capacity + " slots"}
              />
            </div>
            <div className="grid grid-cols-2 gap-3 md:grid-cols-4">
              <Stat label="Completed 24h" value={String(overview.data.completed_runs_24h)} hint={overview.data.failed_runs_24h + " failed or timed out"} />
              <Stat label="Success rate 24h" value={formatPercent(overview.data.success_rate_24h)} hint="Completed / finished runs" />
              <Stat
                label="Queue ready"
                value={String(overview.data.queue.ready_tasks)}
                hint={
                  overview.data.queue.due_tasks +
                  " due now, " +
                  overview.data.queue.in_flight_tasks +
                  " in flight" +
                  (overview.data.queue.oldest_ready_age_seconds !== null ? ", oldest " + Math.round(overview.data.queue.oldest_ready_age_seconds) + "s" : "")
                }
              />
              <Stat
                label="Workflows"
                value={String(overview.data.workflows_total)}
                hint={overview.data.workflows_created_24h + " new, " + overview.data.schedules_enabled + " schedules enabled, " + overview.data.queue.pending_outbox + " outbox pending"}
              />
            </div>
          </div>

          <Card>
            <CardHeader className="flex-row items-center justify-between gap-2">
              <div>
                <CardTitle>Recent runs</CardTitle>
                <CardDescription>The eight newest runs in this organization.</CardDescription>
              </div>
              <Button variant="ghost" size="sm" asChild>
                <Link to="/runs">Open runs</Link>
              </Button>
            </CardHeader>
            <CardContent>
              {overview.data.recent_runs.length === 0 ? (
                <EmptyState
                  title="No runs yet"
                  action={
                    <Button asChild size="sm">
                      <Link to="/workflows">Choose a workflow to run</Link>
                    </Button>
                  }
                >
                  Start a run from a workflow page or with the CLI: spindle run &lt;workflow&gt; --input '&#123;&#125;'.
                </EmptyState>
              ) : (
                <div className="-mx-5 overflow-x-auto px-5">
                  <table className="w-full min-w-[640px] text-left text-sm">
                    <thead>
                      <tr className="border-b border-border text-xs text-muted-foreground">
                        <th className="py-2 pr-3 font-medium">Run</th>
                        <th className="py-2 pr-3 font-medium">Workflow</th>
                        <th className="py-2 pr-3 font-medium">Status</th>
                        <th className="py-2 pr-3 font-medium">Created</th>
                        <th className="py-2 pr-3 font-medium">Started</th>
                        <th className="py-2 font-medium">Completed</th>
                      </tr>
                    </thead>
                    <tbody>
                      {overview.data.recent_runs.map((r) => (
                        <tr key={r.id} className="border-b border-border/70 last:border-0">
                          <td className="py-2 pr-3">
                            <Link
                              to={"/runs/" + r.id}
                              className="mono-id inline-flex min-h-11 items-center text-primary underline-offset-2 hover:underline sm:min-h-0"
                              title={r.id}
                            >
                              {shortId(r.id)}
                            </Link>
                          </td>
                          <td className="py-2 pr-3">
                            <span className="font-medium">{r.workflow_name}</span> <span className="text-xs text-muted-foreground">v{r.workflow_version}</span>
                          </td>
                          <td className="py-2 pr-3">
                            <StatusBadge status={r.status} />
                          </td>
                          <td className="tabular py-2 pr-3 text-xs text-muted-foreground" title={formatDateTime(r.created_at)}>
                            {timeAgo(r.created_at)}
                          </td>
                          <td className="tabular py-2 pr-3 text-xs text-muted-foreground">{formatTime(r.started_at)}</td>
                          <td className="tabular py-2 text-xs text-muted-foreground">{formatTime(r.completed_at)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              )}
            </CardContent>
          </Card>

          <div className="grid gap-4 md:grid-cols-2">
            <Card>
              <CardHeader>
                <CardTitle>Workers</CardTitle>
                <CardDescription>Registration and heartbeat health reported by the control plane.</CardDescription>
              </CardHeader>
              <CardContent className="space-y-2 text-sm">
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Online</span>
                  <span className="tabular font-medium">{overview.data.workers.online}</span>
                </div>
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Draining</span>
                  <span className="tabular font-medium">{overview.data.workers.draining}</span>
                </div>
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Stale heartbeat</span>
                  <span className="tabular font-medium">{overview.data.workers.stale}</span>
                </div>
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Offline</span>
                  <span className="tabular font-medium">{overview.data.workers.offline}</span>
                </div>
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Capacity</span>
                  <span className="tabular font-medium">
                    {overview.data.workers.active_tasks} / {overview.data.workers.capacity}
                  </span>
                </div>
                <div className="pt-1">
                  <Button variant="outline" size="sm" asChild>
                    <Link to="/workers">Inspect workers</Link>
                  </Button>
                </div>
              </CardContent>
            </Card>

            <Card>
              <CardHeader>
                <CardTitle>Queue and outbox</CardTitle>
                <CardDescription>Work waiting for dispatch, counted from PostgreSQL.</CardDescription>
              </CardHeader>
              <CardContent className="space-y-2 text-sm">
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Ready or waiting tasks</span>
                  <span className="tabular font-medium">{overview.data.queue.ready_tasks}</span>
                </div>
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Due now</span>
                  <span className="tabular font-medium">{overview.data.queue.due_tasks}</span>
                </div>
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">In flight</span>
                  <span className="tabular font-medium">{overview.data.queue.in_flight_tasks}</span>
                </div>
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Oldest ready task age</span>
                  <span className="tabular font-medium">
                    {overview.data.queue.oldest_ready_age_seconds === null ? "-" : Math.round(overview.data.queue.oldest_ready_age_seconds) + "s"}
                  </span>
                </div>
                <div className="flex justify-between gap-4">
                  <span className="text-muted-foreground">Pending outbox events</span>
                  <span className="tabular font-medium">{overview.data.queue.pending_outbox}</span>
                </div>
              </CardContent>
            </Card>
          </div>
        </div>
      ) : null}
    </div>
  );
}
