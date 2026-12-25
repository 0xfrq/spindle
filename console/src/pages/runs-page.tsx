import { useEffect, useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { PageHeader } from "@/components/page-header";
import { StatusBadge } from "@/components/status-badge";
import { EmptyState, ErrorState, SkeletonRows } from "@/components/states";
import { Button } from "@/components/ui/button";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { useRuns, useWorkflows } from "@/lib/queries";
import { formatDateTime, formatTime, shortId, timeAgo } from "@/lib/utils";

const STATUSES = ["PENDING", "RUNNING", "COMPLETED", "FAILED", "CANCELLING", "CANCELLED", "TIMED_OUT"];
const ALL = "__all__";

export function RunsPage() {
  const [searchParams, setSearchParams] = useSearchParams();
  const workflowFilter = searchParams.get("workflow") ?? "";
  const statusFilter = searchParams.get("status") ?? "";
  const [cursors, setCursors] = useState<string[]>([]);
  const cursor = cursors.length > 0 ? cursors[cursors.length - 1] : "";
  const workflows = useWorkflows(100, "");
  const runs = useRuns({ workflowId: workflowFilter || undefined, status: statusFilter || undefined, limit: 25, cursor });

  useEffect(() => {
    setCursors([]);
  }, [workflowFilter, statusFilter]);

  const updateFilter = (key: string, value: string) => {
    const next = new URLSearchParams(searchParams);
    if (!value) next.delete(key);
    else next.set(key, value);
    setSearchParams(next, { replace: true });
  };

  const hasFilters = !!(workflowFilter || statusFilter);

  return (
    <div>
      <PageHeader title="Runs" description="Every workflow run in this organization, newest first. Select a run to follow its tasks, attempts, logs and event history." />

      <div className="mb-4 flex flex-col gap-3 sm:flex-row sm:flex-wrap sm:items-end">
        <div className="w-full space-y-1.5 sm:w-64">
          <Label htmlFor="filter-workflow">Workflow</Label>
          <Select value={workflowFilter || ALL} onValueChange={(v) => updateFilter("workflow", v === ALL ? "" : v)}>
            <SelectTrigger id="filter-workflow">
              <SelectValue placeholder="All workflows" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL}>All workflows</SelectItem>
              {(workflows.data?.items ?? []).map((wf) => (
                <SelectItem key={wf.id} value={wf.id}>
                  {wf.name}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <div className="w-full space-y-1.5 sm:w-52">
          <Label htmlFor="filter-status">Status</Label>
          <Select value={statusFilter || ALL} onValueChange={(v) => updateFilter("status", v === ALL ? "" : v)}>
            <SelectTrigger id="filter-status">
              <SelectValue placeholder="All statuses" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value={ALL}>All statuses</SelectItem>
              {STATUSES.map((s) => (
                <SelectItem key={s} value={s}>
                  {s}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        {hasFilters ? (
          <Button variant="ghost" size="sm" onClick={() => setSearchParams({}, { replace: true })}>
            Clear filters
          </Button>
        ) : null}
      </div>

      {runs.isError ? <ErrorState error={runs.error} onRetry={() => runs.refetch()} /> : null}
      {runs.isPending ? <SkeletonRows rows={6} /> : null}

      {runs.data ? (
        runs.data.items.length === 0 ? (
          <EmptyState
            title={hasFilters ? "No runs match these filters" : "No runs yet"}
            action={
              hasFilters ? (
                <Button variant="outline" size="sm" onClick={() => setSearchParams({}, { replace: true })}>
                  Clear filters
                </Button>
              ) : (
                <Button asChild size="sm">
                  <Link to="/workflows">Go to workflows</Link>
                </Button>
              )
            }
          >
            {hasFilters ? "Adjust the workflow or status filter to see more runs." : "Start a run from a workflow page or with the CLI."}
          </EmptyState>
        ) : (
          <div className="space-y-3">
            <div className="overflow-hidden rounded-lg border border-border bg-card">
              <div className="overflow-x-auto">
                <table className="w-full min-w-[820px] text-left text-sm">
                  <thead>
                    <tr className="border-b border-border text-xs text-muted-foreground">
                      <th className="px-4 py-2.5 font-medium">Run</th>
                      <th className="px-4 py-2.5 font-medium">Workflow</th>
                      <th className="px-4 py-2.5 font-medium">Status</th>
                      <th className="px-4 py-2.5 font-medium">Created</th>
                      <th className="px-4 py-2.5 font-medium">Started</th>
                      <th className="px-4 py-2.5 font-medium">Completed</th>
                      <th className="px-4 py-2.5 font-medium">Trigger</th>
                    </tr>
                  </thead>
                  <tbody>
                    {runs.data.items.map((r) => (
                      <tr key={r.id} className="border-b border-border/70 last:border-0 hover:bg-muted/40">
                        <td className="px-4 py-2.5">
                          <Link to={"/runs/" + r.id} className="mono-id inline-flex min-h-11 items-center text-primary underline-offset-2 hover:underline sm:min-h-0" title={r.id}>
                            {shortId(r.id, 12)}
                          </Link>
                        </td>
                        <td className="px-4 py-2.5">
                          <span className="font-medium">{r.workflow_name}</span> <span className="text-xs text-muted-foreground">v{r.workflow_version}</span>
                        </td>
                        <td className="px-4 py-2.5">
                          <StatusBadge status={r.status} />
                          {r.cancel_reason ? <span className="ml-1.5 text-[11px] text-muted-foreground">({r.cancel_reason})</span> : null}
                        </td>
                        <td className="tabular px-4 py-2.5 text-xs text-muted-foreground" title={formatDateTime(r.created_at)}>
                          {timeAgo(r.created_at)}
                        </td>
                        <td className="tabular px-4 py-2.5 text-xs text-muted-foreground">{formatTime(r.started_at)}</td>
                        <td className="tabular px-4 py-2.5 text-xs text-muted-foreground">{formatTime(r.completed_at)}</td>
                        <td className="px-4 py-2.5 text-xs text-muted-foreground">{r.schedule_id ? "Schedule" : "Manual"}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              {cursors.length > 0 ? (
                <Button variant="outline" size="sm" onClick={() => setCursors((c) => c.slice(0, -1))}>
                  Previous page
                </Button>
              ) : null}
              {runs.data.next_cursor ? (
                <Button variant="outline" size="sm" onClick={() => setCursors((c) => [...c, runs.data?.next_cursor ?? ""])}>
                  Next page
                </Button>
              ) : null}
            </div>
          </div>
        )
      ) : null}
    </div>
  );
}
