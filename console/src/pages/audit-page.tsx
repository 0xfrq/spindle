import { PageHeader } from "@/components/page-header";
import { EmptyState, ErrorState, SkeletonRows } from "@/components/states";
import { useAuditLogs, useMe } from "@/lib/queries";
import { formatDateTime, shortId } from "@/lib/utils";

export function AuditPage() {
  const me = useMe();
  const isAdmin = me.data?.role === "owner" || me.data?.role === "admin";
  const logs = useAuditLogs(!!isAdmin);

  if (me.isPending) return <SkeletonRows rows={4} />;
  if (!isAdmin) {
    return (
      <div>
        <PageHeader title="Audit log" />
        <EmptyState title="Administrators only">The audit log is available to members with the admin or owner role. Your role is {me.data?.role ?? "unknown"}.</EmptyState>
      </div>
    );
  }

  return (
    <div>
      <PageHeader title="Audit log" description="The one hundred newest recorded actions in this organization: sign-ins, workflow changes, run actions and schedule changes." />
      {logs.isError ? <ErrorState error={logs.error} onRetry={() => logs.refetch()} /> : null}
      {logs.isPending ? <SkeletonRows rows={6} /> : null}
      {logs.data ? (
        logs.data.items.length === 0 ? (
          <EmptyState title="No audit entries yet" />
        ) : (
          <div className="overflow-hidden rounded-lg border border-border bg-card">
            <div className="overflow-x-auto">
              <table className="w-full min-w-[880px] text-left text-sm">
                <thead>
                  <tr className="border-b border-border text-xs text-muted-foreground">
                    <th className="px-4 py-2.5 font-medium">Time</th>
                    <th className="px-4 py-2.5 font-medium">Action</th>
                    <th className="px-4 py-2.5 font-medium">Resource</th>
                    <th className="px-4 py-2.5 font-medium">Actor</th>
                    <th className="px-4 py-2.5 font-medium">IP</th>
                    <th className="px-4 py-2.5 font-medium">Metadata</th>
                  </tr>
                </thead>
                <tbody>
                  {logs.data.items.map((l) => (
                    <tr key={l.id} className="border-b border-border/70 last:border-0">
                      <td className="tabular whitespace-nowrap px-4 py-2.5 text-xs text-muted-foreground">{formatDateTime(l.created_at)}</td>
                      <td className="px-4 py-2.5 font-mono text-xs font-medium">{l.action}</td>
                      <td className="px-4 py-2.5 text-xs">
                        {l.resource_type}
                        {l.resource_id ? <span className="mono-id ml-1.5">{shortId(l.resource_id, 12)}</span> : null}
                      </td>
                      <td className="mono-id px-4 py-2.5" title={l.actor_id ?? undefined}>
                        {l.actor_id ? shortId(l.actor_id, 12) : "-"}
                      </td>
                      <td className="tabular px-4 py-2.5 text-xs text-muted-foreground">{l.ip || "-"}</td>
                      <td className="max-w-sm truncate px-4 py-2.5 font-mono text-[11px] text-muted-foreground" title={JSON.stringify(l.metadata)}>
                        {JSON.stringify(l.metadata)}
                      </td>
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
