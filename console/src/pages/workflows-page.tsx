import { useState } from "react";
import { Link, useNavigate } from "react-router-dom";
import { useForm } from "react-hook-form";
import { zodResolver } from "@hookform/resolvers/zod";
import { z } from "zod";
import { PageHeader } from "@/components/page-header";
import { StatusBadge } from "@/components/status-badge";
import { EmptyState, ErrorState, SkeletonRows } from "@/components/states";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogTrigger } from "@/components/ui/dialog";
import { Label } from "@/components/ui/label";
import { Textarea } from "@/components/ui/input";
import { ApiError } from "@/lib/api";
import { useCreateWorkflow, useWorkflows } from "@/lib/queries";
import { formatDateTime, timeAgo } from "@/lib/utils";

const EXAMPLE_YAML = `name: hello-world
version: 1
description: Greets a name with a short delay
timeout: 5m
parameters:
  - name: name
    type: string
    default: world
tasks:
  greet:
    type: core.echo
    timeout: 30s
    input:
      message: Hello
      to: {$ref: "input.name"}
  pause:
    type: core.delay
    depends_on: [greet]
    input: {duration_ms: 500}
`;

const schema = z.object({
  definition: z.string().trim().min(20, "Paste a workflow definition (YAML or JSON)"),
});
type FormValues = z.infer<typeof schema>;

function RegisterWorkflowDialog() {
  const [open, setOpen] = useState(false);
  const [serverError, setServerError] = useState<string | null>(null);
  const [issues, setIssues] = useState<string[]>([]);
  const navigate = useNavigate();
  const create = useCreateWorkflow();
  const form = useForm<FormValues>({ resolver: zodResolver(schema), defaultValues: { definition: "" } });

  const onSubmit = form.handleSubmit((values) => {
    setServerError(null);
    setIssues([]);
    create.mutate(values.definition, {
      onSuccess: (res) => {
        setOpen(false);
        form.reset();
        navigate("/workflows/" + res.workflow.id);
      },
      onError: (err) => {
        if (err instanceof ApiError) {
          setServerError(err.message);
          setIssues(err.issues.map((i) => (i.field ? i.field + ": " + i.message : i.message)));
        } else {
          setServerError(err instanceof Error ? err.message : "Could not register workflow");
        }
      },
    });
  });

  return (
    <Dialog
      open={open}
      onOpenChange={(next) => {
        setOpen(next);
        if (!next) {
          setServerError(null);
          setIssues([]);
        }
      }}
    >
      <DialogTrigger asChild>
        <Button>Register workflow</Button>
      </DialogTrigger>
      <DialogContent title="Register workflow" description="Each registration creates an immutable version 1. Later changes are added as new versions.">
        <form onSubmit={onSubmit} className="space-y-4" noValidate>
          <div className="flex items-center justify-between gap-2">
            <Label htmlFor="wf-definition">Definition (YAML or JSON)</Label>
            <Button type="button" variant="ghost" size="sm" onClick={() => form.setValue("definition", EXAMPLE_YAML, { shouldValidate: true })}>
              Insert example
            </Button>
          </div>
          <Textarea
            id="wf-definition"
            rows={14}
            className="font-mono text-xs"
            spellCheck={false}
            placeholder="name: my-workflow&#10;version: 1&#10;tasks: ..."
            {...form.register("definition")}
            aria-invalid={!!form.formState.errors.definition}
          />
          {form.formState.errors.definition ? <p className="text-xs text-red-800">{form.formState.errors.definition.message}</p> : null}
          {serverError ? (
            <div role="alert" className="rounded-md border border-red-300 bg-red-50 px-3 py-2 text-sm text-red-900">
              <p className="font-medium">{serverError}</p>
              {issues.length > 0 ? (
                <ul className="mt-1 list-disc space-y-0.5 pl-5 text-xs">
                  {issues.map((issue, idx) => (
                    <li key={idx}>{issue}</li>
                  ))}
                </ul>
              ) : null}
            </div>
          ) : null}
          <div className="flex flex-wrap justify-end gap-2">
            <Button type="button" variant="outline" onClick={() => setOpen(false)}>
              Cancel
            </Button>
            <Button type="submit" disabled={create.isPending}>
              {create.isPending ? "Validating..." : "Register version 1"}
            </Button>
          </div>
        </form>
      </DialogContent>
    </Dialog>
  );
}

export function WorkflowsPage() {
  const [cursors, setCursors] = useState<string[]>([]);
  const cursor = cursors.length > 0 ? cursors[cursors.length - 1] : "";
  const query = useWorkflows(50, cursor);

  return (
    <div>
      <PageHeader
        title="Workflows"
        description="Definitions are immutable by version. Runs pin the exact version they execute."
        actions={<RegisterWorkflowDialog />}
      />

      {query.isError ? <ErrorState error={query.error} onRetry={() => query.refetch()} /> : null}
      {query.isPending ? <SkeletonRows rows={6} /> : null}

      {query.data ? (
        query.data.items.length === 0 ? (
          <EmptyState title="No workflows registered">
            Register a YAML definition to create the first workflow. The built-in worker executes the demo task types such as core.echo,
            core.delay and core.flaky.
          </EmptyState>
        ) : (
          <div className="space-y-3">
            <div className="overflow-hidden rounded-lg border border-border bg-card">
              <div className="overflow-x-auto">
                <table className="w-full min-w-[820px] text-left text-sm">
                  <thead>
                    <tr className="border-b border-border text-xs text-muted-foreground">
                      <th className="px-4 py-2.5 font-medium">Name</th>
                      <th className="px-4 py-2.5 font-medium">Latest</th>
                      <th className="px-4 py-2.5 font-medium">Runs</th>
                      <th className="px-4 py-2.5 font-medium">Completed</th>
                      <th className="px-4 py-2.5 font-medium">Failed</th>
                      <th className="px-4 py-2.5 font-medium">Last run</th>
                      <th className="px-4 py-2.5 font-medium">Updated</th>
                    </tr>
                  </thead>
                  <tbody>
                    {query.data.items.map((wf) => (
                      <tr key={wf.id} className="border-b border-border/70 last:border-0 hover:bg-muted/40">
                        <td className="px-4 py-2.5">
                          <Link to={"/workflows/" + wf.id} className="inline-flex min-h-11 items-center font-medium text-primary underline-offset-2 hover:underline sm:min-h-0">
                            {wf.name}
                          </Link>
                          {wf.description ? <p className="mt-0.5 line-clamp-1 max-w-md text-xs text-muted-foreground">{wf.description}</p> : null}
                        </td>
                        <td className="tabular px-4 py-2.5">v{wf.latest_version} ({wf.version_count})</td>
                        <td className="tabular px-4 py-2.5">{wf.total_runs}</td>
                        <td className="tabular px-4 py-2.5">{wf.completed_runs}</td>
                        <td className="tabular px-4 py-2.5">{wf.failed_runs}</td>
                        <td className="px-4 py-2.5">
                          {wf.last_run_status ? (
                            <span className="flex items-center gap-2">
                              <StatusBadge status={wf.last_run_status} />
                              <span className="text-xs text-muted-foreground" title={formatDateTime(wf.last_run_at)}>
                                {timeAgo(wf.last_run_at)}
                              </span>
                            </span>
                          ) : (
                            <span className="text-xs text-muted-foreground">Never run</span>
                          )}
                        </td>
                        <td className="tabular px-4 py-2.5 text-xs text-muted-foreground" title={formatDateTime(wf.updated_at)}>
                          {timeAgo(wf.updated_at)}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
            {cursors.length > 0 ? (
              <div className="flex gap-2">
                <Button variant="outline" size="sm" onClick={() => setCursors((c) => c.slice(0, -1))}>
                  Previous page
                </Button>
                {query.data.next_cursor ? (
                  <Button variant="outline" size="sm" onClick={() => setCursors((c) => [...c, query.data?.next_cursor ?? ""])}>
                    Next page
                  </Button>
                ) : null}
              </div>
            ) : query.data.next_cursor ? (
              <Button variant="outline" size="sm" onClick={() => setCursors([query.data?.next_cursor ?? ""])}>
                Next page
              </Button>
            ) : null}
          </div>
        )
      ) : null}
    </div>
  );
}
