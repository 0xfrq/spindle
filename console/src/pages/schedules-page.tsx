import { useState } from "react";
import { Link } from "react-router-dom";
import { useForm } from "react-hook-form";
import { zodResolver } from "@hookform/resolvers/zod";
import { z } from "zod";
import { PageHeader } from "@/components/page-header";
import { EnabledBadge } from "@/components/status-badge";
import { EmptyState, ErrorState, SkeletonRows } from "@/components/states";
import { Button } from "@/components/ui/button";
import { Dialog, DialogContent, DialogTrigger } from "@/components/ui/dialog";
import { Input, Textarea } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { ApiError } from "@/lib/api";
import { useCreateSchedule, useDeleteSchedule, useSchedules, useUpdateSchedule, useWorkflows } from "@/lib/queries";
import { formatDateTime, shortId, timeAgo } from "@/lib/utils";

const schema = z.object({
  workflow_id: z.string().min(1, "Choose a workflow"),
  name: z.string().max(120, "Use at most 120 characters").optional(),
  cron: z
    .string()
    .trim()
    .refine((v) => v.split(/\s+/).length === 5, "Enter a 5-field cron expression such as */5 * * * *"),
  timezone: z.string().trim().optional(),
  input: z.string().superRefine((val, ctx) => {
    if (!val.trim()) return;
    try {
      JSON.parse(val);
    } catch {
      ctx.addIssue({ code: z.ZodIssueCode.custom, message: "Input must be valid JSON" });
    }
  }),
});
type FormValues = z.infer<typeof schema>;

function CreateScheduleDialog() {
  const [open, setOpen] = useState(false);
  const [serverError, setServerError] = useState<string | null>(null);
  const [issues, setIssues] = useState<string[]>([]);
  const workflows = useWorkflows(100, "");
  const create = useCreateSchedule();
  const form = useForm<FormValues>({
    resolver: zodResolver(schema),
    defaultValues: { workflow_id: "", name: "", cron: "*/5 * * * *", timezone: "UTC", input: "{}" },
  });

  const onSubmit = form.handleSubmit((values) => {
    setServerError(null);
    setIssues([]);
    let parsedInput: unknown = {};
    try {
      parsedInput = values.input.trim() ? JSON.parse(values.input) : {};
    } catch {
      setServerError("Input must be valid JSON");
      return;
    }
    create.mutate(
      {
        workflow_id: values.workflow_id,
        name: values.name?.trim() || undefined,
        cron: values.cron.trim(),
        timezone: values.timezone?.trim() || "UTC",
        input: parsedInput,
        enabled: true,
      },
      {
        onSuccess: () => {
          setOpen(false);
          form.reset();
        },
        onError: (err) => {
          if (err instanceof ApiError) {
            setServerError(err.message);
            setIssues(err.issues.map((i) => (i.field ? i.field + ": " + i.message : i.message)));
          } else {
            setServerError(err instanceof Error ? err.message : "Could not create schedule");
          }
        },
      },
    );
  });

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button>Create schedule</Button>
      </DialogTrigger>
      <DialogContent title="Create schedule" description="Schedules use 5-field cron expressions in an IANA timezone and pin a workflow version. Missed slots are skipped, not replayed.">
        <form onSubmit={onSubmit} className="space-y-4" noValidate>
          <div className="space-y-1.5">
            <Label htmlFor="schedule-workflow">Workflow</Label>
            <Select value={form.watch("workflow_id")} onValueChange={(v) => form.setValue("workflow_id", v, { shouldValidate: true })}>
              <SelectTrigger id="schedule-workflow">
                <SelectValue placeholder="Select a workflow" />
              </SelectTrigger>
              <SelectContent>
                {(workflows.data?.items ?? []).map((wf) => (
                  <SelectItem key={wf.id} value={wf.id}>
                    {wf.name} (v{wf.latest_version})
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            {form.formState.errors.workflow_id ? <p className="text-xs text-red-800">{form.formState.errors.workflow_id.message}</p> : null}
          </div>
          <div className="grid gap-4 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label htmlFor="schedule-cron">Cron expression</Label>
              <Input id="schedule-cron" className="font-mono" placeholder="*/5 * * * *" {...form.register("cron")} />
              {form.formState.errors.cron ? <p className="text-xs text-red-800">{form.formState.errors.cron.message}</p> : null}
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="schedule-timezone">Timezone</Label>
              <Input id="schedule-timezone" placeholder="UTC" {...form.register("timezone")} />
            </div>
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="schedule-name">Name (optional)</Label>
            <Input id="schedule-name" placeholder="Every five minutes" {...form.register("name")} />
            {form.formState.errors.name ? <p className="text-xs text-red-800">{form.formState.errors.name.message}</p> : null}
          </div>
          <div className="space-y-1.5">
            <Label htmlFor="schedule-input">Input (JSON)</Label>
            <Textarea id="schedule-input" rows={5} className="font-mono text-xs" spellCheck={false} {...form.register("input")} />
            {form.formState.errors.input ? <p className="text-xs text-red-800">{form.formState.errors.input.message}</p> : null}
          </div>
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
              {create.isPending ? "Creating..." : "Create schedule"}
            </Button>
          </div>
        </form>
      </DialogContent>
    </Dialog>
  );
}

export function SchedulesPage() {
  const schedules = useSchedules();
  const update = useUpdateSchedule();
  const remove = useDeleteSchedule();
  const [confirmDelete, setConfirmDelete] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);

  const describe = (err: unknown) => (err instanceof ApiError ? err.message : err instanceof Error ? err.message : "Action failed");

  return (
    <div>
      <PageHeader
        title="Schedules"
        description="Cron schedules checked by the scheduler process. Each firing creates a run and advances the schedule atomically in one transaction."
        actions={<CreateScheduleDialog />}
      />

      {actionError ? (
        <div role="alert" className="mb-4 rounded-md border border-red-300 bg-red-50 px-3 py-2 text-sm text-red-900">
          {actionError}
        </div>
      ) : null}
      {schedules.isError ? <ErrorState error={schedules.error} onRetry={() => schedules.refetch()} /> : null}
      {schedules.isPending ? <SkeletonRows rows={4} /> : null}

      {schedules.data ? (
        schedules.data.items.length === 0 ? (
          <EmptyState title="No schedules configured">Create a schedule to launch a workflow automatically on a cron cadence.</EmptyState>
        ) : (
          <div className="overflow-hidden rounded-lg border border-border bg-card">
            <div className="overflow-x-auto">
              <table className="w-full min-w-[940px] text-left text-sm">
                <thead>
                  <tr className="border-b border-border text-xs text-muted-foreground">
                    <th className="px-4 py-2.5 font-medium">Schedule</th>
                    <th className="px-4 py-2.5 font-medium">Cron</th>
                    <th className="px-4 py-2.5 font-medium">Timezone</th>
                    <th className="px-4 py-2.5 font-medium">State</th>
                    <th className="px-4 py-2.5 font-medium">Next run</th>
                    <th className="px-4 py-2.5 font-medium">Last run</th>
                    <th className="px-4 py-2.5 font-medium">Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {schedules.data.items.map((s) => (
                    <tr key={s.id} className="border-b border-border/70 last:border-0">
                      <td className="px-4 py-2.5">
                        <p className="font-medium">{s.name || s.workflow_name}</p>
                        <p className="mt-0.5 text-xs text-muted-foreground">
                          <Link to={"/workflows/" + s.workflow_id} className="inline-flex min-h-11 items-center text-primary underline-offset-2 hover:underline sm:min-h-0">
                            {s.workflow_name}
                          </Link>{" "}
                          v{s.workflow_version}
                        </p>
                      </td>
                      <td className="px-4 py-2.5 font-mono text-xs">{s.cron}</td>
                      <td className="px-4 py-2.5 font-mono text-xs">{s.timezone}</td>
                      <td className="px-4 py-2.5">
                        <EnabledBadge enabled={s.enabled} />
                      </td>
                      <td className="tabular px-4 py-2.5 text-xs">
                        <span title={formatDateTime(s.next_run_at)}>{s.enabled ? timeAgo(s.next_run_at) : "-"}</span>
                      </td>
                      <td className="px-4 py-2.5 text-xs">
                        {s.last_workflow_run_id ? (
                          <Link to={"/runs/" + s.last_workflow_run_id} className="mono-id inline-flex min-h-11 items-center text-primary underline-offset-2 hover:underline sm:min-h-0">
                            {shortId(s.last_workflow_run_id)}
                          </Link>
                        ) : (
                          <span className="text-muted-foreground">Never</span>
                        )}
                      </td>
                      <td className="px-4 py-2.5">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <Button
                            variant="outline"
                            size="sm"
                            disabled={update.isPending}
                            onClick={() => {
                              setActionError(null);
                              update.mutate({ id: s.id, patch: { enabled: !s.enabled } }, { onError: (err) => setActionError(describe(err)) });
                            }}
                          >
                            {s.enabled ? "Pause" : "Resume"}
                          </Button>
                          {confirmDelete === s.id ? (
                            <>
                              <Button
                                variant="destructive"
                                size="sm"
                                disabled={remove.isPending}
                                onClick={() => {
                                  setActionError(null);
                                  remove.mutate(s.id, {
                                    onSuccess: () => setConfirmDelete(null),
                                    onError: (err) => setActionError(describe(err)),
                                  });
                                }}
                              >
                                {remove.isPending ? "Deleting..." : "Confirm delete"}
                              </Button>
                              <Button variant="ghost" size="sm" onClick={() => setConfirmDelete(null)}>
                                Keep
                              </Button>
                            </>
                          ) : (
                            <Button variant="ghost" size="sm" onClick={() => setConfirmDelete(s.id)}>
                              Delete
                            </Button>
                          )}
                        </div>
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
