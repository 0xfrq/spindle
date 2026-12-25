import { useEffect, useMemo, useState } from "react";
import { Link, useNavigate, useParams } from "react-router-dom";
import { useForm } from "react-hook-form";
import { zodResolver } from "@hookform/resolvers/zod";
import { z } from "zod";
import { DagView, type DagTask } from "@/components/dag-view";
import { JsonBlock } from "@/components/json-block";
import { PageHeader } from "@/components/page-header";
import { EmptyState, ErrorState, LoadingBlock } from "@/components/states";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Dialog, DialogContent } from "@/components/ui/dialog";
import { Textarea } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { ApiError } from "@/lib/api";
import { useAddVersion, useCreateRun, useVersion, useVersions, useWorkflow } from "@/lib/queries";
import type { WorkflowDefinition } from "@/lib/types";
import { formatDateTime, prettyJSON } from "@/lib/utils";

function tasksFromDefinition(def: WorkflowDefinition | undefined): DagTask[] {
  if (!def?.tasks) return [];
  return Object.entries(def.tasks).map(([key, task]) => ({
    key,
    type: task.type,
    dependsOn: task.depends_on ?? [],
    meta: task.timeout + " timeout, " + task.retry.max_attempts + " attempt" + (task.retry.max_attempts === 1 ? "" : "s"),
  }));
}

function TaskInspector({ definition, taskKey }: { definition: WorkflowDefinition; taskKey: string }) {
  const task = definition.tasks[taskKey];
  if (!task) return null;
  return (
    <Card>
      <CardHeader>
        <CardTitle className="font-mono text-sm">{taskKey}</CardTitle>
        <p className="text-xs text-muted-foreground">{task.type}</p>
      </CardHeader>
      <CardContent className="space-y-3 text-sm">
        <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1.5 text-sm">
          <dt className="text-muted-foreground">Queue</dt>
          <dd className="font-mono text-xs">{task.queue}</dd>
          <dt className="text-muted-foreground">Timeout</dt>
          <dd className="font-mono text-xs">{task.timeout}</dd>
          <dt className="text-muted-foreground">Depends on</dt>
          <dd className="font-mono text-xs">{task.depends_on.length > 0 ? task.depends_on.join(", ") : "none"}</dd>
          <dt className="text-muted-foreground">Max attempts</dt>
          <dd className="tabular text-xs">{task.retry.max_attempts}</dd>
          <dt className="text-muted-foreground">Backoff</dt>
          <dd className="tabular text-xs">
            {task.retry.initial_delay} to {task.retry.max_delay}, x{task.retry.multiplier}
            {task.retry.jitter ? ", jitter" : ""}
          </dd>
        </dl>
        <JsonBlock label="Input mapping" value={task.input ?? null} maxHeight="max-h-64" />
      </CardContent>
    </Card>
  );
}

const runSchema = z.object({
  version: z.string().min(1, "Choose a version"),
  input: z.string().superRefine((val, ctx) => {
    if (!val.trim()) return;
    try {
      JSON.parse(val);
    } catch {
      ctx.addIssue({ code: z.ZodIssueCode.custom, message: "Input must be valid JSON" });
    }
  }),
});

const versionSchema = z.object({
  definition: z.string().trim().min(20, "Paste the complete workflow definition"),
});

export function WorkflowDetailPage() {
  const { workflowId } = useParams<{ workflowId: string }>();
  const navigate = useNavigate();
  const workflow = useWorkflow(workflowId);
  const versions = useVersions(workflowId);
  const [selectedVersion, setSelectedVersion] = useState<string>("");
  const [selectedTask, setSelectedTask] = useState<string>("");
  const [activeTab, setActiveTab] = useState("graph");
  const [runOpen, setRunOpen] = useState(false);
  const [versionOpen, setVersionOpen] = useState(false);
  const [runError, setRunError] = useState<string | null>(null);
  const [runIssues, setRunIssues] = useState<string[]>([]);
  const [versionError, setVersionError] = useState<string | null>(null);
  const [versionIssues, setVersionIssues] = useState<string[]>([]);

  useEffect(() => {
    if (!selectedVersion && workflow.data) {
      setSelectedVersion(String(workflow.data.latest_version));
    }
  }, [selectedVersion, workflow.data]);

  const version = useVersion(workflowId, selectedVersion || undefined);
  const createRun = useCreateRun();
  const addVersion = useAddVersion(workflowId);

  const runForm = useForm<z.infer<typeof runSchema>>({
    resolver: zodResolver(runSchema),
    defaultValues: { version: selectedVersion || "1", input: "{}" },
  });
  const versionForm = useForm<z.infer<typeof versionSchema>>({
    resolver: zodResolver(versionSchema),
    defaultValues: { definition: "" },
  });

  const dagTasks = useMemo(() => tasksFromDefinition(version.data?.definition), [version.data]);
  const selectedTaskDef = selectedTask || (dagTasks.length > 0 ? dagTasks[0].key : "");

  const openRunDialog = () => {
    runForm.reset({ version: selectedVersion || String(workflow.data?.latest_version ?? 1), input: "{}" });
    setRunError(null);
    setRunIssues([]);
    setRunOpen(true);
  };

  const insertInputTemplate = () => {
    const def = version.data?.definition;
    if (!def) return;
    const template: Record<string, unknown> = {};
    for (const p of def.parameters ?? []) {
      if (p.default !== undefined && p.default !== null) template[p.name] = p.default;
      else if (p.type === "string") template[p.name] = "";
      else if (p.type === "number" || p.type === "integer") template[p.name] = 0;
      else if (p.type === "boolean") template[p.name] = false;
      else if (p.type === "array") template[p.name] = [];
      else template[p.name] = {};
    }
    runForm.setValue("input", prettyJSON(template), { shouldValidate: true });
  };

  const onSubmitRun = runForm.handleSubmit((values) => {
    setRunError(null);
    setRunIssues([]);
    const v = parseInt(values.version, 10);
    const body: Record<string, unknown> = { workflow_id: workflowId, version: Number.isFinite(v) ? v : undefined };
    try {
      body.input = values.input.trim() ? JSON.parse(values.input) : {};
    } catch {
      setRunError("Input must be valid JSON");
      return;
    }
    const idempotencyKey = typeof crypto.randomUUID === "function" ? crypto.randomUUID() : "run-" + Date.now();
    createRun.mutate(
      { body, idempotencyKey },
      {
        onSuccess: (data) => {
          setRunOpen(false);
          navigate("/runs/" + data.run.id);
        },
        onError: (err) => {
          if (err instanceof ApiError) {
            setRunError(err.message);
            setRunIssues(err.issues.map((i) => (i.field ? i.field + ": " + i.message : i.message)));
          } else {
            setRunError(err instanceof Error ? err.message : "Could not start run");
          }
        },
      },
    );
  });

  const onSubmitVersion = versionForm.handleSubmit((values) => {
    setVersionError(null);
    setVersionIssues([]);
    addVersion.mutate(values.definition, {
      onSuccess: (res) => {
        setVersionOpen(false);
        versionForm.reset();
        setSelectedVersion(String(res.version.version));
        setActiveTab("graph");
      },
      onError: (err) => {
        if (err instanceof ApiError) {
          setVersionError(err.message);
          setVersionIssues(err.issues.map((i) => (i.field ? i.field + ": " + i.message : i.message)));
        } else {
          setVersionError(err instanceof Error ? err.message : "Could not add version");
        }
      },
    });
  });

  if (workflow.isPending) return <LoadingBlock label="Loading workflow" />;
  if (workflow.isError) {
    return (
      <div>
        <PageHeader title="Workflow" actions={<Button variant="outline" asChild><Link to="/workflows">Back to workflows</Link></Button>} />
        <ErrorState title="Workflow unavailable" error={workflow.error} onRetry={() => workflow.refetch()} />
      </div>
    );
  }

  const wf = workflow.data;
  const def = version.data?.definition;

  return (
    <div>
      <PageHeader
        title={wf.name}
        description={wf.description || "No description provided."}
        actions={
          <>
            <Button variant="outline" asChild>
              <Link to={"/runs?workflow=" + wf.id}>Runs</Link>
            </Button>
            <Button
              variant="outline"
              onClick={() => {
                setVersionError(null);
                setVersionIssues([]);
                versionForm.reset({ definition: version.data ? prettyJSON(version.data.definition) : "" });
                setVersionOpen(true);
              }}
            >
              Add version
            </Button>
            <Button onClick={openRunDialog}>Run workflow</Button>
          </>
        }
      />

      <div className="mb-5 grid grid-cols-2 gap-3 sm:grid-cols-4">
        <div className="rounded-lg border border-border border-l-4 border-l-primary bg-card px-4 py-3">
          <p className="label-caps">Latest version</p>
          <p className="tabular mt-1 text-xl font-semibold">v{wf.latest_version}</p>
        </div>
        <div className="rounded-lg border border-border bg-card px-4 py-3">
          <p className="label-caps">Versions</p>
          <p className="tabular mt-1 text-xl font-semibold">{wf.version_count}</p>
        </div>
        <div className="rounded-lg border border-border bg-card px-4 py-3">
          <p className="label-caps">Total runs</p>
          <p className="tabular mt-1 text-xl font-semibold">{wf.total_runs}</p>
        </div>
        <div className="rounded-lg border border-border bg-card px-4 py-3">
          <p className="label-caps">Completed / failed</p>
          <p className="tabular mt-1 text-xl font-semibold">
            {wf.completed_runs} <span className="text-muted-foreground">/</span> {wf.failed_runs}
          </p>
        </div>
      </div>

      <div className="mb-4 flex flex-col gap-2 sm:flex-row sm:items-center sm:justify-between">
        <div className="flex items-center gap-2">
          <Label htmlFor="version-select" className="text-sm text-muted-foreground">
            Viewing version
          </Label>
          <Select
            value={selectedVersion || undefined}
            onValueChange={(v) => {
              setSelectedVersion(v);
              setSelectedTask("");
            }}
            disabled={versions.isPending || versions.isError}
          >
            <SelectTrigger id="version-select" className="w-48">
              <SelectValue placeholder={versions.isPending ? "Loading versions" : versions.isError ? "Versions unavailable" : "Select version"} />
            </SelectTrigger>
            <SelectContent>
              {(versions.data?.items ?? []).map((v) => (
                <SelectItem key={v.id} value={String(v.version)}>
                  v{v.version}
                  {v.version === wf.latest_version ? " (latest)" : ""}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>
        <p className="text-xs text-muted-foreground">
          Version id <span className="mono-id">{version.data?.id ?? "-"}</span> · checksum <span className="mono-id">{version.data?.checksum.slice(0, 16) ?? "-"}</span>
        </p>
      </div>

      <Tabs value={activeTab} onValueChange={setActiveTab}>
        <TabsList>
          <TabsTrigger value="graph">Graph</TabsTrigger>
          <TabsTrigger value="versions">Versions{versions.data ? ` (${versions.data.items.length})` : ""}</TabsTrigger>
          <TabsTrigger value="definition">Definition</TabsTrigger>
        </TabsList>

        <TabsContent value="graph">
          {version.isPending ? <LoadingBlock label="Loading version" /> : null}
          {version.isError ? <ErrorState error={version.error} onRetry={() => version.refetch()} /> : null}
          {def ? (
            <div className="grid gap-4 lg:grid-cols-[1fr_340px]">
              <div className="space-y-4">
                <DagView tasks={dagTasks} selectedKey={selectedTaskDef} onSelect={setSelectedTask} height={380} />
                <Card>
                  <CardHeader>
                    <CardTitle>Version parameters</CardTitle>
                  </CardHeader>
                  <CardContent>
                    {def.parameters && def.parameters.length > 0 ? (
                      <div className="overflow-x-auto">
                        <table className="w-full min-w-[420px] text-left text-sm">
                          <thead>
                            <tr className="border-b border-border text-xs text-muted-foreground">
                              <th className="py-2 pr-3 font-medium">Name</th>
                              <th className="py-2 pr-3 font-medium">Type</th>
                              <th className="py-2 pr-3 font-medium">Required</th>
                              <th className="py-2 font-medium">Default</th>
                            </tr>
                          </thead>
                          <tbody>
                            {def.parameters.map((p) => (
                              <tr key={p.name} className="border-b border-border/70 last:border-0">
                                <td className="py-1.5 pr-3 font-mono text-xs">{p.name}</td>
                                <td className="py-1.5 pr-3 text-xs">{p.type}</td>
                                <td className="py-1.5 pr-3 text-xs">{p.required ? "Yes" : "No"}</td>
                                <td className="py-1.5 font-mono text-xs">{p.default !== undefined && p.default !== null ? prettyJSON(p.default) : "-"}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    ) : (
                      <p className="text-sm text-muted-foreground">This version declares no input parameters.</p>
                    )}
                    <dl className="mt-4 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-sm">
                      <dt className="text-muted-foreground">Workflow timeout</dt>
                      <dd className="font-mono text-xs">{def.timeout}</dd>
                      <dt className="text-muted-foreground">Max concurrent tasks</dt>
                      <dd className="tabular text-xs">{def.concurrency.max_running}</dd>
                      <dt className="text-muted-foreground">Created</dt>
                      <dd className="tabular text-xs">{formatDateTime(version.data?.created_at)}</dd>
                    </dl>
                  </CardContent>
                </Card>
              </div>
              <div>
                {selectedTaskDef && def ? (
                  <TaskInspector definition={def} taskKey={selectedTaskDef} />
                ) : (
                  <p className="text-sm text-muted-foreground">Select a task node to inspect its definition.</p>
                )}
              </div>
            </div>
          ) : null}
        </TabsContent>

        <TabsContent value="versions">
          {versions.isPending ? <LoadingBlock label="Loading versions" /> : null}
          {versions.isError ? <ErrorState error={versions.error} onRetry={() => versions.refetch()} /> : null}
          {versions.data && versions.data.items.length > 0 ? (
            <div className="overflow-hidden rounded-lg border border-border bg-card">
              <div className="overflow-x-auto">
                <table className="w-full min-w-[560px] text-left text-sm">
                  <thead>
                    <tr className="border-b border-border text-xs text-muted-foreground">
                      <th className="px-4 py-2.5 font-medium">Version</th>
                      <th className="px-4 py-2.5 font-medium">Checksum</th>
                      <th className="px-4 py-2.5 font-medium">Created</th>
                      <th className="px-4 py-2.5 font-medium">Actions</th>
                    </tr>
                  </thead>
                  <tbody>
                    {[...versions.data.items]
                      .sort((a, b) => b.version - a.version)
                      .map((v) => (
                        <tr key={v.id} className="border-b border-border/70 last:border-0">
                          <td className="px-4 py-2.5 font-medium">
                            v{v.version} {v.version === wf.latest_version ? <span className="ml-1 text-xs font-normal text-muted-foreground">latest</span> : null}
                          </td>
                          <td className="mono-id px-4 py-2.5" title={v.checksum}>
                            {v.checksum.slice(0, 20)}...
                          </td>
                          <td className="tabular px-4 py-2.5 text-xs text-muted-foreground">{formatDateTime(v.created_at)}</td>
                          <td className="px-4 py-2.5">
                            <Button
                              variant="outline"
                              size="sm"
                              onClick={() => {
                                setSelectedVersion(String(v.version));
                                setSelectedTask("");
                                setActiveTab("graph");
                              }}
                            >
                              View graph
                            </Button>
                          </td>
                        </tr>
                      ))}
                  </tbody>
                </table>
              </div>
            </div>
          ) : null}
          {versions.data && versions.data.items.length === 0 ? <EmptyState title="No versions found" /> : null}
        </TabsContent>

        <TabsContent value="definition">
          {version.isPending ? <LoadingBlock label="Loading definition" /> : null}
          {version.isError ? <ErrorState error={version.error} onRetry={() => version.refetch()} /> : null}
          {version.data ? (
            <div className="space-y-4">
              <JsonBlock label={"Canonical definition (v" + version.data.version + ")"} value={version.data.definition} maxHeight="max-h-[560px]" />
            </div>
          ) : null}
        </TabsContent>
      </Tabs>

      <Dialog open={runOpen} onOpenChange={setRunOpen}>
        <DialogContent title="Run workflow" description={"Start a run of " + wf.name + ". The scheduler dispatches tasks to registered workers."}>
          <form onSubmit={onSubmitRun} className="space-y-4" noValidate>
            <div className="space-y-1.5">
              <Label htmlFor="run-version">Version</Label>
              <Select
                value={runForm.watch("version")}
                onValueChange={(v) => runForm.setValue("version", v, { shouldValidate: true })}
                disabled={versions.isPending || versions.isError}
              >
                <SelectTrigger id="run-version">
                  <SelectValue placeholder={versions.isPending ? "Loading versions" : versions.isError ? "Versions unavailable" : "Select version"} />
                </SelectTrigger>
                <SelectContent>
                  {(versions.data?.items ?? []).map((v) => (
                    <SelectItem key={v.id} value={String(v.version)}>
                      v{v.version}
                      {v.version === wf.latest_version ? " (latest)" : ""}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
              {versions.isPending ? <p className="text-xs text-muted-foreground">Loading versions...</p> : null}
              {versions.isError ? <p className="text-xs text-red-800">Could not load versions for this workflow.</p> : null}
            </div>
            <div className="space-y-1.5">
              <div className="flex items-center justify-between gap-2">
                <Label htmlFor="run-input">Input (JSON)</Label>
                <Button type="button" variant="ghost" size="sm" onClick={insertInputTemplate} disabled={!def}>
                  Fill from parameters
                </Button>
              </div>
              <Textarea id="run-input" rows={8} className="font-mono text-xs" spellCheck={false} {...runForm.register("input")} />
              {runForm.formState.errors.input ? <p className="text-xs text-red-800">{runForm.formState.errors.input.message}</p> : null}
            </div>
            {runError ? (
              <div role="alert" className="rounded-md border border-red-300 bg-red-50 px-3 py-2 text-sm text-red-900">
                <p className="font-medium">{runError}</p>
                {runIssues.length > 0 ? (
                  <ul className="mt-1 list-disc space-y-0.5 pl-5 text-xs">
                    {runIssues.map((issue, idx) => (
                      <li key={idx}>{issue}</li>
                    ))}
                  </ul>
                ) : null}
              </div>
            ) : null}
            <div className="flex flex-wrap justify-end gap-2">
              <Button type="button" variant="outline" onClick={() => setRunOpen(false)}>
                Cancel
              </Button>
              <Button type="submit" disabled={createRun.isPending}>
                {createRun.isPending ? "Starting..." : "Start run"}
              </Button>
            </div>
          </form>
        </DialogContent>
      </Dialog>

      <Dialog open={versionOpen} onOpenChange={setVersionOpen}>
        <DialogContent title="Add workflow version" description="Versions are immutable and must increase monotonically. The name must stay the same.">
          <form onSubmit={onSubmitVersion} className="space-y-4" noValidate>
            <div className="space-y-1.5">
              <Label htmlFor="new-version-definition">Definition (YAML or JSON)</Label>
              <Textarea
                id="new-version-definition"
                rows={14}
                className="font-mono text-xs"
                spellCheck={false}
                {...versionForm.register("definition")}
                aria-invalid={!!versionForm.formState.errors.definition}
              />
              {versionForm.formState.errors.definition ? <p className="text-xs text-red-800">{versionForm.formState.errors.definition.message}</p> : null}
              <p className="text-xs text-muted-foreground">Increase the definition version number, for example from {wf.latest_version} to {wf.latest_version + 1}.</p>
            </div>
            {versionError ? (
              <div role="alert" className="rounded-md border border-red-300 bg-red-50 px-3 py-2 text-sm text-red-900">
                <p className="font-medium">{versionError}</p>
                {versionIssues.length > 0 ? (
                  <ul className="mt-1 list-disc space-y-0.5 pl-5 text-xs">
                    {versionIssues.map((issue, idx) => (
                      <li key={idx}>{issue}</li>
                    ))}
                  </ul>
                ) : null}
              </div>
            ) : null}
            <div className="flex flex-wrap justify-end gap-2">
              <Button type="button" variant="outline" onClick={() => setVersionOpen(false)}>
                Cancel
              </Button>
              <Button type="submit" disabled={addVersion.isPending}>
                {addVersion.isPending ? "Validating..." : "Add version"}
              </Button>
            </div>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  );
}
