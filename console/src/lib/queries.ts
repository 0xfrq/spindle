import { useMutation, useQuery, useQueryClient, keepPreviousData } from "@tanstack/react-query";
import { api } from "./api";
import type {
  AuditLog,
  ExecutionEvent,
  ListResponse,
  Me,
  MetricsOverview,
  Overview,
  RunDetail,
  Schedule,
  Session,
  TaskLogs,
  Worker,
  WorkerAttempt,
  Workflow,
  WorkflowVersion,
  WorkflowVersionSummary,
} from "./types";

export const qk = {
  me: ["me"] as const,
  overview: ["overview"] as const,
  workflows: (limit: number, cursor: string) => ["workflows", limit, cursor] as const,
  workflow: (id: string) => ["workflow", id] as const,
  versions: (id: string) => ["versions", id] as const,
  version: (id: string, version: string) => ["version", id, version] as const,
  runs: (params: RunsParams) => ["runs", params] as const,
  run: (id: string) => ["run", id] as const,
  events: (id: string) => ["events", id] as const,
  logs: (id: string) => ["logs", id] as const,
  workers: ["workers"] as const,
  worker: (id: string) => ["worker", id] as const,
  workerAttempts: (id: string) => ["worker-attempts", id] as const,
  schedules: ["schedules"] as const,
  metrics: (hours: number) => ["metrics", hours] as const,
  audit: ["audit"] as const,
};

const isTerminal = (status: string) => ["COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"].includes(status);

// ---------- auth ----------

export function useMe() {
  return useQuery({
    queryKey: qk.me,
    queryFn: () => api.get<Me>("/api/v1/auth/me"),
    retry: false,
    staleTime: 30_000,
  });
}

export function useLogin() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: { email: string; password: string; organization_id?: string }) =>
      api.post<Session>("/api/v1/auth/login", body),
    onSuccess: () => qc.invalidateQueries(),
  });
}

export function useRegister() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: { email: string; password: string; organization_name?: string }) =>
      api.post<Session>("/api/v1/auth/register", body),
    onSuccess: () => qc.invalidateQueries(),
  });
}

export function useLogout() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.post<void>("/api/v1/auth/logout"),
    onSettled: () => {
      qc.clear();
    },
  });
}

export function useSwitchOrg() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (organizationId: string) =>
      api.post<Session>("/api/v1/auth/switch-org", { organization_id: organizationId }),
    onSuccess: () => qc.invalidateQueries(),
  });
}

export function useCreateOrganization() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (name: string) => api.post<Session>("/api/v1/organizations", { name }),
    onSuccess: () => qc.invalidateQueries(),
  });
}

// ---------- overview & metrics ----------

export function useOverview() {
  return useQuery({
    queryKey: qk.overview,
    queryFn: () => api.get<Overview>("/api/v1/overview"),
    refetchInterval: 5000,
  });
}

export function useMetrics(hours: number) {
  return useQuery({
    queryKey: qk.metrics(hours),
    queryFn: () => api.get<MetricsOverview>("/api/v1/metrics/overview?window_hours=" + hours),
    placeholderData: keepPreviousData,
    refetchInterval: 15000,
  });
}

// ---------- workflows ----------

export function useWorkflows(limit = 50, cursor = "") {
  const qs = new URLSearchParams({ limit: String(limit) });
  if (cursor) qs.set("cursor", cursor);
  return useQuery({
    queryKey: qk.workflows(limit, cursor),
    queryFn: () => api.get<ListResponse<Workflow>>("/api/v1/workflows?" + qs.toString()),
    placeholderData: keepPreviousData,
  });
}

export function useWorkflow(id: string | undefined) {
  return useQuery({
    queryKey: qk.workflow(id ?? ""),
    queryFn: () => api.get<Workflow>("/api/v1/workflows/" + id),
    enabled: !!id,
  });
}

export function useVersions(workflowId: string | undefined) {
  return useQuery({
    queryKey: qk.versions(workflowId ?? ""),
    queryFn: () => api.get<{ items: WorkflowVersionSummary[] }>("/api/v1/workflows/" + workflowId + "/versions"),
    enabled: !!workflowId,
  });
}

export function useVersion(workflowId: string | undefined, version: string | number | undefined) {
  return useQuery({
    queryKey: qk.version(workflowId ?? "", String(version ?? "")),
    queryFn: () => api.get<WorkflowVersion>("/api/v1/workflows/" + workflowId + "/versions/" + version),
    enabled: !!workflowId && version !== undefined && version !== "",
  });
}

export function useCreateWorkflow() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (definition: string) => api.post<{ workflow: Workflow; version: WorkflowVersion }>("/api/v1/workflows", { definition }),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["workflows"] }),
  });
}

export function useAddVersion(workflowId: string | undefined) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (definition: string) =>
      api.post<{ version: WorkflowVersion }>("/api/v1/workflows/" + workflowId + "/versions", { definition }),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["workflows"] });
      qc.invalidateQueries({ queryKey: qk.workflow(workflowId ?? "") });
      qc.invalidateQueries({ queryKey: qk.versions(workflowId ?? "") });
      qc.invalidateQueries({ queryKey: ["version", workflowId ?? ""] });
    },
  });
}

// ---------- runs ----------

export interface RunsParams {
  workflowId?: string;
  status?: string;
  limit?: number;
  cursor?: string;
}

export function useRuns(params: RunsParams) {
  const qs = new URLSearchParams();
  if (params.workflowId) qs.set("workflow_id", params.workflowId);
  if (params.status) qs.set("status", params.status);
  qs.set("limit", String(params.limit ?? 25));
  if (params.cursor) qs.set("cursor", params.cursor);
  return useQuery({
    queryKey: qk.runs(params),
    queryFn: () => api.get<ListResponse<import("./types").WorkflowRun>>("/api/v1/runs?" + qs.toString()),
    placeholderData: keepPreviousData,
    refetchInterval: 5000,
  });
}

export function useRun(id: string | undefined) {
  return useQuery({
    queryKey: qk.run(id ?? ""),
    queryFn: () => api.get<RunDetail>("/api/v1/runs/" + id),
    enabled: !!id,
    refetchInterval: (query) => {
      const data = query.state.data as RunDetail | undefined;
      if (!data) return 2000;
      return isTerminal(data.run.status) ? false : 2500;
    },
  });
}

export function useEvents(id: string | undefined) {
  return useQuery({
    queryKey: qk.events(id ?? ""),
    queryFn: () => api.get<{ items: ExecutionEvent[]; next_after: number }>("/api/v1/runs/" + id + "/events?limit=500"),
    enabled: !!id,
  });
}

export function useLogs(id: string | undefined) {
  return useQuery({
    queryKey: qk.logs(id ?? ""),
    queryFn: () => api.get<{ items: TaskLogs[] }>("/api/v1/runs/" + id + "/logs"),
    enabled: !!id,
  });
}

export function useCreateRun() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (vars: { body: unknown; idempotencyKey: string }) =>
      api.post<RunDetail>("/api/v1/runs", vars.body, { "Idempotency-Key": vars.idempotencyKey }),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["runs"] }),
  });
}

export function useCancelRun(id: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.post<RunDetail>("/api/v1/runs/" + id + "/cancel"),
    onSuccess: (data) => {
      qc.setQueryData(qk.run(id), data);
      qc.invalidateQueries({ queryKey: qk.run(id) });
      qc.invalidateQueries({ queryKey: ["runs"] });
    },
  });
}

export function useRetryRun(id: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.post<RunDetail>("/api/v1/runs/" + id + "/retry"),
    onSuccess: (data) => {
      qc.setQueryData(qk.run(id), data);
      qc.invalidateQueries({ queryKey: qk.run(id) });
      qc.invalidateQueries({ queryKey: ["runs"] });
    },
  });
}

// ---------- workers ----------

export function useWorkers() {
  return useQuery({
    queryKey: qk.workers,
    queryFn: () => api.get<{ items: Worker[] }>("/api/v1/workers"),
    refetchInterval: 5000,
  });
}

export function useWorker(id: string | undefined) {
  return useQuery({
    queryKey: qk.worker(id ?? ""),
    queryFn: () => api.get<Worker>("/api/v1/workers/" + id),
    enabled: !!id,
    refetchInterval: 5000,
  });
}

export function useWorkerAttempts(id: string | undefined) {
  return useQuery({
    queryKey: qk.workerAttempts(id ?? ""),
    queryFn: () => api.get<{ items: WorkerAttempt[] }>("/api/v1/workers/" + id + "/attempts?limit=50"),
    enabled: !!id,
    refetchInterval: 5000,
  });
}

// ---------- schedules ----------

export function useSchedules() {
  return useQuery({
    queryKey: qk.schedules,
    queryFn: () => api.get<{ items: Schedule[] }>("/api/v1/schedules"),
    refetchInterval: 10000,
  });
}

export interface ScheduleInput {
  workflow_id: string;
  name?: string;
  cron: string;
  timezone?: string;
  input?: unknown;
  enabled?: boolean;
}

export function useCreateSchedule() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: ScheduleInput) => api.post<Schedule>("/api/v1/schedules", body),
    onSuccess: () => qc.invalidateQueries({ queryKey: qk.schedules }),
  });
}

export function useUpdateSchedule() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (vars: { id: string; patch: Partial<ScheduleInput> }) => api.patch<Schedule>("/api/v1/schedules/" + vars.id, vars.patch),
    onSuccess: () => qc.invalidateQueries({ queryKey: qk.schedules }),
  });
}

export function useDeleteSchedule() {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: string) => api.delete<void>("/api/v1/schedules/" + id),
    onSuccess: () => qc.invalidateQueries({ queryKey: qk.schedules }),
  });
}

// ---------- audit ----------

export function useAuditLogs(enabled: boolean) {
  return useQuery({
    queryKey: qk.audit,
    queryFn: () => api.get<{ items: AuditLog[] }>("/api/v1/audit-logs?limit=100"),
    enabled,
  });
}
