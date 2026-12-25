// API response types mirroring internal/execution and internal/identity JSON tags.

export type Role = "owner" | "admin" | "developer" | "viewer";

export interface Organization {
  id: string;
  name: string;
  slug: string;
  max_concurrent_tasks: number;
  role?: Role;
  created_at: string;
}

export interface User {
  id: string;
  email: string;
  created_at?: string;
}

export interface Session {
  user: User;
  organization: Organization;
  access_token: string;
  token_type: string;
  expires_at: string;
  refresh_token?: string;
  refresh_expires_at?: string;
}

export interface Me {
  user_id: string;
  email: string;
  organization: Organization;
  role: Role;
  memberships: Organization[];
}

export interface Workflow {
  id: string;
  organization_id: string;
  name: string;
  description: string;
  latest_version: number;
  latest_version_id: string;
  version_count: number;
  total_runs: number;
  completed_runs: number;
  failed_runs: number;
  last_run_at: string | null;
  last_run_status: string | null;
  created_at: string;
  updated_at: string;
}

export interface RetryConfig {
  max_attempts: number;
  initial_delay: string;
  max_delay: string;
  multiplier: number;
  jitter: boolean;
}

export interface TaskDefinition {
  type: string;
  depends_on: string[];
  timeout: string;
  delay: string;
  retry: RetryConfig;
  queue: string;
  input?: unknown;
}

export interface ParameterDefinition {
  name: string;
  type: string;
  required?: boolean;
  default?: unknown;
}

export interface WorkflowDefinition {
  name: string;
  version: number;
  description: string;
  timeout: string;
  concurrency: { max_running: number };
  parameters: ParameterDefinition[] | null;
  tasks: Record<string, TaskDefinition>;
}

export interface WorkflowVersionSummary {
  id: string;
  version: number;
  checksum: string;
  created_at: string;
}

export interface WorkflowVersion {
  id: string;
  workflow_id: string;
  organization_id: string;
  workflow_name: string;
  version: number;
  definition: WorkflowDefinition;
  checksum: string;
  created_at: string;
}

export type RunStatus = "PENDING" | "RUNNING" | "COMPLETED" | "FAILED" | "CANCELLING" | "CANCELLED" | "TIMED_OUT";
export type TaskStatus =
  | "BLOCKED"
  | "READY"
  | "SCHEDULED"
  | "RUNNING"
  | "RETRY_WAIT"
  | "COMPLETED"
  | "FAILED"
  | "CANCELLED"
  | "TIMED_OUT"
  | "SKIPPED";
export type AttemptStatus =
  | "CREATED"
  | "LEASED"
  | "RUNNING"
  | "SUCCEEDED"
  | "FAILED"
  | "TIMED_OUT"
  | "LEASE_EXPIRED"
  | "CANCELLED";

export interface ObjectRef {
  backend: string;
  bucket?: string;
  key: string;
  sha256: string;
  size: number;
  content_type: string;
  created_at: string;
}

export interface Failure {
  code: string;
  message: string;
  retryable?: boolean;
  timed_out?: boolean;
  task_key?: string;
  task_type?: string;
  attempt_id?: string;
  attempt_number?: number;
  worker_id?: string;
}

export interface WorkflowRun {
  id: string;
  organization_id: string;
  workflow_id: string;
  workflow_version_id: string;
  workflow_name: string;
  workflow_version: number;
  status: RunStatus;
  input: unknown;
  input_ref?: ObjectRef | null;
  output?: unknown;
  output_ref?: ObjectRef | null;
  error?: Failure | null;
  cancel_reason?: string | null;
  cancel_requested_at?: string | null;
  deadline_at?: string | null;
  started_at?: string | null;
  completed_at?: string | null;
  schedule_id?: string | null;
  correlation_id: string;
  created_at: string;
  updated_at: string;
}

export interface Attempt {
  id: string;
  task_run_id: string;
  attempt_number: number;
  task_type: string;
  worker_id?: string | null;
  status: AttemptStatus;
  lease_expires_at: string;
  deadline_at: string;
  started_at?: string | null;
  heartbeat_at?: string | null;
  completed_at?: string | null;
  cancel_requested_at?: string | null;
  error?: Failure | null;
  output?: unknown;
  output_ref?: ObjectRef | null;
  progress?: unknown;
  log_count: number;
  created_at: string;
  updated_at: string;
}

export interface TaskRun {
  id: string;
  workflow_run_id: string;
  task_key: string;
  task_type: string;
  queue: string;
  status: TaskStatus;
  depends_on: string[] | null;
  dependency_count: number;
  remaining_dependencies: number;
  attempt_count: number;
  max_attempts: number;
  current_attempt_id?: string | null;
  next_run_at: string;
  started_at?: string | null;
  completed_at?: string | null;
  output?: unknown;
  output_ref?: ObjectRef | null;
  error?: Failure | null;
  created_at: string;
  updated_at: string;
}

export interface TaskDetail extends TaskRun {
  definition: TaskDefinition;
  attempts: Attempt[] | null;
}

export interface RunSummary {
  total_tasks: number;
  completed_tasks: number;
  failed_tasks: number;
  active_tasks: number;
  blocked_tasks: number;
}

export interface RunDetail {
  run: WorkflowRun;
  workflow: { id: string; name: string; version: number; description: string; timeout: string };
  tasks: TaskDetail[];
  summary: RunSummary;
  definition?: WorkflowDefinition;
}

export interface ExecutionEvent {
  id: number;
  workflow_run_id: string;
  task_run_id?: string | null;
  attempt_id?: string | null;
  type: string;
  payload: Record<string, unknown>;
  occurred_at: string;
}

export interface LogLine {
  ts: string;
  level: string;
  message: string;
}

export interface TaskLogs {
  task_run_id: string;
  task_key: string;
  attempt_id: string;
  attempt_number: number;
  lines: LogLine[];
}

export interface Worker {
  id: string;
  name: string;
  hostname: string;
  version: string;
  supported_task_types: string[];
  max_concurrency: number;
  status: "ONLINE" | "DRAINING" | "OFFLINE" | "STALE";
  stale: boolean;
  active_tasks: number;
  last_heartbeat_at: string;
  metadata: Record<string, unknown>;
  created_at: string;
  updated_at: string;
}

export interface WorkerAttempt {
  attempt_id: string;
  task_run_id: string;
  workflow_run_id: string;
  workflow_name: string;
  task_key: string;
  task_type: string;
  attempt_number: number;
  status: AttemptStatus;
  started_at?: string | null;
  completed_at?: string | null;
  error?: Failure | null;
}

export interface Schedule {
  id: string;
  organization_id: string;
  workflow_id: string;
  workflow_version_id: string;
  workflow_name: string;
  workflow_version: number;
  name: string;
  cron: string;
  timezone: string;
  input: unknown;
  enabled: boolean;
  next_run_at: string;
  last_run_at?: string | null;
  last_workflow_run_id?: string | null;
  created_at: string;
  updated_at: string;
}

export interface WorkerSummary {
  total: number;
  online: number;
  stale: number;
  draining: number;
  offline: number;
  capacity: number;
  active_tasks: number;
}

export interface QueueSummary {
  ready_tasks: number;
  due_tasks: number;
  in_flight_tasks: number;
  pending_outbox: number;
  oldest_ready_age_seconds: number | null;
}

export interface Overview {
  workflows_total: number;
  workflows_created_24h: number;
  active_runs: number;
  runs_24h: number;
  completed_runs_24h: number;
  failed_runs_24h: number;
  success_rate_24h: number | null;
  workers: WorkerSummary;
  queue: QueueSummary;
  schedules_enabled: number;
  recent_runs: WorkflowRun[];
}

export interface MetricsBucket {
  bucket: string;
  runs_started: number;
  runs_completed: number;
  runs_failed: number;
  tasks_completed: number;
  tasks_failed: number;
  tasks_timed_out: number;
  retries: number;
}

export interface MetricsOverview {
  window_hours: number;
  buckets: MetricsBucket[];
  latency: { p50_ms: number | null; p95_ms: number | null; p99_ms: number | null; sample: number };
  worker_utilization: number | null;
  worker_capacity: number;
  active_attempts: number;
  retry_rate: number | null;
}

export interface AuditLog {
  id: number;
  organization_id?: string;
  actor_id?: string | null;
  action: string;
  resource_type: string;
  resource_id: string;
  metadata: Record<string, unknown>;
  ip: string;
  created_at: string;
}

export interface ListResponse<T> {
  items: T[];
  next_cursor?: string;
}
