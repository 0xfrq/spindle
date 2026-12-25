import { useState } from "react";
import {
  Area,
  AreaChart,
  Bar,
  BarChart,
  CartesianGrid,
  Legend,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { PageHeader } from "@/components/page-header";
import { ErrorState, LoadingBlock } from "@/components/states";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Label } from "@/components/ui/label";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { useMetrics } from "@/lib/queries";
import { formatDuration, formatPercent } from "@/lib/utils";

const WINDOWS = [6, 24, 72, 168];

function hourLabel(iso: string) {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit" });
}

function Stat({ label, value, hint }: { label: string; value: string; hint?: string }) {
  return (
    <div className="rounded-lg border border-border bg-card px-4 py-3">
      <p className="label-caps">{label}</p>
      <p className="tabular mt-1 text-xl font-semibold leading-tight">{value}</p>
      {hint ? <p className="mt-1 text-xs text-muted-foreground">{hint}</p> : null}
    </div>
  );
}

export function MetricsPage() {
  const [hours, setHours] = useState(24);
  const metrics = useMetrics(hours);
  const data = metrics.data;
  const chartData = (data?.buckets ?? []).map((b) => ({ ...b, label: hourLabel(b.bucket) }));
  const hasActivity = (data?.buckets ?? []).some((b) => b.runs_started + b.tasks_completed + b.retries + b.tasks_failed > 0);

  return (
    <div>
      <PageHeader
        title="Metrics"
        description="Hourly activity, run latency percentiles and worker utilization computed from PostgreSQL. Charts show only recorded data."
        actions={
          <div className="flex items-center gap-2">
            <Label htmlFor="metrics-window" className="text-sm text-muted-foreground">
              Window
            </Label>
            <Select value={String(hours)} onValueChange={(v) => setHours(parseInt(v, 10))}>
              <SelectTrigger id="metrics-window" className="w-36">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                {WINDOWS.map((h) => (
                  <SelectItem key={h} value={String(h)}>
                    Last {h} hours
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
        }
      />

      {metrics.isError ? <ErrorState error={metrics.error} onRetry={() => metrics.refetch()} /> : null}
      {metrics.isPending ? <LoadingBlock label="Loading metrics" /> : null}

      {data ? (
        <div className="space-y-4">
          <div className="grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6">
            <Stat label="Run latency p50" value={formatDuration(data.latency.p50_ms)} hint={data.latency.sample + " completed runs"} />
            <Stat label="Run latency p95" value={formatDuration(data.latency.p95_ms)} />
            <Stat label="Run latency p99" value={formatDuration(data.latency.p99_ms)} />
            <Stat
              label="Worker utilization"
              value={formatPercent(data.worker_utilization)}
              hint={data.active_attempts + " active of " + data.worker_capacity + " slots"}
            />
            <Stat label="Active attempts" value={String(data.active_attempts)} hint="Running now on workers" />
            <Stat label="Retry rate" value={formatPercent(data.retry_rate)} hint="Retries per finished task attempt" />
          </div>

          {!hasActivity ? (
            <p className="rounded-md border border-dashed border-border px-4 py-3 text-sm text-muted-foreground">
              No runs, tasks or retries were recorded in the selected window. Charts below show zero values for each hour.
            </p>
          ) : null}

          <Card>
            <CardHeader>
              <CardTitle>Runs per hour</CardTitle>
              <CardDescription>Runs created, completed and failed or timed out in each hourly bucket.</CardDescription>
            </CardHeader>
            <CardContent>
              <div className="h-64 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <AreaChart data={chartData} margin={{ top: 8, right: 12, left: -12, bottom: 0 }}>
                    <CartesianGrid strokeDasharray="3 3" stroke="#e5e0d6" />
                    <XAxis dataKey="label" tick={{ fontSize: 11 }} minTickGap={24} stroke="#7a7468" />
                    <YAxis allowDecimals={false} tick={{ fontSize: 11 }} stroke="#7a7468" />
                    <Tooltip />
                    <Legend wrapperStyle={{ fontSize: 12 }} />
                    <Area type="monotone" dataKey="runs_started" name="Started" stroke="#0f5c55" fill="#0f5c55" fillOpacity={0.14} strokeWidth={2} />
                    <Area type="monotone" dataKey="runs_completed" name="Completed" stroke="#15803d" fill="#15803d" fillOpacity={0.1} strokeWidth={2} />
                    <Area type="monotone" dataKey="runs_failed" name="Failed / timed out" stroke="#b91c1c" fill="#b91c1c" fillOpacity={0.1} strokeWidth={2} />
                  </AreaChart>
                </ResponsiveContainer>
              </div>
            </CardContent>
          </Card>

          <Card>
            <CardHeader>
              <CardTitle>Tasks and retries per hour</CardTitle>
              <CardDescription>Attempts completed, failed or timed out, plus retries scheduled by the engine.</CardDescription>
            </CardHeader>
            <CardContent>
              <div className="h-64 w-full">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={chartData} margin={{ top: 8, right: 12, left: -12, bottom: 0 }}>
                    <CartesianGrid strokeDasharray="3 3" stroke="#e5e0d6" />
                    <XAxis dataKey="label" tick={{ fontSize: 11 }} minTickGap={24} stroke="#7a7468" />
                    <YAxis allowDecimals={false} tick={{ fontSize: 11 }} stroke="#7a7468" />
                    <Tooltip />
                    <Legend wrapperStyle={{ fontSize: 12 }} />
                    <Bar dataKey="tasks_completed" name="Tasks completed" fill="#0f5c55" radius={[2, 2, 0, 0]} />
                    <Bar dataKey="tasks_failed" name="Tasks failed" fill="#b91c1c" radius={[2, 2, 0, 0]} />
                    <Bar dataKey="tasks_timed_out" name="Tasks timed out" fill="#a25a14" radius={[2, 2, 0, 0]} />
                    <Bar dataKey="retries" name="Retries scheduled" fill="#7a7468" radius={[2, 2, 0, 0]} />
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </CardContent>
          </Card>

          <Card>
            <CardHeader>
              <CardTitle>Worker capacity</CardTitle>
              <CardDescription>Active attempts against the concurrency advertised by online workers.</CardDescription>
            </CardHeader>
            <CardContent>
              <div className="flex items-center justify-between gap-4 text-sm">
                <span className="text-muted-foreground">Utilization</span>
                <span className="tabular font-medium">
                  {data.active_attempts} / {data.worker_capacity} slots ({formatPercent(data.worker_utilization)})
                </span>
              </div>
              <div className="mt-2 h-2.5 w-full overflow-hidden rounded bg-muted" role="img" aria-label={"Worker utilization " + formatPercent(data.worker_utilization)}>
                <div
                  className="h-full rounded bg-primary"
                  style={{ width: Math.min(100, Math.max(0, (data.worker_utilization ?? 0) * 100)) + "%" }}
                />
              </div>
            </CardContent>
          </Card>
        </div>
      ) : null}
    </div>
  );
}
