import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";

type Tone = "neutral" | "ok" | "warn" | "bad" | "info" | "muted";

const TONES: Record<string, Tone> = {
  // runs
  PENDING: "muted",
  RUNNING: "info",
  COMPLETED: "ok",
  FAILED: "bad",
  CANCELLING: "warn",
  CANCELLED: "neutral",
  TIMED_OUT: "bad",
  // tasks
  BLOCKED: "muted",
  READY: "warn",
  SCHEDULED: "info",
  RETRY_WAIT: "warn",
  SKIPPED: "neutral",
  // attempts
  CREATED: "muted",
  LEASED: "info",
  SUCCEEDED: "ok",
  LEASE_EXPIRED: "bad",
  // workers
  ONLINE: "ok",
  DRAINING: "warn",
  STALE: "bad",
  OFFLINE: "muted",
};

export function StatusBadge({ status, className }: { status: string; className?: string }) {
  const tone = TONES[status] ?? "neutral";
  return (
    <Badge tone={tone} className={cn("font-mono tracking-tight", className)}>
      {status}
    </Badge>
  );
}

export function EnabledBadge({ enabled }: { enabled: boolean }) {
  return <Badge tone={enabled ? "ok" : "muted"}>{enabled ? "ENABLED" : "PAUSED"}</Badge>;
}
