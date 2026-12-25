import { useEffect } from "react";
import { BrowserRouter, Route, Routes } from "react-router-dom";
import { useQueryClient } from "@tanstack/react-query";
import { AppShell } from "@/components/app-shell";
import { AuditPage } from "@/pages/audit-page";
import { LoginPage } from "@/pages/login-page";
import { MetricsPage } from "@/pages/metrics-page";
import { NotFoundPage } from "@/pages/not-found-page";
import { OverviewPage } from "@/pages/overview-page";
import { RunDetailPage } from "@/pages/run-detail-page";
import { RunsPage } from "@/pages/runs-page";
import { SchedulesPage } from "@/pages/schedules-page";
import { WorkflowDetailPage } from "@/pages/workflow-detail-page";
import { WorkflowsPage } from "@/pages/workflows-page";
import { WorkersPage } from "@/pages/workers-page";
import { useMe } from "@/lib/queries";

function AuthGate() {
  const qc = useQueryClient();
  const me = useMe();

  useEffect(() => {
    const onUnauthorized = () => {
      qc.clear();
      window.location.assign("/");
    };
    window.addEventListener("spindle:unauthorized", onUnauthorized);
    return () => window.removeEventListener("spindle:unauthorized", onUnauthorized);
  }, [qc]);

  if (me.isPending) {
    return (
      <div role="status" aria-live="polite" className="flex min-h-dvh items-center justify-center bg-background text-sm text-muted-foreground">
        Loading Spindle...
      </div>
    );
  }
  if (me.isError || !me.data) {
    return <LoginPage />;
  }

  return (
    <Routes>
      <Route element={<AppShell me={me.data} />}>
        <Route index element={<OverviewPage />} />
        <Route path="workflows" element={<WorkflowsPage />} />
        <Route path="workflows/:workflowId" element={<WorkflowDetailPage />} />
        <Route path="runs" element={<RunsPage />} />
        <Route path="runs/:runId" element={<RunDetailPage />} />
        <Route path="workers" element={<WorkersPage />} />
        <Route path="workers/:workerId" element={<WorkersPage />} />
        <Route path="schedules" element={<SchedulesPage />} />
        <Route path="metrics" element={<MetricsPage />} />
        <Route path="audit" element={<AuditPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Route>
    </Routes>
  );
}

export default function App() {
  return (
    <BrowserRouter>
      <AuthGate />
    </BrowserRouter>
  );
}
