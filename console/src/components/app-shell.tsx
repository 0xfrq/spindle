import { useEffect, useRef, useState } from "react";
import { NavLink, Outlet, useLocation, useNavigate } from "react-router-dom";
import { Menu, X } from "@/components/icons";
import { Button } from "@/components/ui/button";
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from "@/components/ui/select";
import { useLogout, useSwitchOrg } from "@/lib/queries";
import type { Me } from "@/lib/types";
import { cn } from "@/lib/utils";

interface NavItem {
  to: string;
  label: string;
  adminOnly?: boolean;
  end?: boolean;
}

const NAV: NavItem[] = [
  { to: "/", label: "Overview", end: true },
  { to: "/workflows", label: "Workflows" },
  { to: "/runs", label: "Runs" },
  { to: "/workers", label: "Workers" },
  { to: "/schedules", label: "Schedules" },
  { to: "/metrics", label: "Metrics" },
  { to: "/audit", label: "Audit log", adminOnly: true },
];

export function AppShell({ me }: { me: Me }) {
  const [mobileOpen, setMobileOpen] = useState(false);
  const location = useLocation();
  const navigate = useNavigate();
  const logout = useLogout();
  const switchOrg = useSwitchOrg();
  const [actionError, setActionError] = useState<string | null>(null);
  const triggerRef = useRef<HTMLButtonElement>(null);
  const drawerRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    setMobileOpen(false);
  }, [location.pathname]);

  useEffect(() => {
    if (!mobileOpen) return;
    const previouslyFocused = document.activeElement as HTMLElement | null;
    const drawer = drawerRef.current;
    const focusables = () =>
      drawer
        ? Array.from(
            drawer.querySelectorAll<HTMLElement>(
              'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])',
            ),
          ).filter((el) => el.getClientRects().length > 0)
        : [];
    focusables()[0]?.focus();
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        setMobileOpen(false);
        return;
      }
      if (e.key !== "Tab") return;
      const items = focusables();
      if (items.length === 0) return;
      const first = items[0];
      const last = items[items.length - 1];
      if (e.shiftKey && document.activeElement === first) {
        e.preventDefault();
        last.focus();
      } else if (!e.shiftKey && document.activeElement === last) {
        e.preventDefault();
        first.focus();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => {
      window.removeEventListener("keydown", onKey);
      if (previouslyFocused && document.contains(previouslyFocused)) previouslyFocused.focus();
    };
  }, [mobileOpen]);

  const isAdmin = me.role === "owner" || me.role === "admin";
  const nav = NAV.filter((item) => !item.adminOnly || isAdmin);

  const onSwitch = (orgId: string) => {
    if (orgId === me.organization.id) return;
    setActionError(null);
    switchOrg.mutate(orgId, {
      onSuccess: () => navigate("/"),
      onError: (err) => setActionError(err instanceof Error ? err.message : "Could not switch organization"),
    });
  };

  const onLogout = () => {
    setActionError(null);
    logout.mutate();
  };

  const sidebar = (
    <div className="flex h-full flex-col">
      <div className="flex items-center gap-2.5 px-5 pb-4 pt-5">
        <div>
          <p className="text-base font-semibold leading-none tracking-tight">Spindle</p>
          <p className="mt-1 text-[11px] text-muted-foreground">Workflow control plane</p>
        </div>
        <button
          type="button"
          className="ml-auto inline-flex size-11 items-center justify-center rounded-md text-muted-foreground hover:bg-muted lg:hidden"
          aria-label="Close navigation"
          onClick={() => setMobileOpen(false)}
        >
          <X aria-hidden="true" />
        </button>
      </div>

      <div className="px-4 pb-4">
        <label htmlFor="org-switcher" className="label-caps mb-1.5 block">
          Organization
        </label>
        <Select value={me.organization.id} onValueChange={onSwitch} disabled={switchOrg.isPending}>
          <SelectTrigger id="org-switcher" className="bg-card">
            <SelectValue placeholder="Select organization" />
          </SelectTrigger>
          <SelectContent>
            {me.memberships.map((org) => (
              <SelectItem key={org.id} value={org.id}>
                {org.name}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>
        <p className="mt-1.5 text-[11px] text-muted-foreground">
          Signed in as {me.email} ({me.role})
        </p>
      </div>

      <nav aria-label="Primary" className="flex-1 space-y-0.5 px-2">
        {nav.map((item) => (
          <NavLink
            key={item.to}
            to={item.to}
            end={item.end}
            className={({ isActive }) =>
              cn(
                "flex min-h-11 items-center rounded-md px-3 text-sm transition-colors sm:min-h-9",
                isActive ? "bg-secondary font-medium text-foreground" : "text-muted-foreground hover:bg-muted hover:text-foreground",
              )
            }
          >
            {item.label}
          </NavLink>
        ))}
      </nav>

      <div className="space-y-2 border-t border-border p-4">
        {actionError ? (
          <p role="alert" className="text-xs text-red-800">
            {actionError}
          </p>
        ) : null}
        <Button variant="outline" size="sm" className="w-full" onClick={onLogout} disabled={logout.isPending}>
          {logout.isPending ? "Signing out..." : "Sign out"}
        </Button>
      </div>
    </div>
  );

  return (
    <div className="min-h-dvh bg-background">
      <aside className="fixed inset-y-0 left-0 z-30 hidden w-60 border-r border-border bg-card lg:block">{sidebar}</aside>

      {mobileOpen ? (
        <div className="fixed inset-0 z-40 lg:hidden">
          <button
            type="button"
            tabIndex={-1}
            aria-label="Close navigation overlay"
            className="absolute inset-0 bg-ink/45"
            onClick={() => setMobileOpen(false)}
          />
          <div
            ref={drawerRef}
            role="dialog"
            aria-modal="true"
            aria-label="Navigation"
            className="absolute inset-y-0 left-0 w-72 max-w-[85vw] border-r border-border bg-card"
          >
            {sidebar}
          </div>
        </div>
      ) : null}

      <div className="flex min-h-dvh flex-col lg:pl-60">
        <header className="sticky top-0 z-20 flex items-center gap-3 border-b border-border bg-background/95 px-4 py-2.5 lg:hidden">
          <button
            ref={triggerRef}
            type="button"
            className="inline-flex size-11 items-center justify-center rounded-md border border-border bg-card text-foreground"
            aria-label="Open navigation"
            aria-expanded={mobileOpen}
            onClick={() => setMobileOpen(true)}
          >
            <Menu aria-hidden="true" />
          </button>
          <span className="text-base font-semibold tracking-tight">Spindle</span>
        </header>
        <main className="mx-auto w-full max-w-[1400px] flex-1 px-4 py-6 sm:px-6 lg:px-8">
          <Outlet />
        </main>
        <footer className="border-t border-border px-4 py-3 text-center text-xs text-muted-foreground sm:px-6 lg:px-8">
          Draft without direction. ENERGY 1 / RHYTHM 1 / MOTION 1.
        </footer>
      </div>
    </div>
  );
}
