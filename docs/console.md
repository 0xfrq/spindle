# Console notes

> **Draft without direction.** The console was built in an autonomous session without an interactive
> design brief. The antislop mode question could not be answered interactively, so by the antislop rules
> the UI is labelled a draft without direction with the conservative default dials. Treat the visual
> language as a starting point, not a finished brand.

## Design read and dials

- Reading: internal developer operations console for teams running workflows, in a "operator's
  logbook" style.
- Dials: **ENERGY 1 / RHYTHM 1 / MOTION 1** (calm, consistent, hover and focus states only).

## One-line reasons for the major decisions

- **Palette**: warm paper background (#f5f2ec), ink text (#1c1a17), deep teal primary (#0f5c55) for
  navigation and primary actions, amber accent used sparingly for running/waiting states. Reason: dense
  tables and logs read best on a paper-like light surface with high contrast; status colours carry
  meaning rather than decoration.
- **Typography**: IBM Plex Sans for interface text, IBM Plex Mono for identifiers, cron expressions, YAML,
  JSON, logs and DAG node names. Reason: the product is read by engineers scanning ids and payloads;
  monospace only where character alignment matters.
- **Radius**: 6px controls and cards, rounded 4px badges. Reason: compact tool-like geometry, not pill
  shapes.
- **No dark mode**: a single light theme was shipped rather than an untested toggle. Reason: avoids
  shipping a second theme that was never verified; adding a theme toggle is a follow-up.
- **Icons**: a hand-written inline SVG set (spindle whorl mark as the logo placeholder, chevrons, close,
  check, copy, menu). Reason: product name set in type with a geometric whorl mark; no icon library
  dependency.
- **DAG canvas**: React Flow with a subtle dot background inside the canvas only. Reason: spatial
  orientation for dependency graphs; no page-level decorative grids.
- **Motion**: only a 150ms fade is defined and disabled under `prefers-reduced-motion`; live updates
  change text and badges rather than animating layout.

## Pages and data sources

All data comes from the REST/SSE API; nothing is mocked.

- **Login / Create account**: `/api/v1/auth/login`, `/register` (cookie session).
- **Overview**: `GET /api/v1/overview` (5s refresh): active runs, 24h completion and success rate,
  workers online/capacity, queue ready/due/in-flight, pending outbox, schedules enabled, recent runs.
- **Workflows**: list with keyset pagination; "Register workflow" dialog posts a YAML definition.
- **Workflow detail**: version selector, DAG (React Flow) plus task inspector, parameters, versions
  table, canonical definition JSON; "Run workflow" dialog prefilled from parameter defaults and posts
  with an `Idempotency-Key`; "Add version" dialog.
- **Runs**: workflow/status filters synced to the URL query string, cursor pagination.
- **Run detail**: summary, live SSE subscription (`/api/v1/runs/{id}/stream`) with 2.5s polling as a
  fallback, DAG with per-task status, attempts with errors and outputs, run input/output, captured logs,
  event timeline, cancel with an inline two-step confirmation, retry for failed/timed-out runs.
- **Workers**: live table; worker detail with registration data and recent attempts.
- **Schedules**: list, create dialog (Radix Select, cron, timezone, JSON input), pause/resume, delete
  with inline confirmation.
- **Metrics**: window selector (6/24/72/168 hours), latency p50/p95/p99, utilization, retry rate, Recharts
  area and bar charts of hourly buckets; empty windows render zero values instead of invented data.
- **Audit log**: visible to owner/admin only; shows the newest 100 entries.

## Accessibility and responsiveness

- Native buttons and links for actions and navigation; every form field has a visible label; dialogs use
  Radix Dialog (Escape to close, focus management); selects use Radix Select; tabs use Radix Tabs.
- Visible focus outlines, `cursor: pointer` on enabled controls, 44px minimum tap targets on mobile for
  buttons and inputs, responsive tables with horizontal scroll containers, no page-level horizontal
  overflow at 390px wide on the tested pages.
- Error, empty and loading states exist on every data view.

## Verification performed

- `npm run build` (TypeScript type check with strict settings + Vite production build) passes.
- A scripted headless Chrome click-through against the real API, scheduler and worker (using the
  gitignored helper in `.tools/browser-check`) verified: login, overview data, workflow list, DAG render,
  run dialog with parameter template, live run completion, logs and events tabs, UI cancel, runs list,
  worker detail, schedule create/pause/delete, metrics charts, audit log, mobile overflow 0px on four
  pages, mobile navigation and sign out. Remaining console errors were one expected 401 from the initial
  session probe while logged out and one 404 for the missing favicon.

## Known gaps

- No automated frontend test runner (unit or e2e) is committed; verification was manual/scripted from a
  local helper outside the repository.
- No dark theme, no favicon asset, no organization-creation dialog (the API supports it), no audit
  pagination.
- The `antislop` delivery gate was not independently re-audited after the final build; the label above
  must stay until a design direction is confirmed.
