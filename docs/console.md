# Console notes

> **Draft without direction.** The console was built in an autonomous session without an interactive
> design brief. The antislop mode question could not be answered interactively, so by the antislop rules
> the UI is labelled a draft without direction with the conservative default dials. The label is shown
> in the footer of every console page and on the login screen. Treat the visual language as a starting
> point, not a finished brand.

## Design read and dials

- Reading: internal developer operations console for teams running workflows, in an "operator's
> logbook" style.
- Dials: **ENERGY 1 / RHYTHM 1 / MOTION 1** (calm, consistent, hover and focus states only).

## One-line reasons for the major decisions

| Decision | Choice | Reason |
|---|---|---|
| Palette | Warm paper surface (`hsl(40 20% 97%)`), ink text (`#1c1a17`), deep teal primary (`hsl(176 72% 20%)`); amber marks waiting and running states | Dense tables and logs read best on a paper-like light surface with high contrast; status colours carry meaning rather than decoration |
| Typography | IBM Plex Sans for interface text, IBM Plex Mono for identifiers, cron expressions, YAML, JSON, logs and DAG node names | The product is read by engineers scanning ids and payloads; monospace only where character alignment matters |
| Radius | 6px controls and cards, 4px badges | Compact tool-like geometry, not pill shapes |
| Theme | One light theme, no dark mode | Avoids shipping a second theme that was never verified; adding a theme toggle is a follow-up |
| Icons | Hand-written inline SVG chevrons, close, check, copy, menu and refresh; product name set in type as the logo placeholder, with an "S" favicon | No icon library dependency and no unconfirmed logo mark; a real logo needs owner confirmation |
| DAG canvas | React Flow with a subtle dot background inside the canvas only | Spatial orientation for dependency graphs; no page-level decorative grids |
| Motion | No looping animation: loading states use static text and skeleton blocks, and transitions are hover/focus colour changes | Matches MOTION 1; `prefers-reduced-motion` collapses what remains |
| Primary status | Overview leads with larger Active runs and Workers online cards; run status and latest version cards carry a left primary rule | Live operational state gets visual weight over historical totals |

## Pages and data sources

All data comes from the REST/SSE API; nothing is mocked.

- Login and Create account: `/api/v1/auth/login`, `/register` (cookie session).
- Overview: `GET /api/v1/overview` (5s refresh). Shows active runs, workers online/capacity, 24h completion and success rate, queue ready/due/in-flight, pending outbox, schedules enabled and recent runs.
- Workflows: list with keyset pagination; "Register workflow" dialog posts a YAML definition.
- Workflow detail: version selector, DAG (React Flow) plus task inspector, parameters, versions table, canonical definition JSON; "Run workflow" dialog prefilled from parameter defaults and posts with an `Idempotency-Key`; "Add version" dialog.
- Runs: workflow/status filters synced to the URL query string, cursor pagination.
- Run detail: summary, live SSE subscription (`/api/v1/runs/{id}/stream`) with 2.5s polling as a fallback, terminal-state refetch of events and logs so fast runs cannot miss the final event, DAG with per-task status, attempts with errors and outputs, run input/output, captured logs, event timeline, cancel with an inline two-step confirmation, retry for failed/timed-out runs.
- Workers: live table; worker detail with registration data and recent attempts.
- Schedules: list, create dialog (Radix Select, cron, timezone, JSON input), pause/resume, delete with inline confirmation.
- Metrics: window selector (6/24/72/168 hours), latency p50/p95/p99, utilization, retry rate, Recharts area and bar charts of hourly buckets; empty windows render zero values instead of invented data.
- Audit log: visible to owner/admin only; shows the newest 100 entries.

## Accessibility and responsiveness

- Native buttons and links for actions and navigation; every form field has a visible label; dialogs use
  Radix Dialog (Escape to close, focus management); selects use Radix Select; tabs use Radix Tabs.
- DAG task nodes are keyboard-focusable buttons with `aria-pressed`; Enter or Space selects a task for the
  inspector on the workflow Graph tab and the run Tasks and attempts tab. The definition-only DAG in the
  run Definition and I/O tab renders as static cards because it has no inspector.
- The mobile navigation drawer is a labelled modal dialog: focus moves into it on open, Tab cycles inside
  it, Escape closes it and focus returns to the menu trigger.
- Visible focus outlines are kept on buttons, inputs, selects, select options, tab panels and dialogs.
- Hover, active and disabled states exist on every button variant; `cursor: pointer` is set once in the
  base CSS layer and disabled controls use `cursor: not-allowed`.
- Tap targets are at least 44px on mobile for buttons, inputs, tabs, navigation items and inline
  table/breadcrumb links; responsive tables use horizontal scroll containers and no tested page has
  horizontal overflow at 390px wide.
- Text and non-text contrast meet WCAG AA: placeholders use full `muted-foreground` (7.31:1 on paper,
  7.63:1 on white), and input, select and card boundaries are at or above 3:1 against the page surface.
- Error, empty and loading states exist on every data view, including the workflow versions tab, the
  version selector and both version selects in the run dialog.

## Verification performed

- `npm run build` (TypeScript type check with strict settings + Vite production build) passes.
- A scripted headless Chrome click-through against the real API, scheduler and worker (using the
  gitignored helper in `.tools/browser-check`) verified: login, overview data, workflow list, DAG render,
  run dialog with parameter template, live run completion, logs and events tabs (including the final
  `workflow.completed` event on fast runs), UI cancel, runs list, worker detail, schedule
  create/pause/delete, metrics charts, audit log, mobile overflow 0px on four pages, mobile navigation
  focus trap and Escape restore, 44px mobile link targets, sign out and the logged-out login screen. The
  only console errors are the expected 401s from `/auth/me` while logged out.
- An independent anti-slop audit on 2026-12-25 checked contrast with computed WCAG ratios, keyboard
  paths and comment hygiene; its findings were fixed and re-verified. The follow-up browser pass
  verified the draft label, the `aria-pressed` login toggle, the favicon, the versions
  loading/error/retry states, keyboard Enter/Space selection of DAG nodes, the highlighted select
  option ring, the modal drawer focus trap and the sign-out redirect.

## Known gaps

- No automated frontend test runner (unit or e2e) is committed; verification was manual/scripted from a
  local helper outside the repository.
- No dark theme, no confirmed logo mark (the wordmark is a text placeholder), no organization-creation
  dialog (the API supports it), no audit pagination.
- The "draft without direction" label stays visible until a design direction is confirmed.
