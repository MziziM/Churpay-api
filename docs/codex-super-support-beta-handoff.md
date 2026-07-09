# Handoff — Super & Support beta portals

Status 2026-06-24. Built by reusing the admin-beta UI/UX. Both verified rendering (no JS
errors, correct nav, empty-states) against the static preview server.

## What shipped (front end)

- `churpay-api/public/super/beta.html` — served at `/super/beta.html`.
  - Reuses the **same** styles as admin beta: `/brand/tokens.css`, Tabler icons,
    `/admin/dashboard.css`. Same topnav/`.panel`/`.section-tabs`/`.card`/empty-state chrome
    and the same `apiRequest`/`safeRequest`/`formatMoney` engine.
  - IA (brief §4): **Pulse · Money · Churches · Growth · Admin**, with sub-tabs:
    Money → Income·Payouts·Transactions·Funds; Churches → Directory·Onboarding·Members;
    Growth → Analytics·CRM·Marketplace; Admin → Settings·Audit.
  - Auth: gates on `churpay.super.token`; redirects to `/super/login/`. Loads `/api/super/me`.
  - Wired (read) to existing endpoints via `safeRequest`: `/api/super/dashboard/summary`,
    `/churches`, `/church-onboarding`, `/payouts`, `/payouts/anomalies`, `/funds`,
    `/analytics/overview`, `/bookings/demo`, `/jobs`. Renders defensively (tolerates field-name
    variants) so it degrades to empty-states, never `NaN`/`undefined`.
- `churpay-api/public/support/beta.html` — served at `/support/beta.html`.
  - Same shell/engine. IA (brief §5): **Queue · Church 360 · Onboarding review · Notes**.
  - Auth: currently reuses `churpay.super.token` (see backend task S1 — needs a dedicated
    support login + role).
  - Wired (read): `/api/super/churches`, `/api/super/church-onboarding`,
    `/api/super/churches/:id` (Church 360 detail). Onboarding actions and support actions are
    **scaffolded stubs** (toast only) pending the guarded endpoints below.

## Backend work required (the front-end gate is NOT the security boundary)

### S1 — Add a `support` role + login
- Add a `support` role (or reuse the existing super `SUPPORT` superRole) with its own login at
  `/support/login/`, issuing a token scoped to support capabilities. Until then support/beta.html
  authenticates with the super token, which is acceptable only for internal testing.
- Per sign-off, the support role **can approve FICA** (view, approve, reject, request
  resubmission). It must NOT: move money, view company income/fees/financial control, change
  platform settings, or delete records.

### S2 — Endpoints support/beta.html calls or needs (each needs a server-side support guard)
| Capability | Endpoint (proposed) | Method | Guard |
|---|---|---|---|
| List churches (scoped read) | `/api/support/churches` (or reuse `/api/super/churches`) | GET | support |
| Church 360 detail (scoped read) | `/api/support/churches/:id` | GET | support |
| Church giving history (read-only) | `/api/support/churches/:id/transactions` | GET | support |
| Church payout history (read-only) | `/api/support/churches/:id/payouts` | GET | support |
| Resend receipt | `/api/support/churches/:id/resend-receipt` | POST | support |
| Resend payout statement | `/api/support/churches/:id/resend-statement` | POST | support |
| Resend verification email | `/api/support/churches/:id/resend-verification` | POST | support |
| Nudge / resume onboarding | `/api/support/onboarding/:requestId/nudge` | POST | support |
| FICA: list / detail / documents | reuse `/api/super/church-onboarding*` behind support guard | GET | support |
| FICA: approve / reject / request resubmission | `/api/support/onboarding/:requestId/{approve,reject,resubmit}` | POST | support |
| Support tickets CRUD | `/api/support/tickets*` (NEW — Queue tab) | GET/POST/PATCH | support |
| Internal notes CRUD | `/api/support/churches/:id/notes*` (NEW — Notes tab) | GET/POST/DELETE | support |

Front-end action hooks already in place: buttons carry `data-support-action` (Church 360) and
`data-onb-action` + `data-onb-id` (Onboarding review) — wire these to the endpoints above.

## Live wiring — pinned to real `/api/super/dashboard/summary` fields (verified in routes.super.js)
Response shape is `{ summary:{...}, providerPayouts:[...], recentTransactions:[...], churches:[...] }`.
super/beta.html now reads:
- Pulse cards: Company income = `summary.monthFeeTotal`; Payouts due = `summary.providerPayoutNetPayable`;
  Active churches = `summary.activeChurches`; Open alerts = count from `/api/super/payouts/anomalies`.
- Payouts-by-provider (table + bar chart) = `providerPayouts[]` aggregated by `provider` on
  `churchPayableAmount`.
- Money tab cards: Gross = `summary.totalProcessed`; Platform fee = `summary.totalFeesCollected`;
  Super-admin cut = `summary.totalSuperadminCut`; Failed payments = `summary.failedPayments`
  (replaced the non-existent "refunds" field).

## Follow-ups to reach admin-beta parity (optional, incremental)
- Charts use the SAME Chart.js engine as admin (vendor `/admin/vendor/chart.umd.js` + canvas
  fallback): company-income-trend line, payouts-by-provider bars, payout-health donut.
- **Income trend** is derived client-side from `recentTransactions` bucketed by month, because
  `/dashboard/summary` returns only today/week/month totals — no time series. For an accurate
  multi-month trend, add a small backend series (e.g. `monthFeeTotal` per month for last 6–12
  months) and point the line at `summary.monthlyTrend`.
- Member counts: `/api/super/churches` rows don't include a member count, so per-church member
  figures aren't shown. Add `member_count` to that query if wanted.
- support/beta.html is intentionally list-oriented (no charts) — add the same engine to Queue if
  a trend visual is wanted there.
- Confirm exact response shapes of `/api/super/dashboard/summary` and `/api/super/analytics/overview`
  and tighten the `pick()` field lists in super/beta.html (income, fees, refunds, visitors).
- Search box and notifications bell are present but not yet wired.
