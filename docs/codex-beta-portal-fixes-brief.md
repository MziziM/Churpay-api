# Codex brief — Beta portals UI/UX gap fixes

Status 2026-06-25. Source: UI/UX gap audit of the three beta portals (admin, super, support).
Goal: close the gaps without regressing the locked ≤5-nav IA. Reuse the existing shell/engine
(`/brand/tokens.css`, `/admin/dashboard.css`, Tabler icons, `apiRequest`/`safeRequest`/
`formatMoney`). **Do not** introduce new design systems, hand-picked colours, or new fonts —
match the existing chrome exactly. Codec Pro via `tokens.css` stays the only font.

Files in scope:
- `churpay-api/public/admin/beta.html` (~6339 lines)
- `churpay-api/public/super/beta.html` (~2182 lines)
- `churpay-api/public/super/support-beta.html` (~939 lines) — **canonical** support file
- `churpay-api/public/support/beta.html` (~939 lines) — **byte-identical duplicate, to delete**
- Backend: `churpay-api/src/routes.super.js`

Work is grouped by effort tier. Tier A = backend already exists, frontend wiring only. Tier B =
frontend-only, no backend. Tier C = needs new backend first (do not stub silently).

---

## Tier A — Backend-ready, wire the frontend (highest value / lowest risk) ✅ DONE 2026-06-25

> Shipped to `super/beta.html` and deployed (`?v=20260625tierA1`, HTTP 200). Projects review,
> Jobs moderation, and Legal editing wired to existing Classic-backed endpoints; beta boot now
> waits for `/api/super/me` before rendering role-based controls. No backend routes changed.
> Admin (A1-equivalent transactions) and the support-portal versions of these were not in this
> pass — see Tier B/C.

The endpoints below already exist and are guarded in `routes.super.js`. Read each route handler
for its exact request/response shape before wiring; render defensively (tolerate field-name
variants, degrade to empty-states, never `NaN`/`undefined`) consistent with the rest of beta.

### A1 — Super: Projects review panel (currently MISSING entirely)
- Endpoints: `GET /api/super/projects` (`routes.super.js:7473`), `PATCH /api/super/projects/:id`
  (`routes.super.js:7586`).
- Add a **Projects** surface under the **Growth** tab (or Churches — match the Classic placement
  in `super/index.html` `panel-projects`, index.html ~1186-1221). Reuse the existing
  `.section-tabs` + `.panel` + table chrome.
- Features to match Classic: status filter, church filter, search; per-row **Approve / Reject**
  actions calling `PATCH /projects/:id` with the status payload the route expects.
- Empty/loading/error states via `safeRequest` like the rest of the portal.

### A2 — Super: Jobs moderation write actions (currently read-only list)
- Endpoints: `GET /jobs` (`6453`), `POST /jobs` (`6555`), `PATCH /jobs/:jobId` (`6668`),
  `DELETE /jobs/:jobId` (`6898`). Note `POST`/`DELETE` require `requireSuperOwner` — surface a
  permission-aware disabled state if the signed-in user is not owner.
- In Growth → Marketplace (`renderGrowth`, super/beta.html ~1496-1499) add: status filter
  (DRAFT/published), per-row **Publish / Edit / Delete**, and an apply link. Match Classic
  `panel-jobs` behaviour (`super/index.html` ~1473-1530).

### A3 — Super: Legal document editing (currently read-only)
- Endpoints: `GET /legal-documents` (`8365`), `GET /legal-documents/:docKey` (`8389`),
  `PATCH /legal-documents/:docKey` (`8420`). All `requireSuperOwner`.
- In Admin → Settings (`renderAdmin`, super/beta.html ~1515-1516) make the legal-docs list
  editable: an edit dialog (reuse `formModal`) that loads the doc body via `GET …/:docKey` and
  saves via `PATCH …/:docKey`. Mirror Classic `saveLegalDocFromDialog` (`super/app.js`).

---

## Tier B — Frontend-only sweep fixes (no backend, apply across all portals) ✅ DONE 2026-06-25

> Shipped & deployed (B1-B7). Details in `codex-beta-tierB-handoff.md`.

### B1 — Delete the duplicate support file
- `public/support/beta.html` is **byte-identical** to `public/super/support-beta.html` (the file
  self-canonicalizes to `/super/support-beta.html` in its redirect script, lines 8-9).
- Replace `public/support/beta.html` with a one-line redirect to `/super/support-beta.html`
  (or delete it and update any inbound links). Keep ONE source of truth so they can't drift.

### B2 — Dead chrome: notifications bell + user menu / sign-out
Applies to `super/beta.html` (lines ~86-87) and `super/support-beta.html` (lines ~65-66).
- Notifications bell `<button aria-label="Notifications">` has no click handler and an empty
  `<b></b>` badge. Either wire it to a real source or remove it. If kept as a placeholder, hide
  the empty badge and give it a no-op-safe disabled state — do not ship a dead control.
- The `.me` user block + `ti-chevron-down` has no menu. Add a dropdown with at minimum
  **Sign out** (clear the relevant `churpay.*.token` and redirect to the login page). Make the
  trigger a real `<button>` so it is keyboard reachable.

### B3 — Tab semantics + keyboard nav (all three portals)
- Top nav and every `.section-tabs` are plain `<button>`s with no ARIA. Add `role="tablist"` on
  the container, `role="tab"` + `aria-selected` on each tab, `role="tabpanel"` +
  `aria-labelledby` on panels, and arrow-key navigation (Left/Right move between tabs, set
  `tabindex` roving). Keep existing classes/visuals untouched — semantics only.

### B4 — Modal focus management (super + support)
- `formModal`, `actionModal`, and the doc-preview/full-table modals set `role="dialog"` +
  `aria-modal` but do **not** trap Tab focus; focus can escape behind the panel.
- Add a focus trap (cycle Tab/Shift+Tab within the dialog), move focus to the first control on
  open, restore focus to the trigger on close. Ensure **every** modal closes on Escape
  (`actionModal` in support currently does not; `formModal` in super is missing
  `aria-labelledby` — add it).
- Super church-detail full-screen panel (`openChurchDetail`, ~1902): move focus into the panel on
  open, trap it, restore on close.

### B5 — Move hardcoded hex into tokens (all three portals)
- Inline `<style>` blocks and JS hardcode light-mode colours (e.g. `#101828`, `#667085`, `#fff`,
  toast `#0F172A`, error `#ef4444`, chart palette/`#0DB39E`). These bypass `tokens.css` and will
  render unreadable if a dark theme is ever enabled.
- Replace literals with the existing CSS custom properties from `/brand/tokens.css` (text,
  muted, surface, danger, brand-teal, etc.). For canvas/Chart.js colours, read the computed CSS
  variable values at runtime instead of hardcoding. Do not invent new tokens unless a needed one
  is genuinely absent — if so, add it to `tokens.css`, don't inline.

### B6 — Admin: full transactions table (replaces top-12 cap)
- `renderGivingPage` (admin/beta.html ~2596-2620) hard-caps `rows = allRows.slice(0,12)`.
- Build the full Finance → Transactions table to match Classic (`admin/index.html`
  `txSearchInput`/`txStatusSelect`/`exportTxBtn`, ~1597-1654): search box, status filter, date
  range, and pagination or load-more. Use the existing transactions endpoint; confirm whether it
  supports server-side filter/pagination params — if it only returns a capped page, page
  client-side for now and leave a TODO referencing C-tier backend paging.
- Reinstate the per-table search inputs that Classic had for members/events/children/donors
  where they were dropped (lower priority; same pattern).

### B7 — Misc polish
- Admin: replace hardcoded "Beta access: Enabled" / "Theme: Beta" strings (~266, 272) with
  data-driven values or remove.
- Support: surface `live.errors` to the user (a non-blocking banner/toast) instead of silently
  collapsing 401/API failures into empty-states. Distinguish "signed out" from "load failed".

---

## Tier C — Needs new backend first (DO NOT silently stub) ✅ DONE 2026-06-26

> **Full spec + completion notes: `codex-beta-tierC-backend-spec.md`.** Shipped: shared
> `payment-refunds.js`, guarded admin/super execute + support request-only routes, support
> tickets/notes tables+routes, donor/transaction search, all beta UIs wired. Key correction from that investigation:
> refunds are NOT greenfield — `gateway.refund()` (Paystack) + a metadata-based `REFUND_*` status
> model + `super_audit_logs` + the `OWNER/SUPPORT` role constraint already exist. Tier C mostly
> *generalizes* `requestChurchEventTicketRefund` (`routes.payments.js:12290`) rather than building
> from scratch.

These have **no existing route**. Build the backend route (guarded) before/with the UI, or
defer. If a placeholder UI ships, it must clearly read as "not available yet", never as working.

### C1 — Refunds (the #1 audit gap, absent in all three portals)
- No refund *route* exists, but a working refund *capability* does (see spec). Generalize it.
- Backend: add a guarded refund endpoint that calls the payment provider's refund API
  (Paystack/PayFast) and records refund status (`REFUND_REQUESTED` / `REFUNDED` /
  `REFUND_FAILED` — Classic admin already uses these statuses). Decide role boundaries: admin
  initiates, super oversees/approves, support requests (per the support role rules in
  `codex-super-support-beta-handoff.md` — support must NOT move money).
- Frontend: refund action + status filter in the admin transactions table (B6), an oversight
  view in super, and a "request refund" (non-executing) action in support.

### C2 — Support: server-backed tickets + assignment
- The support queue is synthesized from onboarding rows + payout anomalies; "owner"/"Mine"/
  assignment are faked. A real ticket entity (create/assign/status/priority/SLA) needs backend.

### C3 — Support: server-backed internal notes (replace localStorage)
- Notes persist to `localStorage` only (per-browser, not shared, no audit trail). Add a
  server-backed notes/audit-log endpoint keyed by church/entity, then repoint `saveNote`.

### C4 — Support/global donor + transaction search
- Support search only queries churches. Add a global donor lookup (name/email/phone) and a
  global transaction lookup (reference/date/status/amount) endpoint, then wire the search box.

---

## Acceptance / verification
- Verify each portal renders with no JS console errors against the static preview server
  (`/admin/beta.html`, `/super/beta.html`, `/super/support-beta.html`).
- Tier A: approve/reject/publish/edit/delete/legal-save round-trip to the real endpoints and the
  list reflects the change.
- Tier B: keyboard-only walkthrough — tab through nav (arrow keys), open a modal (focus trapped,
  Escape closes, focus restored), trigger sign-out. No hardcoded hex left in inline styles/JS
  (grep for `#0`, `#1`, `#4`, `#6`, `#e`, `rgba(` in the inline blocks).
- Tier C: do not mark done without the backend route; placeholder UI must read as unavailable.

## Guardrails (from project memory)
- Follow existing code/style exactly; match, don't reinvent. No new palettes/fonts.
- Admin ships `data-theme="light"` — render light by default; the token work is so a future dark
  theme doesn't break, not a mandate to enable dark now.
- Don't remove the Classic portals; beta is parallel.
