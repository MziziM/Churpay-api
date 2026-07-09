# Codex handoff — Tier B (frontend-only sweep) ✅ DONE 2026-06-25

> Shipped & deployed. All four files return HTTP 200. B1 redirect + nginx `/support/` proxy;
> B2 real user menus w/ Sign out + disabled bells; B3 tab ARIA + keyboard nav across all three
> (super/support apply roles via JS); B4 focus-trap/Escape/restore on super+support modals &
> panels; B5 inline hex → CSS tokens; B6 admin Transactions w/ search + status + date filters +
> server-backed pagination + visible disabled refund placeholder (endpoint confirmed to support
> paging); B7 support error banner. Verified against working tree.

Status 2026-06-25. Follows Tier A (Super Beta Projects/Jobs/Legal — shipped). Tier B is
**frontend-only: no backend routes change**. Apply across all three beta portals. Reuse existing
chrome (`/brand/tokens.css`, `/admin/dashboard.css`, Tabler icons, `apiRequest`/`safeRequest`/
`formatMoney`). Match existing code/style exactly — no new palettes, no new fonts, no new design
system. Keep Classic portals untouched.

Line numbers below are current as of 2026-06-25; re-grep before editing if files have moved.

Files:
- `churpay-api/public/admin/beta.html` (~6339 lines)
- `churpay-api/public/super/beta.html` (~2592 lines)
- `churpay-api/public/super/support-beta.html` (~939 lines) — **canonical**
- `churpay-api/public/support/beta.html` (~939 lines) — **duplicate, replace with redirect**

---

## B1 — Collapse the duplicate support file
- `public/support/beta.html` is byte-identical to `public/super/support-beta.html`. Its only
  non-shared logic is the `file:`-protocol redirect to `/super/support-beta.html`
  (support/beta.html:8-9).
- **Action:** replace the entire contents of `public/support/beta.html` with a minimal HTML
  redirect to `/super/support-beta.html` (preserve `location.search + location.hash`), so there
  is one source of truth. Do **not** delete the path — keep the URL working in case it's linked.
- Verify: loading `/support/beta.html` lands on `/super/support-beta.html`; grep confirms no
  second copy of the portal markup remains.

## B2 — Dead chrome: notifications bell + user menu / sign-out
Applies to `super/beta.html` (bell :93, `.me` :94) and `super/support-beta.html` (bell :65,
`.me` :66).
- **Bell:** has no handler and an empty `<b></b>` badge. Until there's a real notifications
  source, **hide the empty badge** (don't render a stray dot) and either remove the button or
  give it a clearly disabled/no-op state with `aria-disabled="true"`. Do not ship a live-looking
  dead control.
- **User menu:** the `.me` block (avatar + name + `ti-chevron-down`) has no menu. Convert the
  trigger to a real `<button>` (keyboard reachable), add a small dropdown containing at minimum
  **Sign out**. Sign out = clear the portal token (`churpay.super.token`; support uses the same
  `TOKEN_KEY`, support-beta.html:227-228 `redirectToLogin()` already does exactly this — reuse
  it) and redirect to `/super/login/`.
- Verify: keyboard can open the menu and trigger sign-out; bell shows no empty badge.

## B3 — Tab semantics + keyboard navigation (all three portals)
There is currently **no** `role="tablist"` anywhere. Top nav and every `.section-tabs` group are
plain `<button>`s.
- Add to each tab group: `role="tablist"` on the container; `role="tab"`, `aria-selected`
  (true/false), and roving `tabindex` (0 on active, -1 on others) on each tab; `role="tabpanel"`
  + `aria-labelledby` on the corresponding panel.
- Keyboard: ArrowLeft/ArrowRight move selection within a tablist (wrap around), Home/End jump to
  first/last, Enter/Space activate. Keep mouse behaviour and all classes/visuals identical —
  this is semantics + key handlers only.
- Do this once as a shared helper if the tab-switch logic is already centralised; otherwise apply
  per group. Verify with keyboard-only walkthrough + a screen-reader spot check.

## B4 — Modal focus management (super + support)
Modals set `role="dialog"` + `aria-modal` but do **not** trap focus. Anchors:
- super/beta.html: `aria-modal` set at :463, :532, :1365, :1981, :2077, :2177 (formModal,
  actionModal, church-detail, doc-preview, full-table, etc.).
- support/beta.html: :260, :397, :491.
- **Action (shared helper):** on open → move focus to first focusable control in the dialog and
  remember the trigger; while open → trap Tab/Shift+Tab within the dialog; on close → restore
  focus to the trigger. Ensure **every** modal closes on Escape (support `actionModal` currently
  does not). Add `aria-labelledby` to any dialog missing it (super `formModal`).
- super church-detail full-screen panel (`openChurchDetail`, ~:1981 region): same treatment —
  focus in on open, trap, restore on close.
- Verify: open each modal, Tab cycles inside it, Escape closes, focus returns to the opener.

## B5 — Move hardcoded hex into tokens (all three portals)
Inline `<style>` and JS hardcode light-mode colours, bypassing `/brand/tokens.css`. Examples in
super/beta.html: text `#101828` (:28,:34,:41,:44,:48), muted `#667085` (:29,:35,:42,:49,:58,:70),
borders `rgba(16,24,40,...)`, toast `#0F172A` (:454), error `#ef4444` (:519,:611), chart palette
`T/T1/CO = #0DB39E/#AEE8D8/#F19978` (:366) and inline chart colours (:381-393). Same toast/error
hex in support-beta.html (:250,:316).
- **Action:** replace literals with existing CSS custom properties from `tokens.css` (text,
  muted, surface, border, danger, brand-teal, etc.). For canvas/Chart.js colours, read the
  computed CSS variable at runtime (`getComputedStyle(document.documentElement).getPropertyValue
  ('--…')`) instead of hardcoding. If a needed token genuinely doesn't exist, add it to
  `tokens.css` — do not inline a new literal.
- Note: this is so a future dark theme doesn't break; **do not enable dark mode now** (admin/
  super ship `data-theme="light"`). Visual output in light mode must be unchanged.
- Verify: grep the inline `<style>`/script blocks for `#`, `rgba(` — only token references or
  runtime reads remain; light-mode render is pixel-identical.

## B6 — Admin: full transactions table (replace top-12 cap)
- `renderGivingPage` caps `rows = allRows.slice(0,12)` (admin/beta.html:2598). Other lists also
  slice(0,12) (:2550 funds, :2803 deposits, :2924 children, :3093 trend) — transactions is the
  priority; the rest are lower-value.
- **Action:** build Finance → Transactions to match Classic (`admin/index.html` `txSearchInput` /
  `txStatusSelect` / `exportTxBtn`, ~1597-1654): search box, status filter, date range, and
  pagination or load-more. Use the existing transactions endpoint.
- **Confirm before building:** whether that endpoint accepts server-side filter/pagination params
  (check the route in `src/`). If it only returns a capped page, page client-side over what's
  returned and leave a `TODO(tierC)` for server-side paging. **Do not** silently keep the 12-row
  cap.
- Leave a per-row hook/placeholder for the future refund action (Tier C / C1) but do not wire it.

## B7 — Misc polish
- Admin: replace hardcoded "Beta access / Enabled" strings (admin/beta.html:266, :1613) with
  data-driven values or remove.
- Support: surface `live.errors` to the user (non-blocking banner/toast) instead of collapsing
  401/API failures into empty-states; distinguish "signed out" from "load failed".

---

## Acceptance / verification
- All three portals render with no JS console errors on the static preview server
  (`/admin/beta.html`, `/super/beta.html`, `/super/support-beta.html`).
- `/support/beta.html` redirects to `/super/support-beta.html`.
- Keyboard-only pass: arrow-key tab nav works; modal focus is trapped, Escape closes, focus
  restores; user-menu sign-out reachable and works.
- No hardcoded hex/`rgba()` left in inline `<style>`/script (only token refs or runtime reads);
  light-mode render unchanged.
- Admin transactions: search + status + date filters work; no hard 12-row cap.

## Out of scope (Tier C — needs backend, do not stub silently)
Refunds, real ticketing/assignment, server-backed support notes, global donor/transaction
search. See `codex-beta-portal-fixes-brief.md` Tier C.
