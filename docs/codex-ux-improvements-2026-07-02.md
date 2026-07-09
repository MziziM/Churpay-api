# Churpay UX improvements — Codex implementation brief (2026-07-02)

**From:** Claude (design/UX review) · **For:** Codex (implementation)
**Visual sources of truth (open in browser, match them):**
- `churpay-api/public/admin/mockups/ux-improvements-exec.html` — before/after for Phase 1–2 items
- `churpay-api/public/admin/mockups/admin-portal-next-improvements.html` — target UI for Phase 3 items
- `churpay-web/public/projects-redesign-mockup.html` — target UI for Phase 4 (existing spec)

**Serve locally:** `python3 -m http.server 8755 --directory churpay-api/public` (portals) · `npm run dev` in `churpay-web` (marketing).

## Global rules
- Beta portals ship `data-theme="light"`. Reuse existing tokens (`/brand/tokens.css`, `dashboard.css` vars: `--ink --muted --card --line --line2 --grp --mint --ok --warn --bad --teal`). No new dependencies. No new fonts or colours.
- **Do not touch Classic** (`admin/index.html`, `admin/app.js`, `admin/styles.css`) except where a task names it.
- Beta portal files: `churpay-api/public/admin/beta.html`, `churpay-api/public/super/beta.html`, `churpay-api/public/super/support-beta.html`. They share the same engine pattern (`apiRequest`/`safeRequest`, `live` state, `renderX` functions) — implement shared behaviour identically in all three.
- Work phase by phase; each numbered item should be one commit.

---

## PHASE 1 — Trust & correctness (ship first, all small)

### 1.1 Failed ≠ empty (all three beta portals)
Today a failed API load renders as a healthy zero-state ("R 0.00 · live", "Payment reliability is clear", empty states saying "Connected"). Fix at the shared layer so every card inherits it:
- Track per-feed failure (safeRequest already collects errors in `live.errors`). Any card whose backing request failed gets class `is-error`: dashed border, muted "Couldn't load" in place of the value, small teal "↻ Retry" link that re-runs that feed only.
- Status badges: "live"/"Live"/"Clear"/"Connected"/green pips may render **only** when the backing request succeeded. On failure show nothing (the is-error state is the status).
- "Needs attention" checklist items backed by failed feeds show a grey pip + "Couldn't check — retry", never a green "…is clear".
- Admin tab checklist: replace "Some live reports limited · 65 report(s) need review" with named feeds: "3 data feeds couldn't load — giving, payouts, attendance. Retry."
- Support beta banner: never print response bodies. Format: **"Some data couldn't load."** + "Churches, payouts and N more feeds are unavailable right now. Loaded data is still accurate." + one "Retry all" button. Log details to console only.
- Notification bell: no red dot unless there is ≥1 real unread item (see 3.6; until then, dot only when a payload actually loaded with items).
**Accept:** with the API server stopped, no green badge or "live" text appears anywhere in any beta portal; every failed card shows Couldn't load + Retry; support banner contains no HTML/URLs.

### 1.2 Empty charts: clamp at zero
All trend charts (admin Home giving trend, Finance overview, People trend, super income trend) currently auto-scale to `R1 / R0 / -R1 / -R1` with no data.
- With no data: y-axis min = 0, no negative labels. Render ghost bars (existing `--line2` fill) + centered empty message + CTA: giving trend → "No gifts recorded yet this month" + "Record first gift" button routing to Record giving; other charts get equivalent copy/CTA.
**Accept:** no chart anywhere renders a negative axis label when the dataset is empty.

### 1.3 Copy sweep — migration voice → task voice (beta portals)
Exact replacements (grep each string):
| Current | Replace with |
|---|---|
| "Post a manual giving record to the same finance endpoint Classic uses." | "Record a gift received in cash or EFT. It appears in finance immediately." |
| "Review the live member list, export people, import member CSV/XLSX files, and edit profiles without leaving beta." | "Add members, import a CSV, or edit any profile." |
| "Connected — appears here as soon as there is data" (all variants) | Contextual: "No groups yet. Create your first group to organise members." / "No upcoming events yet. Create an event to see it here." etc. — name the object and the next action |
| "Beta workspace connected · classic remains available from the switch" | "Workspace active · you can switch to the previous portal anytime" |
| "Submit a church project using the same Classic Projects endpoint." | "Create a project your members can give to." |
| "Review live church projects and submit new projects from beta." | "Create and manage projects your members can give to." |
| Any remaining user-visible "beta", "Classic", "endpoint" in helper copy | Task-language equivalent ("this portal", "the previous portal", or drop) — the Classic/beta **switch buttons** keep their labels |

### 1.4 Support signs into Support
`churpay-api/public/super/support-beta.html` redirects unauthenticated users to `/super/login/` which is titled "Super Admin".
- Pass a context param (e.g. `/super/login/?for=support`); when present the login shows: chip "Support workspace" (mint/ok colours, not red), title "Support sign in", subtitle "Help churches with issues, FICA and onboarding", button "Sign in to support". Auth mechanics unchanged.
**Accept:** visiting `/super/support-beta.html` signed out never shows the words "Super Admin".

### 1.5 Marketing: WhatsApp FAB must never cover consent (churpay-web)
Verified: at desktop the floating WhatsApp button sits exactly on the cookie banner's "Accept all" (elementFromPoint returns the FAB). It also covers footer legal links.
- While the consent banner is mounted, offset the FAB above it (bottom = banner height + 12px), all breakpoints; FAB returns after a choice. Give the footer enough bottom padding that the FAB never covers its links.
**Accept:** with the banner visible at 375/768/1440, clicking the centre of "Accept all" registers on the button.

### 1.6 Marketing: never publish a zero (churpay-web)
The stats band renders API values verbatim — during failure/low data it shows "R0 giving processed · 0 members · 0% South African built". The church-logo strip renders an empty section on failure.
- "South African built" becomes hardcoded `100%` (never fetched).
- Live metrics render only above floors (giving ≥ R100 000, members ≥ 100, attendance ≥ 100 — constants at top of file). If any floor fails or the fetch errors, swap the whole band to static trust facts: `100% South African built · POPIA Compliant by design · Paystack PCI-DSS payments · 18A SARS receipts built in` (see exec mockup §05).
- Logo strip: if the logos fetch fails or returns < 3 logos, remove the section entirely (including heading).
**Accept:** with `api.churpay.com` unreachable, the homepage shows no zeros and no empty logo section.

### 1.7 Marketing: /projects error + duplicate nav (churpay-web)
- The projects fetch-failure message ("We could not load projects right now.") is visually lost on a blank page. Give it a designed state: centered card with icon, that copy, and a "Try again" button that refetches; keep the page hero visible above it.
- "Projects" appears twice in the header (current-page chip + nav item). Remove the duplicate chip (keep the standard nav item with its active style, consistent with other pages).

### 1.8 Marketing: GA double-tagging (churpay-web)
Two GA4 measurement IDs currently both fire (`G-6G183QD42S` and `G-KRWTWR19SC`). Confirm which is canonical with the owner; ship a single-ID config (env-driven `VITE_GA_MEASUREMENT_ID`, fallback to the canonical one).

### 1.9 Brand casing sweep (churpay-web) — needs owner sign-off
Copy mixes "ChurPay" (body), "Churpay" (title/footer), "churpay" (wordmark). **Proposed rule:** "Churpay" everywhere in prose, including product names ("Churpay Growth", "Churpay Starter", "Churpay Church+"); wordmark stays lowercase. Apply only after the owner confirms; keep it one mechanical commit.

---

## PHASE 2 — Admin beta parity & finance legibility

### 2.1 Project create/edit form — full redesign (beta; classic adopts the media block)
**Visual + behavioural source of truth: `churpay-api/public/admin/mockups/project-setup-redesign.html` — a fully working mockup; open it, drag photos in, type, and match it.** Replace the beta Create/Edit project forms with this layout:
- **Photos first:** large drag-and-drop zone (drop, click-to-browse, or paste). On upload the zone becomes a thumbnail grid (max 6): first photo carries a "Cover" badge, hover shows remove (×) and "Make cover" (moves to front), an "Add photo" tile appears while under 6, brief optimising shimmer per new image. Reuse classic's `readFileAsDataUrl` downscale/compress (2MB guard, friendly error). "Add from a link instead" is a collapsed secondary affordance — URLs are never the primary path.
- **Details:** big title input (60 max) · Fund + Target amount (R-prefixed, live thousands formatting, quick chips R25k/50k/100k/250k) · optional target date with helper "adds a days-left countdown" · visibility segmented control (Public/Members only) with helper text that changes per choice · summary with 140-char counter · optional story.
- **Live donor preview (sticky right column):** renders the actual project card — cover photo (+ "1/N" count), church avatar+name, title, summary, progress bar, "R 0 raised of R {target}", days-left, Give button — updating on every keystroke.
- **"Ready to publish?" checklist:** photo / title / target / summary tick green as completed; Publish button stays disabled until all four pass. Save draft always available.
- Submit in the payload shape the endpoint already accepts (classic proves it). Classic's form should adopt at least the photo block (drop-zone grid replacing the URL field + separate preview box).
**Accept:** on beta, create a project with 2 photos dragged from disk — previews visible, cover reassignable, Publish disabled until checklist complete, preview card matches what `/projects/{slug}` renders; >2MB file shows the friendly size error.

### 2.2 Sub-nav grouping (beta admin)
Finance and Church Life each render ~11 flat chips. Group them (see exec mockup §02) — pure markup/CSS, no route changes:
- **Finance:** "Money in" → Overview · Transactions · Cash giving · Recurring · Funds · 18A; "Money out" → Payouts · Expenses · Payroll · Budget · Bank imports. Group label: 11px uppercase muted + directional arrow icon (`ti-arrow-down-left` / `ti-arrow-up-right`).
- **Church Life:** "Sundays" → Attendance · Services · Check-in · Children; "People care" → Care · Prayer · Groups · Volunteers · Follow-ups(Insights); "Comms" → Events · Broadcasts.
- On mobile the groups stack; chips wrap inside their group (no sideways scroll).

### 2.3 Money tables get progress + thumbnails
Wherever an amount has a target (Projects table, Budgets, Funds):
- Add a progress column: 7px rounded bar (`--teal` on `--line2`) + "68% of R 900k" caption. 
- Projects table: 34px rounded thumbnail column (first image); missing image → dashed warning tile + status "No photo" in `--warn`. (See admin-improvements mockup, last section.)

---

## PHASE 3 — Admin portal upgrades (see admin-portal-next-improvements.html for target UI)

### 3.1 Payout hero on Home (§01)
Add a full-width payout hero card above the KPI row: dark teal gradient (`#0E3F38 → #0A5A4E`), label NEXT PAYOUT, amount 38px/800, meta line "Friday 20 Jun · {bank} ···· {last4} · {n} funds included", status chip (Settling/Scheduled/Paid), white "View breakdown" button → Finance → Payouts. Data comes from the same payouts feed Finance already loads; if it fails → 1.1 error state; if genuinely no pending payout → card shows "No payout scheduled" + "View payout settings".
KPI row becomes: Giving (month) · **Cash to verify** (replaces Attendance on Home; amber count when >0) · People · Follow-ups.

### 3.2 First-run activation journey (§03)
Define `activated = paystackConnected && funds.length > 0`. When false, Home renders the setup card instead of the dashboard: title "Get {church name} ready to receive giving", progress bar "N of 4 done — about 10 minutes away", steps: 1 Create church profile → Admin/Church profile; 2 Connect Paystack → Admin/Integrations; 3 Create your first fund → Finance/Funds; 4 Share your giving link & QR → Finance/Overview New link. Completed steps: mint tick + strikethrough. Each pending step has its action button inline. Once activated, normal Home (with 3.1) takes over permanently.

### 3.3 Receipt moment on money actions (§07)
After a successful Record giving (extend later to cash counts/expenses): replace the thin "saved" toast with a receipt card (white, 4px `--ok` left border, shadow): title "R {amount} recorded to {fund}", body "Added for {donor} · appears in this month's finance summary and on their giving statement.", actions **View statement** (routes to donor statement) · **Undo** · **Record another** (reopens the form cleared). Undo: if a void/delete endpoint exists for the created record use it within a 30s window; if none exists, omit the Undo button (do NOT fake it) and note the missing endpoint in the PR description.

### 3.4 Mobile first-class (§04)
- **Header collision (bug):** at ≤640px the church-context name renders under the Classic pill. Fix the topnav grid so name truncates with ellipsis and never overlaps controls.
- **Bottom nav:** at ≤760px move the 5 main tabs to a fixed bottom bar (icon + 10px label, active = `--teal`), hide the top `.nav` row, add matching `padding-bottom` to the page and to any fixed toasts.
- **Tables → cards:** at ≤640px the main list tables (Recent giving, Transactions, Projects, Members) render as stacked rows: bold primary line, muted secondary line, right-aligned amount/status (see phone mock). Keep desktop tables unchanged.
**Accept:** at 375×812 — no header overlap; all 5 tabs reachable without horizontal scrolling; Recent giving readable without sideways panning.

### 3.5 Command palette (§05)
Upgrade the existing header search into a palette: opens on focus or ⌘K/Ctrl+K (overlay, 560px, shadow per mock). Sections: **Actions** (static registry: Record giving, Record cash count, Record attendance, Check-in, Create service, Broadcast, Add member, Create fund, New giving link, Create project — each routes to its tab + opens its form), **Members** (client-side filter of loaded member list), **Recent giving** (loaded recent rows). Keyboard: ↑↓ to move, Enter runs highlighted, Esc closes. First result pre-highlighted. Keep the existing status/date filter panel reachable via its icon.

### 3.6 Notification digest (§06)
Bell opens a 400px panel: header "Notifications · Mark all read"; rows = icon tile (ok/warn/info) + bold title + one-line detail + relative time; deep-link each row (payout → Finance/Payouts, cash → Cash giving, visitors → People/Follow-ups). Source events from already-loaded feeds (payout status changes, open cash counts, first-time visitors, failed feeds). Persist read state in localStorage. Red dot only when unread items exist.

### 3.7 Sunday mode (§02)
If a service is scheduled today (services feed): render a mint banner at the top of Home: pulse icon, "{Service name} is live · {time}" (or "…starts at {time}"), meta "N checked in — M children · cash count opens after second offering" (from check-in feed; omit parts not loaded), actions "Record cash count" + "Capture attendance". Not a service day → banner absent. Failed feeds → banner absent (never guess).

---

## PHASE 4 — Public projects redesign (churpay-web)
Implement the existing spec `churpay-web/PROJECTS_REDESIGN_SPEC.md` (visual truth: `churpay-web/public/projects-redesign-mockup.html`). It is fully written: scope, class prefixes, files, data. Honour its "do not touch EventsPage" warning. This is the donor-facing money page — treat as the largest single item in this brief.

---

## PHASE 5 — Classic portal (production) — safety fixes only
Classic is what churches use today, but it is being replaced by beta — so it gets **trust and friction fixes only, no redesign**. Policy: new features land in beta only; Classic changes must be small, surgical, and individually revertible.

### 5.1 Project form photo block
Covered by 2.1's last bullet: Classic's project form adopts the drop-zone thumbnail grid from `project-setup-redesign.html`, replacing the "PROJECT PICTURE URL" field + "MORE PICTURE URLS" textarea + separate preview box. The upload helper (`readFileAsDataUrl`) is already Classic code — this is markup + wiring.

### 5.2 Header identity dedupe (`admin/index.html` topbar)
`#churchName` (identity-main) and `#adminIdentity` (identity-sub) currently both render the church name — the header says "The Great Commission Church of Christ" twice. Fix at populate time: if the identity-sub value case-insensitively equals the church name, show the signed-in admin's name/email instead; if unavailable, hide the sub line. Also demote the always-visible red "Log out" button to ghost style (red is for destructive confirmation, not a permanent fixture next to Refresh).

### 5.3 Missing money is "—", never "R 0.00"
`formatMoney()` falls back to `"R 0.00"` for missing values and several summary bindings hardcode it (e.g. `financeLastPayoutAmount`). `formatOptionalMoney()` (returns "—") already exists. Sweep dashboard/finance summary value bindings: wherever the value is absent or the fetch failed, render via `formatOptionalMoney` — zero only when the API actually returned zero. Do not touch statement/export maths.

### 5.4 Cut-over nudge (build last, behind a flag)
A dismissible banner in Classic once beta reaches parity: "The new portal now does everything this one does — switch anytime, switch back anytime." Flag-controlled server-side so it can be enabled per church.
- **Done 2026-07-08:** Classic now renders the dismissible banner from `settings.classicCutoverNudge.enabled`; Super Admin can enable it per church via `classicCutoverNudgeEnabled`.

---

## QA checklist (run after each phase)
1. Kill the API → open each beta portal: no green/live states, no zeros presented as facts, banners human-readable (1.1).
2. 375×812 pass on beta admin + marketing home: no overlaps, no horizontal scrolling to reach nav (3.4 / 1.5).
3. Marketing home with API down: no "R0", no empty logo strip, consent fully clickable (1.5–1.6).
4. Beta: create a project with 2 uploaded photos end-to-end (2.1); recorded gift shows receipt card with working links (3.3).
5. grep beta html files for "Classic uses", "from beta", "endpoint" in user-visible strings → zero hits (1.3).
