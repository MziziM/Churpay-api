# Churpay admin dashboard — build spec (for Codex)

**Author:** Claude (design) · **For:** Codex (implementation)
**Design source of truth:** `churpay-api/public/admin/concept-dashboard.html`
(serve the API and open `/admin/concept-dashboard.html`, or `python3 -m http.server` from `churpay-api/public`)

This is a **phased** build. **Do Phase 1 (HTML/CSS) only and stop for review.** Do not wire data or touch live portal code until the static build is signed off.

---

## 0. Goal

Replace the admin portal's 10-tab IA with a clean, uniform 5-tab dashboard matching the concept file pixel-for-pixel. No features are removed — they regroup under 5 sections.

**5-tab IA:** Home · Giving · People · Church Life · Admin
(was: dashboard, finance, payouts, payroll, projects, jobs, members, operations, communications, settings)

| New tab | Absorbs |
|---|---|
| Home | dashboard / overview |
| Giving | finance · payouts/settlement · giving links · donors · recurring |
| People | members · attendance · groups · visitor follow-up |
| Church Life | services · events · children check-in · groups · communications/broadcasts |
| Admin | payroll · expenses/budget · 18A certificates · EMP201 · FICA/KYB · settings |

---

## 1. Design system (use the real tokens — do not hardcode)

- **Font:** Codec Pro via `/brand/tokens.css` (`--font`). Already WOFF2.
- **Logo:** `/assets/churpay-logo.svg` (header).
- **Brand:** teal `#09A895`, deep `#087F73`. Light theme only (`data-theme="light"`).
- **Concept palette (already in the file `:root`):** page `#F6F7F9`, grouped panel `#ECEEF2`, card `#FFFFFF`, line `#E4E7EC`, ink `#0F172A`, muted `#667085`, faint `#98A2B3`; status ok `#1D9E75`, warn `#BA7517`, bad `#D85A30`.
- **Radius:** card 14px, grouped panel 20px. **Shadow:** `0 1px 2px rgba(16,24,40,0.04)` only.
- **Type:** card title 15px/700, lead number 25px/800, labels 11–12px. Sentence case everywhere.

---

## 2. Layout anatomy (every tab is identical chrome)

1. **Flush header** (no card): logo · search pill (with filter circle) · nav pills (active = dark `--ink` pill) · settings + bell icon-circles · dark avatar pill. Sits directly on the page.
2. **Grouped panel** (`--grp` surface, one continuous rounded block):
   - top: **quick-action circles** (56px, flat `#E4E6EB`, primary `Record giving` = teal-filled) — Record giving · Pay out · Import bank · 18A certs · Broadcast · Add member.
   - below: **3 cards** (`grp-row c-3`, columns `1.3fr 1fr 1.15fr`).
3. **Secondary row** (`row c-2`, `1.55fr 1fr`): a wide card (table) + a side card (donut or list), on the page (white cards).

**Card chrome:** every card has a `circle-plus` ⊕ top-right (`.exp`, `#C4CAD4`, 22px). Optional `.lead` (big number + `▲%`). Optional `.sub` under the title.

**Per-tab card contents:** see the concept file — copy verbatim. Summary:

- **Home:** [giving area · needs-attention · giving-by-fund pill-bars] / [recent giving table · reconciliation donut]
- **Giving:** [giving trend area · by-method donut · this-month mini-stats] / [active giving links table · top givers list]
- **People:** [attendance area · congregation donut · this-month mini-stats] / [visitor follow-up table · groups list]
- **Church Life:** [attendance pill-bars · upcoming events list · Sunday mini-stats] / [groups list · broadcasts list]
- **Admin:** [budget-vs-actual grouped bars · compliance list · this-month mini-stats] / [payroll table · tax certificates list]

---

## 3. Charts (Chart.js 4.x — match the concept exactly)

- **Area/line** (`giving`, `attendance`): teal stroke `#09A895`, vertical gradient fill `rgba(9,168,149,0.26)→0`, `tension 0.4`, no points (hover only), x grid off, y light grid, `maxTicksLimit 5`.
- **Horizontal pill-bars** (`giving by fund`, `attendance by service`): single teal, `borderRadius:20` (pill), `barThickness:13`, **x-axis hidden**, value printed at the bar end via an `afterDatasetsDraw` plugin (R-k for money, plain int for counts), `layout.padding.right:52`, `grace:'14%'`.
- **Donut** (`reconciliation`, `by method`, `congregation`): `cutout:'72%'`, `borderRadius:6`, `spacing:3` (rounded segments + gaps), center label overlaid via absolutely-positioned `.mid`.
- Teal ramp for series: `#09A895 #087F73 #5DCAA5 #9FE1CB`; coral `#F0997B` for the "flagged/alert" slice only.

(The exact, working Chart.js config is in the concept `<script>` — reuse it.)

---

## 4. PHASE 1 — static HTML/CSS  ⟵ DELIVER THIS FIRST, THEN STOP

**Deliverable:** a static, reviewable page (no live data) that reproduces the concept across all 5 tabs.

- Extract the concept's inline `<style>` into a stylesheet (e.g. `admin/dashboard.css`); keep class names.
- Tab switching: plain JS, `data-tab` buttons toggle `.panel.active` + lazy-init that tab's charts once (pattern is in the concept).
- Use placeholder data (the concept's numbers are fine) so layout is verifiable.
- Must render with real Codec Pro + logo (link `/brand/tokens.css`, `/assets/churpay-logo.svg`).
- **Acceptance:** open in a browser at ~1320px wide; all 5 tabs match the concept; charts render; no console errors; responsive collapse works ≤920px.

**STOP. Request review here.** Do not proceed to Phase 2 until approved.

---

## 5. PHASE 2 — data binding (after sign-off)

Wire each card to existing endpoints (all mounted under `/api`; **verify exact path + query params in the route files before use** — do not invent endpoints). Reference files: `churpay-api/src/routes.payments.js`, `routes.super.js`, `routes.public.js`.

| Card | Likely endpoint (verify) |
|---|---|
| Home KPIs / giving totals | `/api/admin/dashboard/totals` |
| Giving area, recent giving | church transactions (`/api/churches/me/transactions`) |
| Giving by fund | `/api/funds`, `/api/churches/:id/funds` |
| Payouts / ready to settle | `/api/payouts`, `/api/payouts/anomalies` |
| Reconciliation | `/api/admin/statements/summary` |
| Giving links | `/api/giving-links` |
| Recurring active | `/api/recurring-givings` |
| Members / congregation | `/api/admin/members` |
| Events / groups | `/api/church-life/events`, `/api/church-life/groups` |
| Payroll | payroll routes in `routes.payments.js` (search `payroll`) |
| 18A / EMP201 / compliance | certificate + `settlement-kyb` routes |
| Super analytics (if reused) | `/api/super/analytics/overview` |

- Keep auth/role guards identical to current portal. Add empty/loading/error states per card.

---

## 6. PHASE 3 — integrate into the live portal

- Map onto the existing mechanism in `churpay-api/public/admin/`: nav `.nav-link[data-tab]` → panel `#panel-<tab>` toggled by `.hidden`; `switchTab(tab, pushHistory, opts)` at `app.js:4635`; reuse the in-panel sub-view pattern (`.operations-view` / `.finance-view`).
- **Alias old tab names** (finance, payouts, payroll, jobs, projects, operations, communications, settings) → `{section, subview}` so existing deep links, history, and shortcut tiles keep working. Do not delete old names.
- Preserve the recent `.hidden`-override fix, accessibility (aria-current, skip link, focus), and light theme.

---

## 7. Constraints

- No feature/panel deletion. No design reinvention — reuse the concept's components, classes, tokens.
- No new heavy deps (Chart.js is the only addition; confirm it's acceptable or use the portal's existing chart approach if one exists).
- Surgical, reviewable diffs. Run `npm --prefix churpay-web run build` and the admin `smoke:*-read` guards before finishing Phase 3.
- The concept file `concept-dashboard.html` is a reference only — move it out of `public/` or delete before production.

## 8. Report back (each phase)

Phase 1: link to the static build + screenshot of each tab.
Phase 2: the card→endpoint map you actually used (with verified paths).
Phase 3: old→new tab alias map, and which sub-view each old tab landed in.

## Build status (2026-09-11, Claude builds the locked admin portal)

Source of truth: `churpay-api/public/admin/nexa/{home,finance,people,life,forms,admin}-sunset.html` + `sunset.css` (tag design-lock-admin-2026-09-11). Built into the beta as a layer: `public/admin/beta-sunset.css` (lock tokens, Nova rail, pill tab bar, hero, pill sub-nav, cards, rows, status words, bricks, tables) and `public/admin/beta-sunset.js` (wraps the beta into `.nova` rail + main, moves the six-tab nav into the top bar with the week chip, "+ Record giving" and the who block, draws the six locked overviews from `window.betaLive`, tags them with the beta's section pages, adds counts to the sub-chips). `beta.html` only exposes `window.betaLive` and dispatches `beta:live-rendered`; every data panel, id and write path is untouched and the beta's own sections still sit under the sub-chips.

Overviews bound to live data: Home (month close steps, awaiting you, giving performance, reconciliation, month-close timeline, calendar & tasks, recent giving, Section 18A, Church Life this week), Finance (four KPIs, by rail, by fund, recurring plans, transactions table), People (congregation, visitors to members, follow-ups, directory), Church Life (attendance, children's check-in, services and events, serving, care), Forms (templates, active forms, trip workflow, responses, needs controls), Admin (church setup, branding, access, subscription, recent activity, setup checklist). Verified in the browser against the local test church.

Still open: super and support betas on the same shell; the Home "Calendar & tasks" card reads services, events, cash counts and follow-ups only; CHUR AI stays behind the rail button.

### Church calendar (2026-09-11)
Church Life › Calendar: the year's activities per church; Service activities create services automatically; weekly service times are "given". See `docs/church-calendar.md`.

### Church Life gap pass (2026-09-12)
- Sub-nav is the lock's pills (Attendance, Services, Check-in, Children, Care, Groups, Serving) with counts; the other beta pages live as page pills inside their group (Services: Calendar, Events, Broadcasts, Service plans, Rooms and equipment · Children: Child safety · Care: New converts, Prayer, Follow-ups · Serving: Volunteer coordination). The pill bar always sits under the hero (`placeSubnav`).
- Landing shows only the locked grid; the Attendance card's arrow reveals the records table. Hero "Service plan" chip opens Service plans. Hero line no longer claims "check-in opens 08:15".
- Children's card lists the church's rooms (`/api/admin/children/rooms`, church_resources ROOM) with seats; the Services and events card uses time words (Today, Tomorrow, N days, Deposits); the Serving table carries the "Cash count · recorder + witness" row from the cash count for the next service.
- Service plans page rebuilt in the lock language (`beta-plans.js`): service picker defaults to the nearest service, running order rows with illustrations and status words, item modal, templates, song library, print. Changes save as you go; the pastors app reads the order through `/church-life/services/:id/plan`.
- Fixes: service times render in local time on the Services and Check-in tables; services sort nearest-first; the live desk picks the nearest upcoming service (API `findLatestChurchService`); calendar activities only create services 120 days ahead (`SERVICE_HORIZON_DAYS`), the nightly job rolls forward; parent message delivery shows plain reasons; Child safety no longer sticks on "Working…"; the Follow-ups chip opens a page titled Follow-ups.

### Portal sign-in (2026-09-12)
The three sign-in pages (Classic `/admin/` entry that the beta redirects to, `/super/login/` for the owner and `/super/login/?for=support`) share `assets/brand/portal-auth-sunset.css` + `portal-auth-sunset.js`, replacing portal-auth.css. Layout: warm art panel (pale2, copy, il-sunday on sky) beside the card (wordmark + church circle, context chip, Welcome back, fields as sunset .fld, dark pill Sign in, text links, two-step note, il-usher). Every id and the auth scripts are untouched; the Classic photo scene and `!important` rules are neutralised by the stylesheet. Light and dark both drawn.

### Emails and the portal splash (2026-09-12)
- Every transactional email goes through `src/email-branding.js`, now in the sunset language: Figtree, page #F1F2F3 with a white 22px card, wordmark + a PNG illustration (assets/brand/email/*.png rendered from the sprite) beside the headline, status word chip, rows in a pale panel, dark pill action, dark-mode tokens. Builders accept an optional `illustration` (church, coins, cert, people, cal, gift, usher); otherwise it is chosen from the copy.
- The Classic admin and super entry pages' loading screen (`#loadingScreen`) uses `assets/brand/portal-splash-sunset.css`: warm pale ground like the app splash, church illustration, wordmark, three bricks, "Opening your church / workspace".

### Beta portal fixes (2026-09-12, evening)
- Overviews were duplicated on every re-render (Finance grew to hundreds of copies) because the host lookup used the panel key while the markup carried the tab name; `placeOverviews` now finds the first `.sunset-overview` child and prunes strays.
- The landing rule (only the locked cards on a tab's first section; a card arrow without a destination reveals the beta page beneath) now applies to Finance, People, Forms and Admin as well as Church Life.
- The notifications digest (bell) is styled in the lock language: card, warm unread rows, illustration-style icon circles, pill actions.
- The Churpay mark shows in the top bar on screens narrower than 760px, where the rail is hidden.

### Sub-pages in the lock language (2026-09-12, late)
- Every generated section page (the beta's `renderXPage` output) is restyled at the source in beta-sunset.css: transparent container, chip actions (dark chip for the primary), KPI tiles, subhead + table as one card, lock table rhythm (sentence-case muted headers, line-separated rows), status words instead of pills, sunset fields, warm "feeds could not load" band.
- Ten sections with locked frames now draw those frames from live data above the beta page (`SUBVIEWS` in beta-sunset.js): Finance › Cash giving, Recurring, Funds, Pledges, 18A; Admin › Users, Roles, Settings, Integrations; Forms › Builder. The beta page with its actions stays beneath and opens through a card arrow or the frame's own button (Approve Sunday's count, Invite someone, Add a device, Download poster pack, Start from a template).
- Where the lock shows data the product does not model yet (fund targets, role seats, printers), the frame says so in the row ("no target set", "Not yet") rather than inventing numbers.
- Forms, drawers, modals and the finance Reports page follow too: sunset fields (label above value in a pale block, no uppercase), chip actions with a dark primary, cards with the lock radius and shadow; the finance pack cover, story lines, schedules and callouts use the lock's weights and colours.
- Top bar (2026-09-12, late): the period chip opens a menu (this week, last week, this month, last month, custom range); the choice labels the Home hero and drives the Finance › Transactions filters. "Record giving" is hidden on Home and, elsewhere, opens the beta's Record giving action page on Finance after the live render, so the reload no longer wipes the form. Section jumps match the pill label, not its count badge.
- CHUR AI drawer (2026-09-12, late): card with the lock radius, warm mark, welcome panel in pale2, prompt chips, page-toned assistant bubbles and dark user bubbles, page-toned composer with a dark round send button; the launcher tile matches.


## Forms flow (2026-09-12)

Forms now stand next to Google Forms, with payments on top.

- **Builder.** Forms › Builder keeps the locked three-column frame (Fields · canvas · Form settings); the canvas shows the selected form's real questions with type and Required/Optional words. "Edit this form" opens the inline edit card and "New form" opens the create page. Both carry the question editor: a palette of answer types (short answer, paragraph, dropdown, checkbox, number, date, email, phone) and rows in the lock's row language (label, type, choices for dropdowns, hint, Required/Optional pill, move, remove). Templates seed questions until the admin edits a row. `betaFormFieldsPayload` sends typed objects; publish/pause resend `rawFields` so types survive.
- **API.** `normalizeAdminFormFields` and `adminFormRawFields` keep `options`, `placeholder` and `help`. Workspace submissions carry `answers` (label + value, matched on a shared slug between admin `_` names and public `-` names) and `answersText`. `GET /api/admin/forms/submissions/export?formId=` returns CSV (one column per question for a single form, an Answers column across forms).
- **Submissions.** Answers column, View sheet with every answer, Export CSV toolbar.
- **Emails.** Every public submission sends a receipt to the person (reference, host, amount, payment word, answers, "Complete payment" when checkout is pending) and a heads-up to the host (church contact or pastor email, or the organizer's) through the sunset email shell.
- **Public page.** `public/forms.html` is in the locked member-app language: church header (wordmark + logo from the form context), one phone-width column, field cards, consent rows, teal action, receipt card with the reference. Ids and the `answer:` key scheme are unchanged.
- Test: `churpay-api/tests/forms-flow-lock.unit.test.mjs`.

### Forms, part two (2026-09-12, evening)

Everything Google Forms has that a church needs, on the lock:

- **Answer types.** Short answer, paragraph, multiple choice (`radio`), checkboxes (`checkboxes`), dropdown (`select`), grid (`grid`: `rows` × `options`), linear scale (`scale`, `max` 5 or 10), date, number, email, phone, file upload (`file`), consent (`checkbox`). The public page renders choices as pills, grids as a table, scales as a numbered row.
- **Show when.** A question can carry `showIf: { field, value }`; the page hides it (inputs disabled) until the referenced answer matches, and the API drops hidden answers and only enforces `required` on visible questions.
- **Files as answers.** Stored in `churpay_form_files` (migration 20260912_2200), 8MB each, five per submission, PDF/JPG/PNG/WebP. Answers hold `{ fileId, filename, mime, bytes }`; admins download via `/api/admin/forms/submissions/:id/files/:fileId` (the View sheet shows a download link).
- **Edit after submit.** `settings.allowEdit` (default on) plus an HMAC edit link (`?edit=<submission>&token=`) in the receipt card and receipt email. `GET/PATCH /api/public/forms/submissions/:id?token=` load and save answers; payment fields never change; kept files stay unless replaced.
- **Closing date.** `closesAt` → `churpay_forms.ends_at`; the page shows "Closes 31 Dec", the context answers 410 with `closed: true` after that, and submissions are refused.
- Builder rows expose choices/columns, rows, scale top, hint, and the show-when pair; the form header adds "Closes on" and "Answers can be edited after submitting".

## Households (2026-09-13)

A real household record, automated from addresses, confirmed by people.

- **Data.** `church_households` (name, address, `address_key`, head, `source` AUTO/MEMBER/ADMIN/IMPORT, `status`) and `church_household_members` (role HEAD/SPOUSE/PARENT/CHILD/RELATIVE/LODGER/MEMBER, `status` SUGGESTED/CONFIRMED, `suggested_reason`). Migration 20260913_1000 backfills the old free-text household name/role fields.
- **Engine** (`src/households.js › reconcileHouseholds`). Address key = normalised street line (abbreviations expanded, tokens sorted) + suburb/city + postal code. Rules, never moving anyone out of a confirmed household: a child on a parent's kids record joins the parent's household as CHILD; members sharing an address key with the same surname join confirmed (reason `surname`); a different surname at the same address is a SUGGESTED membership (reason `address`); a household of one is never created. Runs after every admin profile save (debounced), on the Households page at most once a minute, and on "Look at addresses again".
- **Portal.** People › Households: counts, "Waiting for a yes" queue with Confirm / Not family, the households table (Open sheet with roles, confirm, remove, rename; Merge into…; Remove), New household action. Access: members or operations.
- **App.** Church Life › Household (`HouseholdScreen`): suggestion card ("Do you live with…? Yes / No"), one address for everyone (editing updates every member's profile), who lives here with roles, invite by phone (the other person confirms in their app), children from every adult's records, links to My children and Child safety.
- **Downstream.** The kids lookup used by the kiosk and the app now returns children of any confirmed adult in the household, so a spouse can drop off and pick up.
- Routes: member `GET/POST /church-life/household`, `PATCH …/address`, `POST …/members`, `POST …/confirm`, `DELETE …/members/:memberPk`; admin `GET /admin/households/workspace`, `POST /admin/households`, `PATCH|DELETE /admin/households/:id`, `POST|PATCH|DELETE …/:id/members[/:memberPk]`, `POST /admin/households/merge`, `POST /admin/households/reconcile`.
- Tests: `churpay-api/tests/households.unit.test.mjs`.
