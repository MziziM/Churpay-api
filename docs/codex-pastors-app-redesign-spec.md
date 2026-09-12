# Codex Spec — Pastors App Redesign (this week / this month)

Date: 2026-07-14
Design owner: Claude (v3 mockup approved by Mzwakhe)
Implementer: Codex
Branch: `codex/pastors-app-redesign`

## Reference design (source of truth)

`churpay-api/public/admin/mockups/pastors-app-redesign.html`
Serve `churpay-api/public` and open `/admin/mockups/pastors-app-redesign.html`. Six phone screens (Home, Services, Care, Comms, Finance, More). Match these, not your own interpretation.

Brand: teal `#09A895` for state/CTAs, black cards for hero moments (This Sunday, profile), Codec Pro via `Brand.fonts`, light surfaces, radii 12–20. Same locked system as the kiosk redesign.

## Redesign 2026-09-11 (source of truth; supersedes the brand line above and the RN type values below where they differ)
Reference: `churpay-api/public/admin/mockups/pastor-sunset.html`. Same six tabs, same one rule, same data calls. The screens are rebuilt with the **member app component set** (`docs/codex-member-app-sunset-spec.md` §2) so the pastor's app looks like the app their members hold:
- Type Figtree; section labels keep the `.mon` style already in the member app (12px, faint, uppercase tracking) with the exact time labels THIS WEEK / THIS SUNDAY / LAST SUNDAY / LATER THIS MONTH / THIS MONTH. No other uppercase.
- **Sunday card**: charcoal card with the church-front scene (`il-sunday`) on `art-sky` at the top, service name 20/500, venue line, **readiness bricks** (ten segments, teal for confirmed) and the readiness line. Used on Home and Services.
- Attention and list rows are the member `plist` rows: illustration, title, one meta line, **status word** at the end (Overdue / Today / Friday in art-dark, New / Ready / Sent in teal-deep). No red dots, no coloured pills.
- **Last Sunday trio**: three member tiles with illustrations (people, globe, giving heart); New converts is the solid teal-deep tile; delta shown as `▲12` in teal-deep.
- **This month** pairs: two white number cards (20/500 number, 11.5 muted label).
- Finance: the given card reuses the member "Given this year" component; chart bars `art-pale` with the current month teal; Approve is the member `btn sm teal`.
- Comms: compose card with the "more" illustration, placeholder text, audience chips (charcoal selected); this week's broadcasts as rows with read rate and the status word Sent; this month pair.
- More: member `mcard` profile card and plain rows; Sign out in art-dark text.
- Tab bar: the member pill tab bar with six items at 10px labels. Dark mode: follow the member app tokens (`onAction`, `tealSoft`).

## The one rule (why the last version was rejected)

The previous pastor screens were rejected as **cluttered**. Every main tab screen now answers exactly two questions: **what's happening this week** and **how is the month going** — plus one lively recap of **last Sunday** on Home. The contract:

- Main screens render ONLY: current-week items + last-Sunday recap + month-to-date aggregates.
- No stats grids beyond the mocked ones, no filter-chip rows, no paginated lists on main screens. Anything historical or exhaustive lives one tap deeper (detail screens / segments), or in the admin portal.
- Section headers are the time labels: `THIS WEEK`, `LAST SUNDAY`, `LATER THIS MONTH`, `THIS MONTH`. Keep them exactly.

## Scope

**In scope:** the six tab screens in `src/screens/PastorScreens.js` (`PastorHomeScreen` ~930, `PastorServicesScreen` ~1312, `PastorCareScreen` ~1523, `PastorCommsScreen` ~1932, `PastorMoreScreen` ~2127, `PastorFinanceScreen` ~3057). Presentation restructure — keep `usePastorScreenAccess`, `readPastorScreenData`, all existing data calls, pull-to-refresh, and the composer/detail screens (`ServiceComposerScreen`, `BroadcastComposerScreen`, `CareDetailScreen`, `AddExpenseModal`, `StatementUploadSheet`).

**Out of scope:** member tabs, kiosk screens (separate spec), admin portal, navigation registration in `App.js` (tab set stays Home/Services/Finance/Care/Comms/More).

## Screens

### Home (`PastorHomeScreen`)
Data already loaded here: `getPastorOverview`, `listAdminChurchLifeServices`, `listChurchLifeVolunteerSchedules`, `listAdminChurchLifeFollowups`, `listAdminChurchLifePrayerRequests`.

1. Greeting: "Morning, Pastor {firstName}." (existing `getPastorGreeting`/`getPastorFirstName`), avatar right.
2. `THIS WEEK` — black Sunday card: next service name/venue/date (existing `nextService` memo) + ONE readiness line ("Team almost ready — sound desk needs 2 →" from schedule assignment gaps; tap → Services). Below it max TWO attention rows (red dot = overdue follow-up assigned to pastor, teal dot = new prayer requests count). If more exist, the rows link into Care — never list more than two here.
3. `LAST SUNDAY` — the lively trio (3 tiles):
   - Attended `214 ▲12` — teal-soft tile; count from the most recent past service's check-in summary; delta vs the Sunday before.
   - Visitors `9` — amber-soft tile; visitor check-ins for that service.
   - New converts `3` — SOLID teal tile, white text; count of members tagged `new_convert` that Sunday (tag ships with the kiosk spec — if the tag/endpoint isn't live yet, hide this tile behind the same feature flag, do not fake it). Tap → Care filtered to new-convert follow-ups.
4. `THIS MONTH` — two plain numbers: given this month with ▲% vs last month, first-time visitors this month.

### Services (`PastorServicesScreen`)
Drop the Upcoming/Past/Insights segments from the top level.
1. `THIS SUNDAY` — black card: service, date/venue, readiness line "18 of 22 confirmed · sound desk needs 2 →" (schedule assignments vs required).
2. `LATER THIS MONTH` — plain rows (name, date) + Ready / Needs team pill (existing readiness logic).
3. Black FAB "+ New service" → existing `ServiceComposerScreen`.
4. Past services + insights (attendance avg, first-timers avg) move into the service detail / a "Past" link — off this screen.

### Care (`PastorCareScreen`)
Follow-ups and prayer requests merge into ONE list; no filter chips.
1. `THIS WEEK · {n} NEED SOMEONE` — rows: avatar initials, name, one meta line (need · assignee), right pill = Overdue (red) / Today / {day} (amber) / New (teal). Cap at what's due/open this week; overflow behind "View all" in the detail flow. Row tap → existing `CareDetailScreen`.
2. `THIS MONTH` — two numbers: visits & calls made (follow-ups completed this month), prayers answered (prayer requests marked ANSWERED this month).
3. Bottom teal button "Log a visit or call" → existing follow-up completion/log flow.
4. New-convert welcome follow-ups (from the kiosk spec) appear in this queue automatically.

### Comms (`PastorCommsScreen`)
1. `SAY IT ONCE` — compose card: placeholder "Message your church…", audience pills (Everyone · {count} / Members / Volunteers). Tap anywhere → existing `BroadcastComposerScreen` with the audience preselected. Channel choice (app/WhatsApp/SMS) lives inside the composer, not on this screen.
2. `THIS WEEK` — this week's sent broadcasts only: title, day · read-rate (or delivered count if read stats unavailable). Older history behind a "View all" in the composer/detail.
3. Automated messages move to a row inside the composer or More — off this screen.

### Finance (`PastorFinanceScreen`)
1. `THIS MONTH` — R total given month-to-date (40px), ▲% vs last month, then the existing 12-month `MonthlyBarChart` restyled: teal-soft bars, current month solid teal, no axis clutter.
2. `THIS WEEK` — exactly two rows:
   - "Sunday's cash count · R{total} · {recorder} + {witness}" with amber **Approve** pill → the cash-count confirm queue (kiosk spec dependency; hide row if endpoint not live).
   - "Biggest gift this week · R{amount} · {fund}".
3. Giving/Expenses toggle, fund breakdowns, `AddExpenseModal`, `StatementUploadSheet` move one tap deeper (an "All giving & expenses" push), keeping their existing logic.

### More (`PastorMoreScreen`)
Black profile card (initials, name, church · role), then five plain rows: Check-ins desk (→ `AdminCheckIns`), Volunteers, Profile & church, Switch to member view, Sign out (red). Nothing else.

## Type & spacing (RN values)

Screen title 30 ExtraBold; time-section headers 12 Bold uppercase +0.12em, `rgba(0,0,0,0.32)`; black-card title 23 ExtraBold; row title 15.5 Bold; row meta 12.5 News muted; trio numbers 26 ExtraBold; month numbers 27 ExtraBold. Rows are hairline-divided list items (no card-per-row borders). Screen padding 24. Dark scheme: keep existing `useTheme` dark palette; black cards become `elevated` with border.

## Acceptance checklist

- [ ] Every main tab shows only this-week / last-Sunday / this-month content; no filter chips, no long lists.
- [ ] Home: max two attention rows; trio shows real attendance delta, visitors, new converts; converts tile hidden when tag/endpoint unavailable.
- [ ] Services: readiness line + pills correct from schedule data; past/insights reachable but off the main screen.
- [ ] Care: one merged queue, pills by urgency; month counters correct; Log a visit works.
- [ ] Comms: compose-first; only this week's broadcasts listed.
- [ ] Finance: month number + chart + two weekly rows; cash-count Approve routes to confirm queue; deeper screen retains expenses/statement tools.
- [ ] All existing data calls, refresh, and detail screens still work; no API contract changes beyond the kiosk-spec dependencies.

## Build status (2026-09-11, Claude builds)

The six tabs now copy `pastor-sunset.html` frame for frame, sized from the 392pt lock through `ui()`: greeting card with date and drawn avatar; charcoal Sunday card with the church scene, readiness bricks and line; attention rows with illustrations and status words; the Last Sunday trio; This month pairs; Services with the `+` circle, Later-this-month rows and "Past services and insights"; Care with the merged person rows, month pair and the teal "Log a visit or call"; Comms compose card with the audience chips (Everyone / Members / Volunteers), this week's rows, month pair and the two links; Finance with the given card (▲% vs last month), the 12-bar chart, "Sunday's cash count · Approve" and "Biggest gift this week"; More with the charcoal profile card, four rows and Sign out. The six-tab pill bar is back (Home · Services · Finance · Care · Comms · More) and `PastorServices` / `ServiceComposerScreen` are registered in `App.js`.

Backend: `POST /admin/church-life/cash-counts/:id/confirm` (pastor role now holds `giving.cash.write`) confirms the counted envelopes; `GET /pastor/finance/overview` returns `biggestGiftThisWeek`. Verified on the phone emulator against headless renders of the lock (sheet `pastors-lock-vs-app.png`); Approve confirmed a pending count end to end.

Still data-dependent: readiness numbers need volunteer schedules; read rates need broadcast read stats; "doors 08:15" needs a `doorsOpenAt` on the service.

### 2026-09-12 · Running order
Services shows a "Running order" section for this Sunday, read from the portal's Service plans (`GET /church-life/services/:id/plan`): one row per item (start clock, title, minutes, leader, key, type word). Empty state points the pastor to Church Life › Service plans on the portal.
