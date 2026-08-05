# Codex Spec — Admin App Redesign (five-tab workspace)

Date: 2026-07-14
Design owner: Claude (mockup approved by Mzwakhe)
Implementer: Codex
Branch: `codex/admin-app-redesign`

## Reference design (source of truth)

`churpay-api/public/admin/mockups/admin-app-redesign.html`
Serve `churpay-api/public` and open `/admin/mockups/admin-app-redesign.html`. Five phone screens: Home, Money, People, Sunday, Setup. Match these, not your own interpretation.

Brand + type: identical system to the pastors app spec (`docs/codex-pastors-app-redesign-spec.md`) — teal `#09A895` for state, black cards for hero moments, Codec Pro via `Brand.fonts`, section headers as time labels, hairline-divided rows, screen padding 24. This is the **mobile app**, not the web portal — do not touch `churpay-api/public/admin/*` production files.

## The shape of the change

Today the app's admin experience is scattered: `AdminChurchScreen` (church profile form + link list, App.js ~18523), `AdminFundsScreen` (~18820), `AdminCheckInsScreen` desk/operations overview (~19061), `AdminQrScreen` (~23828), `AdminTransactionsScreen` — all pushed individually onto the member stack.

Target: a five-tab **admin workspace** navigator (Home · Money · People · Sunday · Setup) that becomes the admin's home surface. Rules:

- Same time contract as the pastors app: main screens show only this-week items, last-Sunday recap, and month-to-date aggregates. Exhaustive lists (transactions, member directory, fund editors) live one tap deeper.
- **Nothing deleted.** Existing screens keep working and keep their routes (deep links, kiosk mode, desk mode all still target them). The tabs re-home them: Money pushes `AdminTransactions`/`AdminFunds`; Sunday pushes `AdminCheckIns` (desk) and `AdminQr`; Setup embeds the `AdminChurch` profile/Paystack forms one level down.
- Entry point: wherever admins currently reach "Admin Workspace" (Profile / role routing) now opens the workspace tabs. Kiosk-mode profiles (`isKioskMode`) never see the workspace — they keep their existing kiosk routing.
- Pastors with admin rights keep the pastor tabs as primary; the workspace is reachable from PastorMore → "Check-ins desk"-style links as today.

## Screens

### 1. Home
- Greeting "Morning, {firstName}." + avatar.
- `THIS WEEK` — black hero card: given so far this week (R + gift count, from the transactions/operations summary), one action line ("Sunday's cash count is waiting — approve →" when a pending count exists).
- Below the card, max TWO rows of what's waiting on the admin:
  - "Approve Sunday's cash count · R{total} · {recorder} + {witness}" with amber Review pill → cash-count confirm queue (existing confirm/reject flow around App.js ~24282; counts arrive via the kiosk-spec endpoint).
  - "Payout on Friday · R{amount} ready · {bank ····}" with teal On-track pill — from Paystack settlement status (`getChurchPaystackStatus` + payout schedule). If payout data is unavailable, hide the row; never fake it.
- `LAST SUNDAY` — same trio component as the pastors app (attended + delta, visitors, new converts). Build it ONCE as a shared component both apps import. New-converts tile hides behind the same feature flag as the pastors spec.
- `THIS MONTH` — given (▲% vs last month) + new members joined.

### 2. Money
- `THIS MONTH` — R total (40px) + ▲% + 12-month bar chart (teal-soft bars, current month solid; reuse/restyle the pastor `MonthlyBarChart`).
- `WAITING ON YOU` — pending cash counts (each: total, recorder + witness, device label, Approve pill → confirm queue) and the payout row.
- `MORE` — two rows: "All transactions" → existing `AdminTransactionsScreen`; "Funds · {n} active" → existing `AdminFundsScreen`.

### 3. People
- `THIS MONTH` — two numbers: total members, joined this month.
- Search field → existing member search (`searchAdminChurchLifeCheckInMembers`); results push the existing member detail/registration flows.
- `THIS WEEK` — arrivals only, new converts first: new-convert rows (tag from kiosk spec, meta "welcome follow-up open/done"), app joins, returning visitors (visitor checked in ≥2 consecutive Sundays, from check-in history). Cap at ~5; no directory on this screen.

### 4. Sunday
- Live mode (service in progress): `LIVE NOW · {service}` — two tiles: checked-in count (teal-soft; existing live check-ins summary) and kids in/out (black; children summary). Weekday mode: `LAST SUNDAY` recap using the same tiles.
- `DESKS` — three rows: Door desk, Kids desk (→ `AdminCheckIns` with the matching mode), QR posters (→ `AdminQr`).
- `TABLETS` — the church's kiosk access logins (from the kiosk usernames/PINs feature, commit `7464b2d9`) with location label. Online pill only if a last-seen heartbeat exists; otherwise show the row without a status pill — do not invent status.

### 5. Setup
- Black church card (initials/logo, name, city · member count) — data from `getMyChurchProfile`.
- `MONEY` — "Get paid · Paystack · {bank ····}" with Connected/Not connected pill → the existing Paystack connect flow from `AdminChurchScreen` (verify/connect/disconnect logic moves here unchanged); "Funds · {n} active" → `AdminFundsScreen`.
- `CHURCH` — "Profile & logo" (existing church profile form one level down), "Team & roles" (existing staff role management), "Devices & access" (kiosk logins + counter PINs admin — PIN management ships with the kiosk spec).

## Dependencies on the kiosk spec (`docs/codex-kiosk-children-redesign-spec.md`)

Cash-count queue rows, counter PINs under Devices & access, and the new-convert tag. Each surface hides cleanly if its dependency isn't deployed yet — same flag discipline as the pastors spec. Implement kiosk spec first.

## Acceptance checklist

- [ ] Admin roles land on the five-tab workspace; kiosk profiles never do; member/pastor tab behaviour unchanged.
- [ ] Home shows at most two waiting-on-you rows; hero card reflects real week-to-date giving.
- [ ] Cash-count approve flows through the existing confirm/reject queue and shows recorder + witness names.
- [ ] Last Sunday trio is a shared component with the pastors app; converts tile feature-flagged.
- [ ] Money/People/Sunday/Setup follow the time contract — no full lists or editors on main screens; all existing screens still reachable and functional (transactions, funds, QR, desk, Paystack connect, profile form).
- [ ] Payout and tablet-status rows hide when their data source is unavailable — nothing faked.
- [ ] No API changes beyond kiosk-spec dependencies.
