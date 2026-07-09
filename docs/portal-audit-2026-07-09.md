# Portal audit — tab by tab (beta + classic) — 2026-07-09

Method: live browser walk of every beta tab + subtab and classic Finance/Home/Payouts/People with production data, plus API smoke battery (blocked by expired token — rerun once a fresh admin token is on the server). Screenshots referenced in session. Fix owner suggestions: backend = Claude, portal UI = Codex.

## What passed cleanly
Reports (both portals — pack cover live, numbers match the DB to the cent, annual-summary dev copy fixed), Payouts (both — full fee splits), Check-in (1,194 check-ins, per-service actions), Cash giving + deposit reconciliation, Assets, Liabilities, Forms (incl. KYB gating), Admin setup/profile, public pages (96 smoke checks green).

## P1 — fix first
1. **Nightly broadcast spam.** "We miss you at church" fires every night ~02:00 to the AT_RISK_PREDICTED_HIGH segment (12 nights straight, 5–11 members). Dedupe is per-day only (`church-growth-jobs.js` → `runAtRiskAutoCampaignForChurch`, reserve = already_ran_today). Fix: per-member cooldown (exclude members nudged within N days, default 14, env-tunable) + campaign-level "segment unchanged → skip". Also "Messages used 0" contradicts 12 sent broadcasts.
2. **Paystack reliability shows Critical** (beta Admin → Integrations; webhook inbox 24 rows). Investigate cause; separately, beta Home renders the same signal as "Payment reliability is clear" + subtitle "Critical" — status/severity mapping crossed.
3. **Beta Expenses header stats lie by page size.** "Expenses loaded 50 / Total R 28,738.90" is the sum of the visible page, not the church totals (~195 / ~R 88k). Serve totals server-side; add a pending-review filter and approve action reachable from the "Pending review 23" card.
4. **Bank imports page is blind to history.** "Imports 0 · matched 0 · unmatched 0 · no statement imports loaded yet" despite 3 imports and 200+ rows in production. If stats are month-scoped, label the period; the import history list must show past imports (audit trail).
5. **Beta unauthenticated state masquerades as onboarding.** With a missing/expired token, Home renders the "Finish church activation" card (Connect Paystack / Create fund) with cached shell instead of redirecting to sign-in. Any API 401 should hard-redirect to login.

## P2 — broken displays
6. Church Life "Next service: `2026-07-05T07:00:00.000Z`" — raw ISO string AND a past date ("next" picks the previous Sunday).
7. "Upcoming events" lists past/draft/cancelled events; the events list is 100% test data ("east", "Easter COnference", "Codex QA Event…", "Pilot Ticket…", "Test"). Fix the filter (future + published only) and purge/archive test events.
8. Recurring rows: giver shows placeholder "Recurring giver", amount "R 0.00", frequency renders "3" (enum/index leak — should read like "Monthly"). All 3 rows are abandoned Pending Setup — consider auto-expiring.
9. Auto-generated follow-ups all show person = "Person" (name linkage broken); one real row ("Dimpho") works.
10. Children page shows 0 check-ins ever while service rows show 30 children on 5 Jul — headcount vs child-profile systems share one label; rename ("Children (headcount)" vs "Child desk") or link them.
11. Classic Home: "MEMBERS 111" disagrees with People (102) on both portals — Home counts something extra (staff/device/archived?). One definition everywhere.
12. Classic Home fund column wraps ("Tithe tithe" one char per line) + fund totals list the inactive duplicate funds (general/offering, tithe/tithes) as peers — merge historical totals into the active fund or mark "(inactive)".

## P3 — polish and copy
13. Pluralization: "1 gifts" (Home, By method), "1 payouts" (classic Payouts).
14. Zero/format rules: "R 0.00 · 0" pending-cash tile; 18A shows six zero cards + "R 0.00" when the feature is "Not enabled" (should be an enable-18A explainer); classic "Next payout R 0,00"; Budget/Liabilities zero walls acceptable but prefer "—".
15. Empty-state copy says "…loaded yet" in 6+ places (reads as loading, means empty): giving links, cash rows, 18A donors, budget rows, statement imports, children.
16. Brand casing: "paystack 100%" lowercase in By method.
17. Dev-voice copy: Visitors subtitle "so visitors stop disappearing inside the member table"; Groups empty state points to an "action button above" that isn't there.
18. Beta Transactions stat "595" counts rejected/test rows without qualifier (real counted gifts: 196).
19. Reports (both): surface `summary.pendingReviewExpenseTotal/Count` (API shipped 2026-07-09) per codex-reports-cleanup items 17–18; residual "196 GIFTS · 50 GIVER(S)" chip still uses "(S)".
20. Classic Finance chips Transactions/Statements/Funds/Budget are greyed — confirm intended retirement vs regression.
21. Admin → Users lists only device desk accounts; no staff/admin user management despite subtitle promising "user access controls".
22. All 20 services stay "Open" indefinitely — no close/auto-close.
23. Data hygiene: two "John Apple" Apple-review accounts (tag as QA), test events purge, and one canonical net figure — Home all-time (R 106,263.75), Overview net-to-church (R 105,270.39) and pack money-in (R 103,266.66) are three unlabeled variants.

## Not audited (sampled out)
Beta: Services, Attendance detail, Care, Prayer, Groups, Volunteers, Insights, Builder, Submissions, Roles, Branding, Projects, Church Jobs, Settings. Classic: Payroll, Projects, Church Jobs, Forms, Church Life, Comms, Setup. Super/support portals (need SUPER token). Mobile viewport. Recommend a second pass after P1/P2 land.
