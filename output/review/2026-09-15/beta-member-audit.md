# Churpay beta platform and member app audit

15 September 2026 · Review only

## Assessment

The beta has a coherent visual identity and substantial working screen navigation. Its main weakness is the reliability of the information presented by the new overview layer: some amounts use the wrong period, partial lists appear complete, and capabilities are labelled available without checking the underlying capability. Fix those before expanding beta adoption. The member app needs better error/loading states and completion of the browser entry route and translations.

### Scope and evidence

- **Live:** authenticated church-admin beta Home, Finance overview, People, Church Life, Forms, Admin and Integrations. Directory next-page interaction succeeded. Desktop visual and accessibility-tree inspection. Read-only navigation; no records, payments, invitations, messages or settings changed.
- **Live:** `https://api.churpay.com/member/` returned nginx **404 Not Found**. This is the destination used by the current local website's “Continue in browser” link. The production marketing link itself was not inspected.
- **Source:** current beta overview/data-loading code, selected API contracts, native member login, guest giving, household, calendar, offline queue and translation code. Current uncommitted changes are included in this review.
- **Checks today:** API tests: **245 passed, 0 failed, 21 skipped (266 total)**. Web tests: **2 passed**. Vite build passed. Migration lint passed for **189 files**. API tests ran with an unusable local database address and no live-test credentials. Skipped integration tests are not passes.
- **Limits:** native iOS/Android rendering, authenticated member journeys, payment completion/refunds/settlements, actual message delivery, production role revocation, printers, accessibility assistive technology, and load/concurrency were not exercised. Super/support portals were not walked. This is not a full security or financial correctness certification.

## What works / what is in good shape

| Area | Evidence and assessment |
|---|---|
| Beta navigation | All six principal sections opened in the existing authenticated session. Selected navigation and section labels remained understandable. |
| Live records | Attendance, upcoming service, transactions, members and configuration render. This proves retrieval/display, not the correctness of every aggregate. |
| Directory pagination within the loaded set | Next moved from rows 1–6 to rows 7–12 and showed different records. Full-directory coverage remains defective below. |
| Visual identity | Consistent cream/teal/charcoal palette, church illustrations, rounded controls and reusable status treatment. Clear section headings and recognisable action placement. |
| Native member entry | Source provides remembered church, configurable shortcuts, sign-in recovery and guest-giving entry. Useful reduction in repeat navigation; device execution unverified. |
| Offline recovery | Current queue scopes work to member and church, retains rejected actions with reasons, and persists replay results. Current tests covering refusals/account switching pass. Do not repeat the earlier audit's fixed loss-of-work finding as current. |
| Verification foundation | Automated suite and build are green. There are substantive checks as well as source-shape tests; neither replaces live critical-path coverage. |

## Fix first

### P1 — Finance overview labels all-time fund totals as this month

**Confirmed live + source.** September total giving displayed approximately R15,648, while individual “this month” fund rows displayed approximately R28,092 and R102,080. General Offering also appeared twice.

The overview reads `live.totals` and labels the values monthly. `/admin/dashboard/totals` computes those per-fund rows without a date bound; its separate summary computes the current month. Matching by fund name can reuse the same total for funds sharing a name.

**Fix:** one common period and status definition across summary, fund and rail breakdowns; match immutable fund IDs and return them in the API. Clarify any excluded fees, statuses or categories. Acceptance: selected-period fund totals reconcile to the headline, including two same-name funds.

Evidence: `churpay-api/public/admin/beta-sunset.js:475–491`; `churpay-api/src/routes.payments.js:42988`.

### P1 — PayShap is advertised as enabled independently of payment capability

**Confirmed live + source.** Admin → Integrations showed “PayShap On · instant, fee-free for the giver.” The UI derives this solely from Paystack being connected. Current checkout capability code explicitly returns PayShap `available: false`, no provider and no recurring support. Recurring overview also advertises “Debit orders and monthly PayShap.”

**Fix:** render the actual checkout capability response and church configuration; remove unsupported fee/timing claims. Do not infer one payment method from another provider's connection. Acceptance: unavailable methods stay unavailable across admin, member and guest surfaces.

Evidence: `beta-sunset.js:838`, `beta-sunset.js:492`; `churpay-api/src/payments/payment-methods.js:58–94`.

### P1 — Directory pagination/search only covers the initial 120 profiles

**Confirmed live discrepancy + source.** People headline showed 109 members; the overview directory showed 102. The initial request loads 120 profiles, including visitors. The new directory filters and paginates that local array in groups of six; typing search does not fetch the remaining profiles.

**Fix:** server-backed search, filters and pagination with matching count definitions. Acceptance: find and open a member beyond the first 120 profiles, including when visitors share the initial page. Pagination buttons alone do not resolve this issue.

Evidence: `churpay-api/public/admin/beta.html:3333–3334`; `beta-sunset.js:559–568,1085,1107`.

### P1 — Member browser entry leads to a 404

**Confirmed live destination + local link.** `/member/` does not serve the member experience on the live API host.

**Fix:** deploy/route the intended member portal, or point the website to the supported member destination. Acceptance: follow “Continue in browser” through sign-in and reach the member account on desktop and phone, including refresh/deep links.

Evidence: live destination checked today; `churpay-web/src/App.jsx:3659`.

### P1 — Unknown reconciliation is displayed as zero difference

**Confirmed live and reproduced with current function.** Home showed bank R0, a non-zero register and “Difference to explain R0,00.” `reconSummary()` sets `diff: 0` when statement rows are absent, and the renderer formats that as money. The percentage shows unknown, but the monetary result looks settled.

**Fix:** show “Not calculated — import a statement” for both bank and difference until the required data exists. Distinguish unavailable, empty, unmatched and reconciled. Acceptance: absent/failed statement data must never imply a balanced account.

Evidence: `beta-sunset.js:251–258,343`; [reproduction](reproductions.json).

## UI/UX and member app fixes

### P2 — “Ready”, “On” and time labels overstate what was verified

Live examples: children's rooms were “Ready” while seats were not set; recent giving said “Last 24 hours” but included a two-day-old row; an unscheduled payout label was truncated to “Que”. Source marks rooms ready from existence/capacity, email receipts always “On”, and renders several assurances from fallback values. Test-named volunteer entries also appeared in the live serving overview.

**Fix:** use specific statuses: “Room created”, “Capacity not set”, “Delivery not verified”, “Latest gifts”, “Queued — date needed”. Keep test records isolated from the church workspace after an authorised data review. A room's existence must not imply its staffing/safety checks passed.

Evidence: `beta-sunset.js:238,344,346,384,592,839`; live Home/Church Life/Integrations.

### P2 — Household search failures look like a person does not exist

**Source-confirmed.** Search rejects → `setFound([])` → “No one by that name in your church… add them by phone instead.” Network/session/server failure and a successful empty search are indistinguishable. This can encourage an unnecessary invitation or duplicate workflow.

**Fix:** retain query/results, show the search error and offer retry. Only offer the no-match path after a successful response.

Evidence: `src/screens/HouseholdScreen.js:43–56,195–205`.

### P2 — Calendar has no initial loading state or stale-response protection

**Source-confirmed.** Items start empty, so “Nothing on the calendar yet” can appear before the request finishes. Year changes do not clear/tag old items or cancel older requests; a slower previous-year response can overwrite the selected year's data.

**Fix:** explicit loading state, cancel/ignore stale requests, associate data with requested year, and preserve a clear retry state. Acceptance: throttled connection plus rapid previous/next-year taps always shows the selected year.

Evidence: `src/screens/CalendarScreen.js:26–43,139–151`. No device reproduction claimed.

### P2 — Newly added member screens are mostly untranslated

**Measured source coverage.** Of literal translation calls sampled, Calendar has 22 of 25 keys missing in both isiZulu and Sesotho dictionaries; Household has 48 of 59 missing. The translator falls back to the English key. Dynamic strings and hard-coded labels are additional coverage outside this count. Existing language files are described as drafts awaiting native review.

**Fix:** complete these strings, localise dynamic phrases and dates, and review with native speakers. Acceptance: walk every screen in each offered language and verify long text and larger font settings.

Evidence: `src/lib/i18n.js`; `src/i18n/README.md`; [coverage output](reproductions.json).

### P2 — Desktop accessibility and action discoverability need attention

**Visual + source.** The desktop composition is attractive, but table metadata, chart controls and secondary labels are small and pale. Finance has 15 sibling subtabs. Clickable overview anchors without `href` and chart-range `span` elements are not native keyboard controls; the custom keyboard handler does not cover all of these controls.

**Fix:** semantic buttons/links, visible focus, readable secondary text, descriptive chart alternatives, and a clearer hierarchy for daily finance work versus occasional setup. Keep the visual identity. Test keyboard-only navigation, zoom and screen readers before claiming accessibility conformance. Contrast ratios and native touch targets were not measured.

Evidence: desktop People screenshot inspection; `beta-sunset.js:342,565,1108`; `beta-sunset.css:133,159,189`.

## Suggested delivery order

1. **Truth and access:** monthly finance totals, capability labels, full-directory search/paging, browser member route, unknown reconciliation.
2. **Recovery and clarity:** household errors, calendar loading/races, accurate statuses/time periods, review test-data leakage.
3. **Usability:** keyboard semantics, text readability, finance navigation, translation completion and real-device checks.
4. **Acceptance tests:** use a dedicated test church/provider sandbox for member sign-in → giving → pending/success/cancel → receipt; staff reconciliation; household invitation; calendar RSVP; offline/restart/account switching. Validate both iOS and Android. Add tests that compare rendered summaries to their underlying records.

## Evidence files

- [API test output](api-tests.txt)
- [Executable isolated reproduction and translation coverage](reproduce.cjs)
- [Reproduction results](reproductions.json)
- `web-build/`: successful isolated website build.

No application fixes or deployment were made during this audit.
