# Churpay implementation progress

Authorized 8 September 2026. Branch `codex/large-church-readiness-2026-09-08`. Isolated checkout: /Users/mzizimzwakhe/Documents/Churpay-readiness-implementation. Original working changes are preserved. No deployment, production writes, real payments or real messages.

Status: implementation underway. No phase is complete yet. Every item below remains in scope; external acceptance is explicitly separate from local completion. Source review and coverage snapshots are alongside this file.

## P1 Access and reliable records

- [ ] F1 Reconcile specialist role tabs, permissions and role-specific navigation; test allowed/denied operations.
- [ ] F2 Revoke sessions on password, role, church and device security changes; prevent revoked refresh; expose other-device signout.
- [ ] F3 Family pickup retains per-child results, safe retries and unfinished children; fix direct code multi-row result.
- [ ] F4 Durable account/church-owned offline actions, rejected-action reasons, replay serialization and duplicate protection.
- [ ] F5 Entire-directory search/pagination/counts, persistent filters and assignment selectors; remove truncated worklists.
- [ ] F9 Clear member destination, one supported staff portal and consistent task navigation; visible staff role management.
- [ ] F11 Minimal adult visitor welcome; actionable pending-payment and invalid-link recovery.
- [ ] QA Resolve iOS giving expectation drift and add meaningful regression coverage.

## P2 Sunday planning and children

- [ ] F6 Timed service running orders, songs/arrangements/keys, rehearsal resources, templates and live order view.
- [ ] F6 Volunteer per-shift accept/decline, availability/blockouts, scheduling conflicts, replacement requests and cancellation.
- [ ] F7 Persist restricted child medical/allergy data through parent/admin/desk/room/label paths; unknown distinguished from none.
- [ ] F7 Room assignments/capacity, approved/prohibited collectors, lost-code supervised audited recovery, grade promotion and emergency roster.
- [ ] F3 Concurrency and repeated-scan tests; partial family check-in and printer recovery.
- [ ] Comparison Facilities rooms/resources, bookings, conflicts and approvals.

## P3 Migration and member workflows

- [ ] F8 Planning Center export mapping/custom fields/campus, stable external IDs, count reconciliation and exception reports.
- [ ] F8 Resumable import batches with duplicate handling, relationship rebuild, correction/undo and history/roster migration tooling.
- [ ] Comparison Group discovery/join approval, leader scope, discussion/resources and membership removal.
- [ ] Comparison Event household signup, waitlist, price categories/discounts/scholarships, consent and cancellation continuity.
- [ ] Later Saved searches, bulk work, member self-service web access and clear system ownership/integration boundary.

## P4 Operations and quality across all tabs

- [ ] F10 Lazy workspace data loading, explicit failures/retry, remove page-load budget mutation, freshness indicators.
- [ ] Finance Separate preparer/approver policy for expenses/payroll; preserve existing cash witness controls; correction/void audit.
- [ ] Operations Activation checklist, church-facing support lifecycle/escalation and role-based training.
- [ ] Continuity Concurrent edit protection in people, schedules and finance.
- [ ] Coverage Check every declared page/action against routes, permission, validation, save/cancel/back/errors and meaningful local tests.
- [ ] Coverage Onboarding/account/campus/care/prayer/message/forms/shop/jobs/subscription/report/finance lifecycles from companion checklist.
- [ ] QA Responsive/keyboard/accessibility and unassisted-task scripts; exports/print checks.
- [ ] QA Synthetic sandbox fixtures and executable critical-path integration suite.

## P5 External acceptance preparation

- [ ] F10 Safe opt-in realistic load harness, targets, outage/restart/duplicate callback checks and backup restoration procedure.
- [ ] External Physical iOS/Android/camera/biometric/notifications and real kiosk/label-printer acceptance.
- [ ] External Provider sandbox giving/refund/recurring/settlement and safe email/WhatsApp delivery acceptance.
- [ ] External Church-volume migration rehearsal, finance/payroll/certificate professional reconciliation and approval.
- [ ] External Named support/incident owners, staffed hours, church training and complete weekly pilot cycles.
- [ ] External Deployed-schema/build checks, multi-campus authority and actual capacity measurement; no capacity certification from local code.

## Validation log

- Baseline: API 185 pass / 1 source expectation mismatch / 17 skipped; web 2 pass; migration lint 164; web build passes.
- Implementation validation pending.

### 8 September — first implementation checks

- Isolated PostgreSQL on 127.0.0.1:55438, database `churpay_readiness_test`; no production environment copied. Applied 166 migrations to synthetic legacy core fixture. Original core DDL is missing from repository; deployed-schema parity remains an external check.
- Eight targeted tests passed: current authority and DB-trigger revocation for role/password/church/device changes, refresh denial, offline rejection retention/account isolation/concurrent enqueue/corrupt-storage protection, family partial release/retry, iOS hosted routing expectation.
- Broader baseline after changes: 192 passed, 2 UI source-expectation failures, 16 skipped. Visitor test updated to optional birthdate; budget preparation restored as an explicit action rather than a load side effect. Retest pending.
- Added full-server directory queries with paging and remembered filters, visible role controls, incomplete ticket/member-route recovery and pending-payment guidance. Browser verification pending.
- UI design: calm Churpay workspace surfaces, table/form hierarchy, one teal action accent; navigation → working records → contextual actions. Preserve existing drawer transitions and focus feedback; avoid decorative motion on safety/finance workflows.

### Sunday workflows: integration milestone

- Added staff Service plans, Volunteer coordination, Rooms and equipment, and Child safety pages; member Serving schedule and Child safety screens.
- Applied new migrations for timed plans/templates/music resources, availability/replacements, assignment conflicts, facility bookings, child alerts/rooms/collector reviews and supervisor pickup exceptions.
- Five actual-router PostgreSQL integration tests pass: specialist tabs/denials, optimistic plan versions and safe resource links, concurrent booking conflict and independent approval, own-assignment responses/availability/replacement, guardian safety ownership/room capacity/prohibited collector/roster handoff.
- These are local evidence, not production/hardware sign-off. Remaining P2 work includes visual QA, resource/song editing, schedule-change conflict checks, enhanced assignment selectors and exception/race coverage.
- P3 migration tooling is now in progress. Full P3/P4/P5 scope remains open.

### 8 September — continuation milestones and remaining work

The phase checkboxes above describe the full requested scope. They are intentionally not used as evidence that a partially implemented phase is complete. The following narrower rows identify actual local evidence.

| Area | Implemented and locally checked | Still open |
| --- | --- | --- |
| Sessions | Database-trigger revocation for password/role/church/device changes; existing-token rejection; refresh version race check; sign-out-all UI; actual DB guard tests | Physical biometric and device switching acceptance; complete authentication endpoint regression |
| Specialist access | Actual role resolver and API denials for kids/group/comms; leader group scoping | Browser checks for every specialist role and campus authority |
| Offline work | Owned serialized queues, failure retention, duplicate keys, corrupt data protection; older unowned work recovery notice; unit tests | Recovery operator procedure for legacy content, device restart/network tests |
| Family check-in/pickup | Partial results retain failed selections; duplicate batch suppression; retries; individual release idempotence; per-child atomic audit; shared-code simultaneous scans and unsafe-sibling rollback tested | Physical label/camera acceptance; desk collector selection usability |
| Directory | Server search, total counts, paging and remembered filter for member/visitor/roles; actual 155-person fixture | Remaining truncated worklists and all assignment selectors; saved searches/bulk work |
| Sunday planning | Versioned plan save, ordering, timing, music/resources/templates/live view; song/template edit; UI accessibility verified | Full browser save/reopen rehearsal; cancellation/reminder and musician acceptance |
| Volunteers | Own responses, blockouts, replacements/cancellation; scoped specialist reads; searchable schedules and versioned edits; assigned-member in-app change notices; legacy concurrent-write guards; actual router/DB tests | Full staff assignment workflow and reminder delivery |
| Facilities | Conflict-serialized booking, independent approval, resource edit, capacity guard, reschedule requiring new approval; actual integration tests | Full browser/rehearsal and campus visibility checks |
| Child safety | Parent-owned medical details; restricted staff routes; rooms/capacity; reviewed approved/prohibited collectors; independent administrator recovery; guardian in-app notice saved atomically with exceptional release; bulk grade selection/review; emergency roster/clean print | Push/delivery acceptance; duplicate household safety reconciliation; full room/collector browser acceptance and multi-page bulk-grade rehearsal |
| Migration | CSV/date/column mapping, custom fields, external IDs, relationships, resumable imports, exception reports, correction, undo preserving later edits; history search/table/counts; protected undo retry; actual import/undo tests | Full source-volume rehearsal, active booking/financial history reconciliation and full browser acceptance |
| Groups | Discovery, approval, own group access, discussion/resources, moderation, leave; actual access/lifecycle tests | Group leader transfer/removal UI and member browser/native acceptance |
| Events | Free household signup with one ticket/seat per attendee; first-come waitlist and staff confirmation; versioned consent; whole-booking cancellation; member history including closed events; durable ticket refund requests with guarded provider submission; actual DB and browser rehearsals | Paid household checkout, category prices, discounts/scholarships, provider reconciliation/callback continuity, event-wide cancellation/reminder delivery and native device acceptance |
| Member destination | Browser member workspace: profile, parent safety, serving, groups, events, prayer, giving history/receipts, notifications; all eight pages loaded in local browser, parent safety saved; registration/verification/recovery forms; event/prayer paging tested; combined paid/pending history tested beyond 400 rows | Remaining filled-workflow browser/device acceptance |
| Finance | Creator/latest-preparer separation; serialized payroll approval; versioned expense edit/approve/reject/void in both portals; atomic expense lifecycle and payroll approve/mark-paid audits; injected audit-failure rollback and concurrent requests tested; beta expense create/edit/cancel/self-approval denial rehearsed | Remaining finance lifecycles and bypass review, classic approval browser acceptance, professional reconciliation |
| Support/activation | Church-visible support conversation using existing platform queue; update/escalate/close/reopen; platform reply UI; private notes isolated; versioned activation evidence/owner; role rehearsal guide; church lifecycle and evidence save rehearsed in browser | Platform reply browser verification; actual named platform/church incident owners, hours and accepted response targets |
| Portal quality | Lazy workspace fetches, concurrency limit, stale-load suppression, budget creation moved to explicit action; fixed shared-tab aria-hidden/label relationships | Every declared page/action audit, broader accessibility/responsive QA, fixture feed errors and more granular lazy feeds |
| Repeatable verification | Node 20 verify runner, synthetic DB baseline, API tests, JSX/inline parsing, web tests/build; read-load and restore harnesses | Deployed schema parity, realistic read/write capacity, callback/outage testing and external device/provider acceptance |

Local read workload: 300 reads, concurrency 10, no errors, p95 21 ms, p99 35 ms. Synthetic backup restored into a separate test database with matching counts on eight checked tables (~1.6 s). The fixture has no payment or transaction rows; no finance recovery claim follows from this test. See `LOCAL-VERIFICATION.md` for executable commands, limits and the external acceptance matrix.

### Member browser and migration recovery verification

- Member browser pages load against actual local routers. Parent safety save was rehearsed in the synthetic church; screenshot inspection confirmed the profile contact values. Populated event, receipt and notification lifecycles still require further rehearsal.
- Migration source-history search now has a portal table and total counts. Operators can recheck undo conflicts; later changes remain protected. Integration checks cover church isolation, member denial, history lookup, repeated conflict protection and cleanup of a record already removed during review.
- Latest full local verification: 223 API tests, 206 passed, zero failed, 17 skipped; two web tests passed; 173 migrations lint/apply; changed scripts/JSX/inline parsing and production web build passed.
- Verification migrations explicitly disable runtime environment-file loading. The local test runner supplies its own filtered environment and disposable database.

### Authentication regression found during browser account work

- The existing GET/POST email-verification paths issued sessions for already-verified accounts before checking the submitted code. Both now return a sign-in-required response with no session or profile. The native verification screen follows that response back to login.
- Valid verification challenges are consumed with a conditional database update, so concurrent GET/POST attempts can issue at most one session. Expired, invalid, reused and replaced challenges do not authenticate.
- Two actual-router PostgreSQL regressions passed for arbitrary-code requests to verified accounts, invalid/expired codes and concurrent single-use verification.
- Migration `20260908_1600__retire_pre_verification_fix_sessions.sql` retires all existing member sessions once when deployed. This is required because earlier sessions could have been issued by the affected path. It has not been deployed; release communication must explain the one-time sign-in requirement.

### Child release and access-policy continuation

- Shared-code concurrent API scans release each sibling once and write two atomic child-release audit entries. If one sibling lacks an approved collector review, the entire shared-code write rolls back.
- Exceptional release requires an independent administrator and persists guardian in-app notifications in the same database transaction. Retrying a resolved review cannot release or notify twice. Actual push/WhatsApp delivery is not claimed.
- Automatic review rejected broadening the pastor role with child contact/check-in/pickup permissions. That change was not applied. The existing role policy is preserved; supervisor-only child controls now consistently require an authorised administrator. Tests assert that pastors and kids-team staff cannot approve exceptions and a second administrator can.
- The guardian lookup SELECT DISTINCT/ORDER BY mismatch found during pickup tests was corrected; its former fallback could omit additional linked recipients.
- Bulk grade promotion has cross-page selection, per-child review and an all-or-nothing versioned write. Stale selections must be cleared and reviewed again.
- Latest full run after these changes: 229 API tests / 212 passed / zero failed / 17 skipped; two web tests passed; 174 migrations passed; changed code parsed and production web build passed.

### Schedule and finance continuity

- Staff can search and page schedules, edit date/status/service/notes against a reviewed version, and close a schedule while retaining its assignment history. Date/status/service changes save assigned-member in-app notices atomically. Specialist schedule and volunteer reads are limited to their own records. Legacy schedule writes now detect concurrent changes; clients omitting a version still cannot detect an already-stale screen.
- Payroll approval locks the run and saves the approval audit in the same transaction. Concurrent requests yield one approval and one conflict. Mark-paid preserves the original run creator and approver on its expense, with the recording operator separately recorded.
- Expense preparation is tracked separately from later approval/rejection actors. The creator and most recent financial editor cannot approve their expense, including after someone else rejects it. Historical preparation uses the latest available update audit or creator; missing historical audits cannot be reconstructed.
- Expense edits, approvals, rejections and voids require the reviewed version. Both beta and classic portal clients send it; older cached clients must refresh. Missing/stale versions fail without changing the expense.
- Expense creation/correction/approval/rejection/void and payroll approval/mark-paid now roll back when their required audit cannot be written. Disposable-fixture tests inject audit failures and verify that amounts, statuses, versions and linked expense creation remain unchanged.
- Browser rehearsal saved a synthetic expense, edited it from R125 to R140, reopened the correct calendar date, cancelled an unsaved R999 change, and visibly rejected self-approval. Hidden field definitions are now hidden in the shared renderer; inline editors have Cancel. Calendar dates are returned as date-only strings to prevent timezone shifts.
- Final finance/calendar run: 235 API tests / 218 passed / zero failed / 17 skipped; two web tests passed; 177 migrations passed; changed code parsed and production web build passed.

### Calendar days, household creation and browser continuation

- The common PostgreSQL client now returns SQL DATE values as calendar strings. SQL timestamps keep their existing parser. Actual database checks run in UTC, Johannesburg and Los Angeles and preserve service/payroll/birth dates across JSON serialization; the timestamp instant remains unchanged.
- Browser verification: independent expense approval identifies Test Independent Reviewer in the saved audit; schedule closure removes the member assignment from the active list and appears in their Notifications; bulk grade promotion saves and reloads Grade R.
- New-child creation on the existing household POST route is atomic across member profile, household record, member identifier and audit. Parent-scoped serialization, optional retry UUID/fingerprint, duplicate checks and strict calendar-day validation prevent duplicate/orphan creation. Linking an existing member continues through the existing handler and remains a separate authority-review item.
- Member browser now offers Add child with name, birthdate, grade, relationship and address-sharing choice, plus Cancel. A synthetic child was created and its safety editor opened with unknown allergy status and no reviewed collectors.
- Actual-router tests cover simultaneous same-key retries, changed-payload rejection, legacy duplicate submission, invalid/future birthdates, parent ownership/isolation, initial safety state and rollback when an audit fails. The shared import helper now preserves a missing join date as NULL instead of an invalid empty date.
- Latest full verification: 236 API tests / 219 passed / zero failed / 17 skipped; two web tests passed; 178 migrations passed; changed code parsed and production web build passed. Native device, provider and broader lifecycle acceptance remain open.

### Household events, refunds and identity authority

- Free events can opt into household registration through the staff Events workspace. A member chooses themselves and currently linked children. Confirmation creates every registration and seat, consent snapshot, audit and in-app notification in one transaction. Capacity or seat failure cannot leave part of the family confirmed. Retry references preserve a saved result; a changed selection cannot reuse the same reference.
- Waiting households are confirmed in first-come order by an administrator when every attendee fits. The entire first household must fit before later households advance. Updated registration information requires a fresh owner review; changed household links block confirmation until reviewed. Staff and owners can cancel the whole booking. Checked-in attendees require attendance review first. Waitlist advancement is an explicit staff action; no background promotion or external notification delivery is claimed.
- The member browser has attendee selection, consent, optional waitlist entry, ticket links, cancellation and a paged list of owned bookings. Closed or unpublished events remain accessible to existing booking owners. Existing public signup links direct members to household registration; older registration and cancellation endpoints cannot split or bypass an enabled household booking. Events with paid-ticket history cannot switch into this free flow.
- Native Church Life now opens a household event screen for enabled events, including full events. It also exposes owned booking history and refund status with paging. Native source/JSX parsing passed; no physical device or native runtime acceptance was performed for this new screen.
- Member cancellation queues a ticket refund in the same transaction as cancellation. A separate atomic claim/audit precedes the provider call. Provider acceptance is recorded with the payment metadata and result audit. If the outcome cannot be saved, the request stays visibly uncertain and a repeated request cannot send another refund. Only untouched queued requests can be resumed; submitted/uncertain results still need provider reconciliation. This does not establish settlement or financial-ledger reconciliation.
- A second cancellation after buying a new ticket now selects the new paid intent before considering an earlier refund on the reused registration record. The cancel → new paid ticket → register → cancel → retry regression sends one refund per distinct payment.
- The finance Expenses page and member Events page show scoped refund queues. Member refunds and owned household event history were tested beyond 50 records. A refund-feed error does not prevent the browser from loading upcoming events. A synthetic review-needed refund was visible to its member and staff in the browser.
- Browser rehearsal enabled a free event, booked a parent and child into two separate seats/tickets, added another member to the waitlist, rejected confirmation while full, cancelled the family together, and confirmed the waiting member after both seats were released. The new owner notification and ticket were then visible. The staff form layout was corrected after screenshot inspection. The Events table now uses the returned registration count fields.
- Member household POST/PATCH calls no longer establish or replace another member's linked identity merely from a supplied identifier. Existing profile links must be verified through the staff household workflow. Actual-router tests cover arbitrary existing IDs/references, cross-church IDs, identity replacement/unlink attempts and an unchanged authorised link. Historical links and duplicate household safety records still need review; this change cannot establish how historical authority was obtained.
- Latest full local run: **242 API tests / 225 passed / zero failed / 17 skipped**, two web tests passed, **180 migrations** lint/apply, changed source/JSX/inline scripts parsed, and production web build passed. No deployment, real provider refund or real message delivery was performed.

Remaining event implementation: paid household reservations and callback recovery, category prices, discount limits, scholarship approval, event-wide cancellation/refund reconciliation and external delivery. These remain part of the original full readiness scope.


### Classic portal parity — 8 September 2026

Completed the requested Classic exposure of the implemented beta workspaces. Planning, volunteer coordination, facilities, child safety, groups, household events, migration, refunds, support and activation now mount directly inside Classic. Existing Classic equivalents cover the remaining beta catalog. Session-bound requests, owned-dialog cleanup, direct-link history, permission gates and responsive navigation are verified. See [Classic portal parity](CLASSIC-PORTAL-PARITY.md) for the location map and local evidence. No deployment; broader readiness acceptance remains open.


### Production deployment — 9 September 2026

User authorized both Classic and Beta deployment. Release `PROD-20260909-classic-beta` (`072ab31b`) is live at api.churpay.com with all 16 new migrations applied. Backup, zero-drift checks, asset hashes, route protection, public smoke and service health passed. See [deployment record](DEPLOYMENT-20260909.md). Existing sessions are retired once by the security migration; native-store/OTA releases and external acceptance remain separate.
