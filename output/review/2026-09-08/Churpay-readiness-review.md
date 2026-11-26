# Churpay church workflow and large-church readiness review

8 September 2026 · Review only · Existing local project

## The decision

**I would not recommend that a large church leave Planning Center and rely entirely on Churpay today on the evidence available.** Churpay has a substantial church-operations and giving foundation, but there are concrete workflow defects, gaps in the depth of service and volunteer planning, and important operating conditions that have not been demonstrated.

The most credible near-term offer is a carefully supported pilot of selected Churpay workflows, particularly South African giving and related church administration, while the church keeps its existing service-planning system. Even that pilot should address the access and record-reliability issues below first. This review does not certify the deployed payment system or any church size as production-ready.

A smaller church with a few administrators, straightforward services, manual volunteer coordination, and modest reporting needs is closer to the workflows implemented here. A large church could pilot a department or campus after the relevant fixes and demonstrations. A church that depends on Planning Center for worship plans, volunteer availability, room bookings, and detailed children's ministry operations would need to retain those functions elsewhere or accept significant manual work.

The key adoption question is: **Can each church worker complete their real job, recover from a mistake, and trust what the next person sees?** The existence of a tab is not enough to answer yes.

## What was actually checked

I inspected the mobile application, newer and classic church portals, owner/support portal code, public web journeys, API routes, relevant database migrations, automated checks, and existing project documentation. I traced the important handoffs described in the coverage checklist and executed current source in isolated simulations for the strongest defects.

The inventory contains 46 declared newer-portal subpages, 40 mobile navigation declarations, 585 API route-path declarations including aliases, 1,227 HTML control/link/form occurrences across 15 operational HTML surfaces, 542 JSX control occurrences, and 3,608 named functions in the selected JavaScript files. These are **source inventories, not counts of features proven to work**. Dynamic controls, hidden controls, aliases, and inactive code can appear in them.

Local browser checks covered church login, opening/cancelling password recovery, the newer portal's signed-out redirect, owner login, the giving entry screen, and incomplete check-in/ticket links. No authenticated staff or member session was exercised, no database-backed journey was completed, no real device/printer was tested, and no realistic concurrency test was run. I cannot honestly claim that every button was clicked or every authenticated function passed. The checklist preserves those outstanding checks rather than marking them successful.

No application code, live church data, payment settings, or production deployment was changed. Only review artifacts and an isolated website build were created. Tests ran with test endpoint settings removed and a deliberately unusable local database address. No live payment, message delivery, registration, refund, or financial mutation was attempted.

### Verification results

| Check | Result | What this establishes |
|---|---|---|
| Existing API test command | 185 passed, 1 failed, 17 skipped; 203 total | Many local rules/source checks pass. Database/live integration coverage remains unverified. |
| Existing web tests | 2 passed | Platform-stat formatting tests pass; not a website journey suite. |
| Migration lint | Passed for 164 files | Migration files meet the repository's lint rules; not proof that production schema is current. |
| Website production build into review folder | Passed | The website compiles locally; not proof of login, checkout, delivery, or usability. |
| Isolated current-source reproductions | Behaviours below reproduced | Real code executed with simulated dependencies; no live exploit or database transaction claim. |

The failing API test expects both phone platforms to use the same native giving screen. Current navigation deliberately sends iOS to a hosted giving handoff. This is a mismatch between the test and the implementation, **not proof that iOS payments fail**. Other tests explicitly expect the hosted handoff. The quality checks need one agreed product expectation and real device coverage. See [test output](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/api-tests.txt), [web checks](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/web-tests.txt), and [reproductions](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/reproduced-findings.json).

## The most important improvements

### 1. Make specialist staff roles usable before assigning them — urgent verified defect

A church can give someone a children's-team or connect-group-leader role, but the portal access resolver gives each of those roles only the dashboard, despite defining permissions for their ministry work. The resolver's role-selection branch omits these roles. The children's and group administration endpoints then require the Operations tab, so the intended worker can be refused access.

I reproduced the actual resolver with an active Enterprise subscription: `kids_team` and `connect_group_leader` each received only `dashboard`. The communications role received only `communications`, also differing from its declared default. Device-desk teacher accounts follow a different path; this is not a claim that every kiosk is blocked.

**Church impact:** a team leader signs in on Sunday and cannot do the job they were assigned. Granting everyone full admin access would create a different problem.

**Required improvement:** reconcile the role definitions, portal navigation and endpoint permissions, and demonstrate each role with its own test account. Include both permitted and refused actions. Keep payroll/finance and sensitive care access explicitly separated; the current finance feature guard already includes a finance-role restriction.

Evidence: [routes.payments.js:466](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:466), [routes.payments.js:1002](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:1002), [routes.payments.js:1065](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:1065), [routes.payments.js:36487](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:36487).

### 2. Make access removal take effect on existing sessions — urgent verified defect

Current authentication checks that the member still exists and is not deleted, but continues using the role and church stored in the existing signed session. A demoted administrator's still-valid session can therefore continue passing the admin check. I reproduced the current guard with a session identifying an administrator and a database record whose current role was member; access was still permitted.

User sessions last 12 hours. The refresh route reloads current member details, which helps on refresh, but does not force already-issued sessions to refresh. Password reset updates the password without invalidating previously issued sessions. The refresh mechanism also allows suitably recent old access tokens to obtain a new session without checking when a password changed.

**Church impact:** removing a staff responsibility or resetting a compromised password does not reliably close existing access immediately.

**Required improvement:** introduce immediate revocation for password/security changes and role changes, check current authority for protected work, and provide a clear “sign out other devices” recovery path. Test role downgrade, church change, account deletion, password reset, and lost-device recovery separately.

Evidence: [auth.js:300](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/auth.js:300), [auth.js:359](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/auth.js:359), [routes.auth.js:2345](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.auth.js:2345), [routes.auth.js:3589](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.auth.js:3589), [routes.payments.js:51449](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:51449). See the source links for exact surrounding guards; line numbers are local-file references.

### 3. Treat sibling pickup as one accountable operation — urgent verified defects

There are two distinct issues, and the difference matters:

- **Current mobile release flow:** it releases siblings one at a time. Each child's failure is caught internally, so the overall loop continues. If the first child's request fails and the next succeeds, the later success clears the earlier error. The verified-family selection is then cleared. The simulation ended with no error, “Child checked out successfully,” and the family selection removed even though one child failed.
- **Direct pickup-code completion endpoint:** it can update all open children sharing a code, but asks the database wrapper for at most one returned row. A two-row response throws after the update result, and the endpoint returns a server error. The current mobile flow uses verify-only followed by individual pickup requests, so this endpoint defect should not be misrepresented as the cause of every mobile sibling pickup failure. It still affects the supported completion route and needs correction/testing.

**Church impact:** the desk can lose a clear account of which children were actually recorded as released. Staff may have to reconstruct the outcome while parents wait.

**Required improvement:** preserve a result for every child; stop or clearly report partial failures; keep unfinished children visible; make repeat attempts safe; and show one accurate family-level confirmation. Require a supervisor-assisted, auditable path for lost codes and disputed collector identity. Test two desks attempting the same pickup concurrently.

Evidence: [App.js:20769](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:20769), [App.js:20789](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:20789), [routes.payments.js:36925](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:36925), [routes.payments.js:37042](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:37042), [db.js:104](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/db.js:104). [Simulation and inputs](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/reproduce-findings.cjs).

### 4. Preserve offline work until the server actually accepts it — urgent verified defect

The member Church Life screen queues some check-ins, apologies and prayer requests. When replay gets an error that is not classified as a network error, it counts the action as flushed and drops it. A simulated permission refusal discarded a prayer and returned one flushed action, zero pending. The subsequent screen logic can describe these actions as synced.

The queue also uses one shared local-storage key, without an account/church identifier in the enqueue wrapper, and the logout path does not clear that queue. Account switching on a shared device therefore needs explicit isolation testing; wrong-account replay is a code-supported risk, not a live incident observed here.

**Church impact:** someone believes a prayer request or attendance record was submitted when it was lost. Troubleshooting has no remaining pending item to retry.

**Required improvement:** keep rejected actions with their failure reason, distinguish saved/pending/accepted/needs-help, bind every action to its original account and church, and add duplicate protection for replay. Do not promise automatic syncing unless background/foreground behaviour on both platforms has been demonstrated. This queue is not evidence that the children's desk works offline.

Evidence: [App.js:909](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:909), [App.js:1124](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:1124), [App.js:9787](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:9787), [App.js:10086](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:10086), [App.js:4821](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:4821).

### 5. Let staff find the entire congregation — high-impact verified limitation

The newer portal initially loads 120 member profiles, then the Members page displays up to 50 after filtering. “All people” uses the loaded array length. There is no subsequent member-directory pagination in that renderer. The ordinary portal search shell is hidden, and its retained filtering logic searches already-rendered content rather than the whole church database. Several other newer-portal work lists are also sliced: volunteers, schedules, follow-ups and children.

The classic member page does have server pagination and member-filter handling. This is an inconsistent experience between portals, not a claim that the backend cannot hold more than 120 people.

**Church impact:** an existing person may be hard to find or appear absent; staff may create duplicates or miss follow-ups. A church of thousands cannot operate from a partial directory.

**Required improvement:** server-backed search and pagination, accurate total/result counts, persistent filters, and full-directory selectors in every assignment flow. Test names beyond the first page, shared surnames, accents, missing contact details and inactive members. Do not substitute an AI chat for dependable directory search.

Evidence: [beta.html:3192](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:3192), [beta.html:6484](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:6484), [beta.html:6839](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:6839), [beta.html:11933](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:11933), [app.js:17020](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/app.js:17020).

### 6. Be explicit about service planning and volunteer limits — major replacement gap

Churpay has service dates, times, location, publication, attendance, QR links, ministry teams, volunteer terms and dated assignments. That is useful operational structure. I did not find a complete worship-planning workflow for timed service items, song arrangements/keys, rehearsal media, reusable worship plans or live running orders in the active application/API/schema inventory.

Volunteer term acceptance/decline exists. That means agreeing to a ministry appointment; it is not the same as accepting or declining a particular Sunday's assignment. The member schedule route is a read view, while schedule assignment changes require staff `schedules.write`. I did not find member shift-response, blockout-date, replacement-request or conflict-resolution workflows equivalent to Planning Center's.

**Church impact:** worship leaders and volunteer coordinators would still need Planning Center, spreadsheets or messaging groups for substantial parts of the weekly job.

**Required improvement before claiming replacement:** either implement and demonstrate those workflows or clearly document the retained system and who updates it. For a giving-only pilot, this is a scope boundary rather than a reason to build all of Planning Center first.

Evidence: [routes.payments.js:28274](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:28274), [routes.payments.js:26811](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:26811), [routes.payments.js:27138](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:27138), [routes.payments.js:54532](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:54532), [routes.payments.js:54738](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:54738). Planning Center's [Services](https://www.planningcenter.com/services) and [volunteer schedule documentation](https://help.planningcenter.com/en/142874-manage-your-schedule.html) describe these deeper workflows.

### 7. Complete the children's safety-information journey — major missing/unverified capability

Households, child records, pickup tokens, repeat-pickup guards, parent notifications and audit events exist. Those are useful foundations. However, the newer kiosk UI looks for `allergyNotes`, `allergies` or `medicalNotes`, while the reviewed child profile write/read paths and migrations do not provide a corresponding dedicated persisted allergy/medical field. Generic notes are not the same as reliable prominent alerts on the roster and printed label.

A complete room-assignment/capacity workflow, approved/prohibited collector policy, grade promotion and emergency classroom roll-call process were not established. Parent/family relationship data exists; it should not be treated automatically as permission to collect every child. Printer compatibility and recovery remain untested on hardware.

**Church impact:** a visually polished check-in page could give a stronger impression of children's-ministry readiness than the information handoff supports.

**Required improvement:** demonstrate one child's safety information from parent entry through every desk/room/label, restricted collector cases, emergency contact delivery, lost label escalation, and return from an outage. Treat missing information as unknown, not “no allergies.”

Evidence: [ChurchLifeKioskRedesign.js:251](/Users/mzizimzwakhe/Documents/Churpay-demo/src/kiosk/ChurchLifeKioskRedesign.js:251), [routes.payments.js:34773](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:34773), [routes.payments.js:7590](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:7590), [brotherPrinter.js:63](/Users/mzizimzwakhe/Documents/Churpay-demo/src/kiosk/brotherPrinter.js:63). Compare [Planning Center Check-Ins](https://www.planningcenter.com/check-ins).

### 8. Make migration a supported process, not just an import button — major adoption gap

The member importer has mapping, duplicate handling, preview, per-row errors, and an error report. Those are strengths. It accepts at most 6,000 rows per file and previews only the first 400 detail rows. The import target list is fixed; campus assignments and arbitrary custom fields are not among those targets. Household name/role fields should not be assumed to rebuild all child/guardian relationships.

Execution processes rows individually and can succeed partly. No import-batch undo, complete Planning Center migration adapter, or rehearsed full-history migration was established. I did not find a complete migration workflow for service plans, group rosters, volunteer schedules, historical gifts, event bookings, documents and open care tasks together. CSV check-in and bank-statement imports address narrower jobs.

**Church impact:** “we imported the members” could conceal missing permissions, relationships, history and future commitments. Large imports and interrupted imports require reconciliation, not just another click.

**Required improvement:** publish exactly what transfers, transform a real anonymised Planning Center export, produce before/after counts and exceptions, preserve old identifiers, rehearse repeated imports and corrections, and assign a person responsible for each department's sign-off. Keep a readable archive of data that cannot transfer.

Evidence: [routes.payments.js:632](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:632), [routes.payments.js:643](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:643), [routes.payments.js:32213](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:32213), [routes.payments.js:32327](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:32327). Planning Center's own [migration guide](https://help.planningcenter.com/en/179948-switching-to-planning-center-from-another-chms-guide.html) also distinguishes importable data from manual reconstruction; migration should never be sold as universal automatic parity.

### 9. Give members and staff clear, consistent destinations — verified routing/usability concern

The website routes `/app/member` and `/members` to `AppHubPage`, which immediately redirects to the **admin** portal. The separate `MemberPortalPage.jsx` file is not proof that a member web portal is active. A member following a member-named route therefore reaches a staff-facing workspace.

The app uses Money/People/Sunday/Setup in its admin workspace, while the newer portal uses different sections and the classic portal has its own navigation. Staff role changes are implemented in classic People, but the newer Roles page mainly displays role/accountant settings. Its Users page tells people staff sign-in is managed under Roles, making the absence of a clear staff-management action particularly confusing.

**Church impact:** training does not translate cleanly between phone and desktop, or between “classic” and “beta.” People can mistake a different portal for a different account or an unavailable feature.

**Required improvement:** choose the supported default portal, use consistent task names, make staff invitations/role changes discoverable, and give member links a real member destination or an explicit app/guest alternative. Maintain a short role-based guide rather than asking churches to learn internal product versions.

Evidence: [App.jsx:3653](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/App.jsx:3653), [App.jsx:6644](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/App.jsx:6644), [beta.html:4273](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:4273), [beta.html:7175](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:7175), [app.js:17180](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/app.js:17180), [AdminWorkspaceScreens.js:112](/Users/mzizimzwakhe/Documents/Churpay-demo/src/screens/AdminWorkspaceScreens.js:112).

### 10. Prove busy-Sunday responsiveness and recovery — demonstrated design concern, capacity unverified

The newer portal starts dozens of API requests together when loading its workspace, including operations, finance, people, messaging and support feeds, even before the user chooses a task. Several return bounded snapshots. It also invokes a budget-preparation POST during load. A production portal page therefore should not automatically be treated as a read-only review surface.

The backend includes connection-pool configuration, background job separation, webhook processing and reconciliation mechanisms. These are architectural provisions, not measurements of how many churches, desks or simultaneous users it can reliably support. Existing multi-campus tests require an explicitly enabled database environment and were skipped here.

**Church impact:** a busy church may see slow first loads, stale lists, or delays after network problems. Those are risks requiring measurement, not observed production outages from this review.

**Required improvement:** load data when needed, show failure separately from empty results, establish measurable performance targets, and run realistic concurrent staff/check-in/report/payment-callback tests. Demonstrate restoration from backup and named incident ownership, not just an HTTP health check.

Evidence: [beta.html:3177](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:3177), [beta.html:3200](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:3200), [db.js:15](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/db.js:15), [index.js:1774](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/index.js:1774), [multi-campus.integration.test.mjs:5](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/tests/multi-campus.integration.test.mjs:5), [App.jsx:6439](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/App.jsx:6439).

### 11. Reduce friction and uncertainty at the moment of use — usability improvements

The visitor desk requires a full date of birth before registration can proceed, while phone/email are optional. That is a substantial question to ask a first-time visitor in a queue. Evaluate a minimal welcome/check-in path with later profile completion, while retaining whatever data a specific child-safety workflow actually needs.

Pending payments keep polling every seven seconds. After 30 seconds the message only says confirmation is still pending; there is no clear escalation/expected resolution journey on that screen. A clear message should distinguish “you may leave; we will update your record,” “do not pay again yet,” and “contact support with this reference.” Real provider outcomes must drive the wording.

The incomplete ticket-link screen displays both “Loading ticket…” and “Missing ticket in link,” without a visible recovery action in the local browser check. The incomplete check-in link gives a much more useful explanation: ask the church for a fresh code. Apply that clarity consistently.

Evidence: [App.js:20111](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:20111), [ChurchLifeKioskRedesign.js:324](/Users/mzizimzwakhe/Documents/Churpay-demo/src/kiosk/ChurchLifeKioskRedesign.js:324), [App.js:15154](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:15154), [event-ticket.html:1](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/event-ticket.html:1). These are usability findings, not claims that all visitors or payments fail.

## What is already useful

The following strengths were established in implementation or local checks, with full live execution still outstanding:

- Church onboarding has a five-step flow, saved draft, email verification/resend, review tracking and document/bank setup. An activation submission is not the end of adoption; staff setup, imports, training and the first service need their own completion checklist.
- Giving supports guest links, funds/projects, Paystack checkout, cash recording, receipts, recurring-giving machinery and refund/reconciliation paths. Payment application uses database transactions/locks in relevant paths, and recurring policy tests cover avoiding a second charge when a prior charge is already paid or unresolved.
- Cash counting explicitly separates recorder and witness, and the finance code includes approvals, rejection/void paths, deposit reconciliation, expenses, budgets, assets, liabilities and reporting.
- Member profiles, family relationships, groups/meetings/attendance, follow-up tasks, prayer routing, broadcasts, event tickets, forms and projects are connected through church/member identifiers. Whether all links survive migration and corrections needs demonstration.
- Support tickets now have persisted status, priority and assignment endpoints. The older concern that support tickets were only a mock interface is not a current finding.
- The signed-out newer portal correctly returned to login in the local browser check. The older “signed out looks like onboarding” observation is not repeated as a current defect.
- The at-risk messaging job now includes a per-member cooldown; upcoming-event loading requests published/upcoming events; the newer child page distinguishes individual child records from general headcounts. These directly address several older audit complaints. Production data and delivery outcomes were not rechecked.

## What a church keeps, loses or handles elsewhere

This comparison uses current official Planning Center material accessed on 8 September 2026. It compares workflow depth, not marketing feature counts or unverified capacity claims.

| Workflow | Churpay evidence | Migration consequence |
|---|---|---|
| People and follow-up | Profiles, fixed-field imports, families, tasks, consent, prayer and attendance links exist. | Core records may transfer after mapping; custom fields, relationship reconstruction, duplicate merging and open workflow/history continuity need explicit work. Planning Center has custom fields, workflows and profile merging. [People](https://www.planningcenter.com/people) |
| Worship/service planning | Dated services, attendance and QR links exist; detailed running orders/music workflows not found. | Keep Services or another planning tool for worship/rehearsal unless an equivalent is demonstrated. [Services](https://www.planningcenter.com/services) |
| Volunteer coordination | Terms, roles and assignments exist; member shift response/availability/replacement paths not found. | Team coordinator carries more manual work; do not equate term acceptance with responding to a serving request. [Schedules](https://help.planningcenter.com/en/142874-manage-your-schedule.html), [blockouts](https://help.planningcenter.com/en/142872-manage-blockout-dates.html) |
| Facilities | Event venue text and dates exist; room/resource booking conflicts and approval groups not found. | Continue a facilities calendar and resource approval process elsewhere. [Calendar setup](https://help.planningcenter.com/en/179432-set-up-calendar.html) |
| Children's ministry | Household/child check-in and pickup records exist; defects and incomplete safety-information handoffs remain. | Do not switch the children's desk solely on the strength of a check-in demo. Demonstrate real family, room, collector and printer exceptions. [Check-Ins](https://www.planningcenter.com/check-ins) |
| Events | Publication, capacity, paid/free registration, tickets, exports, assigned-seat machinery and forms exist. | Verify whole-family signup, waitlists, category pricing, missing-consent handling, cancellations, ticket delivery and refunds. Equivalent complete waitlist/discount/scholarship flows were not established. [Registrations](https://www.planningcenter.com/registrations) |
| Groups | Leader/member relationships, meetings, attendance and linked service check-in exist. | Core administration is present; member discovery/join approval, discussion/chat, shared resources and leaders' restricted access need proof or another tool. [Groups](https://www.planningcenter.com/groups) |
| Giving in South Africa | Rand/Paystack and local finance workflows are central to Churpay's implementation. | Potentially complementary to Planning Center. Its Giving is available in the US, Canada, Australia and New Zealand; event payment availability has the same country list. Do not assume a South African church is migrating its payments from Planning Center itself. [Giving availability](https://help.planningcenter.com/en/138351-giving-overview.html), [Registrations availability](https://www.planningcenter.com/registrations) |
| Finance/board work | Churpay includes broader bookkeeping/payroll-related screens and export machinery. | Validate with the church's finance team against known records. “Mark paid” records a payroll state and expense; it is not proof that salaries reached a bank. Do not replace an accounting/payroll process without reconciliation and professional acceptance. |
| Multiple campuses | Campus records and filters appear across services, attendance and other routes. | This demonstrates data modelling, not campus-specific staff authority or simultaneous-Sunday capacity. Test staff scope, cross-campus families and consolidated reporting. [Planning Center multicampus](https://www.planningcenter.com/use-cases/multicampus-churches) |
| Training and support | Public contact/demo routes, support-ticket storage and operational monitors exist. | Establish staffed support hours, escalation ownership, church-facing ticket submission/status, training material and outage communications. A support table does not establish a service commitment. [Planning Center transition guidance](https://help.planningcenter.com/en/179948-switching-to-planning-center-from-another-chms-guide.html) |

No automatic Planning Center synchronisation was established. If both systems remain in use, write down which system owns each record and how changes are reconciled. Otherwise “use both” simply creates duplicate administration.

## Before onboarding a large church

1. Resolve findings 1–5, especially access revocation, correct specialist roles, family pickup recovery, offline preservation and full-directory access.
2. Complete the child-safety information and exception journey before moving children's ministry. Demonstrate the real printers, kiosks and phones that will be used.
3. Agree a written workflow boundary: which Planning Center functions Churpay replaces, which remain, and who maintains each record. Detailed worship planning is a blocker only when it is part of the replacement promise.
4. Rehearse migration on an anonymised copy; reconcile counts, relationships, consent, funds, historical balances and future bookings. Have a repeatable correction/rollback plan.
5. Use one supported portal and role-based training. A children's leader, finance clerk, pastor and member should each see a clear starting task and the right help route.
6. Obtain a finance-team sign-off on recorded giving, fees, net receipts, settlement, deposits, refunds, expenses and exports. Define separate preparer/approver responsibilities where required; the reviewed expense/payroll approval paths do not enforce a universal different-person rule.
7. Prove Sunday capacity, backup restoration, failed-job recovery and support escalation with the checklist below. Resolve test drift and require real critical-path tests in release checks.
8. Pilot one service or department through complete weekly cycles, including the Monday follow-up and finance work. Expand only after the church team independently completes the acceptance scenarios.

## Later improvements

After the operating essentials, improve predictable navigation, training and error copy; member web access; saved searches and bulk work; richer group self-service; volunteer optimisation; worship/media planning; and integrations. Build these according to the church's actual dependencies. More dashboards and visual polish should not outrank trustworthy records and recoverable actions.

## Live acceptance and continuity checklist

All scenarios below remain outstanding unless specifically marked as locally checked in the separate coverage document. Use a dedicated test church, payment-provider sandbox, synthetic contact details and safe message sinks first.

| Scenario | Evidence required to accept it |
|---|---|
| Church activation | Save/resume onboarding; failed email; resend; document rejection/correction; bank activation failure; approval; first staff sign-in; the church can tell what is still pending and who owns it. |
| People migration | At least the church's expected record volume; compare totals and sampled records; preserve IDs; shared family contacts; multiple guardians; minors; duplicate merge decisions; interrupted and repeated imports; an explicit correction/undo process. |
| Role matrix | Separate admin, finance/accountant, pastor, children's-team, group-leader, communications, volunteer and device accounts; allowed tasks succeed, other ministries' sensitive tasks fail; role removal affects an already-open session. |
| Campus boundaries | Two or more campuses; transfers; a family using both; staff scope; no accidental cross-campus edit; consolidated and campus totals reconcile. |
| Sunday service preparation | Create/repeat/reschedule a service; assign staff; communicate changes; close the past service; demonstrate running order/media elsewhere if Churpay is not replacing that work. |
| Volunteer changes | Invitation, acceptance/decline, availability, conflict, replacement, cancellation and reminder failure; determine which steps require the coordinator or another system. |
| Check-in surge | Reproduce the church's actual peak arrival rate on all intended desks. Suggested stress scenario, not a proven capacity: 20 desks and 1,000 arrivals in 15 minutes, with repeat scans and slow connections. Set agreed response-time targets before testing; require no lost or duplicate records. |
| Children and pickup | Two siblings; one failed request; lost code; wrong collector; repeated scan at two desks; child in the wrong room; missing medical details; printed and mobile labels; printer unavailable; active-child roster and final release audit agree. |
| Outage recovery | Disable network on test devices; expire a session; reconnect; restart the app/device; switch accounts; verify ownership, pending counts, duplicates and rejected-action recovery. Demonstrate children's-desk fallback separately. |
| Events and forms | Capacity boundary; two buyers for the last place/seat; household signup; consent attachment; payment delay; confirmation email failure; ticket reissue; cancellation/refund; attendee list matches paid/free registrations. |
| Groups, prayer and care | Correct leader sees only intended records; member is added/removed; meeting attendance transfers; a visitor/new convert becomes an assigned task; owner closes/reopens it; restricted prayer remains restricted. |
| Messages | Consent/opt-out; preview recipients; wrong audience; scheduled send; failure/retry; duplicates/cooldown; delivery result; reply/response handling and usage accounting. |
| Giving | Guest/member, iOS/Android, cash/card/EFT where enabled, cancellation, slow callback, duplicate callback, duplicate tap, saved payment method and recurring cancellation; payer, receipt and church totals agree. No real-money acceptance test is authorised by this report. |
| Finance | Cash recorder/witness, approval, rejected entry, matched deposit, duplicate bank import, expense correction/void, refund, payout reconciliation and known reporting period. Independently reconcile every displayed total to source records. |
| Payroll and certificates | Known sample calculations and outputs reviewed by the responsible finance professional; approval authority; salary payment happens in the intended banking process; document correction/reissue/void and export version are understood. This review is not a legal/tax compliance certification. |
| Concurrent edits | Two staff edit the same person, schedule and finance record; conflict is visible and changes are not silently lost. |
| Operational support | Create/assign/escalate/resolve a test ticket; church knows whom to call before Sunday; simulate provider or worker failure; alerts reach a responsible person; demonstrate recovery from a backup. |
| Unassisted usability | New staff complete the top five tasks on desktop and phone without the founder's help; record task completion, time, mistakes and questions. Include keyboard-only, screen-reader and larger-text checks. |

## Limits of this assessment

The reviewed local code may differ from what is deployed. Authenticated UI behaviour, provider configuration, real data quality, financial correctness, external delivery, deployed migrations, device hardware, support staffing and throughput remain unverified. Existing screenshots, old audit documents and code presence do not substitute for those demonstrations.

The inventory and checklist are intended to make the next verification concrete. They are not a declaration that every function works, every vulnerability has been found, or every Planning Center workflow is required by every church.
