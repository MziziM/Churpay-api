# Churpay review coverage

8 September 2026 · Companion to the readiness review

## How to read this checklist

**Passed locally** means the specific local check succeeded, not that the whole workflow works in production. **Failed in simulation** means current source reproduced the described problem with in-memory test dependencies. **Source reviewed** means routing, data handoff, guards or rendering logic was inspected; its live execution is unverified. **Inventory only** means the item was recorded from source but was not individually exercised or deeply assessed. **Not established** means no complete implementation of the requested capability was found in the searched active code/schema; this is not proof that no external tool or unpublished branch provides it.

This is not an exhaustive click-through sign-off. There was no authenticated staging account or configured disposable database session in use. Production page loading was avoided because apparently read-only screens can trigger writes, including budget preparation. The exact controls and routes that still need testing are retained in the CSV inventories.

## Entrypoint and cross-platform coverage

| Surface | Check performed | Result / outstanding work |
|---|---|---|
| Public website | Routes, page functions, onboarding state, guest links and local build examined | Build passed; authenticated/backend journeys and responsive visual testing unverified. |
| Church classic login | Rendered locally; Forgot password opened; Cancel returned to login | Passed locally for these controls; actual credentials, two-factor delivery and password reset unverified. |
| Church beta signed-out entry | Opened local beta URL without credentials | Passed locally: returned to login with beta return destination. |
| Classic church portal | Navigation/action inventory; member pagination/role actions and key operation/finance handlers sampled | Source reviewed; every authenticated tab/action remains live-unverified. |
| Beta church portal | All 46 declared page mappings, action names and render entrypoints inventoried; critical render/load/action paths reviewed | Page matrix below; no authenticated rendering or mutation sign-off. |
| Owner classic/beta | Church/onboarding, finance and settings route/control inventory; review/approval/support handoffs sampled | Source reviewed/inventoried; role sessions, charts, financial actions and corrections unverified. |
| Owner login | Rendered locally | Passed locally for entry rendering only. |
| Support beta | Ticket persistence, assignment/status/priority routes and queue/notes/transaction view wiring reviewed | Source reviewed; ticket lifecycle not executed. Do not classify current ticket system as a mock. |
| Support alias | `/support/beta.html` redirects to `/super/support-beta.html` in source | Source reviewed; production redirect unverified. |
| Member mobile app | Navigation, identity, giving, Church Life, groups, prayer, household and offline paths inspected | Source reviewed; no native installation, screen-reader, camera, biometric or notification delivery test. |
| Admin mobile workspace | Home/Money/People/Sunday/Setup screens and navigation inspected | Source reviewed; task completion and small-screen visual behaviour unverified. |
| Pastor mobile workspace | Home/Services/Care/Comms/More/Finance/composers inspected | Source reviewed; current Finance is a summary with admin-portal handoff. Legacy statement-import mock is not assumed active. |
| Kiosk app | Door, Kids, Visitors, registration, shared pickup and printer wiring inspected | Partial-failure release reproduced; device/printer/offline performance unverified. |
| Web member-named routes | `/members` and `/app/member` route to AppHubPage; AppHubPage redirects to admin | Verified in source; full web member portal not established despite an unused member-portal source file. |
| Public giving | Local no-church-context launcher rendered; blank Continue pressed | Launcher rendered. Blank action produced no visible new guidance in accessibility state. No church lookup or payment executed. |
| Public check-in | Local page opened without church/service reference | Passed locally: explains missing reference and directs user to church team for a fresh code. |
| Public event ticket | Local page opened without ticket reference | Observed conflicting Loading/Missing ticket text; no visible recovery control. Valid ticket lookup unverified. |
| Public event registration, forms, giving-link, order and stream check-in | Controls and matching route paths inventoried; API handoffs sampled | Source reviewed/inventory only; all submission/delivery/fulfilment flows live-unverified. |
| Hardware concepts / mockups | Kept distinct from active application | Not counted as working product features or tested devices. |

## End-to-end workflow coverage

| Workflow | Traced handoff / local evidence | Assessment | Live acceptance still required |
|---|---|---|---|
| Onboard church | Five steps → draft → documents/bank fields → submit → verify email → review/status | Source reviewed | Rejection, correction, lost email, resubmission, approval and first successful login. |
| Activate giving | Church review/payment setup → funds → public checkout context | Source reviewed | Test-mode setup failure/recovery, receiving church, provider callback and reconciliation. |
| Member sign-up/login | Password/social routes → profile/church → navigation | Source reviewed | Google/Apple device sign-in, email verification, duplicate identity, wrong church, expired token. |
| Account recovery | Reset input UI; reset/password source; token refresh | UI passed locally; existing-session revocation defect reproduced | Old-session invalidation after reset, lost phone and re-registration. |
| Staff role assignment | Classic People role change → signed token → tab resolver → endpoint guards | Failed in simulation for demoted admin and specialist tab selection | Every role's allowed/denied operations on already-open devices. |
| Campus setup | Campus CRUD → optional service/schedule filters → reports | Source reviewed; DB tests skipped | Campus authority enforcement, transfers, null/legacy campus, simultaneous activity. |
| Member import | File mapping → preview → duplicate policy → row execution → errors/export | Source reviewed | Full migration-volume rehearsal, partial completion, retry, rollback/correction and relationships. |
| Member directory | Initial snapshot → beta filtered/sliced table versus classic paginated requests | Verified source limitation | Find/edit a person beyond every page boundary, search by multiple identifiers. |
| Families and children | Member → household child → check-in → pickup token | Source reviewed | Multi-guardian/duplicate family data, medical warnings and prohibited collector cases. |
| Visitor welcome | Desk fields → member registration → selected-service check-in/follow-up | Source reviewed; mandatory birthdate friction | Minimum-details registration, refusal to share birthdate, duplicate visit, queue speed. |
| New converts | Decision flag → profile tags/follow-up list → ownership/closure | Source reviewed | Correct person linkage, assignment, notification and closure/reopening. |
| Services | Create/date/time/publish → link/check-in → attendance → date closure | Source reviewed | Recurring schedule, changed date, cancelled service, stale QR, multiple service times. |
| Worship plan | Searched active service schema/routes/UI for song/order/rehearsal workflows | Not established | Confirm retained planning tool or demonstrate complete equivalent workflow. |
| Volunteer appointment | Ministry/team/role → term → member accept/decline | Source reviewed; policy tests pass locally | Actual delivery and response, expiry/renewal, correct access after response. |
| Volunteer Sunday assignment | Schedule → assignment → member read view → staff changes status | Source reviewed; member per-shift response not established | Availability, response, replacement, double-booking and reminders. |
| General attendance | Member/visitor/QR/manual headcount → service totals/insights | Source reviewed; local date/schedule tests pass | Duplicates, edits, headcounts versus named attendance, imports and campus totals. |
| Offline member actions | Queue → replay → server result → reported sync | Failed in simulation | Preserve 401/403/429/500 failures, account switching, restarts, duplicate replay. |
| Child check-in | Search parent → select child/siblings → insert records → print/message | Source reviewed | Hardware, medical/room info, half-completed family, duplicate desks. |
| Family pickup | Verify code → individual releases → family confirmation | Failed in simulation: earlier failure masked by later success | Partial release must stay visible; retry/ownership/audit match. |
| Direct code completion | Shared token → multi-row update → single-row wrapper | Failed in simulation | Actual DB integration and compatibility clients; current native verify-only path distinguished. |
| Groups | Staff membership → meeting/service link → attendance → member view | Source reviewed | Leader restrictions, membership removal, edits, discovery/join request and communication. |
| Prayer/care | Submission/visibility → assignment → reply/status → member/care view | Source reviewed; offline loss reproduction applies | Restricted versus public requests, correct care owner, reopen, delivery and consent. |
| Broadcasts | Audience/template → send/outbox → delivery status/usage | Source reviewed; cooldown implementation present | Real opt-out, recipient preview, retry/dedupe, accurate delivery and usage. |
| Events | Publish → register/pay → ticket → scan → cancellation | Source reviewed | Last-seat race, household signup, invalid/used ticket, provider delay and refund. |
| Forms | Builder → public form → submission → proof/payment review | Source reviewed/inventory | Every field type, file size/format, missing consent, paid/unpaid/error recovery. |
| Guest giving | Join code/link → recipient/fund → payment intent → provider → receipt | Source reviewed | Guest identity, wrong fund correction, failure, cancellation and notification. |
| Mobile giving | Android native / iOS hosted handoff → Pending → Success/history | Source reviewed; parity test disagrees with current routing | Both actual devices including app killed, session expired and return-link failures. |
| Saved/recurring giving | Setup/authorisation → scheduled worker → status/history → cancellation | Policy tests passed locally; lifecycle unverified | No duplicate cycle, abandoned setup, declined charge, cancellation timing and card removal. |
| Cash | Recorder/witness/funds → approval/rejection → deposit → reconciliation | Local cash-policy checks passed; persistence unverified | Two independent people, mistake correction, deposit matching and totals. |
| Payouts/refunds | Transactions → provider result → incidents/history/status | Source reviewed | Processing versus completed, duplicate refund request, settlement mismatch and support escalation. |
| Expenses | Entry/receipt → approval/reject/void → reporting/audit | Source reviewed | Same-person policy, concurrent change, partial failure, attachment permissions and totals. |
| Budgets | Prepare/template → plan → actuals/variance → approval/export | Source reviewed | Preparation side effects, wrong period, changed assumptions and actual totals. |
| Bank imports | Parse → mapping → rows → matching/clear → statements | Source reviewed; source tests passed | Real bank layouts, duplicates, wrong classification, historical filters and undo/correction. |
| Reports | Filters/source records → finance pack/exports/print | Source reviewed/inventory | Independently reconciled period/fund/campus totals, whole dataset versus page, print/accessibility. |
| Payroll | Employees → draft run → approval → bank export/paid state → expense/report | Source reviewed | Finance professional verifies sample calculations; actual banking handoff, reversal and permission matrix. |
| Certificates | Eligible records/settings → issue/email/export → reissue/void | Source reviewed; selected format/source tests passed | Finance/legal owner approval of real outputs and rules; no compliance certification here. |
| Assets/liabilities/pledges | CRUD/status/balance → finance reporting | Page/action inventory and route guards reviewed | Valuation, repayment/allocation, attachments/history and authoritative balances. |
| Projects/shop | Project approval → published listing/fund → shop order → fulfilment | Source reviewed/inventory | Stock concurrency, correct fund allocation, delivery/collection, cancellation/refund. |
| Church jobs | Job publish → public application/CV → admin review | Source reviewed/inventory | File validation/access, duplicate applications, status communication, deletion/retention. |
| Subscription changes | Plan/access state → operations guards → cancellation/retry | Source reviewed; selected policy tests passed | Church close to limit, trial expiry before Sunday, grace/recovery and service continuity. |
| Support operations | Persistent ticket → assignee/priority/status → notes/owner escalation | Source reviewed | Staffed response, church-facing visibility, incident ownership and escalation acceptance. |
| Capacity and disaster recovery | Worker/pool/reconciliation code and CI inspected | Not demonstrated | Realistic simultaneous load, outage, alerts, backup restore and accounting reconciliation. |

## Newer church portal: every declared subpage

The table below records each declared page and its actions. “Source mapping” is deliberately weaker than a live pass. A listed action is a test target; it is not a statement that its full form, permissions or write operation succeeded.

| Area | Page | Declared actions | Status / remaining issue |
|---|---|---|---|
| giving | Finance overview | Read/row actions; see inventory | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | Transactions | recordGiving, exportTransactions | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | Expenses | recordExpense | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | Assets | registerAsset | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | Liabilities | registerLiability | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | Payroll | savePayrollEmployee, createPayrollRun, approvePayroll, markPayrollPaid, generateEmp201, exportPayrollBankBatch, generatePayrollTaxCertificates, exportPayrollTaxCsv | Source mapping; Admin-only in source; banking and professional calculations unverified. |
| giving | Bank imports | importStatement, loadStatement, exportStatement, statementPdf, statementPrint | Source mapping; Source tests pass; real statement import/correction and reconciliation unverified. |
| giving | Reports | annualSummary | Source mapping; Report generation present; actual dataset totals and exports unverified. |
| giving | Payouts | payOut | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | 18A certificates | certs, updateIt3dDonor, exportIt3d, exportIt3dBrs, saveSection18aSettings, exportPayrollTaxCsv | Source mapping; Issue/reissue/void/export wiring; eligibility/output acceptance unverified. |
| giving | Pledges | recordPledge | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | Cash giving | confirmCashGivings, rejectCashGivings, cashDeposit | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | Budget | budgetDocument, saveBudget | Source mapping; Prepare runs during workspace loading; live totals and approval unverified. |
| giving | Funds | createFund, generateQr | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| giving | Recurring | startRecurring | Source mapping; Policy checks passed; provider lifecycle and abandoned setup unverified. |
| people | Members | addMember, editMemberProfile, exportMembers, importMembersPreview, importMembersExecute | Source mapping; Directory capped/sliced; full search/paging gap (finding 5). |
| people | Visitors | editMemberProfile, exportMembers | Source mapping; Partial loaded list; visitor capture friction (findings 5, 11). |
| people | Follow-ups | createFollowup, runAutoFollowups, assignFollowups | Source mapping; Partial lists; verify person/owner linkage and closed states. |
| people | Groups | createGroup, addGroupMember, createGroupMeeting | Source mapping; Specialist group-leader access defect (finding 1); meeting/attendance lifecycle unverified. |
| people | Add member | addMember | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| life | Attendance | recordAttendance | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| life | Insights | Read/row actions; see inventory | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| life | Services | createService, recordAttendance, serviceCheckInQr, permanentCheckInQr | Source mapping; Service record/attendance present; worship running order not established (6). |
| life | Check-in | checkInMember, checkInVisitor, recordAttendance, importCheckinsCsv, eventCheckIn, childCheckIn, serviceCheckInQr, permanentCheckInQr | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| life | Events | createEvent | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| life | Children | addChildProfile, importChildrenCsv, childCheckIn, childPickup | Source mapping; Staff role and family pickup defects; medical-information handoff incomplete (1, 3, 7). |
| life | Care | createFollowup, runAutoFollowups | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| life | New Converts | createFollowup | Source mapping; Tags and follow-up rows linked in source; real assignment/closure unverified. |
| life | Prayer | Read/row actions; see inventory | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| life | Groups | createGroup, addGroupMember, createGroupMeeting | Source mapping; Specialist group-leader access defect (finding 1); meeting/attendance lifecycle unverified. |
| life | Volunteers | createVolunteerTeam, assignVolunteer, createSchedule, assignSchedule | Source mapping; Partial lists; term acceptance differs from individual shift response (5, 6). |
| life | Broadcasts | broadcast, createBroadcastAudience, createBroadcastTemplate | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| forms | Forms overview | createChurchForm, createOrganizerForm | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| forms | Form builder | createChurchForm, createOrganizerForm | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| forms | Church forms | createChurchForm | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| forms | Organizer forms | createOrganizerForm | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| forms | Submissions | Read/row actions; see inventory | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| forms | Form payments | Read/row actions; see inventory | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| admin | Church profile | saveChurchProfile | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| admin | Users | saveDeviceAccount | Source mapping; Device-account focus; staff instructions lead to limited Roles page (9). |
| admin | Roles | saveAccountantAccess | Source mapping; Default specialist role selection defect; staff management not fully surfaced (1, 9). |
| admin | Branding | saveChurchProfile | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| admin | Integrations | verifyPaystackAccount, connectPaystack, disconnectPaystack, saveSection18aSettings, saveWhatsAppConsent, saveWhatsAppSettings, saveWhatsAppTemplate | Source mapping; Provider/message configuration and reliability data need live verification. |
| admin | Projects | createProject | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| admin | Church Jobs | createJob | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |
| admin | Settings | saveChurchProfile, verifyPaystackAccount, connectPaystack, disconnectPaystack, saveSection18aSettings, saveDeviceAccount, saveWhatsAppConsent, saveWhatsAppSettings, saveWhatsAppTemplate, requestSubscription, cancelSubscription, saveAccountantAccess | Source mapping; rendered data, permissions, row actions and complete lifecycle unverified. |


## Required next verification session

Use the acceptance scenarios in the readiness report as the test script. Record the exact deployed build, test church, account role, campus, device, starting data, action, expected outcome, observed outcome, screenshots/logs and cleanup. Record a separate result for every control in the inventories; do not inherit a page pass from one successful action.

Pay particular attention to: submit/save/cancel/back, duplicate taps, disabled controls, expired sessions, partial failure, pagination, bulk operations, editing after approval, deletion/restore, exports, permissions and mobile/desktop handoffs. Keep destructive, money-moving and real-message tests in a dedicated sandbox or explicitly approved controlled test process.

## Inventory files

- [Beta page/action map](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/beta-page-inventory.csv)
- [API routes and middleware](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/route-inventory.csv)
- [Mobile navigation](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/app-screen-inventory.csv)
- [HTML buttons, fields, links and forms](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/html-control-inventory.csv)
- [React/mobile control occurrences](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/jsx-control-inventory.csv)
- [Named function index](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/function-inventory.csv)

The function index includes the main app, API top-level JavaScript, web source, mobile screens/kiosk code and primary classic portal scripts. It is not an index of every nested dependency, vendor library, inline HTML helper or hardware concept. The HTML/JSX control indexes include inactive or dynamically rendered source occurrences and do not prove reachability. Vendor and design mockup pages were excluded from working-product counts.
