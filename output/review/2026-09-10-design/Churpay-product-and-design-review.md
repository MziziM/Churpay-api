# Churpay — product and experience review

10 September 2026 · Independent review using the design-studio lens requested by the owner

Follow-up: [Local fixes, verification and release checklist](Implementation-and-release-checklist.md). The observations below preserve the original review baseline.

**Churpay has a recognizable identity and substantial product breadth, but the experience is less coherent and dependable than the breadth suggests. The next investment should make giving, activation, finding people, and Sunday operations unmistakably clear. Visual refinement should support that work.**

I used Rondesignlab as a reference for connected product strategy, UX structure, interface design, and cross-platform consistency. This is my assessment, not a Rondesignlab engagement or endorsement. Their [web application design](https://rondesignlab.com/services/web-application-design) and [cross-platform design](https://rondesignlab.com/services/cross-platform-design) services provide the reference context.

The strongest design direction is already present in Churpay's staff login: recognizable wordmark, warm church imagery, a restrained teal palette, and clear form hierarchy. The weakest experiences are the transitions between surfaces and the feedback after something goes wrong. These affect conversion, task completion, and trust more directly than another dashboard treatment.

**Evidence and limits**

Live browser inspection covered the homepage, pricing section, onboarding first step, staff login, `/members` redirect, giving launcher, projects listing, and a public project-giving page. Desktop observations included 1280 × 720; mobile checks used 390 × 844; a project-giving observation also used 736 × 863. Screenshots and DOM measurements are saved alongside this report.

Local source inspection covered the public React site, native member navigation and giving states, church portal bootstrap/directory/error handling, shared tokens, kiosk release behavior, and authorization helpers. I reran the existing isolated reproduction harness against current source. Its seven results reconfirmed sibling-pickup issues, offline queue loss, stale staff authority, and specialist role behavior.

Authenticated portal screens and native apps were **source-reviewed, not visually exercised in an authenticated session**. No production checkout, onboarding submission, message, account change, database write, load test, or device/printer test was performed. The earlier 8 September audit supplies background coverage; its old test-suite results are not presented as newly run checks. Public project text and amounts are observations at review time.

The live homepage differs from the local source. Therefore, a local fix cannot be assumed to be deployed, and a live defect cannot automatically be attributed to every local branch.

**Priority guide**

- **P0:** resolve before expanding use of the affected sensitive workflow.
- **P1:** affects a core journey, comprehension, accessibility, or adoption; next delivery cycle.
- **P2:** improves consistency and efficiency after the core journey is dependable.

| ID | Priority | Gap | Evidence |
|---|---|---|---|
| 01 | P1 | Giving amount and project text can be white on pale surfaces | Live screenshot + computed styles |
| 02 | P1 | Empty giving code produces an invisible error | Live reproduction + source |
| 03 | P1 | Member web route ends at church-admin login | Live navigation + source |
| 04 | P1 | Onboarding delays the first field and overburdens step one | Live measurement + source |
| 05 | P1 | Current product, future vision, and action labels compete | Live copy + local/live comparison |
| 06 | P1 | Price communication does not provide one complete decision summary | Live pricing and giving UI |
| 07 | P1 | Teal button text contrast is below the normal-text threshold | Live computed styles + calculation |
| 08 | P0 | Sibling release can hide an earlier failure | Current-source simulation |
| 09 | P0 | Staff access changes do not reliably affect existing tokens | Current-source simulation |
| 10 | P1 | Specialist roles cannot reach their intended workspace | Current-source simulation |
| 11 | P1 | Rejected offline work can be discarded as flushed | Current-source simulation |
| 12 | P1 | Newer member directory presents an incomplete working set | Source tracing |
| 13 | P1 | Pending payment lacks a complete recovery journey | Native source tracing |
| 14 | P1 | Portal startup couples unrelated work and error states | Source tracing |
| 15 | P2 | Dashboard hierarchy competes with too many simultaneous summaries | Source-based design assessment |
| 16 | P1 | Mobile acquisition and giving handoffs need clearer continuity | Live mobile homepage + native source |
| 17 | P1/P2 | Sunday and migration workflows need depth beyond feature presence | Current source + prior coverage, with open validation |
| 18 | P2 | Multiple design implementations allow recurring drift | Source measurements + live theme defect |

**01 · Repair the giving theme before polishing it**

The public project-giving page uses a pale page background while retaining white text from dark tokens. The project title, project amounts, and some supporting headings become hard to read. More seriously, the amount display resolves to white text on `rgb(248,250,252)`. This is a core payment comprehension problem: the amount must be the clearest element in the flow.

The page also jumps from a light project story into a black keypad/form, with a light amount panel inside that form. The resulting contrast and visual language are inconsistent within a single task. The mobile screenshot shows the problem directly.

**Change:** give each surface explicit background/text pairs; use a dedicated light project theme and a tested checkout theme. Keep the church/project identity and amount readable throughout. Test zero, entered amount, fees, errors, disabled controls, and the sticky giving bar together.

**Acceptance:** the entered amount, currency, recipient, and confirmation total remain readable at 390 px and wider; normal text meets 4.5:1 and large text 3:1. These are the [WCAG contrast thresholds](https://www.w3.org/WAI/WCAG22/Understanding/contrast-minimum.html). This review identifies specific failures, not a platform-wide conformance result.

Evidence: [amount styles](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/amount-contrast.json), [project styles](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/project-contrast.json), [mobile giving screenshot](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/project-giving-mobile.png), [theme overrides](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/give.html:946).

**02 · The giving launcher fails silently**

At `/g/launch`, pressing Continue with no church code sets “Enter your church join code.” The error element becomes `display:block`, but its parent `giveForm` remains `display:none`. The measured error height is zero. The user receives no visible explanation.

The launcher also presents a sparse black panel without a visible Churpay wordmark or a recovery link for someone who does not have a code. A first-time giver needs orientation as well as validation.

**Change:** place launcher errors beside the launcher field, announce them, and focus the invalid input. Add the brand and “I don't have a code” help. If public church discovery is supported, offer a name/location lookup and confirm the recipient before continuing; otherwise explain how to obtain the correct link.

**Acceptance:** blank and invalid codes produce visible, specific feedback with an actionable next step; error announcement works with a screen reader; a valid code clearly identifies the selected church.

Evidence: [live reproduction](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/giving-validation.json), [launcher behavior](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/give.html:2319), [launcher screenshot](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/giving-launcher-mobile.png).

**03 · Give members a member destination**

Live navigation to `churpay.com/members` ends at `api.churpay.com/admin/`, displaying “Church Admin Portal.” Local routes also send `/app` and `/app/member` through `AppHubPage`, which redirects to the same admin destination. This contradicts a member's expectation even if native apps are the intended member channel.

**Change:** make `/members` a clear member access page with “Give to a church,” app download/open links, and help. Label staff access explicitly. Preserve intended church/project destinations through authentication or installation where supported.

**Acceptance:** members never need to interpret an admin login to discover their next step; old member links retain a useful destination.

Evidence: [AppHubPage](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/App.jsx:3653), [route declarations](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/App.jsx:6644), [live destination](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/member-route-result.png).

**04 · Turn onboarding into progressive activation**

At 1280 × 720, the first input begins around y=748, below the first viewport. At 390 × 844 it starts around y=1175. A large introduction and “What happens next” panel precede the actual work.

Step one alone exposes 16 controls, including 13 required controls. That count includes defaulted service fields, so it is not 13 blank values. It still combines church identity, address, membership size, service timetable, contact information, and a required logo. “Just the basics” understates the work. The checklist says a logo is uploaded if the church wants branding, while the field makes it mandatory.

There is already a useful five-step structure and Save & finish later. The saved draft is explicitly device-local and excludes passwords, documents, and the bank account number. Preserve those protections, but explain the limitation before someone relies on cross-device continuation. Local step navigation scrolls to the top of the page rather than the next step's heading.

**Change:** begin with a compact heading and the first task. Separate workspace setup from payment activation. Gather only the information needed for an initial workspace, then offer a visible checklist for funds, staff, branding, timetable, and payment verification. Keep the checks required for activating payments. Make optional branding optional. Replace opaque request-ID dependence with an authenticated status page or appropriately secured resume link.

**Acceptance:** first editable field is visible in the initial mobile viewport; step transitions focus the new heading; required/optional copy agrees with validation; users know what is saved, what needs re-entry, and what approval remains.

Evidence: [measurements](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/onboarding-metrics.json), [mobile screenshot](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/onboarding-mobile.png), [step and draft logic](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/App.jsx:4503), [required logo](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/App.jsx:4830).

**05 · Make today's product the conversion story**

The live hero leads with “Tomorrow's bank” and “Join the vision.” The local implementation instead leads with “Giving software for South African churches” and “Start 30-Day Trial.” The live page does include a future-services disclosure; the issue is hierarchy and expectations, not an assertion that no disclosure exists.

A church deciding whether to adopt needs to understand what it can use today, what it costs, who operates it, and what setup involves. The current page mixes future institution-building, member giving, church operations, product tiers, projects, shopping, and events before establishing one conversion path. Product tiers are described in one section and repeated in pricing.

**Change:** lead with a present-day outcome, show a real giving-to-reconciliation example, explain the church and member journeys, then pricing and proof. Retain the banking vision as a clearly separate vision story. Use stable verbs: “Start church setup,” “Give to a church,” “Staff sign in,” and “Book a demo.”

**Acceptance:** in a five-second comprehension test, church leaders can explain the current product and identify their next action. Treat that as a proposed research test, not a measured conversion result.

Evidence: [live homepage](https://churpay.com/), [live desktop screenshot](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/homepage-desktop.png), [local hero](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/App.jsx:3044).

**06 · Show one understandable cost summary**

The pricing cards emphasize the monthly subscription and Churpay platform fee, including examples on R100. Processor fees appear separately below. The project-giving page calls amount plus platform fee “Total charged,” while saying provider fees are separate. Before entering an amount, it already shows R2.50 as the total.

These are observed labels and displayed amounts, not a verification of actual provider charging or settlement. The design gap is that the payer and church must mentally assemble the meaning of “total.”

**Change:** give the payer a final pre-approval breakdown with the gift, additional charges, who bears them, and the amount to authorize. If a fee cannot yet be known, label the interim figure accurately and explain when it becomes final. Keep subscription costs in the church purchasing journey. At zero amount, show a neutral prompt rather than a charge total.

**Acceptance:** representative users can explain what leaves the payer's account and what the church receives from the final screen. Validate those labels against actual provider behavior before release.

Evidence: [live pricing](https://churpay.com/#pricing), [pricing screenshot](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/pricing-desktop.png), [giving breakdown implementation](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/give.html:2280).

**07 · Keep teal, but introduce accessible action colours**

Live onboarding buttons use white text on `#09A895`, measured at approximately **2.98:1**. The labels are 14 px, so they do not qualify for the large-text threshold. This combination falls below the 4.5:1 normal-text requirement.

**Change:** retain teal as the brand colour and create a darker action token for white labels. The existing `#087F73` is about 4.89:1 with white and is one candidate. Validate hover, disabled, focus, and pressed states separately. Use at least 44 px as the product's preferred touch-target size, while recognizing that WCAG 2.2's AA minimum target rule is 24 CSS px with exceptions, not universally 44 px. See the [target-size criterion](https://www.w3.org/WAI/WCAG22/Understanding/target-size-minimum.html).

Native typography is also reduced from the brand's 16 px body token to 13 in `useTheme`; portal table labels reach 10–12 px. This calls for device and text-scaling checks, not a claim that every small label fails accessibility. Test screen-reader labels, focus order, keyboard operation, text resizing, and chart alternatives as part of shared components.

Evidence: [computed button styles](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/onboarding-metrics.json), [contrast calculation](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/source-metrics.json), [native theme](/Users/mzizimzwakhe/Documents/Churpay-demo/src/components/ui/theme.js:15).

**08–11 · Design truthful operational states**

These findings were rerun against current source with in-memory dependencies. They establish code behavior under the specified scenarios, not production incidents.

| Workflow | Reproduced behavior | Required product outcome |
|---|---|---|
| Sibling pickup | Child A fails, Child B succeeds; final feedback says success and clears the family selection | Show a result per child and an accurate family summary; keep unresolved children visible and safely retryable |
| Direct shared-code pickup completion | A simulated two-row update reaches a helper expecting zero or one row and returns 500 | Define a family operation that handles all returned rows and repeat attempts consistently; test with a real database |
| Staff demotion | Existing token says admin; current database member says member; admin guard permits access | Role changes take effect on already-open sessions; provide clear session-expired/permission-changed recovery |
| Specialist staff | `kids_team` and `connect_group_leader` receive only dashboard under an active Enterprise entitlement | Each role lands on its real workspace, with allowed and denied operations tested together |
| Offline Church Life | A queued prayer replay returning 403 becomes flushed and is removed | Preserve rejected work, show why it needs attention, and only mark accepted work synced |

The offline queue also needs account/church ownership and account-switch isolation. The child's release confirmation should identify the recorded result without clearing unresolved work. A green success state is a promise about reality; it must derive from all relevant outcomes.

Evidence: [fresh reproduction results](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/current-source-reproductions.json), [harness](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/reproduce-findings.cjs), [pickup UI](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:20769), [offline replay](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:9787), [authorization](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/auth.js:300), [portal access resolver](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.payments.js:1002).

**12 · Make the directory a complete working tool**

The newer portal loads up to 120 profiles, filters the loaded array, and displays up to 50 members. “All people” is based on the loaded array, not necessarily the church total. The retained portal search implementation targets rendered DOM content. The classic portal has server pagination, so this is inconsistent capability between surfaces rather than an absent backend.

**Change:** server-backed search and pagination; visible total, filtered total, and shown range; persistent filters; full-directory selectors for assignments. Keep household identity and duplicate resolution clear. The command palette and AI entry should supplement dependable lookup.

**Acceptance:** a person outside the initial 120 is findable, selectable, and editable; the displayed count matches the query scope; empty results are distinguishable from failed loading.

Evidence: [initial fetch](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:3192), [member renderer](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:6484), [DOM search](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:11933).

**13 · Finish the pending-payment experience**

The native pending screen polls every seven seconds and adds “Still waiting for payment confirmation” after 30 seconds. It has reference copying and Refresh status, which are useful foundations. The missing design work is an explicit answer to “Can I leave?”, “Should I try again?”, and “Who can help?”

**Change:** define pending, delayed, failed, cancelled, and confirmed states as distinct journeys. Preserve the reference and recipient; explain safe next actions; provide support context and a later status destination. Do not promise completion notifications until delivery is verified. A return from checkout must not itself mean payment succeeded.

**Acceptance:** test provider delay, app closure, interrupted return, cancellation, and repeated attempts on real devices with safe test payments. The user can recover without guessing or unintentionally starting a second payment.

Evidence: [PendingScreen](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:15154).

**14 · Make loading and failure local to the task**

The newer portal starts **80 request-wrapper calls** in one `Promise.all` block before assigning its results. This is a source count, not measured latency. It couples entry into one workspace to numerous unrelated datasets. Native tabs also use `lazy:false`, which warrants startup profiling.

Failure UI exists, but `showEmptyTable` and `emptyList` consult global `hasLoadFailures()`. Thus one failed feed can change unrelated empty sections into “Couldn't load.” Some core-feed failures also replace several overview metrics together. Broad feedback can make staff doubt more data than actually failed.

**Change:** load the active workspace first, fetch other sections on demand, and give each section its own loading/empty/error/stale state and retry. Preserve useful data with a last-updated indication. Review initialization calls for side effects before treating portal visits as read-only.

**Acceptance:** an unavailable optional feed does not block unrelated work or relabel a successful empty result. Measure time to first usable task and p95 latency under a representative network and congregation size.

Evidence: [bootstrap](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:3186), [global failure handling](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:1499), [source metrics](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/source-metrics.json), [native tab settings](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:4238).

**15 · Make the home workspace answer one operational question first**

Source defines five summary tiles, charts, attention lists, recent giving, reconciliation, Church Life, people care, and activity. Setup and Sunday-mode components already exist. The opportunity is to promote the right task for the current role and moment instead of adding more summary surfaces.

This is a source-based composition recommendation; the authenticated dashboard was not rendered in this review.

**Change:** place “Needs your action” first, ordered by urgency and ownership. Keep three or four relevant summaries with scope and period; use one primary work queue. Put secondary analytics in the relevant area. On Sunday, foreground the service, check-in state, staffing gaps, and exceptions. For finance, foreground unreconciled transactions, approvals, and settlement issues. Preserve useful existing setup/Sunday logic.

**Acceptance:** a finance worker and ministry coordinator can each identify their next task without interpreting irrelevant metrics. Test with their actual roles rather than one all-powerful admin account.

Evidence: [home composition](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/beta.html:600).

**16 · Design continuity across web, iOS, and Android**

The live mobile homepage hides the app-store badges shown on desktop. Local mobile CSS explicitly hides `.vm-bank-hero-store`. Meanwhile `/members` leads to admin login. This makes the member acquisition path especially weak on the device where it matters most.

Native iOS uses a “Giving Website” handoff; Android uses the native giving screen. The different implementations may be intentional. They still need shared recipient context, fee language, return behavior, receipt access, and recovery expectations.

**Change:** create a mobile member entry that exposes giving and the appropriate app link. Label browser transitions plainly, keep church/project context, and restore the user to a useful status/history destination. Do not force identical implementations where platform constraints differ.

**Acceptance:** a member can start from a church link and complete the intended journey on each platform without losing context, re-finding the church, or confusing staff access with member access.

Evidence: [mobile homepage](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/homepage-mobile.png), [hidden badges](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/src/styles.css:17188), [iOS handoff](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:7039), [platform navigation](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:4249).

**17 · Close product-depth gaps before broad replacement claims**

Churpay has service records, attendance, volunteers, schedules, households, care, finance, imports, and support machinery. The existence of these areas should be separated from whether a church can finish its full weekly work in them.

| Area | Gap or validation need | Product decision |
|---|---|---|
| Volunteers | Appointment acceptance exists; complete per-service availability, acceptance, swap, and conflict workflows were not established in the prior inventory | Complete a coordinator-to-volunteer loop or clearly state the retained coordination tool |
| Service planning | Service details and attendance exist; timed running orders, song arrangements, rehearsal assets, and reusable worship plans were not established | Define whether Churpay complements or replaces specialist planning |
| Children's desk | Allergy UI looks for fields whose complete persistence path was not established; pickup partial failure is reproduced | Validate guardian restrictions, alerts, release, reprint, audit, and concurrent desks as one journey |
| First-time visitors | Native visitor registration requires full date of birth | Provide a minimum-details welcome path, with later profile completion where appropriate |
| Migration | Import mapping/preview is useful but does not prove household/history migration or recovery from partial import | Add a guided migration checklist, reconciliation report, duplicate review, and named handoff owner |
| Support | Public WhatsApp access exists, but the prefilled message is about onboarding even on giving/project pages | Make help contextual; provide relevant reference/status and a clear responsible team |
| Multi-campus and recovery | Capacity, isolation, real devices, and restoration remain unproven by this review | Run scenario-based acceptance before expanding promises |

These are targeted product decisions and validation needs, not a request to build every competing platform feature immediately. The strongest near-term promise is a focused, dependable set of church giving and operational journeys.

Evidence: [prior detailed coverage](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/Coverage-and-live-checklist.md), [readiness findings](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-08/Churpay-readiness-review.md), [visitor requirement](/Users/mzizimzwakhe/Documents/Churpay-demo/App.js:20126), [kiosk allergy display](/Users/mzizimzwakhe/Documents/Churpay-demo/src/kiosk/ChurchLifeKioskRedesign.js:251).

**18 · Consolidate the design system around behavior and semantics**

The repo contains a shared brand file, a native theme override, web/API token files, classic portals, newer portals, and many substantial stylesheet layers. The existing web redesign document still names Red Hat Display and IBM Plex Mono, while current brand code uses Codec Pro. Native spacing/body sizes also differ from the nominal shared brand values.

The classic admin stylesheet is about 625 KB with 2,535 `!important` occurrences; public-site CSS is about 322 KB with 516. These are raw source measurements, not compressed transfer sizes or performance benchmarks. They show why adding more isolated overrides is likely to preserve inconsistency. The live giving contrast bug is a concrete example of incompatible surface/text assumptions.

**Change:** define semantic tokens for text-on-surface, action, positive, caution, destructive, muted, focus, and borders. Establish a shared component contract for form fields, amount entry, status, tables, search, drawers, confirmation, empty/error states, and notification feedback. Migrate one validated journey at a time. Choose the canonical staff experience and retire duplicate entry paths only after parity is established.

**Acceptance:** a component change can be checked across light/dark, desktop/mobile, and state variants without hunting through unrelated overrides. Update design documentation to match what ships.

Evidence: [brand tokens](/Users/mzizimzwakhe/Documents/Churpay-demo/brand/brand.js:1), [API tokens](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/brand/tokens.css:9), [design document](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-web/UX_UI_REDESIGN_SYSTEM.md:1), [source measurements](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/source-metrics.json).

**Recommended experience structure**

| Person | First screen should answer | Main destinations |
|---|---|---|
| Prospective church leader | What can we use today, what does it cost, and how do we start? | Product, pricing, real examples, demo, church setup |
| Member or guest | Am I giving to the right church, and what happens next? | Give, Church Life, activity/receipts, profile; projects within giving/discovery |
| Church staff | What needs my attention today? | Home, Finance, People, Church Life; forms and configuration placed according to observed usage |
| Finance worker | What needs verification, reconciliation, or approval? | Transaction queue, cash, settlements, reports, approvals |
| Children's desk | Who is here and who may collect them? | Check in, present children, pickup, unresolved exceptions |
| Platform operations/support | Which church or payment issue needs an owner? | Queues, church context, incidents, support case history, audit |

The visual thesis should be **warm church context with precise financial information**. Keep the wordmark and Codec Pro identity. Use imagery for acquisition and orientation; use calm surfaces, clear typography, aligned values, and restrained borders for work. Brand colour should highlight the next action rather than decorate every region. Financial tables need stable columns, tabular numbers, explicit periods, and readable statuses. Motion should explain transitions and completion, with reduced-motion support.

For an ideal giving journey, keep the sequence clear: recipient and fund → amount and frequency → payer details only as needed → complete review → secure checkout → authoritative status and receipt. For staff work, use: queue → record detail → action → accurate result → next unresolved item. Carry identity, status, and recovery across every handoff.

**Delivery order**

| Sequence | Deliverable | Exit evidence |
|---|---|---|
| 1. Trust and correctness | Giving contrast/error fixes; pickup result integrity; authority refresh; offline retention; role access | Focused regression checks plus safe staging journeys for each affected state |
| 2. Entry and activation | Member destination; mobile app/giving entry; shorter onboarding; coherent cost summary; current-product messaging | Observed church-leader/member task completion on desktop and mobile |
| 3. Daily work | Complete directory search; task-specific loading; role-focused home; contextual support | Find a person beyond the first page; recover one failed feed; complete a role-specific work queue |
| 4. System and scale | Shared components/tokens; updated documentation; targeted migration/volunteer/children workflow depth | Cross-surface component QA, representative church pilot, concurrent-use and recovery demonstrations |

This is a dependency order, not a committed calendar estimate. Size the work after selecting the canonical portal and agreeing on the intended activation and payment states.

**How to measure improvement**

Establish a baseline before setting percentage uplift targets. Track onboarding start → first step → submitted → approved → first successful operational task; giving entry → recipient identified → review → provider return → confirmed receipt; full-directory search success; unresolved queue age; task-local error recovery; pending-payment follow-up; and support requests caused by navigation confusion.

Use consent-aware aggregate events rather than recording prayer content, personal details, or payment secrets. Pair the metrics with short observed sessions: a new church administrator, treasurer, first-time giver, returning member, and children's-desk worker. Include a slower phone/network and an accessibility session. These are proposed validation activities; this review did not conduct user research.

**Evidence pack**

| Artifact | Purpose |
|---|---|
| [Desktop homepage](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/homepage-desktop.png) / [mobile homepage](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/homepage-mobile.png) | Positioning and mobile hierarchy |
| [Desktop onboarding](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/onboarding-desktop.png) / [mobile onboarding](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/onboarding-mobile.png) | First viewport and setup burden |
| [Desktop login](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/login-desktop.png) / [mobile login](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/login-mobile.png) | Strong existing visual direction |
| [Giving launcher](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/giving-launcher-mobile.png) | Missing orientation and hidden validation |
| [Projects listing](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/projects-desktop.png) | Project discovery and content composition |
| [Project giving at tablet width](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/project-giving-contrast-tablet.png) / [mobile form](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/project-giving-mobile.png) | Theme and amount-display contrast |
| [Current-source reproductions](/Users/mzizimzwakhe/Documents/Churpay-demo/output/review/2026-09-10-design/current-source-reproductions.json) | Repeatable operational findings |

No application files or production configuration were changed. The output of this task is the review and its evidence pack.
