# ChurPay Admin + Super Admin Portal Revamp Audit Plan

## Executive Summary

The current admin and super admin portals are feature-rich but workflow-poor. They expose real operational power, yet they do not consistently teach users where to start, what belongs together, or what the next action should be. The result is avoidable cognitive load, duplicated concepts, lateral tab-hopping, and training friction.

This revamp should not be treated as a cosmetic redesign. It is an operating model redesign for two control planes:

- `Church Admin Portal`: church-level execution across finance, people, ministry operations, communications, and setup.
- `Super Admin Portal`: platform-level oversight across revenue, customer success, onboarding, compliance, operations, and system governance.

The target state is:

- job-based workspaces instead of feature-based tab sprawl
- one clear primary flow per workspace
- role-aware landing experiences
- consistent “summary -> queue -> record -> action” patterns
- zero data loss and no reduction in auditability
- smoke-test coverage that validates navigation, records, edits, and critical workflows before release

## Scope

This plan covers:

- information architecture
- workspace design
- primary workflows
- role-based landing behavior
- interaction model
- rollout sequencing
- smoke-test and release gates

This plan does **not** assume deletion of existing business logic or admin data structures. The first objective is to reorganize the experience around the existing data model and APIs, then selectively simplify backend/UI coupling where it materially reduces confusion.

## Current-State Audit

### 1. Church Admin Portal

Primary code surfaces:

- [churpay-api/public/admin/index.html](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/index.html)
- [churpay-api/public/admin/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/app.js)
- [churpay-api/public/admin/styles.css](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/styles.css)

Key findings:

- The top navigation is clearer than before, but the portal still relies heavily on mounted cards and cross-routed tools in JS, so the visible IA and the actual tool ownership can drift apart.
- `People` is the right direction for one-record CRM, but it still mixes directory work, record work, bulk tools, groups, and audit on one screen.
- `Church Life` remains a large mixed workspace containing both executive overview and live desk operations.
- `Comms` is conceptually right, but guest intake, follow-up, broadcast, and channel controls still sit at different operational maturity levels.
- `Setup` contains church profile, Growth subscription, PayFast, WhatsApp, kiosk devices, accountant access, and volunteer policy. That is the correct ownership zone, but it still needs stronger sequencing and clearer guardrails.
- Several workspace elements are moved at runtime in JS rather than being structurally owned where they appear. That increases maintenance risk and makes UX harder to reason about.

Why users feel confused:

- the portal often answers “what can I click?” before it answers “what am I here to do?”
- many screens are tool collections instead of workflows
- summary cards and action areas are not always clearly separated from detailed work tables
- the difference between live desks, records, configuration, and reporting is not visually consistent

### 2. Super Admin Portal

Primary code surfaces:

- [churpay-api/public/super/index.html](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/super/index.html)
- [churpay-api/public/super/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/super/app.js)
- [churpay-api/src/routes.super.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/src/routes.super.js)

Key findings:

- The super portal is still a classic tabbed control panel: `Dashboard`, `Analytics`, `Churches`, `Onboarding`, `Demo Bookings`, `Jobs`, `Transactions`, `Funds`, `Members`, `Settings`, `Audit Logs`.
- The current IA reflects backend resource groupings more than leadership workflows.
- `Churches` mixes list management, church detail, accountant access, subscription actions, and recent transactions in one page.
- `Onboarding` mixes queue management and record detail appropriately, but the surrounding portal does not frame onboarding as part of a larger activation funnel.
- `Dashboard` surfaces a large KPI board but does not explicitly separate executive metrics from operational follow-up.
- `Jobs`, `Demo Bookings`, and `Analytics` live as peers in the nav even though they belong to a broader growth/revenue or GTM operating area.
- `Settings` is too thin compared with the strategic importance of platform governance, legal content, controls, and environment visibility.

Why super users feel confused:

- the portal is resource-centric rather than decision-centric
- it blends C-suite reporting, customer operations, and system administration at the same nav level
- detailed editing actions appear alongside oversight dashboards without a consistent escalation model
- the platform lacks a clear “portfolio view -> account view -> intervention flow” pattern

## Strategic Design Principles

The revamp should follow these principles:

1. Jobs over modules
   Every workspace must answer: what is this for, what should I do first, what should I do next?

2. One primary flow per workspace
   Each workspace must have a dominant operating path, with secondary tools clearly subordinate.

3. Summary -> queue -> record -> action
   Users should start with context, narrow to a queue, open one record, then take a single clear action.

4. Separate oversight from execution
   Dashboards and scorecards should not compete visually with forms, tables, and destructive actions.

5. Records stay singular
   A member, church, onboarding request, or fund should open into one consistent record context instead of scattering data across sibling tabs.

6. Role-aware first impressions
   The first screen should change based on the user’s job, not just their permission set.

7. Preserve governance
   Audit, subscription controls, role changes, and money movement must remain explicit and traceable.

8. Progressive disclosure
   Advanced tools belong below the primary flow, not at the same visual priority as day-one actions.

## Target-State Information Architecture

### A. Church Admin Portal

Recommended top-level IA:

1. `Home`
2. `Finance`
3. `People`
4. `Church Life`
5. `Comms`
6. `Setup`

Recommended workspace definitions:

#### Home

Purpose:

- show what needs attention now
- orient the user by role
- route to the correct workspace quickly

Contains:

- role-specific summary strip
- alerts and blockers
- quick-start workspace guide
- last-updated status for critical systems

#### Finance

Purpose:

- manage money collection, reporting, and payment health

Primary flow:

1. review transactions
2. inspect giving trends
3. export/report
4. maintain funds and QR tools
5. review reliability exceptions

Contains:

- transactions
- giving analytics
- statements
- funds
- QR tools
- payment reliability

#### People

Purpose:

- operate the church CRM around one member record at a time

Primary flow:

1. search directory
2. open member record
3. edit/import profiles when needed
4. manage groups/households
5. review audit trail

Contains:

- directory
- one member record with sub-sections:
  - profile
  - family
  - baptism and consent
  - follow-up
  - attendance
  - giving
  - roles
- bulk profile tools
- groups and ministries setup
- audit

#### Church Life

Purpose:

- run live ministry operations

Primary flow:

1. overview
2. services desk
3. kids desk
4. care desk
5. events desk
6. groups meetings desk
7. volunteer desk

Contains:

- overview
- services
- kids
- care
- events
- groups
- volunteers

#### Comms

Purpose:

- manage guest capture, follow-up, broadcasts, and messaging channels

Primary flow:

1. visitors
2. follow-up
3. broadcasts
4. messaging channel settings

Contains:

- visitors desk
- follow-up queue
- broadcast desk
- WhatsApp delivery/config context

#### Setup

Purpose:

- configure the church and its operating environment

Primary flow:

1. church profile
2. Growth subscription
3. payments setup
4. messaging setup
5. kiosk/device accounts
6. access rules
7. volunteer policies

Contains:

- church profile
- Growth subscription
- PayFast setup
- WhatsApp settings
- device accounts
- accountant access
- volunteer access/policy

### B. Super Admin Portal

Recommended top-level IA:

1. `Overview`
2. `Revenue`
3. `Church Portfolio`
4. `Activation`
5. `Growth Ops`
6. `Platform Control`
7. `Compliance`

Mapping from current tabs:

- `Dashboard` -> `Overview`
- `Analytics`, `Transactions`, `Funds` -> `Revenue`
- `Churches`, church detail flows -> `Church Portfolio`
- `Onboarding` -> `Activation`
- `Demo Bookings`, `Jobs` -> `Growth Ops`
- `Settings`, selected operational controls -> `Platform Control`
- `Audit Logs`, sensitive interventions, legal governance -> `Compliance`

Recommended workspace definitions:

#### Overview

Purpose:

- give executives and operators the same truth, with different emphasis by role

Contains:

- revenue snapshot
- platform health
- onboarding pipeline
- renewals and churn risk
- top priorities requiring intervention

#### Revenue

Purpose:

- operate the business model and payment economics

Contains:

- transactions
- platform fee performance
- superadmin cut performance
- funds usage
- revenue analytics
- export/reporting

#### Church Portfolio

Purpose:

- manage churches as customer accounts, not just rows in a table

Primary flow:

1. portfolio list
2. open church account
3. inspect financial, subscription, access, and admin state
4. apply controlled intervention

Church account record tabs:

- overview
- financials
- staff/admins
- subscriptions
- fund structure
- portal access
- recent activity

#### Activation

Purpose:

- take a church from request to approved/active operator status

Contains:

- onboarding queue
- request detail
- document preview and replacement
- approval/rejection
- bank account setup
- activation handoff

#### Growth Ops

Purpose:

- operate top-of-funnel and lifecycle growth work

Contains:

- demo bookings
- job adverts
- traffic analytics
- funnel conversion summaries
- campaign/source insights

#### Platform Control

Purpose:

- manage environment-level settings and platform-wide operational controls

Contains:

- environment status
- maintenance mode
- legal content
- global templates/config
- system-level controls

#### Compliance

Purpose:

- centralize auditability and high-risk interventions

Contains:

- audit logs
- privileged actions
- destructive changes
- account escalations
- subscription override history

## Role-Based Landing Recommendations

### Church Admin Portal

- `Admin`: Home
- `Pastor`: People
- `Finance` / `Accountant`: Finance
- `Teacher` / `Usher` / `Volunteer`: Church Life
- `Prayer team lead`: Church Life -> Care

### Super Admin Portal

- `CEO / Founder / C-suite`: Overview
- `COO / Customer success lead`: Church Portfolio
- `Finance / Revenue ops`: Revenue
- `Onboarding / Compliance`: Activation
- `Platform operations`: Platform Control

## Interaction Model

The redesign should standardize the following patterns:

### 1. Workspace Guide

Every top-level workspace begins with:

- one-sentence purpose
- ordered step buttons
- a “what this area is for” explanation

### 2. Split View for List + Record

Use a consistent split layout where appropriate:

- left: searchable list/queue
- right: selected record

Best candidates:

- People
- Church Portfolio
- Activation
- Members in super admin

### 3. Record Header Standard

Every record page should have:

- title
- identity/meta line
- status badges
- primary action
- secondary actions
- contextual tabs

### 4. Queue Standard

Every queue should show:

- filters
- total count
- sorting state
- selected row state
- action severity clearly labeled

### 5. Governance Visibility

Every action with financial, subscription, access, or compliance implications should visibly show:

- who can do it
- what it changes
- where it is audited

## Current Technical Observations Affecting the Revamp

### Admin portal

- Runtime-mounted cards in [churpay-api/public/admin/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/app.js) create flexibility but increase mental distance between structure and behavior.
- People, Comms, and Church Life share underlying cards in ways that make ownership harder to maintain.
- The current backend is already rich enough to support a stronger record/workspace model without a ground-up API rewrite on day one.

### Super admin portal

- Path-based tab routing in [churpay-api/public/super/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/super/app.js) is straightforward, which makes phased IA migration easier.
- Church detail is especially ready for conversion into a true account record experience.
- The super portal is table-heavy and operationally capable, but lacks executive framing and guided interventions.

## Revamp Delivery Plan

### Phase 0: Alignment and Baseline

Deliverables:

- final IA approval
- role-to-landing mapping
- inventory of existing cards, dialogs, and endpoints
- smoke-test baseline

Success criteria:

- all existing workflows mapped
- all destructive or high-risk actions catalogued

### Phase 1: Shell and Navigation Refactor

Deliverables:

- top-level workspace shell for admin
- top-level workspace shell for super admin
- consistent workspace guide component
- consistent page titles, kickers, and route semantics

Success criteria:

- no data removed
- navigation stable
- users can identify the right workspace without training

### Phase 2: Admin Portal Workflow Revamp

Deliverables:

- final `Home`
- final `Finance`
- final `People`
- final `Church Life`
- final `Comms`
- final `Setup`

Success criteria:

- member record becomes the true CRM center
- Church Life reads as live ministry desks only
- Setup fully exposes Growth and platform dependencies

### Phase 3: Super Admin Workflow Revamp

Deliverables:

- `Overview`
- `Revenue`
- `Church Portfolio`
- `Activation`
- `Growth Ops`
- `Platform Control`
- `Compliance`

Success criteria:

- church account becomes a true portfolio record
- onboarding becomes an activation pipeline
- executive metrics and operator interventions are clearly separated

### Phase 4: Hardening and Optimization

Deliverables:

- telemetry and usage analytics
- dead-code cleanup
- mount simplification where possible
- accessibility polish
- performance polish

Success criteria:

- reduced navigation churn
- fewer support/training questions
- better task completion time for top workflows

## Smoke-Test Strategy

The revamp must ship with explicit smoke-test coverage.

### A. Static validation

- `node --check` for [churpay-api/public/admin/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/app.js)
- `node --check` for [churpay-api/public/super/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/super/app.js)
- selector existence checks for all workspace entry buttons and critical panels

### B. Portal shell smoke tests

Admin:

- login page loads
- app shell loads after auth
- top nav tabs render
- role-based first tab resolves correctly
- workspace guide buttons route to intended section

Super admin:

- login page loads
- app shell loads after auth
- route -> tab mapping works for each top-level workspace
- church-detail route still resolves correctly

### C. Critical workflow smoke tests

Admin:

- open People, search directory, open one member record
- switch People record sections
- open profile editor from People
- open Finance sections from workspace guide
- open Church Life service desk, kids desk, care desk
- open Comms visitor and follow-up areas
- open Setup -> Growth, Payments, Devices, Access

Super admin:

- open Overview
- open Revenue tables and exports
- open Churches list and select one church
- view church detail, accountant access, subscription section
- open Onboarding queue and detail
- open Bookings and Jobs
- open Members and perform non-destructive actions
- open Settings and Legal
- open Audit logs

### D. High-risk action smoke tests

Admin:

- save church profile
- save admin profile
- request Growth activation
- save WhatsApp settings
- create/update kiosk device account
- change member role

Super admin:

- create/update church
- update church subscription action
- update church accountant access
- approve/reject onboarding request
- export transactions
- update legal document

### E. Release gates

No portal release should go live unless:

- JS parse checks pass
- workspace navigation smoke tests pass
- one member/church record flow passes
- one finance/revenue flow passes
- one subscription/governance flow passes
- one communication or onboarding flow passes

## C-Suite Metrics for Success

These are the executive-level outcomes the revamp should improve:

- time to first correct workspace
- time to complete top 10 workflows
- number of lateral tab hops per task
- support tickets caused by “where do I do this?”
- onboarding approval cycle time
- time to identify at-risk church or revenue issue
- portal change failure rate

## Recommended Next Deliverables

1. Approve the target IA for both portals.
2. Create low-fidelity wireframes for every top-level workspace.
3. Build a clickable shell prototype before deeper UI polish.
4. Implement Phase 1 navigation shell first.
5. Add smoke-test scripts/checklists before deeper rebuild work continues.

## Smoke-Test Baseline Completed In This Audit Pass

Completed during this planning pass:

- `node --check` passed for [churpay-api/public/admin/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/app.js)
- `node --check` passed for [churpay-api/public/super/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/super/app.js)
- live asset verification confirmed current admin portal workspace-guide markers are serving from production
- current admin and super portal structures were audited directly from:
  - [churpay-api/public/admin/index.html](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/index.html)
  - [churpay-api/public/admin/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/app.js)
  - [churpay-api/public/admin/styles.css](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/admin/styles.css)
  - [churpay-api/public/super/index.html](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/super/index.html)
  - [churpay-api/public/super/app.js](/Users/mzizimzwakhe/Documents/Churpay-demo/churpay-api/public/super/app.js)

What remains for a fuller smoke harness:

- authenticated browser-level tests for admin and super login flows
- scripted route-by-route checks for major workspaces
- non-destructive live action smoke tests in staging or a protected production sandbox
