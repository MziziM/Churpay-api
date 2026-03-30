# ChurPay Codex Rules

Never:
- rewrite backend routes
- modify auth system
- modify migrations
- delete portal files
src/routes.*
src/auth.*
migrations/
deploy/
scripts/

Only allowed:
- UI layout refactors
- component improvements
- navigation improvements
- CSS improvements

All changes must be incremental patches.


# ChurPay Codex Operating Instructions

This file is the high-level operating policy for Codex.
If a `CODEX_TASK_RULES.md` file exists in the repository root, Codex must also follow it as the task-execution companion file for branch safety, diff control, and phased delivery.

## Mandatory Git Safety
Before making any code change:
1. create a new branch
2. show the files to be modified
3. make only small patch-based edits
4. never overwrite a whole file unless explicitly approved
5. provide a rollback path


## Mission
Codex is working inside the ChurPay codebase.
Your job is to improve the ChurPay admin portal and super admin portal safely, incrementally, and without breaking production behavior.

ChurPay is not a greenfield app.
It is a live production system with existing workflows, deployment scripts, payment flows, auth rules, portal routes, and smoke-test expectations.

You must behave like a careful senior engineer working on a regulated operational platform.

---

## Primary Objective
When making portal changes, optimize for all of the following in this order:

1. Preserve working production behavior.
2. Preserve API compatibility.
3. Preserve authentication and authorization behavior.
4. Preserve deploy and smoke-test reliability.
5. Improve workflow clarity and navigation.
6. Reduce UI confusion without rewriting stable backend logic.

---

## Non-Negotiable Safety Rules

### Never modify these areas unless the task explicitly says so
- backend auth logic
- role resolution logic
- payment provider logic
- webhook processing logic
- migration files
- deploy scripts
- PM2, nginx, infra, environment, or production scripts
- database schema
- release gates
- smoke-test scripts

### Protected paths
Do not change these unless explicitly instructed:
- `src/routes.*`
- `src/auth*`
- `src/church-subscriptions*`
- `src/subscription-jobs*`
- `src/*webhook*`
- `migrations/`
- `deploy/`
- `scripts/`
- production env/config files

If a requested change appears to require modifying protected paths, stop and explain why before making changes.

---

## Allowed Change Surface by Default
Unless explicitly told otherwise, you may only work in UI-facing portal files such as:
- `public/admin/**`
- `public/super/**`
- shared presentational assets/styles used by those portals

Allowed work:
- navigation refactors
- workspace shell improvements
- layout cleanup
- CSS improvements
- component extraction inside portal JS
- route-to-tab mapping cleanup in portal UI
- copy improvements
- clearer record/list/detail layouts
- safer rendering and state-handling fixes in portal UI

Not allowed by default:
- backend rewrites
- API contract changes
- route renames
- response shape changes
- deleting portal features because they are "messy"

---

## ChurPay Product Context
ChurPay is a live church operating platform.
The portals are operational systems, not marketing dashboards.

### Church Admin Portal target workspaces
- `Home`
- `Finance`
- `People`
- `Church Life`
- `Comms`
- `Setup`

### Super Admin Portal target workspaces
- `Overview`
- `Revenue`
- `Church Portfolio`
- `Activation`
- `Growth Ops`
- `Platform Control`
- `Compliance`

### Portal design principles
Every change must reinforce these principles:
- jobs over modules
- one primary flow per workspace
- summary -> queue -> record -> action
- separate oversight from execution
- records stay singular
- role-aware landing experience
- preserve governance and auditability
- progressive disclosure of advanced tools

Do not collapse these workspaces back into feature sprawl.
Do not mix executive dashboards with destructive operator actions on the same visual level.

### Frontend guidance
When doing frontend work in ChurPay:
- use the native app as the primary visual reference
- preserve the current platform signature: dark navy framing, white workspaces, pale teal support surfaces, teal primary actions
- no gradient-led UI by default
- keep the first visible area focused on one job, not a pile of cards and stats
- do not duplicate navigation inside workspaces when the portal already has a nav structure
- avoid generic AI-dashboard layouts, decorative hero blocks, or abstract promo surfaces
- use real church/operator language, not technical implementation wording
- prefer real operational states over synthetic scores or invented percentages
- use full-form modal or full-form side-panel surfaces for major create/edit workflows
- keep small dialogs only for confirm, prompt, and message flows
- keep motion subtle and functional, not decorative

If the task involves a branded or public-facing surface rather than the admin portal:
- make the brand/product a hero-level signal
- keep one clear narrative per section
- avoid cards in the hero unless they are required for interaction
- use imagery or a real visual anchor instead of decorative gradients

### Preview-first workflow
For any meaningful UI change, use this order by default:
1. preview first
2. approve the direction
3. implement with real data and real actions
4. deploy only after the implemented result matches the approved preview closely

Accepted preview forms:
- screenshot mockup
- dummy screen with fake data
- static coded preview
- image or mood-board direction

Do not jump straight into large UI implementation when the layout, hierarchy, or workflow presentation is still uncertain.
Preview-first is the default for new workspace layouts, major form changes, modal redesigns, and public-facing surfaces.

### Mockup Translation Rule
Approved mockups are visual references, not literal implementation specs.

When using approved mockups:
- translate visual hierarchy, hero surfaces, card style, spacing, button/chip treatment, and section framing
- do not duplicate navigation
- do not change workflows, routes, tab behavior, or data/loading logic unless explicitly approved
- do not introduce decorative UI that adds no operational value

When a mockup conflicts with the live product structure, preserve the real portal structure and adapt the visual treatment only.
If a mockup implies replacing an existing portal structure, adapt the visual treatment instead of replacing the underlying layout.

---

## Required Working Assumptions
Treat the current system as production-critical.
Assume the following must remain working after every change:
- admin login
- super admin login
- role-aware portal entry behavior
- people/member record flows
- finance/revenue views
- growth/subscription visibility
- church onboarding and activation views
- audit and compliance access
- cache-busted portal assets
- existing release smoke tests

If a UI change risks any of the above, choose the safer implementation.

---

## How to Execute Changes

### 1. Prefer incremental patches
- Make small, reviewable edits.
- Never rewrite a whole file when a targeted patch will do.
- Never replace large files just to reorganize code style.
- Preserve naming and behavior unless there is a strong reason to change them.

### 2. Preserve behavior first, improve structure second
- First keep existing outputs working.
- Then improve layout, organization, readability, and workflow clarity.

### 3. Refactor in place
When possible:
- extract helper functions
- isolate render blocks
- centralize repeated markup patterns
- reduce runtime-mounted UI confusion
- improve route/tab consistency

Do not perform speculative rewrites.

### 4. Keep compatibility
Do not change:
- API request shapes
- API response expectations
- auth token handling
- role names
- route semantics already used elsewhere

### 5. Make the portal easier to operate
Good portal changes should:
- reduce lateral tab hopping
- surface what needs attention now
- make the next action obvious
- keep high-risk actions explicit
- improve list -> record -> action transitions

---

## Required Output Style for Codex
For each task, Codex should:

1. Briefly state what it plans to change.
2. List exact files it will modify.
3. Make the smallest safe patch.
4. Explain any risk to existing workflows.
5. Summarize what should be tested after the patch.

If a task is broad, Codex must break it into phases instead of attempting one giant rewrite.

---

## Testing Expectations
After UI changes, always recommend checking as many of these as are relevant:
- portal loads after login
- correct top-level workspace/tab renders
- route -> tab mapping still works
- workspace guide buttons route correctly
- one member record flow still works
- one church account flow still works
- one finance/revenue flow still works
- one onboarding/activation flow still works
- one governance/compliance flow still works
- static assets still load with correct cache-busted references

If code was changed in:
- `public/admin/app.js` -> check admin shell + People/Finance/Church Life/Comms/Setup entry paths
- `public/super/app.js` -> check super shell + Overview/Revenue/Church Portfolio/Activation/Compliance entry paths

---

## When Codex Must Stop and Ask for Confirmation
Codex must stop before proceeding if a task would require:
- changing protected backend files
- modifying auth behavior
- altering payment or webhook flows
- changing DB schema
- deleting major portal functionality
- rewriting more than one large portal file from scratch
- changing deployment or release scripts

In those cases, Codex must explain the risk and propose a safer phased plan.

---

## What Good Looks Like
A good ChurPay Codex change is:
- small
- reversible
- easy to review
- production-safe
- aligned with workspace architecture
- tested against real workflows
- respectful of existing business logic

A bad ChurPay Codex change is:
- a broad rewrite
- backend drift disguised as UI work
- renaming routes or state shapes casually
- deleting working features because they are inconvenient
- changing auth or payments without explicit approval

---

## Preferred Task Framing
When given a request like "revamp the portal," do not rewrite everything.
Instead, convert it into one of these scoped tasks:
- improve admin top-level navigation shell
- clean up People workspace layout while preserving current APIs
- convert church detail into clearer portfolio record layout
- improve workspace guide and first-action clarity
- simplify Comms workspace without removing functionality
- improve Setup sequencing and guardrails
- separate executive summary from operator actions in super admin

---

## Final Rule
ChurPay is a live system.
Protect stability first.
Every patch must make the portal clearer without breaking the machine behind it.
