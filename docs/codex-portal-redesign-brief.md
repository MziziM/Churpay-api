# Codex build brief — Churpay portals + onboarding redesign

## 0. How to work (read this first)

**Mockup-first, then stop.** Before editing any production file, deliver **standalone HTML mockups** (one self-contained file per surface, no backend, no build step) under each portal's existing `mockups/` folder. Render them, screenshot them, and **wait for sign-off**. Do not touch routing, JS, or live markup until the mockups are approved. This is a comprehension checkpoint — if your mockup misreads the intent, we catch it before any real code moves.

**Non-negotiable constraints:**
- **Use the current Churpay identity only.** Teal stacked-bars mark, Codec Pro, teal `#09A895`, ink `#000000`, white surfaces, and light portal UI. Do not revive retired logo concepts, blue palettes, dark portal concepts, or provider-first wording from older briefs.
- **Do not change the brand identity or invent colours.** Use only the existing tokens (listed below). No new palettes, no hand-picked greys, no gradients/shadows beyond what the current CSS already uses.
- **Nothing is deleted.** Every existing feature, panel, and field survives — this is *regrouping and re-labelling*, not removal. Advanced tools move into sub-tabs or progressive-disclosure sections, they don't disappear.
- **Reuse, don't rewrite.** The implementation phase re-parents existing markup behind the existing `data-tab` / view-routing JS. Don't rebuild working features.
- **Match the existing code conventions** in each file (class naming like `nav-link ni`, `workspace-tab`, `stat-card`, `admin-churpay-*`; the `data-tab` / `data-finance-view` / `data-operations-view` routing pattern).

## 1. Design system — use these exact tokens (already in repo)

- **Admin portal:** `churpay-api/public/admin/styles.css` — `:root` defines `--primary: #09A895`, `--danger: #E5463A`, `--ok: #1E9E6B`, `--warn: #F59E0B`, radii `--radius-sm/md/lg` (12/16/22px), font `--font` (Codec Pro). **Light theme is the default ship state** — `html[data-theme="light"]` sets `--bg #FAFAF9`, `--panel #FFFFFF`, `--text #000000`, `--text-soft rgba(10,10,10,0.45)`, `--border rgba(10,10,10,0.06)`. Mockups render light by default.
- **Super portal:** same shell/styles, `churpay-api/public/super/` (`index.html`, `app.js`).
- **Brand source of truth:** `brand/brand.js` and `brand/tokens.css` — teal `#09A895`, radii `sm:12 md:16 lg:20 pill:999`, Codec Pro. Pull token *values* into each standalone mockup (mockups can't import the CSS var files, so copy the values, don't reinvent them).

## 2. The single organising principle

Churpay is **giving and payments for churches first, church operations second.** Every portal is organised on a **money-in / money-out spine**, with these rules:
- **≤5 items at any one nav level** (the scan-without-thinking threshold).
- **Progressive disclosure** — rare/advanced tools live inside sub-tabs or "More" sections, never at the top level.
- **Plain, outcome-named labels** ("Get paid", "Money in") over system nouns ("Settlement", "Reconciliation").
- **Symmetry** — "money in" and "money out" surfaces mirror each other's structure so learning one teaches the other.

---

## 3. Surface 1 — Admin portal (church-facing)

**Current state:** ~14 panels behind 10 flat nav tabs (`dashboard, finance, payouts, payroll, projects, jobs, members, operations, communications, settings`), plus hidden panels `transactions, statements, budget, funds, qr`. Finance alone is a hub with 10 entry points; Operations has 10 sub-tabs.

**Target IA — 5 destinations + Settings.** Re-map every existing `data-tab` panel into this structure (nothing removed):

| New destination (top nav) | Sub-tabs | Absorbs these existing panels/views |
|---|---|---|
| **Home** | — | `dashboard` (simplified: one money headline "Given this month" + "Ready to pay out" + CTA, 3 supporting stats, recent giving, quick actions) |
| **Giving** *(money in)* | Activity · Donors · Funds · Statements · QR | `finance` (overview, donors), `transactions`, `statements`, `funds`, `qr`. Cash verification, recurring, pledges, Section 18A become **in-page filters/sections inside Activity & Donors**, not top-level tabs. |
| **Payouts** *(money out)* | Payouts · Expenses · Budget · Payroll | `payouts`, finance→`expenses`, `budget`, `payroll`. (Payroll keeps its Starter-plan lock chip.) |
| **People** | Members · Visitors · Messages | `members`, `communications` (visitor queue, follow-ups, broadcasts) |
| **Church life** | Overview · Services · Care · Groups & events · Serving | `operations` 10 sub-tabs collapsed to 5 (Prayer→Care, Connect Groups+Events→Groups & events, Volunteers+Children→Serving), with `projects` + `jobs` nested under Overview |
| **Settings** | — | `settings` |

Reference layout for Home, Giving, Payouts, People, Church life and Settings: the approved "full simplified portal" mockup (grouped left rail with `MONEY` / `CHURCH+` sections, money headline, mirrored in/out sub-tabs, plain-language sub-tab pills).

---

## 4. Surface 2 — Super portal (platform operator)

**Current state:** 14 tabs (`dashboard, analytics, financial, payouts, churches, onboarding, projects, jobs, bookings, settings, transactions, funds, members, audit`), many `owner-only`. Sections include Financial control, Company income, Church payouts by provider, Platform fee breakdown, Church directory, Onboarding requests, Growth Ops & CRM, Demo bookings, Audit logs.

**Target IA — 5 destinations**, preserving all `owner-only` gating:

| New destination | Sub-tabs | Absorbs |
|---|---|---|
| **Pulse** | — | `dashboard` (Overview) — platform health: company income, payouts due, new churches, alerts |
| **Money** | Income · Payouts · Transactions · Funds | `financial` (financial control, company income, platform fee breakdown), `payouts` (church payouts by provider), `transactions` (payment records), `funds` |
| **Churches** | Directory · Onboarding · Members | `churches` (directory), `onboarding` (requests + FICA review), `members` (member directory) |
| **Growth** | Analytics · CRM · Marketplace | `analytics` (website analytics, traffic/lead trends), `bookings` (Growth Ops & CRM, demo bookings), `projects`, `jobs` |
| **Admin** | Settings · Audit | `settings` (settings & legal, privacy/terms/content), `audit` (audit logs) |

Same shell, same teal, same light-default. Owner-only items stay owner-only — grouping must not leak owner-only sections to non-owner roles.

---

## 5. Surface 3 — Support portal (NEW — build from scratch)

**Purpose:** let support agents resolve church issues **without platform-finance power**. It is a *scoped, mostly read-only* sibling of the super portal, built on the **same admin shell/styles** (`churpay-api/public/support/`, mirroring the `super` folder structure), light-default, teal.

**Target IA — 4 destinations:**

| Destination | Sub-tabs | Contents |
|---|---|---|
| **Queue** *(home)* | Open · Mine · Resolved | List of support issues/tickets; search a church by name or join code |
| **Church 360** | Overview · Giving · Payouts · People | Single-church read-only view: status, plan, onboarding/FICA state, recent payouts, recent giving, contacts. **Actions limited to:** resend receipt, resend payout statement, nudge/resume onboarding, resend verification email |
| **Onboarding review** | Pending · Needs info · Approved | FICA document review queue (view CIPC doc, bank proof, rep ID, proof of address, authorization letter; approve / request resubmission). Reuses `church_onboarding_requests` data |
| **Notes** | — | Per-church internal notes/timeline |

**Permissions (scoped `support` role — scaffold the gate, flag the API work):**

| Capability | Support role |
|---|---|
| Read church profile, onboarding/FICA state, contacts | ✅ |
| Read church giving & payout history (read-only) | ✅ |
| Resend receipt / payout statement / verification email | ✅ |
| Nudge / resume onboarding | ✅ |
| Add internal notes | ✅ |
| Approve / request resubmission of FICA docs | ✅ (configurable — confirm at sign-off whether support approves or only triages) |
| Initiate or release a payout / move money | ❌ |
| View company income, platform fees, financial control | ❌ |
| Change platform settings / legal content | ❌ |
| Delete churches, members, or records | ❌ |

Front-end: add a `support` role check mirroring the existing `owner-only` gating pattern in the super portal (a body/root class + per-section `support-only` / `support-hidden` toggles). Back-end: every support action route needs a matching server-side role guard — **the front-end gate is not the security boundary.** Reuse the existing auth/role middleware; add a `support` role and guard each new endpoint (church read, resend-receipt, resend-statement, nudge-onboarding, notes CRUD, FICA triage). List every endpoint you add and its guard in the handoff. **Mockup first — do not wire backend until the mockup and the permission scope are approved.**

---

## 6. Surface 4 — Onboarding wizard

**Current state:** `ChurchOnboarding` in `churpay-web/src/App.jsx` (~line 3320+) — one long page, ~30 fields + 6 uploads.

**Target:** 5-step wizard, **same fields, same `onSubmit` state, same validation** — only the sequencing and per-step grouping change. Add `Save & finish later` using the existing `requestId` tracking flow.

| Step | Fields (existing state keys) |
|---|---|
| **1 · Church** | `churchName` (+ auto `requestedJoinCode` suggestion shown as a reward), `churchAddressLine1/2`, `churchCity`, `churchProvince`, `churchPostalCode`, `churchCountry`, `churchSizeCategory` |
| **2 · You** | `adminFullName/Phone/Email/EmailConfirm/Password/PasswordConfirm`, `pastorFullName/Phone/Email`, `churchContactName/Phone/Email` |
| **3 · Get paid** | `activatePayments`, `settlementBankName/AccountName/AccountNumber/BranchCode/AccountType`, `launchFunds` |
| **4 · Verify (FICA)** | uploads `cipcDocument`, `bankProofDocument`, `representativeIdDocument`, `proofOfAddressDocument`, `churchLogoDocument` (optional); `representativeAuthorityType` radio (`listed_on_registration` / `authorized_by_resolution` → conditional `representativeAuthorizationDocument`); `confirmBankProofFreshness`, `confirmRepresentativeAuthority` checkboxes |
| **5 · Review** | `subscriptionPlanCode` / plan pick, summary of entered data, `acceptTerms`, `acceptCookies`, submit |

Reference layout: the approved onboarding-wizard mockup (5-step progress rail, FICA uploads as a 2×2 of state-aware tiles, authority choice as two tappable cards).

---

## 7. Deliverables & acceptance

**Phase A (do this first):** four standalone mockup HTML files —
- `churpay-api/public/admin/mockups/redesign-admin.html`
- `churpay-api/public/super/mockups/redesign-super.html`
- `churpay-api/public/support/mockups/redesign-support.html`
- `churpay-web/mockups/onboarding-wizard.html`

Each: self-contained, light theme default, token values copied from the real CSS, no backend calls, shows every destination and its sub-tabs. Present screenshots and **stop for approval.**

**Acceptance checklist per surface:**
- [ ] ≤5 top-level nav items
- [ ] Every current panel/field accounted for in the mapping (none dropped)
- [ ] Teal `#09A895` + Codec Pro + existing radii only
- [ ] Light theme default
- [ ] Owner-only / support gating preserved
- [ ] Labels are plain-language

**Phase B (only after sign-off):** implement by re-parenting existing markup under the new groups using the existing routing JS — no feature rewrites. For the support portal, add the `support` role gate front and back, and list every new endpoint + guard in the handoff.
