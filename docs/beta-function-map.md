# Beta function map — every live function must have a home

**Purpose:** The beta portal is the new admin surface. This doc tracks **every live Classic function, the beta tab it belongs to, its endpoint, and whether beta shows it yet.** Build beta pages from THIS list — do not invent cards, and do not drop a live function.

**Rule:** if Classic has a function (e.g. Services), beta must surface it. Each tab gets a consistent beta sub-nav and each subtab opens a full beta page, not a side modal.

Status: ✓ = live read + core beta action(s) wired · ◐ = live read exists, but a deeper Classic workflow still needs beta QA or a dedicated screen · ✗ = missing from beta

---

## HOME (overview only — pulls from every area)
| Function | Endpoint | Status |
|---|---|---|
| Totals / KPIs | `/api/admin/dashboard/totals` | ✓ |
| Recent transactions | `/api/admin/dashboard/transactions/recent` | ✓ |
| Payment alerts | `/api/admin/dashboard/payment-alerts` | ✓ |
| Giving trend | `/api/admin/reports/digital-growth` | ✓ |
| Reliability / ops health | `/api/admin/operations/reliability/summary` | ✓ |

## GIVING (Classic: finance + payouts + donors)
| Function | Endpoint | Status |
|---|---|---|
| Giving / transactions (+ export) | `/api/admin/dashboard/transactions/recent`, `/transactions/export` | ✓ |
| Funds | `/api/funds` | ✓ |
| Statements (summary, import, parse, pdf/print/export) | `/api/admin/statements/summary`, `/admin/statement-imports*` | ✓ |
| **Cash giving — confirm / reject** (core daily task) | `/api/admin/cash-givings`, `/bulk/confirm`, `/bulk/reject`, `/admin/cash-deposits` | ✓ |
| Manual donations | `/api/admin/manual-donations` | ✓ |
| Other income | `/api/admin/other-income` | ✓ |
| Donors | `/api/admin/donors` | ✓ |
| Giving links | `/api/giving-links` | ✓ |
| Recurring giving | `/api/recurring-givings` | ✓ |
| Payouts (+ next estimate) | `/api/admin/payouts`, `/payouts/next-estimate` | ✓ |
| Reconciliation status | `/api/admin/statements/summary` | ✓ |

## PEOPLE (Classic: members)
| Function | Endpoint | Status |
|---|---|---|
| Members | `/api/admin/members` | ✓ |
| Member profiles (+ import preview/execute) | `/api/admin/church-life/member-profiles`, `/import/*` | ✓ |
| Visitor follow-ups (+ auto-followups) | `/api/admin/church-life/followups`, `/auto-followups/preview`,`/run` | ✓ |
| Device accounts | `/api/admin/device-accounts` | ✓ |

## CHURCH LIFE (Classic: operations + communications)
| Function | Endpoint | Status |
|---|---|---|
| Services | `/api/admin/church-life/services` | ✓ |
| Attendance + insights | `/api/admin/operations/attendance`, `/operations/insights` | ✓ |
| Check-ins (live / usher / members / CSV import) | `/api/admin/church-life/check-ins/*` | ✓ |
| Children check-in (household, pickup verify, msg delivery) | `/api/admin/church-life/children-check-ins`, `/verify-pickup` | ✓ |
| Events | `/api/admin/church-life/events` | ✓ |
| Groups (Connect Groups) | `/api/admin/church-life/groups` | ✓ |
| Ministries / teams / roles | `/api/admin/church-life/ministries`,`/ministry-teams`,`/ministry-roles` | ✓ |
| Volunteers / terms (attention, reviews-due) | `/api/admin/church-life/volunteer-terms*` | ✓ |
| Schedules | `/api/admin/church-life/schedules` | ✓ |
| Prayer (requests + assignments) | `/api/admin/church-life/prayer-requests`,`/prayer-assignments` | ✓ |
| Care / apologies | `/api/admin/church-life/apologies` | ✓ |
| Broadcasts | `/api/admin/church-life/broadcasts` | ✓ |
| Broadcast audiences / segments / templates | `/api/admin/church-life/broadcast-*` | ✓ |
| WhatsApp settings / templates | `/api/admin/church-life/whatsapp/*` | ✓ |
| Messaging usage | `/api/admin/messaging/usage` | ✓ |

## ADMIN (Classic: payroll + projects + jobs + settings + governance)
| Function | Endpoint | Status |
|---|---|---|
| Payroll (employees, runs, approve, EMP201) | `/api/admin/payroll*` | ✓ |
| Expenses (+ approve/reject/void, receipts) | `/api/admin/expenses*` | ✓ |
| Expense audit logs | `/api/admin/expense-audit-logs` | ✓ |
| Budgets | `/api/admin/budgets` | ✓ |
| Section 18A (certificates + settings) | `/api/admin/section18a/certificates`,`/settings` | ✓ |
| Projects | `/api/admin/projects` | ✓ |
| Church Jobs + applications | `/api/admin/jobs`, `/admin/jobs/applications` | ✓ |
| Campuses (multi-campus) | `/api/admin/campuses` | ✓ |
| Subscription (Church+) | `/api/admin/church-operations/subscription*` | ✓ |
| Reliability / ops monitoring (alerts, webhook inbox, reconciliation incidents, notification outbox) | `/api/admin/operations/reliability/*` | ✓ |
| Audit logs | `/api/admin/church-life/audit-logs` | ✓ |

---

## What this means for Codex
1. Keep beta as the working portal: if a subtab exists, it must show real live rows or real live actions.
2. No beta parity row should stay partial without naming the exact missing Classic workflow. As of this pass, the tracked Classic workflows above have beta reads plus core beta actions wired.
3. Do not add a card/button that has no live function behind it, and do not hide a live function.

## UI invariants — DO NOT break (these were fixed by hand; re-check after any edit)
These are styled in `admin/dashboard.css`. Changing the related markup/CSS without re-testing **both** a tab landing **and** a subtab will regress them.

1. **Grey panel only at the top.** The grey surface (`var(--grp)`) covers ONLY the strip (`.qa` / `.section-tabs`) + the first row (`.grp`) on a tab's LANDING. Every other row sits plain on the page. Do not wrap second/third rows in grey.
2. **Subtab strip is self-contained.** On a subtab the `.section-tabs` strip is a fully-rounded grey panel; on the landing it becomes rounded-top to flow into the grey first row. This is driven by `.section-tabs:has(~ .grp:not([hidden]))` — keep that rule and keep the `.grp` block in the DOM (toggled by the `hidden` attribute, not removed).
3. **Static blocks belong to the landing key only.** `sectionBlockMap` must map each panel's static blocks to that panel's landing key ONLY (`overview` / `members` / `attendance` / `church-profile`). Tagging them to other subtab keys re-introduces duplicated tiles.
4. **Subtab actions are a button toolbar, not stacked forms.** `renderInlineActionPage` renders `details.actions` as `.page-actions` buttons that call `openDrawer(action)`. Do not revert to stacked inline `appendActionForm` blocks (that created the long, repetitive page).
5. **Empty states go through `emptyList` / `showEmptyTable`** (humanized via `softEmpty` + "Connected — appears here…" cue). Don't hand-render dead `No live rows returned` placeholders.
6. **Charts need the local vendor file.** `/admin/vendor/chart.umd.js` is loaded same-origin because CSP (`script-src 'self'`) blocks CDNs. Do not switch charts to a CDN; the fallback canvas renderer is flat.
