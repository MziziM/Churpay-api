# Classic portal feature parity

Implemented locally on 8 September 2026 in `codex/large-church-readiness-2026-09-08`. Deployed to both Classic and Beta on 9 September 2026; see [deployment record](DEPLOYMENT-20260909.md). The Classic shell opens the same shared operational modules used by beta; users stay inside Classic, with its existing navigation and session.

## Added to Classic

| Beta capability | Classic location | Direct Classic path |
| --- | --- | --- |
| Service plans, running orders, songs, arrangements and templates | Church Life → Service plans | `/admin/church-life?workspace=service-plans` |
| Availability, schedule editing, conflicts and replacements | Church Life → Volunteer coordination | `/admin/church-life?workspace=volunteer-coordination` |
| Resources, bookings, conflicts and independent approval | Church Life → Rooms and equipment | `/admin/church-life?workspace=rooms-equipment` |
| Medical alerts, rooms, collectors, emergency roster, grade promotion and pickup reviews | Church Life → Child safety | `/admin/church-life?workspace=child-safety` |
| Group discovery, discussions, resources, moderation and join approvals | Church Life → Group discussions and approvals | `/admin/church-life?workspace=group-workspace` |
| Free household registration, bookings and waitlist | Church Life → Household events and waitlist | `/admin/church-life?workspace=household-events` |
| Import drafts, preview, resume, reconciliation, undo and historical search | People → Migration | `/admin/people?workspace=migration` |
| Ticket refund queue and recovery actions | Finance → Event ticket refunds | `/admin/finance?workspace=event-refunds` |
| Support requests, updates, escalation and closure | Setup → Support | `/admin/setup?workspace=support` |
| Accountable owners and readiness evidence | Setup → Activation checklist | `/admin/setup?workspace=activation` |

These are functional shared screens, not iframe embeds or links that redirect into beta. Actions continue to use the existing APIs, backend permissions, subscription checks and concurrency rules. A workspace link cannot bypass its Classic parent-tab access or the additional role/finance-tier checks. Pastor access to child-contact and pickup functions is unchanged. UI visibility does not grant backend write permission.

## Beta areas already represented in Classic

Compared against beta's `sectionPageDetails` catalog and its additional embedded group/household/refund entry points.

| Beta area | Existing Classic location |
| --- | --- |
| Finance overview, giving/transactions, expenses, assets, liabilities, cash, reports, bank imports, funds, budget, QR | Finance and its subviews |
| Payroll and tax exports; payouts; pledges, recurring giving and Section 18A | Payroll; Payouts; existing Finance giving/certificate controls |
| Members, visitors, add/edit profile, CSV import/export and staff roles | People and member record actions |
| Follow-ups, new converts, groups | Church Life → Care / Connect Groups; New Converts shortcuts and People filter |
| Attendance, insights, services, check-in, events, children, prayer, volunteers | Church Life and its existing tabs/desks |
| Broadcasts, audiences, templates and messaging usage | Comms |
| Form overview, builder, church/organizer forms, submissions and payments | Forms |
| Church profile, campuses, device users, roles, branding, integrations and settings | Setup |
| Projects and Church Jobs | Projects and Church Jobs |

Classic keeps its established presentation for these existing capabilities. This is functionality parity with beta, not a replacement of Classic's visual design.

## Verification

- Browser: all ten added workspaces loaded against the local synthetic church with actual routes and PostgreSQL. Saved a synthetic song in Classic and reopened it after navigation and a new session; verified the edit dialog, browser Back, direct-link reload, return to the native page and workspace Refresh without duplicate hosts.
- Access: pastor navigation excludes Child safety; its direct URL shows access denial with no mounted workspace. The children’s team can load its authorized Child safety screen. Unit tests cover parent-tab, role and finance-tier denial, stale requests, session changes, dialog cleanup and missing-module retry.
- Layout: reviewed desktop, intermediate and 390-pixel phone widths; navigation wraps, content stays within the viewport, and Classic's native section header is hidden while the shared screen is open.
- Full local runner: 248 API tests, 231 passed, zero failed, 17 skipped; two web tests passed; 180 migrations checked/applied; changed JavaScript/JSX/HTML scripts parsed; web production build passed. `git diff --check` passed.
- The browser exposed a legacy person-record query that coalesced a UUID identity with an empty string. Casting that identity to text fixes reads for UUID and text schemas. An actual-router regression verifies the giving section loads and another church receives 404. Classic People then loaded without the error.

Production deployment is recorded separately; no provider/device acceptance is claimed. The shared beta limitations still apply, including incomplete paid household checkout and external payment/refund reconciliation. This change makes the implemented beta functionality available in Classic; it does not complete those separate readiness workstreams.
