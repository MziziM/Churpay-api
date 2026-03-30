# ChurPay UX/UI Redesign System (Web + PWA)

## Positioning
ChurPay is the Operating System for modern churches.

## Experience Goals
- Keep navigation simple and predictable.
- Put primary actions above the fold.
- Reduce noise and keep one clear CTA per section.
- Preserve one visual system across marketing, admin, and member PWA.

## Information Architecture
- Hero: headline, subheadline, primary CTA, demo CTA, trust proof.
- Fragmentation comparison: before vs after with clear outcomes.
- OS stack: foundation, people, operations, intelligence.
- Product UX principles: dashboard-first, progressive disclosure, consistency, mobile-first PWA.
- Trust and governance: security, RBAC, audit logs, migration discipline.
- Rollout note: PWA now, native apps after testing.
- Narrative and CTA close.

## Wireframe (Desktop)
```text
┌────────────────────────────────────────────────────────────────────────────┐
│ Nav: Product | Pricing | Security | Login | Start Trial                  │
├────────────────────────────────────────────────────────────────────────────┤
│ Hero: OS headline + subtext + Start Trial + Book Demo + trust proof      │
│                                            Live dashboard visual          │
├────────────────────────────────────────────────────────────────────────────┤
│ Ribbon: One system for growth + governance + giving                       │
├────────────────────────────────────────────────────────────────────────────┤
│ Section 01: Fragmentation comparison table                                │
├────────────────────────────────────────────────────────────────────────────┤
│ Section 02: OS stack cards + visual stack rail                            │
├────────────────────────────────────────────────────────────────────────────┤
│ Section 03: Product UX principle cards                                    │
├────────────────────────────────────────────────────────────────────────────┤
│ Section 04: Security + governance trust cards                             │
├────────────────────────────────────────────────────────────────────────────┤
│ Section 05: Rollout note                                                  │
├────────────────────────────────────────────────────────────────────────────┤
│ Section 06: Narrative quote + CTA                                         │
├────────────────────────────────────────────────────────────────────────────┤
│ Section 07+: Pricing, FAQ, Final CTA                                      │
└────────────────────────────────────────────────────────────────────────────┘
```

## Wireframe (Mobile)
```text
┌──────────────────────────────┐
│ Sticky top nav + menu        │
├──────────────────────────────┤
│ Hero copy                    │
│ Start Trial button           │
│ Book Demo button             │
│ Trust proof chip             │
│ Dashboard preview image      │
├──────────────────────────────┤
│ Ribbon chips                 │
├──────────────────────────────┤
│ Fragmentation table (scroll) │
├──────────────────────────────┤
│ OS stack cards               │
│ Visual stack card            │
├──────────────────────────────┤
│ UX principle cards           │
├──────────────────────────────┤
│ Trust cards                  │
├──────────────────────────────┤
│ Rollout + Narrative + CTA    │
├──────────────────────────────┤
│ Sticky bottom CTA            │
└──────────────────────────────┘
```

## Design Tokens
- Font: `Red Hat Display` for primary UI and headings.
- Support mono: `IBM Plex Mono` for labels, tags, and metadata.
- Primary brand: `#0f8fa0`.
- Primary dark: `#0f2034`.
- Surface: `#ffffff`.
- App background: `#f5f8fc`.
- Border: `#dbe5f2`.
- Radius scale: `12px / 16px / 20px`.
- Elevation: soft layered shadows only.

## Component Library
- Buttons: `Primary`, `Ghost`, disabled state.
- Cards: `Metric card`, `Trust card`, `Layer card`, `FAQ card`.
- Table: comparison table with sticky semantic header style.
- Tabs/Pills: section chips, tag chips, action pills.
- Inputs: high-contrast focus, large tap targets, clear error text.
- CTA bar: sticky mobile conversion bar.

## Motion System
- Hover lift: 1-2px translation.
- Entrance reveal: short vertical fade-up.
- Interaction transitions: 140-200ms.
- Respect reduced motion preferences.

## PWA and Product UI Rules
- Member PWA should feel native with thumb-first actions.
- Keep primary navigation at the bottom on mobile where possible.
- Use progressive disclosure for advanced form sections.
- Keep critical status cards visible near top of each workflow.

