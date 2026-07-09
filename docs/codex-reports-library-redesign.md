# Reports tab → finance pack cover page (classic + beta) — Codex brief (2026-07-09)

## Problem
The Reports view renders ~11 stacked tables on one endless scroll. Churches can't find anything.

## Concept — not a dashboard, a document
The product already calls this a **finance pack**. Churches know that artifact: printed financial statements with a cover and numbered schedules. The Reports tab becomes the pack's **cover page**:
- **Left column — "This period's story":** opening balance → money in → money out → closing books, set like a statement, with one callout when the bank disagrees with the books.
- **Right column — "In this pack":** a table of contents. Numbered schedules (01–09) with dotted leaders and one right-aligned figure each. Clicking a line opens ONLY that schedule.

No card grids, no icon tiles, no stat-tile rows. The typography does the work.

Applies to:
- Beta: `churpay-api/public/admin/beta.html` → `renderFinanceReportsPage` (~line 5024)
- Classic: `churpay-api/public/admin/index.html` `#financeViewReports` (~line 1541) + `app.js` finance-reports rendering

## Global rules
- Reuse existing tokens/classes: `--teal`, `--ink`, `--muted`, `--line`, `--card`, existing `.finance-report-filters`, `statusNode`, `appendGeneratedTable`, `renderMiniCard`. Codec Pro as already loaded. No new palette; teal appears only on schedule numbers, the period-change affordance, and the primary action.
- Data layer unchanged: same endpoints (`financePack`, `accountingWorkbook`), same filter state (`financeReportsState()` / `state.financeReportFilters`), same localStorage period prefs. Presentation refactor only.
- `font-variant-numeric: tabular-nums` on all figures.

## Cover page (default view)
1. **Masthead:** small-caps "FINANCE PACK" eyebrow in teal, then the period as the page title ("July 2026", or "Q2 2026" / custom range). Below it one meta line: resolved range · fund filter · status filter, with a single "Change ▾" affordance that expands the existing filter controls inline (collapsed by default — the six-field filter grid is no longer permanently visible).
2. **Actions:** "Export pack" (ghost) + "Print for the board" (primary). Classic keeps "Financial statements". "Export workbook" moves into the working-papers group header.
3. **Left column — story** (from `accountingWorkbook.summary`): Opened with / Money in / Money out on hairline rules, Closing books as the one large figure. Below it a single conditional callout:
   - bank variance ≠ 0 → amber: "Bank shows R X less/more than the books — N rows still to reconcile. Open schedule 09 →"
   - no statement imported → muted: "No bank statement imported for this period. Import one to reconcile →"
   - reconciled → quiet green one-liner: "Books match the bank. ✓"
   Never more than one callout; priority = variance > no statement > ok.
4. **Right column — contents**, two groups:

   **Schedules — for the board**
   | № | Line | Right figure (from already-loaded data) | Opens |
   |---|---|---|---|
   | 01 | Giving summary | net to church | pack summary minis + surplus/deficit |
   | 02 | Giving by fund | fund count | byFund |
   | 03 | Giving by method | method count | bySource |
   | 04 | Projects & form payments | outstanding total | projects + forms |
   | 05 | Expenses by category | approved total | expensesByCategory |

   **Working papers — for the accountant**
   | № | Line | Right figure | Opens |
   |---|---|---|---|
   | 06 | Cashbook | "N uncleared" (amber if >0, else "Clear") | cashbookRows |
   | 07 | Trial balance & ledger | "Balanced ✓" / existing ledger warn status | trialBalance + ledgerEntries |
   | 08 | Fund balances | total held | fundBalances |
   | 09 | Bank reconciliation | variance (amber if ≠0) / "No statement" | reconciliation + warnings |

5. Contents rows are full-row links: number (teal, tabular), title, dotted leader (`border-bottom:1px dotted`), right figure. Figures come from data already fetched for the summaries — no extra requests. Loading = "—"; failed load keeps the existing error style on the cover (failed ≠ empty rule).

## Schedule view (contents line opened)
- Replaces the cover in the same slot (beta: same `render` slot; classic: toggle blocks inside `#financeViewReports`). Not a modal.
- Header: `← Back to pack` link, then "Schedule 04 · Projects & form payments" with the plain subtitle, per-schedule CSV export, then ONLY that schedule's existing table(s).
- Period meta line stays visible; "Change ▾" works here too and re-renders the open schedule.
- Cashbook and ledger paginate at 50 rows with "Show more"; exports always full.
- Deep-linkable: beta reuses the `data-home-sub` param pattern with a `schedule=` key; classic adds `state.financeReportView`. The story callout's "Open schedule 09 →" uses this.

## Classic-specific
- `#financeViewReports` hard-codes the workbook tables inline. Wrap each existing block in a container keyed by schedule id; cover toggles visibility. Do NOT delete or rename existing table markup/ids (`accountingCashbookBody` etc.) — `app.js` bindings depend on them.
- Production-safe: no change to exports, printing, or tier gating (Reports stays Growth+).

## QA
- Both portals: cover story figures match workbook summary; each contents line opens only its schedule; back link restores cover; "Change" filters re-apply in both views; only one story callout shows and its priority is correct; exports unchanged; empty period shows empty states; failed load shows the error on the cover; ≤640px stacks story above contents; light theme (`data-theme="light"`).
