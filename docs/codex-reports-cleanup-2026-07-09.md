# Reports cleanup — pass 2 punch list (classic + beta) — Codex brief (2026-07-09)

The first Reports refactor shipped, but the pages are dirty (screenshots reviewed 2026-07-09). This is a defect punch list. Target design stays `docs/codex-reports-library-redesign.md` (pack cover + numbered schedules); every fix below must move toward it, not add chrome.

**Golden rule for this pass: a church treasurer must never see our internals.** No export versions, row limits, migration instructions, suspense jargon, or shouting counts.

## A. Both portals — kill the debug leakage
1. **Remove the metadata/check table from the UI.** "Export version: accounting-workbook.v2", "Complete within 5000 source-row limit" are QA facts, not report content. Sources: `app.js:9747` (`rows.push('Export version: …')`) and `beta.html:4975` (`rows.unshift({label:'Export version', …})`). Keep them in the CSV export metadata sheet only.
2. **Warnings become one quiet line, not table rows.** "Refund ledger is not available yet." / "Fund balances is not available yet." are roadmap notes. If a schedule has no data source yet, its contents line shows muted "Not available yet" — no warning block. Real warnings (unbalanced entries, variance) use the single story callout from the design brief.
3. **Suspense/status chips.** "ENTRIES BALANCED • SUSPENSE R 506.75 • PERIOD MOVEMENT ONLY" (`beta.html:4989`, `app.js:9825`) — suspense ≠ 0 is a real problem: fold it into the single amber callout ("R 506.75 is sitting in suspense — open Trial balance →"). When balanced and no suspense, show nothing (quiet ✓ at most). "Period movement only" becomes a footnote under the workbook group header, sentence case, once.
4. **Row counts are not figures.** "19 ROW(S)", "50 ROW(S)", "NO ROWS" (`beta.html:4995` + uppercase count style) — replace with the meaningful figure per the contents-page table in the design brief (net amount, fund count, variance…). Empty = muted "Nothing this period", sentence case. Never uppercase, never "(S)".
5. **Zeros and dashes.** Opening balance "R 0.00", Refunds "R 0.00", Liabilities "R 0.00", Forms outstanding "R 0.00" — apply the existing rule: missing/none is "—", and a tile that would read "—" doesn't render. (Exception: Money in/out/Closing always render.)
6. **Money formatting is inconsistent.** Classic tiles show "R 127761.66 / R 78617.47" (no thousands separators) while beta shows "R 127,761.66". Route every figure through the same `formatMoney`; SA convention with space or comma — match beta.
7. **Duplicate bank tiles.** "Bank statement: No statement" AND "Variance: No statement" — one is enough; per design brief it's the story callout ("No bank statement imported for this period. Import one to reconcile →"), not two tiles.
8. **"Derived period-movement…" explainer appears twice** on beta (under the workbook head AND under the tiles). Once, as the group footnote.

## B. Beta (`beta.html` → `renderFinanceReportsPage` ~5024)
9. **One navigation, not two.** The page currently has report-picker cards at the top AND every section stacked below. Implement the cover: story column + contents lines; a schedule's tables render only when opened. Nothing below the contents by default.
10. **Tile row shrinks to the story.** Opening/Money in/Money out/Closing/Bank variance/Unreconciled (6 tiles) → the 4-line story + one callout ("175 rows still to reconcile" belongs in the callout / schedule 09 line, not a headline stat).
11. **Action row: too many buttons.** Load reports / Export workbook / Export pack / Print pack / Financial statements → "Export pack" (ghost) + "Print for the board" (primary); "Export workbook" moves into the working-papers group header; "Load reports" dies — Apply on the (collapsed) filter row already does this.

## C. Classic (`index.html` `#financeViewReports` ~1541, `app.js`, `styles.css`)
12. **The `<details>` rows render unstyled** — "▶ CashbookBook balanceOpen" mashed on one line with the default marker. Rules exist at `styles.css:11926-11966` (`.finance-report-detail summary …`) but are not applying on the served page. Diagnose (stale `?v=` cache-buster on `styles.css` in `index.html:38`, selector mismatch, or rules added after deploy), fix, and style per design brief: title, muted subtitle after a "·", right-aligned "Open" that flips to "Close"; hide the native marker in all browsers (`list-style:none` + `::marker` + `::-webkit-details-marker`).
13. **Remove the grey inline label chips** ("Finance pack Funds, methods…", "Cashbook Money in, money out…") above the workbook — the contents rows already carry the descriptions; the chip row is noise and wraps badly.
14. **The amber box** dumping export version / row limit / roadmap warnings → same treatment as A1–A2.
15. **15 stat tiles → the story.** Two full tile rows (opening/in/out/closing/bank/variance + gross/net/refunds/fees/expenses/assets/liabilities/surplus/forms outstanding) collapse to: story column (4 lines + callout) and the Giving summary schedule (gross, fees, net, surplus) inside schedule 01. Assets/liabilities figures live in their own Finance tabs already — don't repeat them here.
16. **Annual financial summary block.** "Annual finance summary is not available yet. Run migrations and retry." is developer copy shown to a treasurer, above three R 0.00 tiles and an empty table. Fix: copy → "The annual summary for 2026 isn't ready yet."; hide the tiles and table entirely in that state (failed ≠ empty rule: if the fetch errored, say so; if genuinely empty, say that); "Run migrations and retry" may appear only for super-admin/support roles, never church admins.

## D. New API fields to surface (backend already shipped 2026-07-09)
Cash reports now count bank-confirmed expenses even while approval review is pending (statement imports were previously invisible in money out, overstating closing books). Two additive fields:
17. **Workbook** (`/api/admin/reports/accounting-workbook`): `summary.pendingReviewExpenseTotal` + `summary.pendingReviewExpenseCount`, plus a warning line ("R X across N bank-confirmed expense(s) is still awaiting approval review…"). Surface as part of the single story callout priority chain (after suspense, before variance) linking to the Expenses approval queue.
18. **Finance pack** (`/api/admin/reports/finance-pack`): `summary.pendingReviewExpenseTotal/Count`. The expenses schedule is no longer approved-only — rename "Approved expenses" to "Expenses", with a sub-line "R X awaiting review" when non-zero.

## QA (run in both portals, light theme)
- No occurrence of: "ROW(S)", "Export version", "source-row limit", "Run migrations", "Period movement only" (except once as footnote), "R 0.00" on a summary tile.
- Cover shows story + contents only; opening a schedule shows only that schedule; classic `<details>` rows visibly styled (marker hidden, subtitle muted, Open right-aligned).
- Exactly one callout, correct priority (suspense/unbalanced > variance > no statement > ok).
- All money figures thousands-separated and tabular-nums; mobile ≤640px stacks cleanly.
