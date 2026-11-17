// The year's budget (founder 2026-11-18: "how budget should work for organizations, is our budget budgeting?" then
// "build all"). Twelve months from the church's financial-year start, money in and money out, a line may belong to a
// ministry or a branch, the board approves it once, later changes are revisions, and every line reads as budget,
// actual to date and a forecast for the year. The sums live here so they can be tested without a database.

// An expense counts once it is approved, or once the bank statement confirms it. The same rule as
// CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL in routes.payments.js (a test keeps the two the same).
export const EXPENSE_COUNTS_SQL =
  "(coalesce(e.status,'ACTIVE') in ('ACTIVE','APPROVED') or (upper(coalesce(e.status,'')) = 'PENDING' and upper(coalesce(e.reconciliation_status,'')) = 'CLEARED'))";

/** The financial year before this one. */
export function previousFy(fyStart) {
  return `${Number(String(fyStart).slice(0, 4)) - 1}-${String(fyStart).slice(5, 7)}-01`;
}

const cents = (n) => Math.round((Number(n) || 0) * 100);
export const money = (n) => Math.round((Number(n) || 0) * 100) / 100;

/** First day of the financial year that holds `day` (YYYY-MM-DD), for a year starting in month 1..12. */
export function fyStartFor(day, startMonth = 1) {
  const m0 = Math.min(12, Math.max(1, Number.parseInt(startMonth, 10) || 1));
  const y = Number(String(day).slice(0, 4));
  const m = Number(String(day).slice(5, 7));
  const year = m >= m0 ? y : y - 1;
  return `${year}-${String(m0).padStart(2, "0")}-01`;
}

/** The twelve months of a financial year as YYYY-MM. */
export function monthsOf(fyStart) {
  const y = Number(String(fyStart).slice(0, 4));
  const m = Number(String(fyStart).slice(5, 7));
  return Array.from({ length: 12 }, (_, i) => {
    const d = new Date(Date.UTC(y, m - 1 + i, 1));
    return `${d.getUTCFullYear()}-${String(d.getUTCMonth() + 1).padStart(2, "0")}`;
  });
}

/** Which of the twelve months `day` falls in: -1 before the year starts, 11 once it has ended. */
export function monthIndex(fyStart, day) {
  const months = monthsOf(fyStart);
  const ym = String(day).slice(0, 7);
  if (ym < months[0]) return -1;
  if (ym > months[11]) return 11;
  return months.indexOf(ym);
}

/** A year's amount over twelve months, to the cent: the odd cents go on the last month. */
export function spreadEven(annual) {
  const total = Math.max(0, cents(annual));
  const each = Math.floor(total / 12);
  const out = Array.from({ length: 12 }, () => each / 100);
  out[11] = (total - each * 11) / 100;
  return out;
}

/** Twelve amounts from what the portal sends: `months` (12 numbers) or one `annual` figure spread evenly. */
export function readMonths(input) {
  if (Array.isArray(input?.months)) {
    if (input.months.length !== 12) return null;
    const out = input.months.map((v) => money(String(v ?? "").replace(/\s/g, "").replace(",", ".")));
    return out.every((v) => Number.isFinite(v) && v >= 0) ? out : null;
  }
  const annual = Number(String(input?.annual ?? "").replace(/\s/g, "").replace(",", "."));
  if (!Number.isFinite(annual) || annual < 0) return null;
  return spreadEven(annual);
}

export const sameMonths = (a, b) => Array.isArray(a) && Array.isArray(b) && a.length === 12 && b.length === 12 && a.every((v, i) => cents(v) === cents(b[i]));
const sum = (list) => money(list.reduce((t, v) => t + (Number(v) || 0), 0));

/**
 * One line read for the page. `idx` is the month the year has reached (-1 = not started).
 * forecast = what has happened so far + what is still budgeted for the months to come.
 * For money out, "over" is spending above budget; for money in it is income below budget.
 */
export function readLine({ kind, months, originalMonths, actualMonths }, idx) {
  const budget = months.map(Number);
  const actual = (actualMonths || []).map(Number);
  while (actual.length < 12) actual.push(0);
  const upTo = Math.max(-1, Math.min(11, idx));
  const budgetToDate = sum(budget.slice(0, upTo + 1));
  const actualToDate = sum(actual.slice(0, upTo + 1));
  const budgetYear = sum(budget);
  const forecast = money(actualToDate + sum(budget.slice(upTo + 1)));
  const variance = money(kind === "INCOME" ? actualToDate - budgetToDate : budgetToDate - actualToDate);
  return {
    budgetYear,
    originalYear: Array.isArray(originalMonths) ? sum(originalMonths) : null,
    revised: Array.isArray(originalMonths) && !sameMonths(originalMonths, budget),
    budgetToDate,
    actualToDate,
    // positive = better than budget (spent less, or received more)
    variance,
    behind: variance < -0.005,
    forecast,
    forecastVariance: money(kind === "INCOME" ? forecast - budgetYear : budgetYear - forecast),
  };
}

/** Totals for money in or money out. Actuals are the church's real totals, not the sum of the lines. */
export function readTotals(kind, lines, actualMonths, idx) {
  const budget = Array.from({ length: 12 }, (_, i) => sum(lines.map((l) => l.months[i])));
  const original = lines.some((l) => Array.isArray(l.originalMonths))
    ? Array.from({ length: 12 }, (_, i) => sum(lines.map((l) => (Array.isArray(l.originalMonths) ? l.originalMonths[i] : l.months[i]))))
    : null;
  return { months: budget, actualMonths: actualMonths.map(money), ...readLine({ kind, months: budget, originalMonths: original, actualMonths }, idx) };
}

/** The month's whole-church category lines the year's money-out lines add up to (they feed the monthly page). */
export function monthlyCategoryRows(lines) {
  const by = new Map();
  lines.filter((l) => l.kind === "EXPENSE").forEach((l) => {
    const key = String(l.category).trim().toLowerCase();
    if (!by.has(key)) by.set(key, { category: String(l.category).trim(), months: Array.from({ length: 12 }, () => 0), approved: true });
    const row = by.get(key);
    l.months.forEach((v, i) => { row.months[i] = money(row.months[i] + Number(v)); });
    if (l.status !== "APPROVED") row.approved = false;
  });
  return [...by.values()];
}
