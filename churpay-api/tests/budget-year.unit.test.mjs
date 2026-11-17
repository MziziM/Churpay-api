import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { fyStartFor, monthsOf, monthIndex, spreadEven, readMonths, sameMonths, readLine, readTotals, monthlyCategoryRows } from "../src/budget-year.js";

// Founder 2026-11-18: "how budget should work for organizations, is our budget budgeting?" then "build all".
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("a financial year starts in the church's month and has twelve months", () => {
  assert.equal(fyStartFor("2026-11-18", 1), "2026-01-01");
  assert.equal(fyStartFor("2026-02-10", 3), "2025-03-01"); // March to February: February still belongs to last year
  assert.equal(fyStartFor("2026-03-01", 3), "2026-03-01");
  assert.deepEqual(monthsOf("2026-03-01").slice(0, 2).concat(monthsOf("2026-03-01").slice(-1)), ["2026-03", "2026-04", "2027-02"]);
  assert.equal(monthIndex("2026-03-01", "2026-02-28"), -1);
  assert.equal(monthIndex("2026-03-01", "2026-03-15"), 0);
  assert.equal(monthIndex("2026-03-01", "2027-02-28"), 11);
  assert.equal(monthIndex("2026-03-01", "2027-06-01"), 11);
});

test("a year's amount spreads over twelve months to the cent", () => {
  const months = spreadEven(1000);
  assert.equal(months.length, 12);
  assert.equal(Math.round(months.reduce((t, v) => t + v, 0) * 100), 100000);
  assert.equal(months[0], 83.33);
  assert.equal(months[11], 83.37);
});

test("amounts typed the South African way are read: a comma is cents, spaces are thousands", () => {
  assert.equal(readMonths({ annual: "12 000,00" }).reduce((t, v) => t + v, 0), 12000);
  assert.equal(readMonths({ months: ["1 500,50", 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0] })[0], 1500.5);
  assert.equal(readMonths({ months: [1, 2, 3] }), null);
  assert.equal(readMonths({ annual: "-5" }), null);
  assert.equal(readMonths({ annual: "abc" }), null);
  assert.ok(sameMonths(spreadEven(1200), Array(12).fill(100)));
});

test("a line reads as budget to date, actual to date, difference and a forecast for the year", () => {
  const months = Array(12).fill(1000);
  // month index 2 = three months gone; spent 2 500 so far
  const out = readLine({ kind: "EXPENSE", months, originalMonths: months, actualMonths: [1000, 900, 600] }, 2);
  assert.equal(out.budgetYear, 12000);
  assert.equal(out.budgetToDate, 3000);
  assert.equal(out.actualToDate, 2500);
  assert.equal(out.variance, 500); // under budget is good for money out
  assert.equal(out.behind, false);
  assert.equal(out.forecast, 2500 + 9000);
  assert.equal(out.revised, false);
  // money in: less than budget is behind
  const inn = readLine({ kind: "INCOME", months, actualMonths: [800, 800, 800] }, 2);
  assert.equal(inn.variance, -600);
  assert.equal(inn.behind, true);
  assert.equal(inn.forecast, 2400 + 9000);
  // overspent
  assert.equal(readLine({ kind: "EXPENSE", months, actualMonths: [2000, 2000, 2000] }, 2).behind, true);
  // before the year starts nothing has happened and the forecast is the budget
  const early = readLine({ kind: "EXPENSE", months, actualMonths: [] }, -1);
  assert.equal(early.budgetToDate, 0);
  assert.equal(early.forecast, 12000);
});

test("a revised line keeps what the board approved beside the new amounts", () => {
  const out = readLine({ kind: "EXPENSE", months: Array(12).fill(1500), originalMonths: Array(12).fill(1000), actualMonths: [] }, 0);
  assert.equal(out.revised, true);
  assert.equal(out.originalYear, 12000);
  assert.equal(out.budgetYear, 18000);
});

test("totals add the lines' budgets and take the church's real actuals; the monthly lines are the year's sums by category", () => {
  const lines = [
    { kind: "EXPENSE", category: "Worship & sound", months: Array(12).fill(1000), status: "APPROVED" },
    { kind: "EXPENSE", category: "worship & sound", months: Array(12).fill(500), status: "DRAFT" },
    { kind: "EXPENSE", category: "Training", months: Array(12).fill(100), status: "APPROVED" },
    { kind: "INCOME", category: "Tithe", months: Array(12).fill(9000), status: "APPROVED" },
  ];
  const totals = readTotals("EXPENSE", lines.filter((l) => l.kind === "EXPENSE"), Array(12).fill(2000), 0);
  assert.equal(totals.budgetYear, 19200);
  assert.equal(totals.actualToDate, 2000);
  const monthly = monthlyCategoryRows(lines);
  assert.equal(monthly.length, 2); // money in never becomes a spending line
  const worship = monthly.find((m) => m.category.toLowerCase() === "worship & sound");
  assert.equal(worship.months[0], 1500);
  assert.equal(worship.approved, false); // one draft line keeps the month's line a draft
  assert.equal(monthly.find((m) => m.category === "Training").approved, true);
});

test("the routes: a reason for changing an approved line, revisions kept, only drafts removed, admin approves", async () => {
  const routes = await read("../src/routes.budget-year.js");
  assert.match(routes, /Say why the approved budget is changing\. The reason is kept with the change\./);
  assert.match(routes, /insert into church_budget_revisions/);
  assert.match(routes, /This line is approved\. Change its amounts instead; the change is kept as a revision\./);
  assert.match(routes, /original_months=coalesce\(original_months, months\)/);
  assert.match(routes, /const APPROVE_ROLES = new Set\(\["admin", "super"\]\);/);
  // wrong input on a signed-in route is 422, never 401
  assert.doesNotMatch(routes, /fail\(401/);
  // the monthly page, Purchase and the pastor's reports read the year's sums
  assert.match(routes, /'YEAR_BUDGET'/);
  const mount = await read("../src/routes.payments.js");
  assert.match(mount, /router\.use\(createBudgetYearRouter\(\{/);
  assert.match(mount, /e\.ministry_id as "ministryId",/);
  const sql = await read("../migrations/20261118_1000__budget_year.sql");
  for (const t of ["church_budget_lines", "church_budget_revisions", "church_budget_settings"]) assert.ok(sql.includes(`create table if not exists ${t}`), t);
  assert.match(sql, /alter table church_expenses add column if not exists ministry_id/);
});

test("the portal: the year's budget sits on the Budget page, in figures and tables, and an expense can name its ministry", async () => {
  const page = await read("../public/admin/beta-budget-year.js");
  for (const word of ["'Budget against actual'", "'Month by month'", "Changes since approval", "Add money in", "Add money out", "Approve the budget", "Reason for the change", "Not in the budget"]) assert.ok(page.includes(word), word);
  assert.doesNotMatch(page, /bricks/);
  // forms are centred and are not closed by a tap outside: only the close mark and Cancel close them
  assert.match(page, /if \(e\.target\.closest\('\[data-by-close\]'\)\) closeModal\(\);/);
  const sunset = await read("../public/admin/beta-sunset.js");
  assert.match(sunset, /\(window\.betaBudgetYear \? window\.betaBudgetYear\.html\(\) : ''\)/);
  assert.match(await read("../public/admin/beta.html"), /beta-budget-year\.js/);
  const app = await read("../public/admin/beta-app.js");
  assert.equal(app.split("{label:'Ministry', name:'ministryId', type:'select', options:expenseMinistryOptions},").length - 1, 2);
  assert.match(app, /function saveExpenseMinistry\(expenseId, ministryId\)/);
});

test("the four follow-ups: copy last year, the leader's own view, a ministry on bank lines and purchases, a print for the board", async () => {
  const { previousFy, EXPENSE_COUNTS_SQL } = await import("../src/budget-year.js");
  assert.equal(previousFy("2026-03-01"), "2025-03-01");
  // the leader's figures count spending by the same rule as the Finance totals
  const payments = await read("../src/routes.payments.js");
  assert.ok(payments.includes(`"${EXPENSE_COUNTS_SQL}"`), "EXPENSE_COUNTS_SQL is the same text as CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL");
  const routes = await read("../src/routes.budget-year.js");
  assert.match(routes, /r\.post\("\/admin\/budgets\/year\/copy"/);
  assert.match(routes, /on conflict do nothing/);
  assert.match(routes, /export async function readMinistryBudgets\(db, churchId, ministryIds\)/);
  // a leader sees only an approved budget
  assert.match(routes, /kind='EXPENSE' and status='APPROVED' and ministry_id = any\(\$3::uuid\[\]\)/);
  assert.match(await read("../src/routes.readiness.js"), /budget: budgets\.get\(String\(tm\.id\)\) \|\| null/);
  // bank lines and purchases carry their ministry onto the expense
  assert.match(payments, /statementMinistryIds\.has\(String\(rawRow\?\.ministryId \|\| ""\)\.trim\(\)\)/);
  assert.match(await read("../src/routes.purchase.js"), /x\.ministry_id \|\| null\]/);
  assert.match(await read("../public/admin/beta-sunset.js"), /data-inbox-ministry="/);
  assert.match(await read("../public/admin/beta-app.js"), /expenseCategory:line\.category, ministryId:line\.ministryId \|\| undefined/);
  const page = await read("../public/admin/beta-budget-year.js");
  for (const word of ["Copy last year\\'s budget", "Print for the board", "window.ChurpayPrintDoc", "Governing-body approval"]) assert.ok(page.includes(word), word);
  const app = await read("../../src/screens/MyTeamScreen.js");
  assert.match(app, /team\?\.budget \?/);
  for (const word of ['t("Budget for the year")', 't("Spent so far")', 't("Left for the year")']) assert.ok(app.includes(word), word);
});
