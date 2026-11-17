import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Founder 2026-11-17: "why we dont have income and expense graph in book/finance".
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("the server gives money in and out by month, by the same rules as the per-branch figures", async () => {
  const routes = await read("../src/routes.payments.js");
  const start = routes.indexOf('router.get("/admin/finance/in-out"');
  assert.ok(start > 0);
  const body = routes.slice(start, routes.indexOf('router.get("/admin/finance/branches"', start));
  assert.match(body, /requireStaff, requireAdminPortalTabsAny\("dashboard", "transactions", "statements"\)/);
  // gifts as the Finance totals count them, other income, spending that counts without payroll, paid pay runs
  assert.match(body, /\$\{TX_STATUS_EXPR\} = any\(\$2\) and \$\{NON_TICKET_INTENT_SQL\}/);
  assert.match(body, /from church_income where church_id = \$1/);
  assert.match(body, /\$\{CHURCH_EXPENSE_CASH_COUNTED_STATUS_SQL\}\s+and upper\(coalesce\(e\.source, ''\)\) <> 'PAYROLL'/);
  assert.match(body, /r\.status = 'PAID'/);
  // a person limited to some branches sees only theirs
  assert.match(body, /if \(scope && !\(b && scope\.includes\(b\)\)\) return false;/);
  assert.match(body, /net: round\(moneyIn - moneyOut\)/);
});

test("Finance overview draws Money in and out: three figures and two bars a month", async () => {
  const sunset = await read("../public/admin/beta-sunset.js");
  const overview = sunset.slice(sunset.indexOf("function financeOverview() {"), sunset.indexOf("function branchesOn()"));
  assert.match(overview, /inOutCard\(\) \+ '<\/div>' \+\n\s+'<div class="nv-grid hy2">' \+\n\s+card\('', 'Giving by week'/);
  const card = sunset.slice(sunset.indexOf("function inOutCard() {"), sunset.indexOf("function financeOverview() {"));
  assert.match(card, /card\('', 'Money in and out', 'Last 12 months', figKpis\(\[/);
  for (const word of ["'Money in'", "'Money out'", "'Net'"]) assert.ok(card.includes(word), word);
  assert.match(card, /class="bars duo" style="--n:' \+ \(months\.length \* 2\)/);
  const css = await read("../public/admin/beta-sunset.css");
  assert.match(css, /\.bars\.duo > i\.in\{[^}]*var\(--chart-data,#09A895\)/);
  assert.match(css, /\.bars\.duo > i\.out\{[^}]*var\(--chart-data-mid,#9ED9CF\)/);
});
