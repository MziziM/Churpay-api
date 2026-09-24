import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { statementLineKey, statementRuleKey, DEFAULT_FINANCE_CATEGORIES } from "../src/bank-inbox.js";

// Founder 2026-09-24 approved the Bank inbox (admin/nexa/finance-bank-inbox-sunset.html): lines wait until sorted,
// the church keeps its own categories, and a remembered answer belongs to the church, not one browser.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("a statement line keeps its identity across uploads, whatever it is later sorted as", () => {
  const church = "003757e6-16e8-4bf4-9c78-9edb10cebc47";
  const a = statementLineKey(church, { date: "2026-09-19", reference: "4410", description: "POS PURCHASE  MAKRO WOODMEAD", expenseAmount: "2318.40" });
  const b = statementLineKey(church, { date: "2026-09-19", reference: "4410", description: "POS PURCHASE MAKRO WOODMEAD", expenseAmount: 2318.4 });
  assert.equal(a, b);
  assert.notEqual(a, statementLineKey(church, { date: "2026-09-20", reference: "4410", description: "POS PURCHASE MAKRO WOODMEAD", expenseAmount: 2318.4 }));
  assert.notEqual(a, statementLineKey("another-church", { date: "2026-09-19", reference: "4410", description: "POS PURCHASE MAKRO WOODMEAD", expenseAmount: 2318.4 }));
});

test("a remembered answer is keyed on the bank text without account numbers", () => {
  assert.equal(statementRuleKey("CITY OF JHB 5520193"), "city of jhb");
  assert.equal(statementRuleKey("POS PURCHASE MAKRO WOODMEAD 19/09"), "pos purchase makro woodmead 19 09");
});

test("a church starts with a church-shaped category list", () => {
  const expense = DEFAULT_FINANCE_CATEGORIES.EXPENSE.flatMap(([, names]) => names);
  for (const name of ["Outreach", "Missions", "Benevolence", "Pastor's stipend", "Communion elements", "Worship & sound", "Bank fees"]) assert.ok(expense.includes(name), name);
  assert.deepEqual(DEFAULT_FINANCE_CATEGORIES.EXPENSE.map(([g]) => g), ["Ministry", "People", "Building", "Running"]);
});

test("the server keeps the inbox, categories and rules, and posting clears the inbox line", async () => {
  const routes = await read("../src/routes.payments.js");
  for (const route of ['router.get("/admin/statement-inbox"', 'router.post("/admin/statement-inbox"', 'router.post("/admin/statement-inbox/dismiss"', 'router.post("/admin/finance-categories"', 'router.put("/admin/statement-rules"', 'router.delete("/admin/statement-rules/:matchKey"']) {
    assert.ok(routes.includes(route), route);
  }
  assert.match(routes, /const bankInboxGuards = \[requireStaff, requireAdminPortalTabsAny\("dashboard", "transactions", "statements"\), requireAdvancedFinanceFeature, requireWholeChurchStaff\];/);
  // a line leaves the inbox once it is in the books or needs nothing more
  assert.match(routes, /if \(importStatus !== "SKIPPED" \|\| \["PAYSTACK_SETTLEMENT", "ALREADY_POSTED", "DUPLICATE"\]\.includes\(String\(auditSkipReason \|\| ""\)\.toUpperCase\(\)\)\) \{\n\s*await markInboxLineHandled/);
  const migration = await read("../migrations/20260924_1100__bank_inbox.sql");
  for (const table of ["church_finance_categories", "church_statement_rules", "statement_inbox_rows"]) assert.match(migration, new RegExp(`create table if not exists ${table}`));
});

test("the portal sorts lines into Need your eye and Sorted for you, and never approves its own expenses", async () => {
  const app = await read("../public/admin/beta-app.js");
  const sunset = await read("../public/admin/beta-sunset.js");
  assert.match(app, /else if\(rule\)\{ line\.sure = true;/); // only an earlier answer (or a Paystack payout) is "sure"
  assert.match(app, /if\(action\.indexOf\('inbox-'\) === 0\)\{ bankInboxAction\(action, id, button\); return; \}/);
  assert.match(app, /return apiRequest\('\/api\/admin\/statement-rules', \{ method:'PUT', body:body \}\)/);
  assert.doesNotMatch(app.slice(app.indexOf("function bankInboxSend"), app.indexOf("function bankInboxPick")), /\/approve/);
  assert.match(sunset, /card\('', 'Need your eye'/);
  assert.match(sunset, /card\('', 'Sorted for you'/);
  assert.match(sunset, /'Send all ' \+ sure\.length \+ ' for approval'/);
  assert.match(sunset, /return subwrap\('giving:bank-imports', bankInboxCards\(\) \+/);
});
