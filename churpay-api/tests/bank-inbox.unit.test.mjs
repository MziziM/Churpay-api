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

test("loans and bank fees can be chosen for money in and money out (founder 2026-11-17)", async () => {
  const expense = DEFAULT_FINANCE_CATEGORIES.EXPENSE.flatMap(([, names]) => names);
  const income = DEFAULT_FINANCE_CATEGORIES.INCOME.flatMap(([, names]) => names);
  for (const name of ["Bank fees", "Loan repayment"]) assert.ok(expense.includes(name), name);
  for (const name of ["Loan received", "Bank fee refund"]) assert.ok(income.includes(name), name);
  // churches that already have their list get them too
  const sql = await read("../migrations/20261117_0900__finance_categories_loans_fees.sql");
  for (const name of ["Loan received", "Bank fee refund", "Loan repayment"]) assert.ok(sql.includes(`'${name}'`), name);
  assert.match(sql, /on conflict do nothing/);
});

test("the server keeps the inbox, categories and rules, and posting clears the inbox line", async () => {
  const routes = await read("../src/routes.payments.js");
  for (const route of ['router.get("/admin/statement-inbox"', 'router.post("/admin/statement-inbox"', 'router.post("/admin/statement-inbox/dismiss"', 'router.post("/admin/finance-categories"', 'router.put("/admin/statement-rules"', 'router.delete("/admin/statement-rules/:matchKey"']) {
    assert.ok(routes.includes(route), route);
  }
  assert.match(routes, /const bankInboxGuards = \[requireStaff, requireAdminPortalTabsAny\("dashboard", "transactions", "statements"\), requireAdvancedFinanceFeature, requireWholeChurchStaff\];/);
  // a line leaves the inbox once it is in the books or needs nothing more
  assert.match(routes, /if \(importStatus !== "SKIPPED" \|\| \["PAYSTACK_SETTLEMENT", "CARD_SETTLEMENT", "ALREADY_POSTED", "DUPLICATE"\]\.includes\(String\(auditSkipReason \|\| ""\)\.toUpperCase\(\)\)\) \{\n\s*await markInboxLineHandled/);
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
  assert.match(sunset, /'Send all ' \+ sure\.length, 'inbox-send-sure'/);
  assert.match(sunset, /return subwrap\('giving:bank-imports', bankInboxCards\(\) \+/);
});

test("a line's list ends with New category…, and an answer is remembered unless the tick is taken off (founder 2026-11-17)", async () => {
  const sunset = await read("../public/admin/beta-sunset.js");
  const app = await read("../public/admin/beta-app.js");
  assert.match(sunset, /opts \+= '<option value="__new">New category…<\/option>';/);
  assert.match(app, /if\(more\.value === '__new'\)\{ bankInboxNewCategory\(more\.getAttribute\('data-inbox-more'\)\); return; \}/);
  // the new name joins the church's list and is chosen for the line
  assert.match(app, /bankInboxPick\(id, 'cat:' \+ name\);/);
  // remembered by default; only answers a person gave, never Churpay's own guess sent as it is
  assert.match(app, /line\.always = st\.always\[row\.id\] !== false;/);
  assert.match(app, /l\.always && !l\.skipOnly && \(l\.picked \|\| st\.always\[l\.id\] === true\)/);
});

test("sending is smooth: the line leaves at once, sends do not block each other, one refresh at the end (founder 2026-11-17)", async () => {
  const app = await read("../public/admin/beta-app.js");
  const send = app.slice(app.indexOf("function bankInboxSend(lines){"), app.indexOf("function bankInboxPick("));
  // no freeze while a send is on its way, and no whole-portal reload per line
  assert.doesNotMatch(send, /st\.busy = true/);
  assert.doesNotMatch(send, /handleActionResult\(/);
  assert.match(send, /st\.rows = st\.rows\.filter\(function\(r\)\{ return !gone\[r\.id\]; \}\);/);
  // a failed send puts the lines back
  assert.match(send, /st\.rows = st\.rows\.concat\(taken\.filter\(/);
  assert.match(send, /bankInboxNotify\(\); bankInboxSettleSoon\(\);/);
  assert.match(app, /if\(bankInboxFlights\) return bankInboxSettleSoon\(\);\n\s+loadLiveData\(\); loadBankInbox\(true\);/);
  // the table stays where it is on the screen while someone works in it
  assert.match(app, /if\(Math\.abs\(moved\) > 1\) window\.scrollBy\(0, moved\);/);
});

test("a bank line sent as an expense is approved in the same step, with an audit entry (founder 2026-11-17)", async () => {
  const routes = await read("../src/routes.payments.js");
  const start = routes.indexOf('  "/admin/statement-imports",');
  assert.ok(start > 0);
  const body = routes.slice(start, routes.indexOf("const bankInboxGuards", start));
  assert.match(body, /\$7,\$8,\$9,'APPROVED',now\(\),\$10,\$10,\$10,\$11/);
  assert.doesNotMatch(body, /\$9,'PENDING',null,null/);
  assert.match(body, /values \(\$1,\$2,'APPROVE',\$3,\$4::jsonb,\$5::jsonb,\$6\)/);
  assert.match(body, /Approved when sent from the bank statement: the bank confirms the payment/);
});

test("a payment and its bank fee on one statement line are not swapped, and a waiting expense can be edited (founder 2026-11-17)", async () => {
  const routes = await read("../src/routes.payments.js");
  const parser = routes.slice(routes.indexOf("function parseStatementPdfText(text) {"), routes.indexOf("function ", routes.indexOf("function parseStatementPdfText(text) {") + 40) > 0 ? routes.indexOf("\nfunction ", routes.indexOf("function parseStatementPdfText(text) {") + 40) : undefined);
  // the two values that together explain the balance: the larger is the payment, the other its fee
  assert.match(parser, /if \(mv < fee\) continue;/);
  assert.match(parser, /Math\.abs\(prevBalance - mv - fee - bal\) < 0\.011/);
  assert.match(parser, /Math\.abs\(prevBalance \+ mv - fee - bal\) < 0\.011/);
  assert.match(parser, /const feeMatches = pairedFee \? \[pairedFee\] : movementMatches/);
  const app = await read("../public/admin/beta-app.js");
  const waiting = app.slice(app.indexOf("appendPageSubhead(card, 'Awaiting review'"), app.indexOf("'Nothing waiting for review.'"));
  assert.match(waiting, /\{label:'Edit', action:'expense-edit', id:row\.id\},\n\s+\{label:'Approve'/);
});

test("a sent line is marked off by its own inbox id too, and a failed send says so in a window that stays (founder 2026-11-17)", async () => {
  const inbox = await read("../src/bank-inbox.js");
  assert.match(inbox, /where church_id = \$1 and \(line_key = \$2 or id = \$3::uuid\) and status = 'NEW'/);
  const routes = await read("../src/routes.payments.js");
  assert.equal(routes.split("{ date, reference, description, incomeAmount, expenseAmount }, rawRow?.inboxId);").length - 1, 2);
  const app = await read("../public/admin/beta-app.js");
  assert.match(app, /var base = \{ inboxId:line\.id, date:r\.date,/);
  assert.match(app, /betaConfirm\(err && err\.message \? err\.message : 'The lines could not be sent\.', \{ title:ready\.length === 1 \? 'This line was not sent'/);
});
