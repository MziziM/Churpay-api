import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Branches stage 1 (founder 2026-09-24): every rand carries its branch. The database gives the branch, so the ~28 places
// that write money cannot forget it; a branch must never stop a gift from being saved.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const migration = await read("../migrations/20260924_1600__branch_money.sql");
const routes = await read("../src/routes.payments.js");
const publicRoutes = await read("../src/routes.public.js");
const giveHtml = await read("../public/give.html");
const app = await read("../public/admin/beta-app.js");
const sunset = await read("../public/admin/beta-sunset.js");

test("money tables carry a branch, and one branch per church is main", () => {
  for (const table of ["payment_intents", "transactions", "church_expenses", "church_income", "church_payroll_employees"]) {
    assert.match(migration, new RegExp(`alter table ${table} add column if not exists campus_id uuid references church_campuses\\(id\\) on delete set null`), table);
  }
  assert.match(migration, /create unique index if not exists uq_church_campuses_one_main on church_campuses \(church_id\) where is_main/);
});

test("the database picks a gift's branch, in order, and never fails the gift", () => {
  const fn = migration.slice(migration.indexOf("function churpay_payment_intent_campus"), migration.indexOf("drop trigger if exists trg_payment_intents_campus"));
  const order = ["metadata ->> 'campusId'", "cash_count_id", "'eventId'", "recurring_giving_id", "giving_link_id", "churpay_main_campus(new.church_id)"].map((k) => fn.indexOf(k));
  assert.ok(order.every((i) => i > 0), "every source is consulted");
  assert.deepEqual([...order].sort((a, b) => a - b), order, "in that order");
  assert.match(fn, /exception when others then\s*-- a branch must never stop a gift from being saved\s*new\.campus_id := null;\s*return new;/);
  assert.match(migration, /churpay_church_campus_or_null\(new\.church_id, new\.campus_id\)/, "another church's branch is refused");
  assert.match(migration, /select pi\.campus_id into new\.campus_id from payment_intents pi where pi\.id = new\.payment_intent_id/);
});

test("gifts from the app, the give page (branch QR), and admins say which branch", () => {
  assert.match(routes, /campusId: await resolveGiftBranchId\(churchId, req\.body\?\.campusId, member\.id\),/);
  assert.match(routes, /campusId: manualBranchId,/);
  assert.match(publicRoutes, /campusId: await publicGiftBranchId\(church\.id, req\.body, linkedMember\?\.id \|\| null\),/);
  assert.match(giveHtml, /branch: \(function\(\)\{ try \{ return new URLSearchParams\(window\.location\.search\)\.get\("branch"\)/);
  assert.match(routes, /if \(qrBranch\?\.code\) webLink = appendQueryParam\(webLink, "branch", qrBranch\.code\);/);
  assert.match(routes, /const rowBranchId = statementBranchIds\.has\(/);
});

test("branch figures and filters count untagged money at the main branch", () => {
  assert.match(routes, /router\.get\("\/admin\/finance\/branches"/);
  assert.match(routes, /upper\(coalesce\(e\.source, ''\)\) <> 'PAYROLL'/, "payroll counted from payslips, not twice");
  assert.match(routes, /coalesce\(t\.campus_id, churpay_main_campus\(t\.church_id\)\) = any\(\$\$\{paramIndex\}::uuid\[\]\)/);
  assert.match(routes, /coalesce\(e\.campus_id, churpay_main_campus\(e\.church_id\)\) = any\(\$\$\{idx\}::uuid\[\]\)`\);\s*idx \+= 1;/);
});

test("the portal shows branches only to churches with two or more", () => {
  assert.match(app, /function hasBranches\(\)\{ return betaBranches\(\)\.length >= 2; \}/);
  assert.match(app, /if\(typeof field\.when === 'function' && !field\.when\(\)\) return;/);
  assert.match(app, /campusId:expenseRow\.campusId \|\| ''/, "editing keeps the expense's branch");
  assert.match(sunset, /\(br \? byBranchSection\(\) : ''\)/);
});
