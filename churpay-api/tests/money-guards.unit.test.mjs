import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { winbackStage, WINBACK_STEPS, AUTO_CANCEL_DAYS } = await import("../src/subscription-winback.js");

test("a church that stops paying: rep step on day 1 and day 30, cancelled after 90 days (money batch 2026-10-09)", () => {
  assert.equal(winbackStage(0), null);
  assert.equal(winbackStage(1).key, "D1");
  assert.equal(winbackStage(29).key, "D1");
  assert.equal(winbackStage(30).key, "D30");
  assert.equal(winbackStage(89).key, "D30");
  assert.equal(winbackStage(90).key, "CANCEL");
  assert.equal(AUTO_CANCEL_DAYS, 90);
  assert.equal(WINBACK_STEPS.length, 2);
});

test("money guards are wired: clawback per rep, win-back in the daily jobs, runway on Today, given away in Finance", async () => {
  const sales = await readFile(new URL("../src/routes.super-sales.js", import.meta.url), "utf8");
  assert.match(sales, /note = 'The church stopped paying within ' \|\| r\.commission_clawback_days \|\| ' days'/);
  assert.match(sales, /r\.commission_clawback_days > 0/, "0 days = never taken back");
  assert.match(sales, /coalesce\(s\.canceled_at, s\.suspended_at, s\.past_due_at\) < c\.earned_at \+ \(r\.commission_clawback_days \* interval '1 day'\)/);
  assert.match(sales, /The clawback period is 0 to 365 days/);
  const wb = await readFile(new URL("../src/subscription-winback.js", import.meta.url), "utf8");
  assert.match(wb, /coalesce\(c\.is_demo, false\) = false/);
  assert.match(wb, /exists \(select 1 from church_subscription_invoices i where i\.church_id = s\.church_id and i\.status = 'PAID'/, "only churches that once paid");
  assert.match(wb, /if \(String\(r\.status\)\.toUpperCase\(\) !== "SUSPENDED"\)/, "a church still in grace is not cancelled");
  const jobs = await readFile(new URL("../src/subscription-jobs.js", import.meta.url), "utf8");
  assert.match(jobs, /runWinBack\(/);
  const today = await readFile(new URL("../src/routes.super-today.js", import.meta.url), "utf8");
  assert.match(today, /fin\.runway < 6/);
  const fin = await readFile(new URL("../src/routes.super-finance.js", import.meta.url), "utf8");
  assert.match(fin, /export async function cashAndRunway/);
  assert.match(fin, /givenAway, givenAwayPerMonthCents/);
  const crm = await readFile(new URL("../public/super/sales-crm.js", import.meta.url), "utf8");
  assert.match(crm, /key:'clawbackDays'/);
});
