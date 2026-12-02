// New prices (founder 2026-10-27): R749 / R2 249, old prices kept six months for churches told them, then the new
// prices (the founding price was dropped the same night).
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { PLAN_PRICE_CENTS, PLAN_LIST_PRICE_SQL } from "../src/plan-prices.js";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_test";
const { promisedPriceCents, promiseStage, OLD_PRICE_CENTS } = await import("../src/price-promise.js");

test("new list prices are the old ones plus half", () => {
  assert.deepEqual(PLAN_PRICE_CENTS, { GROWTH_MONTHLY: 74900, GROWTH_ANNUAL: 749900, CHURCH_PLUS_MONTHLY: 224900, CHURCH_PLUS_ANNUAL: 2249900 });
  for (const [code, cents] of Object.entries(OLD_PRICE_CENTS)) assert.ok(Math.abs(cents * 1.5 - PLAN_PRICE_CENTS[code]) <= 100, code);
  assert.match(PLAN_LIST_PRICE_SQL, /when 'GROWTH_ANNUAL' then 749900 else 74900 end/);
});

test("old price until 30 April 2027, then the new price", () => {
  assert.equal(promisedPriceCents("GROWTH_MONTHLY", new Date("2026-11-15")).cents, 49900);
  assert.equal(promisedPriceCents("CHURCH_PLUS_ANNUAL", new Date("2027-04-30T12:00:00+02:00")).cents, 1499900);
  assert.equal(promisedPriceCents("GROWTH_MONTHLY", new Date("2027-05-01T08:00:00+02:00")), null);
  assert.equal(promiseStage(new Date("2027-05-02")), null);
});

test("every bill reads the shared list price, not old numbers typed in", async () => {
  for (const f of ["church-subscriptions.js", "subscription-notice-jobs.js", "subscription-failure-jobs.js", "routes.super-board.js", "routes.super-finance.js"]) {
    const src = await readFile(new URL(`../src/${f}`, import.meta.url), "utf8");
    assert.doesNotMatch(src, /then 149900|then 499900|else 49900 end/, f);
  }
  const pay = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  // the Paystack plans in the settings were made at the old prices: used only for exactly those amounts
  assert.match(pay, /effectiveAmountCents === HOSTED_PLAN_ENV_PRICE_CENTS\[planConfig\?\.code\]/);
});

test("approval and the jobs keep the promise", async () => {
  const sup = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(sup, /promiseOldPriceIfAppliedBefore\(result\.church\.id\)/);
  const jobs = await readFile(new URL("../src/subscription-jobs.js", import.meta.url), "utf8");
  assert.ok(jobs.indexOf("syncPricePromises") < jobs.indexOf("reconcileSubscriptions({ limit })"));
});

test("the price notice goes from 1 March 2027 until the old price ends, once a church", async () => {
  const { priceNoticeDue } = await import("../src/price-promise.js");
  assert.equal(priceNoticeDue(new Date("2027-02-28T12:00:00+02:00")), false);
  assert.equal(priceNoticeDue(new Date("2027-03-01T09:00:00+02:00")), true);
  assert.equal(priceNoticeDue(new Date("2027-04-30T12:00:00+02:00")), true);
  assert.equal(priceNoticeDue(new Date("2027-05-01T09:00:00+02:00")), false);
  const src = await readFile(new URL("../src/price-promise.js", import.meta.url), "utf8");
  assert.match(src, /p\.notice_sent_at is null/);
  assert.match(src, /set notice_sent_at = now\(\)/);
  const jobs = await readFile(new URL("../src/subscription-jobs.js", import.meta.url), "utf8");
  assert.match(jobs, /sendPriceChangeNotices\(\)/);
});

// Founder 2026-12-02: "churches we spoke to before we changed our prices, for a year we give them 499 growth plan ...
// then after a year we go to new prices ... an option to choose when approving churches".
test("old prices chosen at approval last twelve months from that day, then the new prices", async () => {
  const { approvalPromiseUntil, APPROVAL_PROMISE_MONTHS, dayWords, newPriceFromWords } = await import("../src/price-promise.js");
  assert.equal(APPROVAL_PROMISE_MONTHS, 12);
  const until = approvalPromiseUntil(new Date("2026-12-02T10:00:00+02:00"));
  assert.equal(until.toISOString(), "2027-12-02T21:59:59.000Z", "the end of 2 December 2027 in South Africa");
  assert.equal(promisedPriceCents("GROWTH_MONTHLY", new Date("2027-12-02T23:00:00+02:00"), until).cents, 49900);
  assert.equal(promisedPriceCents("CHURCH_PLUS_MONTHLY", new Date("2027-06-01"), until).cents, 149900);
  assert.equal(promisedPriceCents("GROWTH_MONTHLY", new Date("2027-12-03T08:00:00+02:00"), until), null);
  assert.equal(dayWords(until), "2 December 2027");
  assert.equal(newPriceFromWords(until), "3 December 2027");
  // a promise with no end of its own keeps 30 April 2027, as it was
  assert.equal(promisedPriceCents("GROWTH_MONTHLY", new Date("2027-05-01T08:00:00+02:00")), null);
  assert.equal(newPriceFromWords(new Date("2027-04-30T23:59:59+02:00")), "1 May 2027");
});

test("the owner chooses the price on the Approve form; only the owner's choice counts", async () => {
  const route = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(route, /const priceChoice = superAdminRole\(req\) === "OWNER" \? String\(req\.body\?\.priceChoice \|\| ""\)\.toUpperCase\(\) : "";/);
  assert.match(route, /priceChoice === "OLD_YEAR" \? m\.promiseOldPriceForAYear\(result\.church\.id, \{ actor: superAdminEmail\(req\) \}\)\s+: priceChoice === "NEW" \? null\s+: m\.promiseOldPriceIfAppliedBefore\(result\.church\.id\)\)/);
  const page = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(page, /var priceField=notOwnerSession\(\)\?null:\{key:'priceChoice',label:'Price',type:'select',value:\(onbApplied && onbApplied<Date\.parse\('2026-10-28T00:00:00\+02:00'\)\)\?'OLD_YEAR':'NEW'/);
  assert.equal((page.match(/\]\.concat\(priceField\?\[priceField\]:\[\]\)/g) || []).length, 2, "on the Starter form and the paid-plan form");
  assert.match(page, /approve\.priceChoice\?\{priceChoice:approve\.priceChoice\}:\{\}/);
  const sql = await readFile(new URL("../migrations/20261202_0900__price_promise_own_end.sql", import.meta.url), "utf8");
  assert.match(sql, /add column if not exists until_at timestamptz/);
  assert.match(sql, /check \(source in \('EXISTING', 'APPLIED_BEFORE', 'OWNER', 'APPROVAL'\)\)/);
});

test("the price notice goes 30 days before each church's own end, with its own dates", async () => {
  const src = await readFile(new URL("../src/price-promise.js", import.meta.url), "utf8");
  assert.match(src, /and \$3::timestamptz >= coalesce\(p\.until_at - make_interval\(days => \$4\), \$5::timestamptz\)\s+and \$3::timestamptz <= coalesce\(p\.until_at, \$2::timestamptz\)/);
  assert.match(src, /subject: `Your Churpay price from \$\{from\}`/);
  assert.doesNotMatch(src, /subject: "Your Churpay price from 1 May 2027"/);
});
