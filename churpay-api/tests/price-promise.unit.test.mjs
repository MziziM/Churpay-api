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
