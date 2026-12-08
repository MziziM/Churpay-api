// A year more on the old price from the church's Price pop-up (founder 2026-12-08: "give these churches a year ... it
// must send them an email telling them that").
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_test";
const { extendOldPriceByAYear } = await import("../src/price-promise.js");

const fakeClient = (row) => {
  const calls = [];
  return {
    calls,
    oneOrNone: async () => row,
    none: async (sql, params) => { calls.push({ sql, params }); },
    any: async () => [],
    tx: async (fn) => fn(fakeClient(row)),
  };
};

test("a promised church keeps the old price twelve months past its current end, and is told again before it", async () => {
  const c = fakeClient({ until_at: new Date("2027-04-30T23:59:59+02:00") });
  const out = await extendOldPriceByAYear("00000000-0000-0000-0000-000000000001", { now: new Date("2026-12-08T09:00:00+02:00"), client: c, send: false });
  assert.equal(out.untilWords, "30 April 2028");
  assert.equal(c.calls.length, 1);
  assert.match(c.calls[0].sql, /notice_sent_at = null/);
});

test("a promise that has ended, or no promise, runs twelve months from today", async () => {
  const ended = await extendOldPriceByAYear("00000000-0000-0000-0000-000000000001", { now: new Date("2027-06-10T09:00:00+02:00"), client: fakeClient({ until_at: new Date("2027-04-30T23:59:59+02:00") }), send: false });
  assert.equal(ended.untilWords, "10 June 2028");
  const c = fakeClient(null);
  const none = await extendOldPriceByAYear("00000000-0000-0000-0000-000000000001", { now: new Date("2026-12-08T09:00:00+02:00"), client: c, send: false });
  assert.equal(none.untilWords, "8 December 2027");
  assert.match(c.calls[0].sql, /insert into church_price_promises/);
});

test("the owner's Price pop-up offers the year and the route emails the church", async () => {
  const html = await readFile(new URL("../public/super/beta.html", import.meta.url), "utf8");
  assert.match(html, /value:'YEAR'/);
  assert.match(html, /showWhen:\{key:'choice',value:'LARGE'\}/);
  const route = await readFile(new URL("../src/routes.super.js", import.meta.url), "utf8");
  assert.match(route, /action === "YEAR"[\s\S]{0,200}extendOldPriceByAYear/);
  const src = await readFile(new URL("../src/price-promise.js", import.meta.url), "utf8");
  assert.match(src, /EMAIL:PRICE_YEAR:/);
});
