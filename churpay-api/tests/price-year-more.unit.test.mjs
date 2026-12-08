// A year more on the old price from the church's Price pop-up (founder 2026-12-08: "give these churches a year ... it
// must send them an email telling them that").
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_test";
const { extendOldPriceByAYear } = await import("../src/price-promise.js");

const fakeClient = (row, trialEndsAt = null) => {
  const calls = [];
  return {
    calls,
    oneOrNone: async (sql) => (/church_subscriptions/.test(sql) ? (trialEndsAt ? { trial_ends_at: new Date(trialEndsAt) } : null) : row),
    none: async (sql, params) => { calls.push({ sql, params }); },
    any: async () => [],
    tx: async (fn) => fn(fakeClient(row, trialEndsAt)),
  };
};
const ID = "00000000-0000-0000-0000-000000000001";

test("the year runs from the day the church starts paying (Faith Tabernacle: January 2027 to January 2028)", async () => {
  const c = fakeClient({ until_at: new Date("2027-04-30T23:59:59+02:00") }, "2027-01-20T00:00:00+02:00");
  const out = await extendOldPriceByAYear(ID, { now: new Date("2026-12-08T09:00:00+02:00"), client: c, send: false });
  assert.equal(out.untilWords, "20 January 2028");
  assert.match(c.calls[0].sql, /notice_sent_at = null/);
});

test("a church already paying gets the year from today; no promise is written fresh; a longer promise is not cut", async () => {
  const paying = await extendOldPriceByAYear(ID, { now: new Date("2026-12-08T09:00:00+02:00"), client: fakeClient({ until_at: new Date("2027-04-30T23:59:59+02:00") }, "2026-10-01T00:00:00+02:00"), send: false });
  assert.equal(paying.untilWords, "8 December 2027");
  const c = fakeClient(null);
  const none = await extendOldPriceByAYear(ID, { now: new Date("2026-12-08T09:00:00+02:00"), client: c, send: false });
  assert.equal(none.untilWords, "8 December 2027");
  assert.match(c.calls[0].sql, /insert into church_price_promises/);
  const longer = await extendOldPriceByAYear(ID, { now: new Date("2026-12-08T09:00:00+02:00"), client: fakeClient({ until_at: new Date("2028-06-30T23:59:59+02:00") }), send: false });
  assert.equal(longer.untilWords, "30 June 2028");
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
