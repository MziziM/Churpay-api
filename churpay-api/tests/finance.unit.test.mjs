import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// db.js insists on a connection string at import; nothing here runs a query
process.env.DATABASE_URL ||= "postgresql://localhost:5432/churpay_unit_unused";
const { monthList, entryMonths, runwayMonths } = await import("../src/routes.super-finance.js");

test("Finance: a cost counts in its month; a monthly one every month until it stops (founder 2026-10-07)", () => {
  const months = ["2026-07", "2026-08", "2026-09", "2026-10"];
  assert.deepEqual(entryMonths({ spentOn: "2026-08-15", recurring: false }, months), ["2026-08"]);
  assert.deepEqual(entryMonths({ spentOn: "2026-08-01", recurring: true }, months), ["2026-08", "2026-09", "2026-10"]);
  assert.deepEqual(entryMonths({ spentOn: "2026-06-01", recurring: true, endMonth: "2026-08-01" }, months), ["2026-07", "2026-08"]);
});

test("Finance: runway is cash over the average loss of the last three full months, none when profitable", () => {
  // the last value is the month in progress and is left out
  assert.equal(runwayMonths(30000000, [-1000000, -2000000, -3000000, -999999999]), 15);
  assert.equal(runwayMonths(30000000, [500000, 200000, 100000, -1]), null);
  assert.equal(monthList(3, new Date("2026-10-07T08:00:00Z")).join(","), "2026-08,2026-09,2026-10");
});

test("Finance: owner only, and income leaves demo churches out", async () => {
  const source = await readFile(new URL("../src/routes.super-finance.js", import.meta.url), "utf8");
  for (const m of source.matchAll(/router\.(get|post|patch|delete)\(\s*"([^"]+)",\s*(\w+)/g)) {
    // the accountant (staff role, 2026-10-08) reads; only the owner writes
    if (m[3] === "requireFinanceRead") { assert.ok(m[1] === "get" && ["/finance", "/finance/offices", "/finance/loans", "/finance/books", "/finance/books/ledger"].includes(m[2]), `${m[2]} reads only`); continue; }
    assert.equal(m[3], "requireOwner", `${m[2]} must be owner only`);
  }
  assert.match(source, /requireFinanceRead = requireSuperRole\("OWNER", "ACCOUNTANT"\)/);
  assert.match(source, /is_demo/);
  const plan = JSON.parse(await readFile(new URL("../src/data/finance-plan.json", import.meta.url), "utf8"));
  for (const key of ["S10", "F10", "P10", "P7", "P4", "P2"]) assert.ok(plan.plans[key]?.rows?.length >= 12, `plan ${key} is missing`);
});

test("Finance: bank check-ins, money owed and Paystack card fees are part of the picture (founder 2026-10-07)", async () => {
  const source = await readFile(new URL("../src/routes.super-finance.js", import.meta.url), "utf8");
  assert.match(source, /expected = Number\(prevB\.balanceCents\) \+ between\(/);
  assert.match(source, /i\.status = 'ISSUED' and i\.voided_at is null/);
  assert.match(source, /costs\.cardFees/);
  assert.match(source, /fee\.vat \? 1\.15 : 1/);
});

test("Finance: investor measures use each church's current plan, list price when none is stored, whole months only", async () => {
  const source = await readFile(new URL("../src/routes.super-finance.js", import.meta.url), "utf8");
  const m = source.slice(source.indexOf("const LIVE_CHURCH"), source.indexOf("const settings = () =>"));
  assert.match(m, /distinct on \(church_id\)/);
  assert.match(m, /const LIST = PLAN_PRICE_CENTS;/);
  assert.match(m, /rows\.slice\(0, -1\)/);
  assert.match(m, /coalesce\(c\.active, true\)/);
});

test("Finance: a yearly cost counts once a year, in the month it renews (founder 2026-10-07: subscriptions)", () => {
  const months = ["2026-09", "2026-10", "2026-11", "2027-09", "2027-10"];
  assert.deepEqual(entryMonths({ spentOn: "2026-10-01", recurring: true, yearly: true }, months), ["2026-10", "2027-10"]);
  assert.deepEqual(entryMonths({ spentOn: "2026-10-01", recurring: true, yearly: false }, months), ["2026-10", "2026-11", "2027-09", "2027-10"]);
});
