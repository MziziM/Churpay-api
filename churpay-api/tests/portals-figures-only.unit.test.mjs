import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import test from "node:test";

// Founder 2026-11-18: "these bars are not consistent and do we need them", then "Use option A, figures only everywhere
// in portals where there are bars". The segmented progress bars are gone; the figure beside each one stays.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("no portal draws the segmented progress bars any more", async () => {
  const sunset = await read("../public/admin/beta-sunset.js");
  assert.match(sunset, /function bricks\(\) \{ return ''; \}/);
  assert.doesNotMatch(sunset, /<div class="bricks/);
  assert.doesNotMatch(sunset, /<div class="bar"><\/div>/);
  assert.match(await read("../public/super/lock-ui.js"), /function bricks\(\)\{ return document\.createDocumentFragment\(\); \}/);
  const crm = await read("../public/super/sales-crm.js");
  assert.match(crm, /function bricksEl\(\)\{ return document\.createDocumentFragment\(\); \}/);
  assert.doesNotMatch(crm, /make\('div','bricks/);
  assert.doesNotMatch(await read("../public/admin/beta-reports.js"), /class="bricks/);
  assert.doesNotMatch(await read("../public/admin/beta-support.js"), /class="bricks/);
});

test("Platform fee breakdown is figures, and every figure covers the same period", async () => {
  const page = await read("../public/super/super-sunset.js");
  const income = page.slice(page.indexOf("function financeIncomeSubview() {"), page.indexOf("/* ---------- Churches"));
  assert.match(income, /card\('', 'Platform fee breakdown', 'Owner only · all time'/);
  assert.match(income, /arr\(s\.feesByPlan\)/);
  assert.match(income, /'% of fees<\/small>/);
  assert.doesNotMatch(income, /bricks\(/);
  assert.doesNotMatch(income, /by plan from the last ' \+ plural/);
  const routes = await read("../src/routes.super.js");
  assert.match(routes, /select upper\(coalesce\(c\.platform_fee_tier, 'STARTER'\)\) as tier,/);
  assert.match(routes, /feesByPlan: feesByPlan\.map\(/);
});
