import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const routes = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
const portalApp = await readFile(new URL("../public/admin/app.js", import.meta.url), "utf8");
const portalHtml = await readFile(new URL("../public/admin/index.html", import.meta.url), "utf8");

test("cash deposit candidates are approved complete service counts that are not already deposited", () => {
  const route = routes.slice(
    routes.indexOf('"/admin/cash-deposits/count-candidates"'),
    routes.indexOf('router.get(\n  "/admin/cash-deposits",')
  );
  assert.match(route, /cc\.status='CONFIRMED'/);
  assert.match(route, /cash_verified_by_admin,false\)=true/);
  assert.match(route, /church_cash_count_entries/);
  assert.match(route, /cash_deposit_items/);
  assert.match(route, /count\(distinct di\.deposit_id\)=0/);
});

test("creating a deposit with cashCountIds links every count payment intent once", () => {
  const route = routes.slice(
    routes.indexOf('router.post(\n  "/admin/cash-deposits",'),
    routes.indexOf('router.post(\n  "/admin/cash-deposits/:depositId/allocations"')
  );
  assert.match(route, /req\.body\?\.cashCountIds/);
  assert.match(route, /Every selected cash count must be fully approved before deposit/);
  assert.match(route, /A selected cash count is already linked to a bank deposit/);
  assert.match(route, /insert into cash_batch_items/);
  assert.match(route, /insert into cash_deposit_items/);
  assert.match(route, /cc\.id=any\(\$3::uuid\[\]\)/);
  assert.match(route, /else if \(autoMatch\)/, "legacy date matching remains available when no count is selected");
});

test("admin portal selects approved counts and sends explicit count IDs instead of date auto-match", () => {
  assert.match(portalHtml, /id="financeCashCountCandidates"/);
  assert.match(portalHtml, /Approved service counts ready to deposit/);
  assert.match(portalApp, /\/api\/admin\/cash-deposits\/count-candidates/);
  assert.match(portalApp, /cashCountIds\.length \? \{ cashCountIds \} : \{\}/);
  assert.match(portalApp, /autoMatch: cashCountIds\.length === 0/);
  assert.match(portalApp, /approved service count/);
});

test("cash deposit rows expose their service-count provenance and variance", () => {
  assert.match(routes, /cashCountServices/);
  assert.match(routes, /count\(distinct pi\.cash_count_id\)/);
  assert.match(portalApp, /row\?\.cashCountServices/);
  assert.match(portalApp, /approved service count/);
  assert.match(portalApp, /Deposit fully explained/);
});
