// Remaining gaps, batch A (founder 2026-11-10 "build them"): each church's invoice difference, the budget stop, and the
// bank payment file for supplier invoices ready to pay.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { purchaseSettings, invoiceDiffers, budgetLeft } from "../src/purchase-rules.js";

test("each church sets its invoice difference and budget stop; defaults are 5% and mark-only", () => {
  assert.deepEqual([purchaseSettings(null).tolerancePct, purchaseSettings(null).budgetBlock], [5, false]);
  const own = purchaseSettings({ tolerance_pct: 2, budget_block: true });
  assert.deepEqual([own.tolerancePct, own.budgetBlock], [2, true]);
  assert.equal(purchaseSettings({ tolerance_pct: 90 }).tolerancePct, 25, "never more than 25%");
  assert.equal(invoiceDiffers(1000, 1030, own.tolerancePct / 100), true, "3% is over a 2% limit");
  assert.equal(invoiceDiffers(1000, 1030, 0.05), false);
  assert.equal(budgetLeft(5000, 1200, 800), 3000);
  assert.equal(budgetLeft(null, 1, 1), null, "no budget line, no stop");
});

test("wiring: settings, the stop, the payment file and marking a batch paid", async () => {
  const routes = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(routes, /Your church stops asks over budget/);
  assert.match(routes, /route\("get", "\/admin\/purchase\/payment-file\.csv"/);
  assert.match(routes, /route\("post", "\/admin\/purchase\/pay-batch"/);
  assert.match(routes, /const payOrder = async \(req, requestId, body = \{\}/);
  assert.match(routes, /route\("post", "\/admin\/purchase\/requests\/:id\/pay", async \(req, res\) => res\.json\(await payOrder\(/);
  assert.doesNotMatch(routes, /invoiceDiffers\(o\.amount, amount\);/, "the office check uses the church's own difference");
  const portal = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(portal, /name="tolerancePct"/);
  assert.match(portal, /data-pu-payfile/);
  assert.doesNotMatch(portal, /More than 5% different/);
});
