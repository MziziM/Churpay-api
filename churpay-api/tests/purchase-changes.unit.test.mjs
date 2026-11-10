// Purchase gaps step 3 (founder 2026-11-10): change a sent order with a fresh yes, and what the church owes suppliers.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { changeSteps, nextChangeStep, orderCanChange, orderLabel, owedBucket, OWED_BUCKETS, DEFAULT_PAYMENT_TERMS_DAYS } from "../src/purchase-rules.js";

test("a bigger order goes through the steps for its new total; a smaller one needs the treasurer", () => {
  assert.deepEqual(changeSteps(9000, 30000), ["TREASURER", "PASTOR", "COUNCIL"], "R9 000 cannot grow to R30 000 past the council");
  assert.deepEqual(changeSteps(9000, 9500), ["TREASURER"]);
  assert.deepEqual(changeSteps(18500, 15000), ["TREASURER"], "smaller");
  assert.deepEqual(changeSteps(18500, 18500), ["TREASURER"], "same amount, other details");
  assert.deepEqual(changeSteps(5000, 12000, { quote_from: 2000, pastor_from: 15000, council_from: 50000 }), ["TREASURER"], "each church's own amounts");
  assert.equal(nextChangeStep(9000, 30000, ["TREASURER"]), "PASTOR");
  assert.equal(nextChangeStep(9000, 30000, ["TREASURER", "PASTOR", "COUNCIL"]), null);
});

test("an order changes only until the invoice is in", () => {
  assert.equal(orderCanChange({ status: "SENT" }), true);
  assert.equal(orderCanChange({ status: "RECEIVED" }), true);
  assert.equal(orderCanChange({ status: "RECEIVED", invoice_number: "INV-1" }), false);
  assert.equal(orderCanChange({ status: "SENT", invoiceNumber: "INV-1" }), false);
  assert.equal(orderCanChange({ status: "PAID" }), false);
  assert.equal(orderCanChange(null), false);
  assert.equal(orderLabel("PO-2026-0014", 0), "PO-2026-0014");
  assert.equal(orderLabel("PO-2026-0014", 2), "PO-2026-0014 rev 2");
});

test("what we owe is grouped by how late it is", () => {
  assert.equal(owedBucket(-5), "notDue");
  assert.equal(owedBucket(0), "notDue", "due today is not late");
  assert.equal(owedBucket(1), "d30");
  assert.equal(owedBucket(30), "d30");
  assert.equal(owedBucket(31), "d60");
  assert.equal(owedBucket(90), "d90");
  assert.equal(owedBucket(91), "over90");
  assert.equal(OWED_BUCKETS.length, 5);
  assert.equal(DEFAULT_PAYMENT_TERMS_DAYS, 30);
});

test("wiring: routes, the balance sheet and the portal", async () => {
  const routes = await readFile(new URL("../src/routes.purchase.js", import.meta.url), "utf8");
  assert.match(routes, /route\("post", "\/admin\/purchase\/requests\/:id\/change"/);
  assert.match(routes, /route\("post", "\/admin\/purchase\/changes\/:id\/decide"/);
  assert.match(routes, /route\("get", "\/admin\/purchase\/owed"/);
  assert.match(routes, /You asked for this change, so someone else must approve it\./);
  assert.match(routes, /The supplier's invoice came in meanwhile, so the order can no longer change\./);
  const payments = await readFile(new URL("../src/routes.payments.js", import.meta.url), "utf8");
  assert.match(payments, /Supplier invoices not yet paid/);
  const portal = await readFile(new URL("../public/admin/beta-purchase.js", import.meta.url), "utf8");
  assert.match(portal, /\['owed', 'What we owe', null\]/);
  assert.match(portal, /data-pu-change-decide="APPROVE">Approve the change/);
  assert.match(portal, /name="paymentTermsDays"/);
});
