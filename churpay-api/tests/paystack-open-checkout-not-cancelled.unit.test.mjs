// 2026-10-30: gifts were marked cancelled within a second of Chrome's tab opening. The app's status check asked Paystack,
// Paystack said "abandoned" (open, not finished yet) and the route took it as a cancel.
import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("the status check settles only paid or failed, never a cancel from Paystack's 'abandoned'", async () => {
  const pay = await read("../src/routes.payments.js");
  const at = pay.indexOf('router.get("/payment-intents/:id", requireAuth');
  assert.ok(at > 0);
  const route = pay.slice(at, at + 4000);
  assert.match(route, /if \(\["paid", "failed"\]\.includes\(String\(event\?\.status \|\| ""\)\.toLowerCase\(\)\)\)/);
  assert.doesNotMatch(route, /\["paid", "failed", "cancelled"/);
  // the giver's own Cancel on Paystack's page still cancels
  assert.match(pay, /router\.get\("\/paystack\/cancel"[\s\S]{0,600}update payment_intents set status='CANCELLED'/);
});
