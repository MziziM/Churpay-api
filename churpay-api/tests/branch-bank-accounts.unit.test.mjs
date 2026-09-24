import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";

// Branches stage 3 (founder 2026-09-24): a branch that banks separately has its own Paystack subaccount.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");
const gateway = await read("../src/payments/paystack-gateway.js");
const church = await read("../src/paystack-church.js");
const payouts = await read("../src/payouts.js");
const poller = await read("../src/jobs/payout-poller.js");
const routes = await read("../src/routes.payments.js");

test("a gift to a branch with its own account settles there, and every gift records its account", () => {
  const block = "(await resolveBranchPaystackSubaccountForIntent(providerIntentRef)) || (await resolveChurchPaystackSubaccount(churchId))";
  assert.equal(gateway.split(block).length - 1, 2, "checkout and saved-card charges");
  assert.equal(gateway.split("await recordIntentSettlementAccount(providerIntentRef, churchSubaccount.subaccountCode)").length - 1, 2);
  assert.match(church, /jsonb_build_object\('settlementSubaccount', \$2::text\)/);
});

test("payouts from a branch account belong to that branch and link only that account's gifts", () => {
  assert.match(payouts, /where c\.paystack_subaccount_code = \$1/);
  assert.match(payouts, /upsertChurchPayout\(\{ churchId: church\.id, payout, source, campusId: church\.campusId \|\| null \}\)/);
  assert.match(payouts, /`and pi\.metadata->>'settlementSubaccount' = \$\$\{params\.length\}`/);
  assert.match(payouts, /coalesce\(pi\.metadata->>'settlementSubaccount', \$\$\{params\.length\}\) = \$\$\{params\.length\}/, "old gifts count as the church's");
  assert.match(poller, /from church_campuses c\s+join churches ch on ch\.id = c\.church_id\s+where c\.paystack_connected/);
});

test("connecting a branch account is checked like the church's and only by an unlimited admin", () => {
  const route = routes.slice(routes.indexOf('router.post("/admin/campuses/:campusId/bank"'), routes.indexOf('router.delete("/admin/campuses/:campusId/bank"'));
  assert.ok(route.indexOf("validateChurchSettlementAccountName") < route.indexOf("resolvePaystackBankAccount("), "name check before Paystack is called");
  assert.ok(route.indexOf("resolvePaystackBankAccount(") < route.indexOf("connectBranchPaystackSubaccount("), "Paystack verifies before a subaccount is made");
  assert.match(route, /Only an admin who is not limited to a branch can connect a branch bank account\./);
});
