import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
// the module also reads the database (lazily); its pure pricing needs no connection
process.env.DATABASE_URL ||= "postgres://localhost/not-used-by-these-tests";
const { branchAddonFor, includedBranchesForPlan } = await import("../src/branch-pricing.js");

// Branch pricing (founder 2026-09-26, from the branches plan): Growth main+1, Church+ main+3, R149 a month per extra.
const read = (p) => readFile(new URL(p, import.meta.url), "utf8");

test("what each plan includes and what extra branches cost", () => {
  assert.equal(includedBranchesForPlan("GROWTH_MONTHLY"), 2);
  assert.equal(includedBranchesForPlan("CHURCH_PLUS_ANNUAL"), 4);
  assert.deepEqual(branchAddonFor("GROWTH_MONTHLY", 2), { activeBranches: 2, included: 2, extra: 0, unitCents: 14900, addonCents: 0 });
  assert.equal(branchAddonFor("GROWTH_MONTHLY", 4).addonCents, 29800);
  assert.equal(branchAddonFor("CHURCH_PLUS_MONTHLY", 5).addonCents, 14900);
  assert.equal(branchAddonFor("GROWTH_ANNUAL", 3).addonCents, 149000, "annual: ten months for twelve");
  assert.equal(branchAddonFor("GROWTH_MONTHLY", 0).addonCents, 0);
});

test("an extra branch needs the admin's yes; invoices, checkout and renewals carry the charge", async () => {
  const routes = await read("../src/routes.payments.js");
  const invoices = await read("../src/subscription-invoices.js");
  const events = await read("../src/payments/apply-payment-event.js");
  const gateway = await read("../src/payments/paystack-gateway.js");
  assert.match(routes, /if \(status === "ACTIVE" && \(await refuseUnconfirmedBranchCharge\(req, res, churchId, 1\)\)\) return;/);
  assert.match(routes, /code: "BRANCH_CHARGE_CONFIRM"/);
  assert.match(routes, /Math\.trunc\(Number\(subscription\?\.priceCents \|\| planConfig\.priceCents \|\| 0\)\)\) \+ branchAddon\.addonCents \+ payrollAddon\.addonCents/);
  assert.match(invoices, /const amountCents = planCents \+ branches\.addonCents \+ payroll\.addonCents;/);
  assert.match(events, /!acceptable\.has\(Math\.round\(incomingAmount \* 100\)\)/);
  assert.match(gateway, /if \(mappedEventType === "CANCELED" && subscriptionCode && !row\) \{/, "a replaced subscription never cancels the plan");
});

test("moving a card subscriber is by hand and undoes itself if the old subscription cannot be switched off", async () => {
  const billing = await read("../src/branch-billing.js");
  assert.ok(billing.indexOf("update church_subscriptions set provider_subscription_id = $2") < billing.indexOf("await disablePaystackSubscriptionByCode(oldCode)"), "point at the new one before switching off the old");
  assert.match(billing, /await disablePaystackSubscriptionByCode\(newCode\)\.catch/);
  const superRoutes = await read("../src/routes.super.js");
  assert.match(superRoutes, /router\.post\("\/churches\/:churchId\/branch-price\/apply", requireSuperOwner/);
});

test("the portal's invoice PDF route no longer calls an undefined helper", async () => {
  const routes = await read("../src/routes.payments.js");
  const pdfRoute = routes.slice(routes.indexOf('"/admin/church-operations/subscription/invoices/:invoiceId/pdf"'), routes.indexOf('"/admin/church-operations/subscription/invoices/:invoiceId/pdf"') + 600);
  assert.doesNotMatch(pdfRoute, /isUuid\(/);
});
